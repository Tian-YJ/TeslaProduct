"""Refresh G548 Weekly from Databricks and archive one report per UTC hour."""
import argparse
import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.parser import BytesParser
from email.policy import default as email_policy
from email.utils import format_datetime
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile
from urllib.parse import quote
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Back-End"))

import httpx
from dotenv import load_dotenv

from app import g548_yield
from app.config import load_settings
from app.databricks_backup import json_bytes, sha256
from app.g548_daily import G548TestDistributions, group_by_week, week_id, weekly_axis


REPORT_NAME = "G548 Hourly Data Refresh Report"
STATIONS = ("AST", "FLA", "FCT", "FC2", "IOT", "IST", "FPF", "NVL")
TREND_SQL = f"""
{g548_yield.PRODUCTION_COHORTS.format(
    station_filter="AND array_contains(split(:stations, ','), upper(trim(test_station)))"
)}
SELECT CAST(date_trunc('WEEK', first_test_at) AS DATE) AS week_start, {g548_yield.PRODUCTION_COLUMNS}
FROM audited
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""
MAIL_KEYS = ("G548_OUTLOOK_TENANT_ID", "G548_OUTLOOK_CLIENT_ID", "G548_OUTLOOK_CLIENT_SECRET", "G548_OUTLOOK_MAILBOX")
DATASET_NAMES = {
    "yield": "Production-test yield",
    "trend": "Eight-week station yield",
    "distributions": "Test distributions and NVLink threshold breaches",
    "thermal": "Four-week Thermal",
    "nvlink": "Four-week NVLink lane BER",
}
VOLATILE_FIELDS = {"queriedAt", "cacheSlot", "cacheStatus", "asOf"}


def utc_now():
    return datetime.now(timezone.utc)


def read_json(path):
    try:
        return json.loads(path.read_bytes())
    except FileNotFoundError:
        return {}


def write_bytes(path, data):
    with NamedTemporaryFile(dir=path.parent, prefix=".g548-", delete=False) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def bounds(start, end):
    return {
        name: (day.isoformat() + "T00:00:00Z", "TIMESTAMP")
        for name, day in (("first_day", start), ("end_day", end))
    }


class HourlyDatabricks(G548TestDistributions):
    """Use the portal's SQL transport and formatters with strict source reads."""

    def __init__(self, settings, client):
        super().__init__(replace(settings, daily_redis_url="", weekly_refresh_snapshot="", weekly_databricks_snapshot=""), client)
        self.query_slots = asyncio.Semaphore(3)

    async def _query(self, statement, parameters, headers, formatter):
        async with self.query_slots:
            return await super()._query(statement, parameters, headers, formatter)

    async def query(self, statement, parameters, formatter):
        headers = {"Authorization": "Bearer " + await self._access_token()}
        return await self._query(statement, [
            {"name": name, "value": value, "type": kind}
            for name, (value, kind) in parameters.items()
        ], headers, formatter)

    async def _rolling_weeks(self, account_id, section, start, end, sql, parameters, formatter, saved):
        return {"weeks": weekly_axis(start, end, await self.query(sql, parameters, formatter))}

    async def _for_period(self, account_id, period, first_day, end_day, refresh_seconds):
        data = await self._live_data(period, first_day, end_day)
        if data.get("mode") != "live" or data.get("nvlinkFailureLog", {}).get("mode") != "live":
            raise ValueError("Incomplete weekly distribution response.")
        return {"timeZone": self.zone.key, "refreshSeconds": refresh_seconds, **data}

    async def production(self, start, end, as_of):
        rows = await self.query(g548_yield.PRODUCTION_SQL, bounds(start, end),
            lambda raw: g548_yield.format_production(g548_yield.source_rows(g548_yield.PRODUCTION_FIELDS, raw)))
        return {
            "asOf": min(as_of, end - timedelta(days=1)).isoformat(),
            "weekId": week_id(start), "timeZone": "UTC",
            "production": {"mode": "live", "source": g548_yield.PRODUCTION_SOURCE,
                           "queriedAt": utc_now().isoformat(), **rows},
        }


async def collect(source, now):
    today = now.astimezone(source.zone).date()
    monday = today - timedelta(days=today.weekday())
    step = timedelta(weeks=1)
    scopes = (monday - step, monday)
    trend_parameters = bounds(monday - 8 * step, monday + step)
    trend_parameters["stations"] = ",".join(STATIONS), "STRING"

    # Prime the token once before bounded concurrent SQL requests.
    await source._access_token()
    trends, *periods = await asyncio.gather(
        source.query(TREND_SQL, trend_parameters, group_by_week),
        *(source._completed_week("hourly", end) for end in (monday - step, monday, monday + step)),
    )
    by_week = {
        day: g548_yield.format_production(g548_yield.source_rows(g548_yield.PRODUCTION_FIELDS, rows))
        for day, rows in trends.items()
    }

    async def collect_week(start, distribution, comparison):
        end = start + step
        scope = week_id(start)
        production, thermal, nvlink = await asyncio.gather(
            source.production(start, end, today),
            source.for_weekly_thermal("hourly", scope),
            source.for_weekly_nvlink_lane("hourly", scope),
        )
        station_rows = {station: {} for station in STATIONS}
        for day, totals in by_week.items():
            for site in totals["facilities"]:
                for row in site["stations"]:
                    if row["station"] in station_rows:
                        station_rows[row["station"]].setdefault(day, []).append({**row, "facility": site["code"]})
        return scope, {
            "yield": production,
            "thermal": thermal,
            "nvlink": nvlink,
            "distributions": {**distribution, "comparisonWeek": comparison},
            "trend": {station: {"weeks": weekly_axis(end - 8 * step, end, rows)}
                      for station, rows in station_rows.items()},
        }

    return dict(await asyncio.gather(*(
        collect_week(start, periods[index + 1], periods[index]) for index, start in enumerate(scopes)
    )))


def data_only(value):
    if isinstance(value, dict):
        return {key: data_only(item) for key, item in value.items() if key not in VOLATILE_FIELDS}
    if isinstance(value, list):
        return [data_only(item) for item in value]
    return value


def row_count(value):
    if isinstance(value, dict):
        return sum(len(item) if key in {"rows", "stations"} and isinstance(item, list) else row_count(item)
                   for key, item in value.items())
    if isinstance(value, list):
        return sum(row_count(item) for item in value)
    return 0


def success_report(weeks, previous):
    lines = []
    changed = False
    for week, sections in weeks.items():
        lines.extend(("", week))
        for key, name in DATASET_NAMES.items():
            data = sections[key]
            old = previous.get(week, {}).get(key)
            updated = old is None or sha256(json_bytes(data_only(old))) != sha256(json_bytes(data_only(data)))
            changed |= updated
            status = "Changed" if updated else "No change"
            count = row_count(data)
            lines.append(f"- {name}: {status} ({count:,} rows now, {row_count(old):,} previously)")
    return ("Status: Published with changes" if changed else "Status: Published, no data changes") + "\n" + "\n".join(lines)


async def outlook_folder(client, mail):
    tenant, client_id, secret, mailbox = mail
    response = await client.post(f"https://login.microsoftonline.com/{quote(tenant, safe='')}/oauth2/v2.0/token", data={
        "grant_type": "client_credentials", "client_id": client_id, "client_secret": secret,
        "scope": "https://graph.microsoft.com/.default",
    })
    response.raise_for_status()
    headers = {"Authorization": "Bearer " + response.json()["access_token"]}
    folders = f"https://graph.microsoft.com/v1.0/users/{quote(mailbox, safe='')}/mailFolders"
    response = await client.get(folders, headers=headers, params={
        "$filter": f"displayName eq '{REPORT_NAME}'", "$select": "id,displayName", "$top": 2,
    })
    response.raise_for_status()
    matches = response.json()["value"]
    if len(matches) > 1:
        raise ValueError("More than one matching Outlook folder.")
    if matches:
        folder = matches[0]["id"]
    else:
        response = await client.post(folders, headers=headers, json={"displayName": REPORT_NAME})
        response.raise_for_status()
        folder = response.json()["id"]
    return f"{folders}/{quote(folder, safe='')}/messages", headers


async def archive_message(client, messages, headers, subject, body):
    response = await client.get(messages, headers=headers, params={
        "$filter": f"subject eq '{subject}'", "$select": "id", "$top": 1,
    })
    response.raise_for_status()
    if not response.json()["value"]:
        response = await client.post(messages, headers=headers, json={
            "subject": subject, "body": {"contentType": "Text", "content": body},
        })
        response.raise_for_status()


async def archive_pending(client, state, current_report, mail):
    pending = [path for path in sorted(state.glob("*.eml"), reverse=True)
               if not path.with_suffix(".archived").exists()]
    if not pending:
        return
    messages, headers = await outlook_folder(client, mail)
    pending.sort(key=lambda path: path != current_report)
    for path in pending[:24]:
        message = BytesParser(policy=email_policy).parsebytes(path.read_bytes())
        await archive_message(client, messages, headers, str(message["Subject"]), message.get_content())
        write_bytes(path.with_suffix(".archived"), b"archived\n")


async def refresh(settings, snapshot_path, state, mail):
    started = utc_now()
    slot = started.replace(minute=0, second=0, microsecond=0)
    report_path = state / (slot.strftime("%Y%m%dT%H00Z") + ".eml")
    archive_receipt = report_path.with_suffix(".archived")
    local_hour = slot.astimezone(ZoneInfo(settings.enterprise_zone))
    subject = f"{REPORT_NAME} | {local_hour:%Y-%m-%d %H:%M %Z}"
    try:
        previous = read_json(snapshot_path)
    except (OSError, ValueError):
        previous = {}
        print("Existing hourly snapshot could not be read.", file=sys.stderr)
    error = None
    data_ready = databricks_configured(settings)

    async with httpx.AsyncClient(timeout=25, trust_env=False) as client:
        if previous.get("hour") == slot.isoformat():
            report = previous["report"]
        else:
            try:
                if not data_ready:
                    raise ValueError("Databricks service credentials are not configured.")
                weeks = await collect(HourlyDatabricks(settings, client), started)
                report = success_report(weeks, previous.get("weeks", {}))
                published = {
                    "version": 1, "timeZone": settings.enterprise_zone, "hour": slot.isoformat(),
                    "publishedAt": utc_now().isoformat(), "weeks": weeks, "report": report,
                }
                write_bytes(snapshot_path, json_bytes(published))
            except (httpx.HTTPError, KeyError, TypeError, ValueError, OSError) as issue:
                error = issue
                reason = "Databricks service credentials are not configured." if not data_ready else type(issue).__name__
                report = f"Status: Refresh failed\nReason: {reason}\nLast published: {previous.get('publishedAt', 'None')}"
        body = f"{REPORT_NAME}\nScheduled hour: {local_hour.isoformat()}\n{report}\n"
        message = EmailMessage()
        message["Subject"] = subject
        message["Date"] = format_datetime(slot)
        if mail[-1]:
            message["To"] = mail[-1]
        message.set_content(body)
        write_bytes(report_path, message.as_bytes())
        if all(mail):
            try:
                await archive_pending(client, state, report_path, mail)
            except (httpx.HTTPError, KeyError, ValueError, OSError) as issue:
                print(f"Outlook archive failed ({type(issue).__name__}); report saved locally.", file=sys.stderr)
                return 1

    print(f"{subject} — {report.splitlines()[0]}")
    print(f"Report: {report_path}; Outlook: {'archived' if archive_receipt.exists() else 'pending configuration'}")
    return int(error is not None)


def databricks_configured(settings):
    return all((settings.databricks_host, settings.databricks_warehouse_id,
                settings.databricks_client_id, settings.databricks_client_secret))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--development", action="store_true")
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--check", action="store_true", help="Check configuration without queries or writes.")
    args = parser.parse_args()
    load_dotenv(Path(__file__).with_name(".env"), override=False)
    settings = load_settings(development=args.development, env_file=args.env_file)
    mail = tuple(os.getenv(key, "") for key in MAIL_KEYS)
    data_ready = databricks_configured(settings)
    if args.check:
        print(f"Databricks service credentials: {'configured' if data_ready else 'missing'}")
        print(f"Outlook folder archive: {'configured' if all(mail) else 'missing'}")
        print(f"Portal snapshot: {settings.weekly_refresh_snapshot or 'not configured'}")
        return int(not (data_ready and all(mail) and settings.weekly_refresh_snapshot))
    if not settings.weekly_refresh_snapshot:
        parser.error("Set PORTAL_G548_HOURLY_SNAPSHOT to the portal's protected snapshot path.")
    path = Path(settings.weekly_refresh_snapshot)
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    state = path.parent / ('.' + path.stem + '-reports')
    state.mkdir(mode=0o700, exist_ok=True)
    with (state / ".refresh.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("G548 hourly refresh is already running.")
            return 0
        return asyncio.run(refresh(settings, path, state, mail))


if __name__ == "__main__":
    raise SystemExit(main())
