import argparse
import base64
import csv
import fcntl
import hashlib
import io
import json
import logging
import os
import re
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import sleep
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo

from .g548_yield import PLANNING_FIELDS, PLANNING_SOURCE, PRODUCTION_FIELDS, PRODUCTION_SOURCE


ROOT = Path("/data/Database/TeslaProductPostgreSQL")
RUNTIME = Path.home() / ".local/share/teslaProduct/postgresql-16/usr"
DATABASE = "TeslaProduct"
POLL_SECONDS = 30
BACKUP_ERRORS = (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired)
CORE = "edsp_odp_unified.testlogs_analytics_silver.core"
THERMAL = "edsp_odp_unified.testlogs_brd_analytics_silver.sxm_thermalresistance_summary"
NVLINK = "edsp_odp_unified.testlogs_analytics_silver.nvlink_ber"
SFC_PROCESS = "edsp_odp_unified.sfc_silver.sfc_crt_process_iter"
BOARD_LIMITS = "edsp_odp_unified.testlogs_brd_analytics_silver.brd_limit_results"
SENSOR = "edsp_odp_unified.testlogs_brd_analytics_silver.sensor_data"
HBM_BOARD = "edsp_odp_unified.testlogs_slm_analytics_silver.hbm_board_fact"
HBM_FACT = "edsp_odp_unified.testlogs_slm_analytics_silver.hbm_fact"

WORKSPACE_FILES = {
    "workspace_daily_totals": ("01_daily_totals.csv", (CORE,)),
    "workspace_facility_product_counts": ("02_factory_product_counts.csv", (CORE,)),
    "workspace_run_labels": ("03_factory_product_run_labels.csv", (CORE,)),
    "workspace_specialized_test_names": ("05_specialized_test_names.csv", (BOARD_LIMITS, THERMAL, HBM_BOARD, HBM_FACT)),
    "workspace_sensor_test_names": ("07_sensor_test_names.csv", (SENSOR,)),
    "workspace_sensor_names": ("08_sensor_names.csv", (SENSOR,)),
}
DISTRIBUTION_FIELDS = ("metric", "facility", "samples", "minimum", "q1", "median", "q3", "maximum", "latest_test_us")
FAILURE_FIELDS = (
    "facility", "test_at_us", "errorcode", "lane", "ber", "threshold", "matched_logs",
    "minimum", "q1", "median", "q3", "maximum",
)
SOURCE_PATTERN = re.compile(r"\b(?:FROM|JOIN)\s+((?:\w+\.){2}\w+)", re.IGNORECASE)


def now():
    return datetime.now(timezone.utc).isoformat()


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def version(dataset, scope, fields, records, origin, observed_at=None, file_bytes=None):
    body = {
        "dataset": dataset, "scope": scope, "fields": list(fields), "origin": origin, "records": records,
        "file": base64.b64encode(file_bytes).decode("ascii") if file_bytes is not None else None,
    }
    return {**body, "fingerprint": sha256(json_bytes(body)), "observed_at": observed_at or now()}


def queue_query(spool, statement, parameters, result, records):
    """Persist successful portal SQL results before the independent PostgreSQL import."""
    directory = Path(spool)
    schema = result["manifest"]["schema"]["columns"]
    fields = [column["name"] for column in schema]
    rows = [dict(zip(fields, row, strict=True)) for row in records]
    if len(set(fields)) != len(fields):
        raise ValueError("Nonunique Databricks output column names.")
    scope = json_bytes({entry["name"]: entry["value"] for entry in parameters}).decode()
    dataset = "live_sql_" + sha256(statement.encode())[:20]
    origin = {
        "kind": "live", "tables": sorted(set(SOURCE_PATTERN.findall(statement))),
        "statement": statement, "parameters": parameters, "columns": schema,
    }
    payload = version(dataset, scope, fields, rows, origin)
    with NamedTemporaryFile(dir=directory, prefix=".query-", delete=False) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(json_bytes(payload))
            handle.flush()
            os.fsync(handle.fileno())
            try:
                os.link(temporary, directory / (payload["fingerprint"] + ".json"))
            except FileExistsError:
                pass
        finally:
            temporary.unlink()


def psql(sql, database=DATABASE):
    env = {
        **os.environ, "LD_LIBRARY_PATH": str(RUNTIME / "lib/x86_64-linux-gnu"),
        "PGCONNECT_TIMEOUT": "3",
    }
    result = subprocess.run(
        [str(RUNTIME / "lib/postgresql/16/bin/psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
         "-h", str(ROOT / "socket"), "-p", "5432", "-d", database],
        input=sql, text=True, capture_output=True, timeout=75, env=env,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result.stdout.strip()


def read_snapshot(scope, *, product_schema=False):
    if scope not in {"workspace", "daily_distributions", "weekly_distributions", "yield", "hourly_weekly"}:
        raise ValueError("Unknown business snapshot scope.")
    relation = 'databricks_backup.g548_latest_source_version' if product_schema else 'databricks_backup.latest_versions'
    payload = psql(f'''
        SELECT encode(file_contents, 'base64')
        FROM {relation}
        WHERE dataset = 'portal_snapshot' AND scope = '{scope}';
    ''')
    if payload:
        return base64.b64decode(payload)
    if scope != "hourly_weekly":
        raise RuntimeError(f"The PostgreSQL business snapshot {scope} is unavailable.")
    return None


def read_g548_yield():
    payload = psql("""
        WITH snapshot AS (
            SELECT convert_from(file_contents, 'UTF8')::jsonb AS document
            FROM databricks_backup.g548_latest_source_version
            WHERE dataset = 'portal_snapshot' AND scope = 'yield'
        ), weekly AS (
            SELECT y.week_start::text AS week_start,
                   jsonb_agg(to_jsonb(y) - 'week_start' ORDER BY y.facility,y.station) AS rows
            FROM g548."G548Yield" y
            GROUP BY y.week_start
        )
        SELECT jsonb_set(document, '{production}', coalesce((
            SELECT jsonb_object_agg(p.week_start, p.entry || jsonb_build_object('rows', coalesce(w.rows,'[]'::jsonb)))
            FROM jsonb_each(document->'production') AS p(week_start, entry)
            LEFT JOIN weekly w USING (week_start)
        ), '{}'::jsonb))
        FROM snapshot;
    """)
    if not payload:
        raise RuntimeError("The G548 PostgreSQL yield snapshot is unavailable.")
    return json.loads(payload)


def initialize():
    if psql("SELECT 1 FROM pg_database WHERE datname = 'TeslaProduct';", "postgres") != "1":
        psql('CREATE DATABASE "TeslaProduct";', "postgres")
    sql_file = Path(__file__).resolve().parents[1] / "deploy/databricks_backup.sql"
    psql(sql_file.read_text())


def insert_versions(versions):
    if not versions:
        return
    # A single base64 value per COPY line keeps upstream data out of the SQL parser.
    lines = "\n".join(base64.b64encode(json_bytes(item)).decode("ascii") for item in versions)
    psql("""
BEGIN;
CREATE TEMP TABLE incoming_backup (payload text) ON COMMIT DROP;
COPY incoming_backup FROM STDIN;
""" + lines + """
\\.
INSERT INTO databricks_backup.versions
    (dataset, scope, fingerprint, observed_at, fields, origin, records, file_contents)
SELECT j->>'dataset', j->>'scope', j->>'fingerprint', (j->>'observed_at')::timestamptz,
       j->'fields', j->'origin', j->'records', decode(j->>'file', 'base64')
FROM (
    SELECT convert_from(decode(payload, 'base64'), 'UTF8')::jsonb AS j FROM incoming_backup
) AS decoded
ON CONFLICT (dataset, scope, fingerprint) DO UPDATE
SET observed_at = EXCLUDED.observed_at, copied_at = EXCLUDED.copied_at
WHERE (EXCLUDED.dataset = 'portal_snapshot' OR EXCLUDED.origin->>'kind' = 'live')
  AND EXCLUDED.observed_at > databricks_backup.versions.observed_at;
COMMIT;
""")


def csv_rows(archive, name):
    reader = csv.DictReader(io.StringIO(archive.read(name).decode("utf-8-sig")))
    return tuple(reader.fieldnames or ()), list(reader)


def workspace_snapshot(data, origin):
    rebuilt = io.BytesIO()
    payloads = []
    with ZipFile(io.BytesIO(data)) as archive, ZipFile(rebuilt, "w", compression=ZIP_DEFLATED) as output:
        _, daily = csv_rows(archive, WORKSPACE_FILES["workspace_daily_totals"][0])
        first_day = date.fromisoformat(min(row["zip_day"] for row in daily))
        days = {(first_day + timedelta(days=offset)).strftime("%Y%m%d") for offset in range(7)}
        scope = first_day.isoformat()
        for dataset, (name, sources) in WORKSPACE_FILES.items():
            fields, raw_rows = csv_rows(archive, name)
            rows = [row for row in raw_rows if row["zip_day"] in days]
            csv_output = io.StringIO(newline="")
            writer = csv.DictWriter(csv_output, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
            output.writestr(ZipInfo(name), csv_output.getvalue(), compress_type=ZIP_DEFLATED)
            payloads.append(version(dataset, scope, fields, rows, {**origin, "member": name, "tables": sources}))
    return payloads, rebuilt.getvalue()


def distributions(data, origin):
    snapshot = json.loads(data)
    for period in ("days", "weeks", "months", "quarters"):
        for day, entry in snapshot.get(period, {}).items():
            scope = period + "/" + day
            source = {**origin, "time_zone": snapshot["timeZone"], "end_date": entry.get("endDate")}
            if "rows" in entry:
                rows = [dict(zip(DISTRIBUTION_FIELDS, row, strict=True)) for row in entry["rows"]]
                yield version("g548_distribution", scope, DISTRIBUTION_FIELDS, rows,
                              {**source, "tables": [NVLINK, THERMAL]}, entry["queriedAt"])
            if "nvlinkFailureLog" in entry:
                log = entry["nvlinkFailureLog"]
                values = log.get("boxValues", {})
                rows = [
                    dict(zip(FAILURE_FIELDS, [*row, *values.get(row[0], [None] * 5)], strict=True))
                    for row in log["rows"]
                ]
                yield version("g548_nvlink_failure", scope, FAILURE_FIELDS, rows,
                              {**source, "tables": [SFC_PROCESS]}, log["queriedAt"])

    for day, entry in snapshot.get("thermalWeeks", {}).items():
        fields = DISTRIBUTION_FIELDS + ("histogram", "stages")
        rows = [dict(zip(fields, [*row, *([None] * (len(fields) - len(row)))], strict=True))
                for row in entry["rows"]]
        yield version("g548_distribution", "weeks/" + day + "/thermal", fields, rows,
                      {**origin, "time_zone": snapshot["timeZone"], "tables": [THERMAL]}, entry["queriedAt"])

    lane_fields = ("outcome", "facility", "station_runs", "samples", "minimum", "q1", "median", "q3", "maximum", "latest_test_us")
    for day, entry in snapshot.get("nvlinkLaneWeeks", {}).items():
        rows = [dict(zip(lane_fields, row, strict=True)) for row in entry["rows"]]
        yield version("g548_nvlink_lane_ber", "weeks/" + day, lane_fields, rows,
                      {**origin, "time_zone": snapshot["timeZone"], "tables": [SFC_PROCESS]}, entry["queriedAt"])

    archive_fields = ("facility", "archived_runs", *lane_fields[3:])
    for day, entry in snapshot.get("nvlinkPassArchiveWeeks", {}).items():
        rows = [dict(zip(archive_fields, row, strict=True)) for row in entry["rows"]]
        yield version("g548_nvlink_pass_archive", "weeks/" + day, archive_fields, rows,
                      {**origin, "time_zone": snapshot["timeZone"], "tables": [SFC_PROCESS],
                       "measurement_fields": entry["measurementFields"]}, entry["queriedAt"])


def yields(data, origin):
    snapshot = json.loads(data)
    for day, entry in snapshot["production"].items():
        yield version("g548_station_yield", day, PRODUCTION_FIELDS, entry["rows"],
                      {**origin, "tables": [PRODUCTION_SOURCE]}, entry["queriedAt"])
    if planning := snapshot.get("planning"):
        yield version("g548_planning_yield", "history", PLANNING_FIELDS, planning["rows"],
                      {**origin, "tables": [PLANNING_SOURCE]}, planning["queriedAt"])


def snapshot_versions(name, source, known_digest):
    data = source.read_bytes()
    digest = sha256(data)
    if known_digest == digest:
        return []
    origin = {"kind": "snapshot", "filename": source.name, "source_sha256": digest}
    if name == "workspace":
        items, asset = workspace_snapshot(data, origin)
    elif name == "hourly_weekly":
        items, asset = [], data
    else:
        formatter = yields if name == "yield" else distributions
        items, asset = list(formatter(data, origin)), data
    items.append(version("portal_snapshot", name, (), [], origin, file_bytes=asset))
    return items


def sync(settings):
    saved = json.loads(psql("""
        SELECT coalesce(jsonb_object_agg(scope, origin->>'source_sha256'), '{}'::jsonb)
        FROM databricks_backup.latest_versions WHERE dataset = 'portal_snapshot';
    """))
    total = 0
    for name, path in (
        ("workspace", settings.weekly_snapshot),
        ("daily_distributions", settings.daily_distribution_snapshot),
        ("weekly_distributions", settings.weekly_distribution_snapshot),
        ("yield", settings.yield_snapshot),
        ("hourly_weekly", settings.weekly_refresh_snapshot),
    ):
        if not path or (name == "hourly_weekly" and not Path(path).is_file()):
            continue
        try:
            items = snapshot_versions(name, Path(path), saved.get(name))
        except (OSError, ValueError, KeyError, TypeError, BadZipFile) as error:
            logging.warning("Backup snapshot %s will retry (%s)", name, type(error).__name__)
            continue
        insert_versions(items)
        total += len(items)
    if settings.databricks_backup_spool:
        for queued in sorted(Path(settings.databricks_backup_spool).glob("*.json")):
            try:
                item = json.loads(queued.read_bytes())
            except FileNotFoundError:
                continue
            except (OSError, ValueError) as error:
                logging.warning("Backup queue entry %s will retry (%s)", queued.stem, type(error).__name__)
                continue
            insert_versions([item])
            queued.unlink(missing_ok=True)
            total += 1
    return total


def ensure_postgres():
    pg_ctl = str(RUNTIME / "lib/postgresql/16/bin/pg_ctl")
    control = [pg_ctl, "-D", str(ROOT / "cluster")]
    env = {**os.environ, "LD_LIBRARY_PATH": str(RUNTIME / "lib/x86_64-linux-gnu")}
    result = subprocess.run([*control, "status"], capture_output=True, env=env, timeout=5)
    if result.returncode == 3:
        subprocess.run(
            [*control, "-l", str(ROOT / "postgres.log"), "-w", "-t", "30",
             "-o", "", "start"],
            check=True, capture_output=True, env=env, timeout=35,
        )
    elif result.returncode:
        raise RuntimeError("Private PostgreSQL cluster is unavailable.")


def watch(settings):
    with (ROOT / "watch.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("The portal backup watcher is already running.") from None
        print(f"{now()} backup watcher started", flush=True)
        while True:
            try:
                ensure_postgres()
                total = sync(settings)
                if total:
                    print(f"{now()} committed {total} archive entries", flush=True)
            except (*BACKUP_ERRORS, subprocess.CalledProcessError) as error:
                logging.warning("Databricks backup retry scheduled (%s)", type(error).__name__)
            sleep(POLL_SECONDS)


def main():
    from .config import load_settings

    parser = argparse.ArgumentParser(description="Back up portal Databricks records to private PostgreSQL.")
    parser.add_argument("action", choices=("init", "sync", "watch", "status"))
    parser.add_argument("--development", action="store_true")
    parser.add_argument("--env-file", type=Path)
    args = parser.parse_args()
    if args.action == "init":
        initialize()
    elif args.action == "status":
        print(psql("""
            SELECT dataset, count(*), sum(jsonb_array_length(records))
            FROM databricks_backup.latest_versions GROUP BY dataset ORDER BY dataset;
        """))
    else:
        settings = load_settings(development=args.development, env_file=args.env_file)
        if args.action == "sync":
            print(f"{now()} committed {sync(settings)} archive entries")
        else:
            watch(settings)


if __name__ == "__main__":
    main()
