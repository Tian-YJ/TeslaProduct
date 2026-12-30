#!/usr/bin/env python3
"""Publish a G548 Weekly snapshot from verified Databricks query receipts."""

import argparse
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Back-End"))
from app import g548_yield
from app.g548_daily import (
    WEEKLY_REFRESH_SECONDS, format_nvlink_failure_rows, format_nvlink_lane_weeks, format_rows,
    format_weekly_thermal_rows, week_id, weekly_axis,
)


THERMAL = ("metric", "facility", "samples", "minimum", "q1", "median", "q3", "maximum",
           "latest_test_us", "histogram", "stages")
LANE = ("outcome", "facility", "station_runs", "samples", "minimum", "q1", "median", "q3",
        "maximum", "latest_test_us")
BREACH = ("facility", "test_at_us", "errorcode", "lane", "ber", "threshold", "matched_logs",
          "minimum", "q1", "median", "q3", "maximum")
SOURCES = {
    "mle": "edsp_odp_unified.testlogs_analytics_silver.core",
    "mods": "edsp_odp_unified.testlogs_analytics_silver.core",
    "sfc": "edsp_odp_unified.sfc_silver.sfc_crt_process_iter",
    "nvpt": "edsp_odp_pde.nvgps_gold.nvgps_nvpt_agg_v2_mv",
}


def query_rows(receipt, name, fields=()):
    result = receipt["queries"][name]
    columns = tuple(result["columns"])
    rows = result["rows"]
    if (not result["statementId"] or not result["warehouseId"] or not result["query"]
            or result["totalRowCount"] != len(rows) or not set(fields).issubset(columns)
            or any(set(row) != set(columns) for row in rows)):
        raise ValueError(f"Incomplete Databricks receipt for {name}.")
    return rows


def group_by_week(rows, fields):
    weekly = defaultdict(list)
    for row in rows:
        if row["facility"] not in g548_yield.FACILITIES:
            continue
        day = date.fromisoformat(row["week_start"])
        if day.weekday() != 0:
            raise ValueError("Databricks returned a non-Monday reporting week.")
        weekly[day.isoformat()].append([row[field] for field in fields])
    return weekly


def failure_dataset(receipt, source):
    result_name = "failure_" + source
    summaries = query_rows(receipt, result_name, ("week_start", "facility", "stations_json", "station_count", "attempts"))
    fields = {"first": "first_failures", "adjusted": "adjusted_failures", "final": "final_failures"} \
        if source == "nvpt" else {"failures": "failures"}
    rows = []
    for summary in summaries:
        if source == "sfc" and (int(summary["missing_keys"]) or int(summary["attempts"]) != int(summary["unique_runs"])):
            raise ValueError("The SFC result contains ambiguous station attempts.")
        stations = json.loads(summary["stations_json"])
        if (len(stations) != int(summary["station_count"]) or sum(int(row["attempts"]) for row in stations) != int(summary["attempts"])
                or sum(len(row.get("codes") or []) for row in stations) != int(summary["code_count"])
                or any(sum(int(row[field]) for row in stations) != int(summary[expected]) for field, expected in fields.items())):
            raise ValueError(f"Databricks failure summaries did not reconcile for {source}.")
        for row in stations:
            codes = row.get("codes") or []
            if (row["station"] not in g548_yield.REPORTING_STATIONS or summary["facility"] not in g548_yield.FACILITIES
                    or any(sum(int(code[field]) for code in codes) != int(row[field]) for field in fields)):
                raise ValueError(f"Databricks error-code totals did not reconcile for {source}.")
            for code in codes:
                for key in ("description", "testNumber", "testSuite"):
                    if key in code and code[key] is None:
                        code[key] = ""
            row.update(weekStart=summary["week_start"], facility=summary["facility"], codes=codes)
            rows.append(row)
    return {"sourceTable": SOURCES[source], "statementId": receipt["queries"][result_name]["statementId"], "rows": rows}


def production_by_week(rows):
    grouped = defaultdict(list)
    for row in rows:
        if not 0 <= int(row["final_fails"]) <= int(row["adjusted_fails"]) <= int(row["first_fails"]) <= int(row["inputs"]):
            raise ValueError("A Databricks yield summary has an invalid ordering of failure counts.")
        grouped[row["week_start"]].append(row)
    return {day: g548_yield.format_production(entries) for day, entries in grouped.items()}


def yield_window(day, production, cutoff, queried_at):
    end = day + timedelta(weeks=1)
    rows = {station: defaultdict(list) for station in g548_yield.REPORTING_STATIONS}
    for key, week in production.items():
        for facility in week["facilities"]:
            for item in facility["stations"]:
                if item["station"] in rows:
                    rows[item["station"]][key].append({**item, "facility": facility["code"]})
    return {
        "yield": {"weekId": week_id(day), "timeZone": "UTC", "asOf": min(cutoff[:10], (end - timedelta(days=1)).isoformat()),
                  "production": {"mode": "snapshot", "queriedAt": queried_at, "source": SOURCES["nvpt"],
                                 **production.get(day.isoformat(), g548_yield.format_production([]))}},
        "trend": {station: {"weeks": weekly_axis(end - timedelta(weeks=8), end, records), "source": SOURCES["nvpt"]}
                  for station, records in rows.items()},
    }


def yield_reports(receipt, mondays, cutoff):
    platform_query = "production_by_platform"
    if platform_query in receipt["queries"]:
        rows = query_rows(receipt, platform_query, ("platform", "week_start", *g548_yield.PRODUCTION_FIELDS))
        grouped = {platform: [] for platform in ("ALL", *g548_yield.PLATFORMS)}
        for row in rows:
            grouped[row["platform"]].append(row)
        if not grouped["ALL"]:
            raise ValueError("The platform receipt is missing the combined G548 yield results.")
        production = production_by_week(grouped.pop("ALL"))
        platforms = {platform: production_by_week(entries) for platform, entries in grouped.items()}
        queried_at = receipt["queries"][platform_query].get("queriedAt", cutoff)
    else:
        production = production_by_week(query_rows(receipt, "production_v2", ("week_start", *g548_yield.PRODUCTION_FIELDS)))
        platforms = {}
        queried_at = cutoff

    reports = {}
    for day in mondays:
        report = yield_window(day, production, cutoff, queried_at)
        if platforms:
            report["platformYield"] = {
                platform: yield_window(day, entries, cutoff, queried_at) for platform, entries in platforms.items()
            }
        reports[week_id(day)] = report
    return reports


def update_yields(snapshot, receipt):
    cutoff = datetime.fromisoformat(receipt["cutoff"]).astimezone(timezone.utc).isoformat()
    if (receipt["source"] != "databricks" or snapshot["source"] != "databricks"
            or receipt["timeZone"] != snapshot["timeZone"] or cutoff != snapshot["sourceCutoff"]
            or "production_by_platform" not in receipt["queries"]):
        raise ValueError("The platform receipt must match the existing Databricks publication cutoff.")
    bounds = (week.split("-W") for week in snapshot["weeks"])
    mondays = [date.fromisocalendar(int(year), int(week), 1) for year, week in bounds]
    reports = yield_reports(receipt, mondays, cutoff)
    for week, data in reports.items():
        snapshot["weeks"][week].update(data)
    snapshot["publishedAt"] = datetime.now(timezone.utc).isoformat()
    snapshot["statementIds"]["production_by_platform"] = receipt["queries"]["production_by_platform"]["statementId"]
    return snapshot


def prepare(receipt):
    if receipt["source"] != "databricks" or receipt["timeZone"] != "Asia/Shanghai":
        raise ValueError("Expected G548 Databricks receipts in the Shanghai reporting calendar.")
    cutoff = datetime.fromisoformat(receipt["cutoff"])
    current = date.fromisoformat(receipt["current"])
    if cutoff.tzinfo is None or cutoff > datetime.now(timezone.utc) or current.weekday() != 0:
        raise ValueError("Invalid Databricks query window.")
    cutoff = cutoff.astimezone(timezone.utc).isoformat()
    days = timedelta(days=7)
    mondays = [current - offset * days for offset in range(4, -1, -1)]
    yields = yield_reports(receipt, mondays, cutoff)
    thermal = {day: format_weekly_thermal_rows(rows) for day, rows in group_by_week(query_rows(receipt, "thermal"), THERMAL).items()}
    lane = format_nvlink_lane_weeks(group_by_week(query_rows(receipt, "lane"), LANE))
    distributions = group_by_week(query_rows(receipt, "distributions_history"), THERMAL[:9])
    breaches = group_by_week(query_rows(receipt, "breach_history"), BREACH)
    for day in (current - days, current):
        scope = week_id(day)
        for name, collection, columns in (("distributions", distributions, THERMAL[:9]), ("breach", breaches, BREACH)):
            collection[day.isoformat()] = [
                [row[field] for field in columns] for row in query_rows(receipt, f"{name}_{scope}", columns)
                if row["facility"] in g548_yield.FACILITIES
            ]

    def distribution(day):
        identifier = week_id(day)
        return {
            "startDate": day.isoformat(), "endDate": (day + timedelta(days=6)).isoformat(),
            "weekId": identifier, "weekLabel": "w" + identifier[-2:], "mode": "snapshot", "queriedAt": cutoff,
            "timeZone": receipt["timeZone"], "refreshSeconds": WEEKLY_REFRESH_SECONDS,
            "rows": format_rows(distributions.get(day.isoformat(), [])),
            "nvlinkFailureLog": {"mode": "snapshot", "queriedAt": cutoff,
                                 "rows": format_nvlink_failure_rows(breaches.get(day.isoformat(), []))},
        }

    source_names = ("nvlink_source_coverage", "nvlink_hexeract_coverage")
    for name in source_names:
        if query_rows(receipt, name):
            raise ValueError("This publication requires the validated Databricks physical BER measurements.")

    weeks = {}
    for day in mondays:
        end = day + days
        scope = week_id(day)
        physical = [{**item, "coverage": [], "outsideLinks": []} for item in weekly_axis(end - 4 * days, end, {})]
        weeks[scope] = {
            **yields[scope],
            "thermal": {"weeks": weekly_axis(end - 4 * days, end, thermal)},
            "nvlink": {"weeks": weekly_axis(end - 4 * days, end, lane)},
            "nvlinkCrossSite": {**physical[-1], "weeks": physical},
            "distributions": {**distribution(day), "comparisonWeek": distribution(day - days)},
        }

    failure = {source: failure_dataset(receipt, source) for source in SOURCES}
    failure["test"] = {"available": False, "rows": [], "unavailableReason":
        "A G548 individual test-case source could not be verified in Databricks. Parsed MLE results, MODS parser results and SFC station attempts are available separately."}
    return {
        "version": 1, "source": "databricks", "sourceCutoff": cutoff, "timeZone": receipt["timeZone"],
        "publishedAt": datetime.now(timezone.utc).isoformat(), "defaultWeek": week_id(current), "weeks": weeks,
        "failureAnalysis": {"cutoff": cutoff, "defaultSource": "mle", "sources": failure},
        "statementIds": {name: query["statementId"] for name, query in receipt["queries"].items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--yield-only", action="store_true", help="Update the published G548 yield sections from a platform receipt.")
    args = parser.parse_args()
    receipt = json.loads(args.receipt.read_text(encoding="utf-8"))
    existing = json.loads(args.output.read_text(encoding="utf-8")) if args.output.is_file() else None
    if args.yield_only:
        if existing is None:
            raise ValueError("The published Databricks snapshot is required for a yield-only update.")
        snapshot = update_yields(existing, receipt)
    else:
        snapshot = prepare(receipt)
        if existing and existing["sourceCutoff"] >= snapshot["sourceCutoff"]:
            raise ValueError("The output already contains a Databricks snapshot at or after this cutoff.")
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent, prefix=".g548-weekly-", delete=False) as handle:
        draft = Path(handle.name)
        try:
            json.dump(snapshot, handle, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
            handle.close()
            os.replace(draft, args.output)
        finally:
            draft.unlink(missing_ok=True)
    print(json.dumps({"publishedAt": snapshot["publishedAt"], "sourceCutoff": snapshot["sourceCutoff"],
                      "reportWeeks": list(snapshot["weeks"]), "output": str(args.output)}))


if __name__ == "__main__":
    main()
