#!/usr/bin/env python3
"""Validate and publish one authorized Databricks query batch to G548 Weekly."""
import argparse
import base64
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Back-End"))
from app import g548_yield
from app.databricks_backup import json_bytes, psql, version
from app.g548_daily import (
    format_nvlink_failure_rows, format_nvlink_lane_weeks, format_rows,
    format_weekly_thermal_rows, week_id,
)

FIELDS = {
    "yield": g548_yield.PRODUCTION_FIELDS,
    "thermal": ("week_start", "metric", "facility", "samples", "minimum", "q1",
                "median", "q3", "maximum", "latest_test_us", "histogram", "stages"),
    "lane": ("week_start", "outcome", "facility", "station_runs", "samples",
             "minimum", "q1", "median", "q3", "maximum", "latest_test_us"),
    "failure": ("facility", "test_at_us", "errorcode", "lane", "ber", "threshold",
                "matched_logs", "minimum", "q1", "median", "q3", "maximum"),
    "distributions": ("metric", "facility", "samples", "minimum", "q1", "median",
                      "q3", "maximum", "latest_test_us"),
}
FACILITIES = set(g548_yield.FACILITIES)
WEEK = re.compile(r"[0-9]{4}-W[0-9]{2}")


def batch_from(path):
    batch = json.loads(path.read_text(encoding="utf-8"))
    scope = batch["week"]
    if not WEEK.fullmatch(scope):
        raise ValueError("Expected a canonical ISO report week such as 2026-W51.")
    year, number = (int(value) for value in scope.split("-W"))
    monday = date.fromisocalendar(year, number, 1)
    cutoff = datetime.fromisoformat(batch["cutoff"])
    if cutoff.tzinfo is None or cutoff > datetime.now(timezone.utc):
        raise ValueError("The Databricks cutoff must be time-zone-aware and in the past.")
    sources = batch["sources"]
    if set(sources) != set(FIELDS):
        raise ValueError("The receipt must contain all five G548 source results.")
    for key, columns in FIELDS.items():
        result = sources[key]
        records = result["rows"]
        if (tuple(result["fields"]) != columns or not result["statement_id"]
                or not result["query"] or len(records) != result["total_row_count"]
                or any(set(row) != set(columns) for row in records)):
            raise ValueError(f"Incomplete or incompatible Databricks result: {key}")
        if "week_start" in columns and any(row["week_start"] != monday.isoformat() for row in records):
            raise ValueError(f"Unexpected week in Databricks result: {key}")
    if not sources["yield"]["rows"] or not sources["thermal"]["rows"] or not sources["lane"]["rows"]:
        raise ValueError("Yield, Thermal, and NVLink station results must be present.")
    return scope, monday.isoformat(), cutoff.astimezone(timezone.utc).isoformat(), sources


def baseline(scope):
    payload = psql(f"""
      WITH data AS (
        SELECT scope, convert_from(file_contents,'UTF8')::jsonb AS document
        FROM databricks_backup.g548_latest_source_version
        WHERE dataset='portal_snapshot' AND scope IN ('hourly_weekly','weekly_distributions','yield')
      )
      SELECT json_build_object('snapshots',(SELECT json_object_agg(scope,document) FROM data),
           'page',(SELECT records->0 FROM databricks_backup.latest_versions
                   WHERE dataset='g548_weekly_page' AND scope='{scope}'),
           'page_origin',(SELECT origin FROM databricks_backup.latest_versions
                          WHERE dataset='g548_weekly_page' AND scope='{scope}'));
    """)
    state = json.loads(payload)
    if (not state["page"] or set(state["snapshots"] or {}) !=
            {"hourly_weekly", "weekly_distributions", "yield"}
            or scope not in state["snapshots"]["hourly_weekly"]["weeks"]):
        raise ValueError("This manual refresh needs an existing published G548 Weekly report.")
    return state


def arrays(sources, key):
    return [[row[name] for name in FIELDS[key]] for row in sources[key]["rows"]
            if row["facility"] in FACILITIES or key == "yield"]


def replace_week(report, scope, rows):
    selected = [week for week in report["weeks"] if week["weekId"] == scope]
    if len(selected) != 1:
        raise ValueError(f"Expected one existing {scope} comparison entry.")
    selected[0]["rows"] = rows


def merge_pass_archive(fresh, existing):
    prior = {row["facility"]: row for row in existing
             if row["outcome"] == "PASS" and row.get("archivedRuns")}
    for row in fresh:
        sample = prior.get(row["facility"]) if row["outcome"] == "PASS" else None
        if sample:
            if sample["archivedRuns"] > row["stationRuns"]:
                raise ValueError("Verified NVLink archive count exceeds the refreshed station count.")
            row.update({key: sample[key] for key in ("archivedRuns", "samples", "values", "latestTestAt")})


def distribution_record(scope, source, row):
    numbers = dict(zip(("minimum", "q1", "median", "q3", "maximum"),
                       row.get("values", [None] * 5), strict=True))
    return dict(report_week=scope, week_id=scope, source=source,
                metric=row.get("metric", "nvlink_lane_ber"), facility=row["facility"],
                outcome=row.get("outcome"), station_runs=row.get("stationRuns"),
                archived_runs=row.get("archivedRuns"), samples=row["samples"],
                latest_test_at=row.get("latestTestAt"), histogram=row.get("histogram"),
                stages=row.get("stages"), **numbers)


def failure_record(scope, row):
    numbers = dict(zip(("minimum", "q1", "median", "q3", "maximum"), row["values"], strict=True))
    return dict(report_week=scope, week_id=scope, facility=row["facility"], test_at=row["testAt"],
                error_code=row["errorCode"], lane=row["lane"], ber=row["ber"],
                threshold=row["threshold"], matched_logs=row["matchedLogs"], **numbers)


def prepare(scope, monday, cutoff, sources, state):
    snapshots = state["snapshots"]
    hourly = snapshots["hourly_weekly"]
    selected = hourly["weeks"][scope]
    previous = hourly["publishedAt"]
    previous_cutoff = datetime.fromisoformat(selected["yield"]["production"]["queriedAt"])
    if datetime.fromisoformat(cutoff) <= previous_cutoff:
        raise ValueError(f"The last Databricks cutoff is already {previous_cutoff.isoformat()}.")
    published = datetime.now(timezone.utc).isoformat()
    statements = {key: result["statement_id"] for key, result in sources.items()}
    origin = {"kind": "databricks_manual_weekly", "product": "G548",
              "statements": statements, "source_cutoff": cutoff}
    raw_yield = sources["yield"]["rows"]
    display = g548_yield.format_production(raw_yield)
    selected["yield"].update(asOf=datetime.fromisoformat(cutoff).date().isoformat())
    selected["yield"]["production"].update(display, queriedAt=cutoff)
    for station, report in selected["trend"].items():
        trend_rows = [dict(row, facility=site["code"]) for site in display["facilities"]
                      for row in site["stations"] if row["station"] == station]
        replace_week(report, scope, trend_rows)
    raw_thermal = arrays(sources, "thermal")
    raw_lane = arrays(sources, "lane")
    raw_general = arrays(sources, "distributions")
    raw_failure = arrays(sources, "failure")
    thermal = format_weekly_thermal_rows([row[1:] for row in raw_thermal])
    lane = format_nvlink_lane_weeks({monday: [row[1:] for row in raw_lane]})[monday]
    prior_lane = next(w["rows"] for w in selected["nvlink"]["weeks"] if w["weekId"] == scope)
    merge_pass_archive(lane, prior_lane)
    failure = format_nvlink_failure_rows(raw_failure)
    replace_week(selected["thermal"], scope, thermal)
    replace_week(selected["nvlink"], scope, lane)
    selected["distributions"].update(
        rows=format_rows(raw_general), queriedAt=cutoff,
        cacheSlot=datetime.fromisoformat(cutoff).replace(minute=0, second=0).isoformat(),
        nvlinkFailureLog={"mode": "snapshot", "queriedAt": cutoff, "rows": failure},
    )
    hourly["publishedAt"] = published

    backup_yield = snapshots["yield"]["production"]
    backup_yield[monday] = {"queriedAt": cutoff, "databricksStatementId": statements["yield"],
                           "rows": raw_yield}
    weekly = snapshots["weekly_distributions"]
    weekly["thermalWeeks"][monday].update(rows=[row[1:] for row in raw_thermal], queriedAt=cutoff)
    weekly["nvlinkLaneWeeks"][monday].update(rows=[row[1:] for row in raw_lane], queriedAt=cutoff)
    weekly["weeks"][monday].update(
        rows=raw_general, queriedAt=cutoff, databricksStatementId=statements["distributions"],
        nvlinkFailureLog={"queriedAt": cutoff, "rows": [row[:7] for row in raw_failure],
                         "boxValues": {row[0]: row[7:] for row in raw_failure}},
    )

    page = state["page"]
    page.update({
        "yield": selected["yield"], "yield_trends": selected["trend"], "thermal": selected["thermal"],
        "nvlink-lane-ber": selected["nvlink"], "test-distributions": selected["distributions"],
        "published_at": published,
    })
    versions = [version("portal_snapshot", name, (), [], origin, observed_at=published,
                        file_bytes=json_bytes(data)) for name,data in snapshots.items()]
    versions.append(version("g548_weekly_page",scope,tuple(page),[page],origin,observed_at=published))
    for key,result in sources.items():
        provenance = dict(origin,kind="databricks_aggregate",query=result["query"],
                          statement_id=result["statement_id"],warehouse_id=result["warehouse_id"])
        versions.append(version("g548_weekly_databricks_"+key,scope,FIELDS[key],result["rows"],
                                provenance,observed_at=published))
    return {
        "week": scope, "monday": monday, "previous": previous, "published": published,
        "cutoff": cutoff, "versions": versions, "statements": statements,
        "yield": [dict(row,week_start=monday) for row in raw_yield],
        "thermal": [distribution_record(scope,"thermal",row) for row in thermal],
        "lane": [distribution_record(scope,"nvlink-lane-ber",row) for row in lane],
        "failure": [failure_record(scope,row) for row in failure],
    }


PUBLISH = r"""
CREATE TEMP VIEW refresh AS SELECT convert_from(decode(payload,'base64'),'UTF8')::jsonb AS j FROM batch;
DO $check$
DECLARE latest text;
BEGIN
  SELECT convert_from(file_contents,'UTF8')::jsonb->>'publishedAt' INTO latest
  FROM databricks_backup.g548_latest_source_version WHERE dataset='portal_snapshot' AND scope='hourly_weekly';
  IF latest IS DISTINCT FROM (SELECT j->>'previous' FROM refresh) THEN
    RAISE EXCEPTION 'G548 publication changed during preparation. Recheck before publishing.';
  END IF;
END
$check$;

CREATE TEMP VIEW versions_to_publish AS
SELECT v.dataset,v.scope,v.fingerprint,v.observed_at,v.fields,v.origin,v.records,decode(v.file,'base64') AS file_contents
FROM refresh CROSS JOIN LATERAL jsonb_to_recordset(j->'versions') AS v(
  dataset text,scope text,fingerprint text,observed_at timestamptz,fields jsonb,origin jsonb,records jsonb,file text
);
INSERT INTO databricks_backup.versions(dataset,scope,fingerprint,observed_at,fields,origin,records,file_contents)
SELECT * FROM versions_to_publish ON CONFLICT (dataset,scope,fingerprint) DO NOTHING;
INSERT INTO databricks_backup.g548_source_version(dataset,scope,fingerprint,observed_at,fields,origin,records,file_contents)
SELECT * FROM versions_to_publish ON CONFLICT (dataset,scope,fingerprint) DO NOTHING;
"""


def table_sql(key, table):
    qualified = f'g548."{table}"'
    where = ("week_start=(SELECT (j->>'monday')::date FROM refresh)" if key == "yield"
             else "report_week=(SELECT j->>'week' FROM refresh) AND week_id=(SELECT j->>'week' FROM refresh)")
    return f"""
      DELETE FROM {qualified} WHERE {where};
      INSERT INTO {qualified}
      SELECT item.* FROM refresh
      CROSS JOIN LATERAL jsonb_populate_recordset(NULL::{qualified},j->'{key}') item;
      DO $verify$
      BEGIN
        IF (SELECT count(*) FROM {qualified} WHERE {where})
           <> (SELECT jsonb_array_length(j->'{key}') FROM refresh) THEN
          RAISE EXCEPTION 'G548 update row count does not match receipt for {table}';
        END IF;
      END
      $verify$;
    """


def publish(payload):
    encoded = base64.b64encode(json_bytes(payload)).decode("ascii")
    sql = """
      BEGIN;
      SET LOCAL lock_timeout='10s';
      SET LOCAL statement_timeout='45s';
      SELECT pg_advisory_xact_lock(hashtext('g548_weekly.refresh'));
      CREATE TEMP TABLE batch(payload text) ON COMMIT DROP;
      COPY batch FROM STDIN;
""" + encoded + "\n\\.\n" + PUBLISH
    for key, table in (("yield","G548Yield"),("thermal","G548ThermalWeekly"),
                       ("lane","G548NvlinkLaneWeekly"),("failure","G548NvlinkFailureSummary")):
        sql += table_sql(key,table)
    psql(sql + "\nCOMMIT;\n")


def query_plan(scope):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    if scope != week_id(now.date()):
        raise ValueError("Prepare queries for the current ISO report week.")
    previous = json.loads(psql(f"""
        SELECT json_object_agg(replace(dataset,'g548_weekly_databricks_',''),origin->>'query')
        FROM databricks_backup.latest_versions
        WHERE scope='{scope}' AND dataset LIKE 'g548_weekly_databricks_%';
    """))
    if not previous or set(previous) != set(FIELDS):
        raise ValueError("The saved SQL definitions for the five G548 queries are incomplete.")
    sources = {}
    for key, sql in previous.items():
        cutoffs = set(re.findall(r"< TIMESTAMP '[^']+'", sql))
        if len(cutoffs) != 1:
            raise ValueError(f"Could not determine the source cutoff for {key}.")
        sql = sql.replace(cutoffs.pop(), "< TIMESTAMP '" + now.isoformat(sep=" ") + "'")
        catalog, schema = re.search(r"\bFROM\s+(\w+)\.(\w+)\.\w+", sql, re.I).groups()
        sources[key] = {"fields": FIELDS[key], "query": sql, "catalog_name": catalog, "schema_name": schema}
    return {"week": scope, "cutoff": now.isoformat(), "sources": sources}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path, nargs="?", help="Validated Databricks statement result receipt")
    parser.add_argument("--prepare", metavar="WEEK", help="Output refreshed SQL for an authorized Databricks session")
    parser.add_argument("--publish", action="store_true", help="Commit to the local PostgreSQL business database")
    args = parser.parse_args()
    if args.prepare:
        if args.receipt or args.publish:
            parser.error("--prepare is used separately from publishing a receipt")
        print(json.dumps(query_plan(args.prepare), ensure_ascii=False, indent=2))
        return
    if not args.receipt:
        parser.error("provide a Databricks receipt or use --prepare")
    scope, monday, cutoff, sources = batch_from(args.receipt)
    state = baseline(scope)
    current = state["snapshots"]["hourly_weekly"]["weeks"][scope]["yield"]["production"]["queriedAt"]
    statements = {key: result["statement_id"] for key, result in sources.items()}
    if (datetime.fromisoformat(current) == datetime.fromisoformat(cutoff)
            and (state["page_origin"] or {}).get("statements") == statements):
        print(json.dumps({"report_week":scope,"source_cutoff":cutoff,"status":"already_published",
                          "published_at":state["page"]["published_at"]},indent=2))
        return
    data = prepare(scope,monday,cutoff,sources,state)
    if args.publish:
        publish(data)
    print(json.dumps({
        "report_week":scope,"source_cutoff":cutoff,"published_at":data["published"] if args.publish else None,
        "business_rows":{key:len(data[key]) for key in ("yield","thermal","lane","failure")},
        "statements":data["statements"],
    },ensure_ascii=False,indent=2))


if __name__ == "__main__":
    main()
