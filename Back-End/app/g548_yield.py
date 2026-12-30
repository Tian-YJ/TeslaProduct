import json
from pathlib import Path


FACILITIES = ("FXHC", "FXG", "WIN2", "FXHT", "WIDT")
REPORTING_STATIONS = ("AST", "FLA", "FCT", "FC2", "IOT", "IST", "FPF", "NVL")
PLATFORMS = ("GB200", "GB300")
SKU_PREFIXES = ("699-", "900-")
PRODUCTION_SOURCE = "edsp_odp_pde.nvgps_gold.nvgps_nvpt_agg_v3_mv"
PLANNING_SOURCE = "edsp_odp_unified.capacity_planning_silver.test_yields_history"
PRODUCTION_FIELDS = (
    "facility", "station", "station_types", "cohorts", "held_cohorts",
    "inputs", "first_fails", "adjusted_fails", "final_fails", "skus",
)
PLANNING_FIELDS = (
    "sku", "site", "process", "sub_process", "effective_from", "effective_to",
    "publish_date", "fpy", "apy", "lpy", "flag", "id", "uid", "created_on",
)
FACILITY_SQL = ", ".join(f"'{site}'" for site in FACILITIES)
PRODUCTION_COHORTS = f"""
WITH cohorts AS (
    SELECT consolidated_key, product, test_station, build_phase,
           min(test_date) AS first_test_at,
           count(DISTINCT nullif(upper(trim(facility)), '')) AS facility_count,
           min(nullif(upper(trim(facility)), '')) AS facility,
           count_if(upper(trim(facility)) IN ({FACILITY_SQL})) AS selected_rows,
           collect_set(upper(trim(station_type))) AS station_types,
           min(total_input_count) AS min_inputs, max(total_input_count) AS inputs,
           sum(first_failure_count) AS first_fails,
           sum(adjusted_failure_count) AS adjusted_fails,
           sum(final_failure_count) AS final_fails
    FROM {PRODUCTION_SOURCE}
    WHERE upper(trim(product)) RLIKE '^(699|900)-2?G548-'
      AND upper(trim(build_phase)) = 'MP'
      {{station_filter}}
    GROUP BY consolidated_key, product, test_station, build_phase
    HAVING min(test_date) >= :first_day AND min(test_date) < :end_day
), audited AS (
    SELECT *, facility_count = 1 AND inputs = min_inputs AND inputs > 0
           AND inputs >= first_fails AND first_fails >= adjusted_fails
           AND adjusted_fails >= final_fails AND final_fails >= 0 AS valid
    FROM cohorts
    WHERE selected_rows > 0
)
"""
PRODUCTION_COLUMNS = """
CASE WHEN facility_count = 1 THEN facility ELSE '[cross-facility]' END AS facility,
       coalesce(nullif(upper(trim(test_station)), ''), '[unlabeled]') AS station,
       concat_ws(' / ', sort_array(array_distinct(flatten(collect_list(station_types))))) AS station_types,
       count(*) AS cohorts, count_if(NOT coalesce(valid, false)) AS held_cohorts,
       sum(IF(valid, inputs, 0)) AS inputs, sum(IF(valid, first_fails, 0)) AS first_fails,
       sum(IF(valid, adjusted_fails, 0)) AS adjusted_fails,
       sum(IF(valid, final_fails, 0)) AS final_fails,
       concat_ws(', ', sort_array(collect_set(IF(valid, product, NULL)))) AS skus
"""
PRODUCTION_SQL = f"""
{PRODUCTION_COHORTS.format(station_filter="")}
SELECT {PRODUCTION_COLUMNS}
FROM audited
GROUP BY 1, 2
ORDER BY 1, 2
"""


def production_trend_sql(station_filter):
    return f"""
{PRODUCTION_COHORTS.format(station_filter=station_filter)}
SELECT CAST(date_trunc('WEEK', first_test_at) AS DATE) AS week_start, {PRODUCTION_COLUMNS}
FROM audited
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""


TREND_SQL = production_trend_sql("AND upper(trim(test_station)) = :station")
REPORTING_TREND_SQL = production_trend_sql(
    "AND upper(trim(test_station)) IN (" + ", ".join(f"'{station}'" for station in REPORTING_STATIONS) + ")"
)
PLANNING_SQL = f"""
SELECT sku, upper(trim(cm_site_name)), process, sub_process,
       CAST(begin_eff_week AS DATE), CAST(end_eff_week AS DATE), CAST(publish_date AS DATE),
       first_pass_yield, adjusted_pass_yield, last_pass_yield, flag, ID, UID, created_on
FROM {PLANNING_SOURCE}
WHERE upper(trim(sku)) RLIKE '^(699|900)-2?G548-'
  AND upper(process) = 'TEST'
  AND CAST(publish_date AS DATE) <= :as_of
"""


def source_rows(fields, rows):
    return [dict(zip(fields, row, strict=True)) for row in rows]


def report_section(source, mode, queried_at, rows):
    return {"source": source, "mode": mode, "queriedAt": queried_at, "rows": rows}


def format_production(rows):
    stations = {facility: [] for facility in FACILITIES}
    held = 0
    for row in rows:
        held_here = int(row["held_cohorts"])
        held += held_here
        facility = row["facility"]
        inputs = int(row["inputs"])
        if facility not in stations or not inputs:
            continue
        first, adjusted, final = (int(row[key]) for key in ("first_fails", "adjusted_fails", "final_fails"))
        stations[facility].append({
            "station": row["station"], "stationTypes": row["station_types"], "skus": row["skus"],
            "cohorts": int(row["cohorts"]) - held_here, "inputs": inputs,
            "firstFailures": first, "adjustedFailures": adjusted, "finalFailures": final,
            "fpy": (inputs - first) / inputs, "apy": (inputs - adjusted) / inputs, "lpy": (inputs - final) / inputs,
        })
    return {
        "facilities": [{
            "code": facility,
            "stations": sorted(rows, key=lambda row: (row["station"] != "FCT", row["station"])),
        } for facility, rows in stations.items()],
        "heldCohorts": held,
    }


def highest_input_stations(rows):
    priorities = {station: index for index, station in enumerate(REPORTING_STATIONS)}
    winners = {}
    for row in rows:
        facility, station, inputs = row["facility"], row["station"], row.get("inputs")
        if facility not in FACILITIES or station not in priorities or inputs is None:
            continue
        rank = (inputs, -priorities[station])
        if facility not in winners or rank > winners[facility][0]:
            winners[facility] = rank, row
    return [winners[facility][1] for facility in FACILITIES if facility in winners]


def rate(value):
    return float(value) if value is not None else None


def plan_revision(row):
    return row["publish_date"], row["created_on"] or "", int(row["id"] or 0)


def plan_key(row):
    return row["sku"].strip().upper(), row["site"].strip().upper(), row["process"], row["sub_process"]


def format_planning(rows, as_of):
    revisions = {}
    for row in rows:
        key = plan_key(row)
        if (not key[0].startswith(SKU_PREFIXES) or key[1] not in FACILITIES
                or not row["publish_date"] or row["publish_date"][:10] > as_of):
            continue
        revision_key = row["uid"] or (*key, row["effective_from"])
        previous = revisions.get(revision_key)
        if previous is None or plan_revision(row) > plan_revision(previous):
            revisions[revision_key] = row

    active = {}
    for row in revisions.values():
        if (row["flag"] == "D" or not row["effective_from"] or row["effective_from"] > as_of
                or (row["effective_to"] and row["effective_to"] < as_of)):
            continue
        key = plan_key(row)
        previous = active.get(key)
        if previous is None or (row["effective_from"], plan_revision(row)) > (
            previous["effective_from"], plan_revision(previous)
        ):
            active[key] = row

    return [{
        "sku": sku, "facility": facility, "subProcess": sub_process,
        "effectiveFrom": row["effective_from"], "effectiveTo": row["effective_to"],
        "published": row["publish_date"][:10],
        "fpy": rate(row["fpy"]), "apy": rate(row["apy"]), "lpy": rate(row["lpy"]),
    } for (sku, facility, _, sub_process), row in sorted(
        active.items(), key=lambda item: (FACILITIES.index(item[0][1]), item[0][0], item[0][3] or "")
    )]


def read_yield_snapshot(filename):
    if not filename:
        return {}
    try:
        return json.loads(Path(filename).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def saved_yields(snapshot, first_day, as_of):
    production = snapshot.get("production", {}).get(first_day)
    planning = snapshot.get("planning")
    report = {}
    if production:
        report["production"] = {
            "source": PRODUCTION_SOURCE, "mode": "snapshot", "queriedAt": production["queriedAt"],
            **format_production(production["rows"]),
        }
    if planning and as_of <= planning["queriedAt"][:10]:
        report["planning"] = report_section(
            PLANNING_SOURCE, "snapshot", planning["queriedAt"], format_planning(planning["rows"], as_of),
        )
    return report
