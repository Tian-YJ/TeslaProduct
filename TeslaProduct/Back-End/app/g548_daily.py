import asyncio
import json
import logging
import re
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from math import isfinite
from pathlib import Path
from time import monotonic, time
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .config import PortalError
from .databricks_backup import queue_query, read_g548_yield, read_snapshot
from .data import validate_date
from . import g548_yield

logger = logging.getLogger(__name__)
THERMAL_METRICS = frozenset({"gpu_offset_max", "gpu_avg_max", "mem_max"})
METRICS = frozenset({"nvlink", "thermal"}) | THERMAL_METRICS
FAILURE_LOG_PERIODS = frozenset({"monthly", "quarterly"})
DAILY_REFRESH_SECONDS = 5 * 60
WEEKLY_REFRESH_SECONDS = 60 * 60
CACHE_TTL_SECONDS = 24 * 60 * 60

# The box uses Q1, median and Q3. Whiskers cover the observed minimum and maximum.
DISTRIBUTION_SQL = """
WITH measurements AS (
    SELECT 'nvlink' AS metric, upper(trim(FACILITY)) AS facility,
           try_cast(NVLINKERRORCOUNTERINFO_RAW_TOTAL_BER AS DOUBLE) AS value,
           try_cast(START_DATETIME AS TIMESTAMP) AS test_at
    FROM edsp_odp_unified.testlogs_analytics_silver.nvlink_ber
    WHERE TEST_MONTH BETWEEN :first_month AND :last_month
      AND upper(PRODUCT) RLIKE '(^|[^A-Z0-9])2?G548([^A-Z0-9]|$)'
    UNION ALL
    SELECT 'thermal', upper(trim(FACILITY)), GPU_AVG_FinalTemp_C, START_DATETIME
    FROM edsp_odp_unified.testlogs_brd_analytics_silver.sxm_thermalresistance_summary
    WHERE test_month BETWEEN :first_month AND :last_month
      AND upper(PRODUCT) RLIKE '(^|[^A-Z0-9])2?G548([^A-Z0-9]|$)'
      AND test = 'ThermalResistance'
), summary AS (
    SELECT metric, facility, count(*) AS samples, min(value) AS minimum,
           percentile_approx(value, array(0.25D, 0.5D, 0.75D), 10000) AS quartiles,
           max(value) AS maximum, unix_micros(max(test_at)) AS latest_test_us
    FROM measurements
    WHERE test_at >= :day_start AND test_at < :day_end
      AND facility IS NOT NULL AND facility <> '' AND facility <> 'UNKNOWN'
      AND value IS NOT NULL AND abs(value) < CAST('Infinity' AS DOUBLE)
      AND (metric <> 'nvlink' OR value BETWEEN 0.0 AND 1.0)
    GROUP BY metric, facility
)
SELECT metric, facility, samples, minimum, quartiles[0] AS q1, quartiles[1] AS median,
       quartiles[2] AS q3, maximum, latest_test_us
FROM summary ORDER BY metric, facility
"""

# Each observation is the highest recorded checkpoint final temperature for that run and GPU.
WEEKLY_THERMAL_SQL = f"""
WITH source AS (
    SELECT CAST(date_trunc('WEEK', from_utc_timestamp(START_DATETIME, :report_zone)) AS DATE) AS week_start,
           upper(trim(FACILITY)) AS facility, LOG_PATH, mods_run, gpuname, START_DATETIME,
           coalesce(nullif(trim(TEST_STAGE_MODE), ''), '(unrecorded)') AS stage,
           GPU_OFFSET_MAX_FinalTemp_C AS gpu_offset_max, GPU_AVG_FinalTemp_C AS gpu_avg,
           MEM_MAX_FinalTemp_C AS mem_max
    FROM edsp_odp_unified.testlogs_brd_analytics_silver.sxm_thermalresistance_summary
    WHERE test_month BETWEEN :first_month AND :last_month
      AND upper(PRODUCT) RLIKE '(^|[^A-Z0-9])2?G548([^A-Z0-9]|$)'
      AND test = 'ThermalResistance' AND LOG_PATH IS NOT NULL
      AND upper(trim(FACILITY)) IN ({g548_yield.FACILITY_SQL})
      AND START_DATETIME >= :day_start AND START_DATETIME < :day_end
), observations AS (
    SELECT week_start, facility, START_DATETIME,
           CASE WHEN count(DISTINCT stage) = 1 THEN max(stage) ELSE '(mixed)' END AS stage,
           max(IF(abs(gpu_offset_max) < CAST('Infinity' AS DOUBLE), gpu_offset_max, NULL)) AS gpu_offset_max,
           max(IF(abs(gpu_avg) < CAST('Infinity' AS DOUBLE), gpu_avg, NULL)) AS gpu_avg_max,
           max(IF(abs(mem_max) < CAST('Infinity' AS DOUBLE), mem_max, NULL)) AS mem_max
    FROM source GROUP BY week_start, facility, LOG_PATH, mods_run, gpuname, START_DATETIME
), measurements AS (
    SELECT week_start, metric, facility, value, START_DATETIME, stage
    FROM observations
    UNPIVOT (value FOR metric IN (gpu_offset_max, gpu_avg_max, mem_max))
), summary AS (
    SELECT week_start, metric, facility, count(*) AS samples, min(value) AS minimum,
           percentile_approx(value, array(0.25D, 0.5D, 0.75D), 10000) AS quartiles,
           max(value) AS maximum, unix_micros(max(START_DATETIME)) AS latest_test_us
    FROM measurements
    GROUP BY week_start, metric, facility
), bins AS (
    SELECT week_start, metric, facility, floor(value) AS degree_bin, count(*) AS bin_count
    FROM measurements
    GROUP BY week_start, metric, facility, floor(value)
), histograms AS (
    SELECT week_start, metric, facility,
           to_json(sort_array(collect_list(array(degree_bin, bin_count)))) AS histogram
    FROM bins
    GROUP BY week_start, metric, facility
), stage_counts AS (
    SELECT week_start, metric, facility, stage, count(*) AS samples,
           count_if(value >= 100) AS high_samples
    FROM measurements WHERE metric = 'gpu_offset_max'
    GROUP BY week_start, metric, facility, stage
), stage_breakdowns AS (
    SELECT week_start, metric, facility,
           to_json(collect_list(named_struct('name', stage, 'samples', samples, 'highSamples', high_samples))) AS stages
    FROM stage_counts
    GROUP BY week_start, metric, facility
)
SELECT week_start, metric, facility, samples, minimum, quartiles[0] AS q1,
       quartiles[1] AS median, quartiles[2] AS q3, maximum, latest_test_us, histogram, stages
FROM summary JOIN histograms USING (week_start, metric, facility)
LEFT JOIN stage_breakdowns USING (week_start, metric, facility)
ORDER BY week_start, metric, facility
"""

NVLINK_FAILURE_SQL = r"""
WITH failures AS (
    SELECT upper(trim(facility_name)) AS facility, start_time, errorcode, errorcode_description
    FROM edsp_odp_unified.sfc_silver.sfc_crt_process_iter
    WHERE start_time >= :day_start AND start_time < :day_end
      AND start_time <= current_timestamp()
      AND upper(nvpn) RLIKE '(^|[^A-Z0-9])2?G548([^A-Z0-9]|$)'
      AND (upper(station) IN ('NVL', 'NVLINK') OR upper(station_name) IN ('NVL', 'NVLINK'))
      AND upper(result) = 'FAIL' AND trim(facility_name) <> ''
), measurements AS (
    SELECT facility, start_time, errorcode,
           try_cast(regexp_extract(errorcode_description, pattern, 1) AS INT) AS lane,
           try_cast(regexp_extract(errorcode_description, pattern, 2) AS DOUBLE) AS ber,
           try_cast(regexp_extract(errorcode_description, pattern, 3) AS DOUBLE) AS threshold
    FROM failures CROSS JOIN (
        SELECT r'(?i)FecLane([0-9]+)RawErrors[^,]*?exceeds limit:\s*([0-9.e+-]+)\s*>\s*([0-9.e+-]+)' AS pattern
    )
), summary AS (
    SELECT *, count(*) OVER by_facility AS matched_logs,
           min(ber) OVER by_facility AS minimum,
           percentile_approx(ber, array(0.25D, 0.5D, 0.75D), 10000) OVER by_facility AS quartiles,
           max(ber) OVER by_facility AS maximum
    FROM measurements
    WHERE lane >= 0 AND ber > threshold AND ber <= 1 AND threshold >= 0
    WINDOW by_facility AS (PARTITION BY facility)
    QUALIFY row_number() OVER (PARTITION BY facility ORDER BY start_time DESC, errorcode, lane, ber DESC, threshold) = 1
)
SELECT facility, unix_micros(start_time) AS test_at_us, errorcode, lane, ber, threshold, matched_logs,
       minimum, quartiles[0] AS q1, quartiles[1] AS median, quartiles[2] AS q3, maximum
FROM summary
ORDER BY facility
"""


NVLINK_WEEKLY_LANE_SQL = r"""
WITH runs AS (
    SELECT CAST(date_trunc('WEEK', from_utc_timestamp(start_time, :report_zone)) AS DATE) AS week_start,
           upper(trim(facility_name)) AS facility, upper(trim(result)) AS outcome,
           start_time, errorcode_description
    FROM edsp_odp_unified.sfc_silver.sfc_crt_process_iter
    WHERE start_time >= :day_start AND start_time < :day_end AND start_time <= current_timestamp()
      AND upper(nvpn) RLIKE '(^|[^A-Z0-9])2?G548([^A-Z0-9]|$)'
      AND (upper(trim(station)) IN ('NVL', 'NVLINK') OR upper(trim(station_name)) IN ('NVL', 'NVLINK'))
      AND upper(trim(result)) IN ('PASS', 'FAIL')
      AND trim(facility_name) <> ''
), run_counts AS (
    SELECT week_start, outcome, facility, count(*) AS station_runs
    FROM runs GROUP BY 1, 2, 3
), parsed AS (
    SELECT week_start, outcome, facility, start_time,
           try_cast(regexp_extract(hit, pattern, 1) AS INT) AS lane,
           try_cast(regexp_extract(hit, pattern, 2) AS DOUBLE) AS ber,
           try_cast(regexp_extract(hit, pattern, 3) AS DOUBLE) AS threshold
    FROM runs CROSS JOIN (
        SELECT r'(?i)FecLane([0-9]+)RawErrors[^,]*?exceeds limit:\s*([0-9.e+-]+)\s*>\s*([0-9.e+-]+)' AS pattern
    )
    LATERAL VIEW EXPLODE(regexp_extract_all(coalesce(errorcode_description, ''), pattern, 0)) matches AS hit
    WHERE outcome = 'FAIL'
), summary AS (
    SELECT week_start, outcome, facility, count(*) AS samples, min(ber) AS minimum,
           percentile_approx(ber, array(0.25D, 0.5D, 0.75D), 10000) AS quartiles,
           max(ber) AS maximum, unix_micros(max(start_time)) AS latest_test_us
    FROM parsed WHERE lane >= 0 AND ber > threshold AND ber <= 1 AND threshold >= 0
    GROUP BY 1, 2, 3
)
SELECT c.week_start, c.outcome, c.facility, c.station_runs, coalesce(s.samples, 0) AS samples,
       s.minimum, s.quartiles[0] AS q1, s.quartiles[1] AS median, s.quartiles[2] AS q3, s.maximum, s.latest_test_us
FROM run_counts AS c LEFT JOIN summary AS s USING (week_start, outcome, facility)
ORDER BY week_start, outcome, facility
"""


def timestamp_from_micros(value):
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=int(value))).isoformat()


def period_parameters(first_day, end_day, zone):
    start = datetime.combine(first_day, datetime.min.time(), tzinfo=zone).astimezone(timezone.utc)
    end = datetime.combine(end_day, datetime.min.time(), tzinfo=zone).astimezone(timezone.utc)
    # TEST_MONTH is the UTC calendar month of the source data.
    return {
        "first_month": (start.date().replace(day=1).isoformat(), "DATE"),
        "last_month": ((end - timedelta(microseconds=1)).date().replace(day=1).isoformat(), "DATE"),
        "day_start": (start.isoformat(), "TIMESTAMP"),
        "day_end": (end.isoformat(), "TIMESTAMP"),
    }


def group_by_week(records):
    weeks = {}
    for day, *row in records:
        weeks.setdefault(day, []).append(row)
    return weeks


def week_id(monday):
    iso = monday.isocalendar()
    return f"{iso.year:04d}-W{iso.week:02d}"


@lru_cache(maxsize=4)
def read_hourly_snapshot(path, file_version):
    return json.loads(path.read_text(encoding="utf-8"))


def weekly_axis(start, end, rows_by_day):
    weeks = []
    for offset in range(0, (end - start).days, 7):
        day = start + timedelta(days=offset)
        iso = day.isocalendar()
        weeks.append({
            "weekId": f"{iso.year:04d}-W{iso.week:02d}",
            "weekLabel": f"w{iso.week:02d}",
            "rows": rows_by_day.get(day.isoformat(), []),
        })
    return weeks


def format_rows(records):
    rows = []
    for metric, facility, samples, minimum, q1, median, q3, maximum, latest in records:
        values = [float(value) for value in (minimum, q1, median, q3, maximum)]
        if metric not in METRICS or int(samples) < 1 or not all(map(isfinite, values)) or values != sorted(values):
            raise ValueError("Invalid test distribution.")
        rows.append({
            "metric": metric, "facility": facility, "samples": int(samples), "values": values,
            "latestTestAt": timestamp_from_micros(latest),
        })
    return rows


def format_weekly_thermal_rows(records):
    rows = []
    for record in records:
        row, = format_rows([record[:9]])
        if len(record) >= 10:
            histogram = record[9]
            if isinstance(histogram, str):
                histogram = json.loads(histogram)
            bins, counts = zip(*histogram, strict=True)
            if (any(type(degree) is not int or type(count) is not int or count < 1 for degree, count in histogram)
                or list(bins) != sorted(set(bins)) or sum(counts) != row["samples"]):
                raise ValueError("Thermal histogram does not match its sample count or bin order.")
            row["histogram"] = histogram
        if len(record) == 11 and record[10] is not None:
            stages = json.loads(record[10]) if isinstance(record[10], str) else record[10]
            high_samples = sum(count for degree, count in row["histogram"] if degree >= 100)
            if (sum(stage["samples"] for stage in stages) != row["samples"]
                or sum(stage["highSamples"] for stage in stages) != high_samples):
                raise ValueError("Thermal stage counts do not match the distribution.")
            row["stages"] = sorted(stages, key=lambda stage: stage["name"])
        rows.append(row)
    return rows


def format_nvlink_lane_weeks(records_by_week):
    weeks = {}
    for day, records in records_by_week.items():
        rows = []
        for outcome, facility, runs, samples, *measurements in records:
            runs, samples = int(runs), int(samples)
            if outcome not in ("PASS", "FAIL") or not facility or runs < 1 or samples < 0:
                raise ValueError("Invalid NVLink station summary.")
            row = {"outcome": outcome, "facility": facility, "stationRuns": runs, "samples": samples}
            if samples:
                *statistics, latest = measurements
                values = [float(value) for value in statistics]
                if len(values) != 5 or values != sorted(values) or not all(0 <= val <= 1 for val in values):
                    raise ValueError("Invalid NVLink lane BER distribution.")
                row.update(values=values, latestTestAt=timestamp_from_micros(latest))
            rows.append(row)
        weeks[day] = rows
    return weeks


def format_nvlink_failure_rows(records):
    rows = []
    for facility, test_at, error_code, lane, ber, threshold, matched_logs, *summary in records:
        ber, threshold, lane, matched_logs = float(ber), float(threshold), int(lane), int(matched_logs)
        if not 0 <= threshold < ber <= 1 or lane < 0 or matched_logs < 1:
            raise ValueError("Invalid NVLink station measurement.")
        row = {
            "facility": facility, "testAt": timestamp_from_micros(test_at), "errorCode": error_code,
            "lane": lane, "ber": ber, "threshold": threshold, "matchedLogs": matched_logs,
        }
        if summary:
            values = list(map(float, summary))
            if (len(values) != 5 or not all(0 < value <= 1 for value in values)
                    or values != sorted(values) or not values[0] <= ber <= values[-1]):
                raise ValueError("Invalid NVLink station box plot values.")
            row["values"] = values
        rows.append(row)
    return rows


def live_nvlink_failures(rows, queried_at=None):
    return {"mode": "live", "queriedAt": queried_at or datetime.now(timezone.utc).isoformat(), "rows": rows}


class G548TestDistributions:
    def __init__(self, settings, client):
        self.client = client
        self.zone = ZoneInfo(settings.enterprise_zone)
        self.snapshots = {
            "daily": settings.daily_distribution_snapshot,
            "weekly": settings.weekly_distribution_snapshot,
            "monthly": settings.weekly_distribution_snapshot,
            "quarterly": settings.weekly_distribution_snapshot,
        }
        self.yield_snapshot = settings.yield_snapshot
        self.weekly_refresh_snapshot = settings.weekly_refresh_snapshot
        self.weekly_databricks_snapshot = settings.weekly_databricks_snapshot
        self.backup_spool = settings.databricks_backup_spool
        self.host = settings.databricks_host.rstrip("/")
        self.warehouse = settings.databricks_warehouse_id
        self.credentials = (settings.databricks_client_id, settings.databricks_client_secret)
        self.postgresql = settings.business_data_source == "postgresql"
        self.product_schema = self.postgresql and settings.g548_product_schema
        self.live = not self.postgresql and bool(self.host and self.warehouse and all(self.credentials))
        if self.live:
            host = urlsplit(self.host)
            if host.scheme != "https" or not host.hostname or host.username or host.path or host.query or host.fragment:
                raise ValueError("Databricks host must be an HTTPS workspace origin.")
        self.lock = asyncio.Lock()
        self.yield_lock = asyncio.Lock()
        self.token = ""
        self.token_expires = 0
        environment = "development" if settings.development_mode else "production"
        source = "g548_postgresql" if self.product_schema else settings.business_data_source
        self.cache_namespace = f"teslaProduct:{environment}:{source}:v3"
        self.redis = Redis.from_url(
            settings.daily_redis_url, protocol=2, decode_responses=True,
            socket_connect_timeout=2, socket_timeout=2,
        ) if settings.daily_redis_url else None

    async def aclose(self):
        if self.redis is not None:
            await self.redis.aclose()

    async def _cached(self, key):
        if self.redis is None:
            return None
        try:
            payload = await self.redis.get(key)
            return json.loads(payload) if payload else None
        except (RedisError, ValueError) as error:
            logger.warning("G548 test distribution Redis read unavailable (%s)", type(error).__name__)
            return None

    async def _save_cache(self, prefix, key, data):
        if self.redis is None:
            return
        try:
            value = json.dumps(data, allow_nan=False)
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.set(key, value, ex=CACHE_TTL_SECONDS)
                pipe.set(prefix + ":latest", value, ex=CACHE_TTL_SECONDS)
                await pipe.execute()
        except (RedisError, ValueError) as error:
            logger.warning("G548 test distribution Redis write unavailable (%s)", type(error).__name__)

    async def _access_token(self):
        if self.token_expires <= monotonic():
            result = await self.client.post(
                self.host + "/oidc/v1/token", auth=self.credentials,
                data={"grant_type": "client_credentials", "scope": "sql"},
            )
            result.raise_for_status()
            token = result.json()
            self.token = token["access_token"]
            self.token_expires = monotonic() + max(0, int(token["expires_in"]) - 60)
        return self.token

    async def _query(self, statement, parameters, headers, formatter):
        response = await self.client.post(
            self.host + "/api/2.0/sql/statements", headers=headers, timeout=48,
            json={
                "warehouse_id": self.warehouse, "statement": statement, "parameters": parameters,
                "wait_timeout": "45s", "on_wait_timeout": "CANCEL", "row_limit": 1000,
            },
        )
        response.raise_for_status()
        result = response.json()
        if result["status"]["state"] != "SUCCEEDED" or result["manifest"].get("truncated"):
            raise ValueError("Incomplete Databricks distribution result.")
        data = result.get("result", {})
        if data.get("next_chunk_index") is not None:
            raise ValueError("Unexpected pagination of Databricks aggregates.")
        rows = data.get("data_array", [])
        formatted = formatter(rows)
        if self.backup_spool:
            try:
                await asyncio.to_thread(queue_query, self.backup_spool, statement, parameters, result, rows)
            except (OSError, KeyError, TypeError, ValueError) as error:
                logger.warning("Databricks backup queue unavailable (%s)", type(error).__name__)
        return formatted

    async def _live_data(self, period, first_day, end_day):
        headers = {"Authorization": "Bearer " + await self._access_token()}
        period_values = period_parameters(first_day, end_day, self.zone)
        parameters = [
            {"name": name, "value": value, "type": kind}
            for name, (value, kind) in period_values.items()
        ]
        failure_parameters = [parameter for parameter in parameters if parameter["name"] in {"day_start", "day_end"}]
        failure_query = self._query(NVLINK_FAILURE_SQL, failure_parameters, headers, format_nvlink_failure_rows)
        if period in FAILURE_LOG_PERIODS:
            return {"nvlinkFailureLog": live_nvlink_failures(await failure_query)}
        distributions, failure_rows = await asyncio.gather(
            self._query(DISTRIBUTION_SQL, parameters, headers, format_rows),
            failure_query,
            return_exceptions=True,
        )
        queried_at = datetime.now(timezone.utc).isoformat()
        result = {}
        if isinstance(distributions, Exception):
            if isinstance(failure_rows, Exception):
                raise distributions
            logger.warning("G548 Databricks distributions unavailable (%s)", type(distributions).__name__)
        else:
            result.update(mode="live", queriedAt=queried_at, rows=distributions)
        if isinstance(failure_rows, Exception):
            logger.warning("G548 NVLink station measurements unavailable (%s)", type(failure_rows).__name__)
        else:
            result["nvlinkFailureLog"] = live_nvlink_failures(failure_rows, queried_at)
        return result

    def _distribution_snapshot(self, period):
        if self.postgresql:
            scope = "daily_distributions" if period == "daily" else "weekly_distributions"
            return json.loads(read_snapshot(scope, product_schema=self.product_schema))
        filename = self.snapshots[period]
        if not filename:
            return {}
        try:
            return json.loads(Path(filename).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}

    def _yield_data(self):
        if self.product_schema:
            return read_g548_yield()
        if self.postgresql:
            return json.loads(read_snapshot("yield"))
        return g548_yield.read_yield_snapshot(self.yield_snapshot)

    def _saved(self, period, first_day):
        snapshot = self._distribution_snapshot(period)
        if snapshot.get("timeZone") != self.zone.key:
            return None
        entries = snapshot.get({"daily": "days", "weekly": "weeks", "monthly": "months", "quarterly": "quarters"}[period], {})
        entry = entries.get(first_day.isoformat())
        if entry is None:
            return None
        result = {}
        if "rows" in entry:
            result.update(mode="snapshot", queriedAt=entry["queriedAt"], rows=format_rows(entry["rows"]))
        if "nvlinkFailureLog" in entry:
            log = entry["nvlinkFailureLog"]
            box_values = log.get("boxValues", {})
            records = ([*row, *box_values.get(row[0], [])] for row in log["rows"])
            result["nvlinkFailureLog"] = {
                "mode": "snapshot", "queriedAt": log["queriedAt"], "rows": format_nvlink_failure_rows(records),
            }
        return result

    async def for_day(self, account_id, day):
        day = day or datetime.now(self.zone).date().isoformat()
        validate_date(day)
        first_day = date.fromisoformat(day)
        end_day = first_day + timedelta(days=1)
        return {"date": day, **await self._for_period(account_id, "daily", first_day, end_day, DAILY_REFRESH_SECONDS)}

    async def for_month(self, account_id, month):
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}", month) is None:
            raise PortalError(400, "Enter a valid reporting month in YYYY-MM format.")
        validate_date(month + "-01")
        first_day = date.fromisoformat(month + "-01")
        end_day = (first_day + timedelta(days=32)).replace(day=1)
        data = await self._for_period(account_id, "monthly", first_day, end_day, WEEKLY_REFRESH_SECONDS)
        return {"month": month, "timeZone": self.zone.key, "nvlinkFailureLog": data.get("nvlinkFailureLog")}

    async def for_quarter(self, account_id, quarter):
        match = re.fullmatch(r"([0-9]{4})-Q([1-4])", quarter)
        if not match:
            raise PortalError(400, "Enter a valid reporting quarter in YYYY-Qn format.")
        year, number = map(int, match.groups())
        month = 3 * number - 2
        validate_date(f"{year:04d}-{month:02d}-01")
        first_day = date(year, month, 1)
        end_day = date(year + 1, 1, 1) if number == 4 else date(year, month + 3, 1)
        data = await self._for_period(account_id, "quarterly", first_day, end_day, WEEKLY_REFRESH_SECONDS)
        return {"quarter": quarter, "timeZone": self.zone.key, "nvlinkFailureLog": data.get("nvlinkFailureLog")}

    async def _completed_week(self, account_id, end_day):
        first_day = end_day - timedelta(days=7)
        try:
            period = await self._for_period(account_id, "weekly", first_day, end_day, WEEKLY_REFRESH_SECONDS)
        except PortalError as error:
            if error.status != 503:
                raise
            period = {
                "timeZone": self.zone.key, "refreshSeconds": WEEKLY_REFRESH_SECONDS,
                "mode": "unavailable", "queriedAt": None, "rows": [],
            }
        iso = first_day.isocalendar()
        return {
            "startDate": first_day.isoformat(),
            "endDate": (end_day - timedelta(days=1)).isoformat(),
            "weekId": f"{iso.year:04d}-W{iso.week:02d}",
            "weekLabel": f"w{iso.week:02d}",
            **period,
        }

    def databricks_weekly_batch(self):
        if not self.weekly_databricks_snapshot:
            return None
        path = Path(self.weekly_databricks_snapshot)
        try:
            stat = path.stat()
            snapshot = read_hourly_snapshot(path, (stat.st_ino, stat.st_mtime_ns, stat.st_size))
            if (snapshot.get("version") != 1 or snapshot.get("source") != "databricks"
                    or snapshot.get("timeZone") != self.zone.key or not snapshot.get("publishedAt")
                    or not snapshot.get("sourceCutoff") or snapshot.get("defaultWeek") not in snapshot["weeks"]
                    or not isinstance(snapshot["failureAnalysis"].get("sources"), dict)):
                raise ValueError("Invalid Databricks weekly publication.")
            return snapshot
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            raise PortalError(503, "The G548 Databricks weekly publication is unavailable.") from None

    def _week_end(self, week):
        if not week and self.weekly_databricks_snapshot:
            week = self.databricks_weekly_batch()["defaultWeek"]
        if week:
            try:
                if re.fullmatch(r"[0-9]{4}-W[0-9]{2}", week) is None:
                    raise ValueError
                year, week_number = map(int, week.split("-W"))
                first_day = date.fromisocalendar(year, week_number, 1)
            except ValueError:
                raise PortalError(400, "Enter a valid reporting week in YYYY-Www format.") from None
            validate_date(first_day.isoformat())
            end_day = first_day + timedelta(days=7)
        else:
            today = datetime.now(self.zone).date()
            end_day = today - timedelta(days=today.weekday())
        return end_day

    def _hourly_week(self, end_day):
        databricks = self.databricks_weekly_batch()
        if databricks is not None:
            return databricks["publishedAt"], databricks["weeks"].get(week_id(end_day - timedelta(days=7)))
        try:
            if self.postgresql:
                content = read_snapshot("hourly_weekly", product_schema=self.product_schema)
                if content is None:
                    return None, None
                snapshot = json.loads(content)
            else:
                if not self.weekly_refresh_snapshot:
                    return None, None
                path = Path(self.weekly_refresh_snapshot)
                stat = path.stat()
                snapshot = read_hourly_snapshot(path, (stat.st_ino, stat.st_mtime_ns, stat.st_size))
            if snapshot["version"] == 1 and snapshot["timeZone"] == self.zone.key:
                return snapshot["publishedAt"], snapshot["weeks"].get(week_id(end_day - timedelta(days=7)))
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            logger.warning("G548 hourly snapshot unavailable (%s)", type(error).__name__)
        return None, None

    def _weekly_section(self, end_day, section):
        _, report = self._hourly_week(end_day)
        if self.weekly_databricks_snapshot and (report is None or section not in report):
            raise PortalError(404, "No Databricks results have been published for this reporting week.")
        return report.get(section) if report is not None else None

    async def _hourly_data(self, end_day, section):
        return await asyncio.to_thread(self._weekly_section, end_day, section)

    async def weekly_refresh_status(self, week):
        published_at, report = await asyncio.to_thread(self._hourly_week, self._week_end(week))
        status = {"publishedAt": published_at if report is not None else None}
        if self.weekly_databricks_snapshot:
            snapshot = await asyncio.to_thread(self.databricks_weekly_batch)
            status.update(source="databricks", sourceCutoff=snapshot["sourceCutoff"],
                          failureDefaultSource=snapshot["failureAnalysis"].get("defaultSource", "test"))
        return status

    async def for_week(self, account_id, week):
        end_day = self._week_end(week)
        published = await self._hourly_data(end_day, "distributions")
        if published is not None:
            return published
        selected, previous = await asyncio.gather(
            self._completed_week(account_id, end_day),
            self._completed_week(account_id, end_day - timedelta(days=7)),
        )
        return {**selected, "comparisonWeek": previous}

    def _saved_weekly_measurements(self, key):
        snapshot = self._distribution_snapshot("weekly")
        if snapshot.get("timeZone") != self.zone.key:
            return {}
        return {day: entry["rows"] for day, entry in snapshot.get(key, {}).items()}

    async def for_weekly_thermal(self, account_id, week):
        end = self._week_end(week)
        published = await self._hourly_data(end, "thermal")
        if published is not None:
            return published
        start = end - timedelta(weeks=4)
        parameters = period_parameters(start, end, self.zone)
        parameters["report_zone"] = self.zone.key, "STRING"
        return await self._rolling_weeks(account_id, "thermal-stage-density", start, end, WEEKLY_THERMAL_SQL,
            parameters, lambda records: {
                day: format_weekly_thermal_rows(rows) for day, rows in group_by_week(records).items()
            }, lambda: {
                day: format_weekly_thermal_rows(rows) for day, rows in self._saved_weekly_measurements("thermalWeeks").items()
            })

    def for_weekly_nvlink_cross_site(self, week):
        end = self._week_end(week)
        if self.weekly_databricks_snapshot:
            return self._weekly_section(end, "nvlinkCrossSite")
        snapshot = self._distribution_snapshot("weekly")
        samples = snapshot.get("nvlinkCrossSiteWeeks", {}) if snapshot.get("timeZone") == self.zone.key else {}
        weeks = []
        for weeks_back in range(4, 0, -1):
            start = end - timedelta(weeks=weeks_back)
            sample = samples.get(start.isoformat(), {})
            report = {"weekId": week_id(start), "rows": [], "coverage": [], "outsideLinks": []}
            report.update({key: sample[key] for key in ("rows", "coverage", "outsideLinks") if key in sample})
            if comparison := sample.get("pcbComparison"):
                report["pcbComparison"] = {
                    key: comparison[key] for key in ("partNumber", "rows", "coverage", "outsideLinks")
                }
            weeks.append(report)
        return {**weeks[-1], "weeks": weeks}

    async def for_weekly_nvlink_lane(self, account_id, week):
        end = self._week_end(week)
        published = await self._hourly_data(end, "nvlink")
        if published is not None:
            return published
        start = end - timedelta(weeks=4)
        values = period_parameters(start, end, self.zone)
        parameters = {name: values[name] for name in ("day_start", "day_end")}
        parameters["report_zone"] = self.zone.key, "STRING"
        report = await self._rolling_weeks(
            account_id, "nvlink-lane-ber-four-weeks", start, end, NVLINK_WEEKLY_LANE_SQL, parameters,
            lambda records: format_nvlink_lane_weeks(group_by_week(records)),
            lambda: format_nvlink_lane_weeks(self._saved_weekly_measurements("nvlinkLaneWeeks")),
        )
        archive = await asyncio.to_thread(self._saved_weekly_measurements, "nvlinkPassArchiveWeeks")
        archived_passes = format_nvlink_lane_weeks({
            day: [("PASS", *row) for row in records]
            for day, records in archive.items()
            if start.isoformat() <= day < end.isoformat()
        })
        for index, entry in enumerate(report["weeks"]):
            day = (start + timedelta(weeks=index)).isoformat()
            by_facility = {row["facility"]: row for row in archived_passes.get(day, [])}
            for row in entry["rows"]:
                sample = by_facility.get(row["facility"]) if row["outcome"] == "PASS" else None
                if sample and sample["stationRuns"] <= row["stationRuns"]:
                    row.update(samples=sample["samples"], values=sample["values"],
                               latestTestAt=sample["latestTestAt"], archivedRuns=sample["stationRuns"])
        return report

    async def _weekly_yield_section(self, end, section, platform):
        platform = platform.strip().upper()
        if not platform:
            return await self._hourly_data(end, section)
        if platform not in g548_yield.PLATFORMS:
            raise PortalError(400, "Select GB200 or GB300.")
        published = await self._hourly_data(end, "platformYield")
        selected = (published or {}).get(platform, {})
        if section not in selected:
            raise PortalError(404, "No Databricks yield results have been published for this platform and week.")
        return selected[section]

    async def for_weekly_yield_trend(self, account_id, week, station, platform=""):
        station = station.strip().upper()
        if not station or len(station) > 120:
            raise PortalError(400, "Enter a valid station name.")
        end = self._week_end(week)
        start = end - timedelta(weeks=8)
        all_stations = station == "ALL"
        published = await self._weekly_yield_section(end, "trend", platform)
        if published is not None:
            if all_stations:
                rows_by_week = {}
                for code in g548_yield.REPORTING_STATIONS:
                    for period in published.get(code, {}).get("weeks", []):
                        rows_by_week.setdefault(period["weekId"], []).extend(period["rows"])
                weeks = weekly_axis(start, end, {})
                for period in weeks:
                    period["rows"] = g548_yield.highest_input_stations(rows_by_week.get(period["weekId"], []))
                source = next((trend["source"] for trend in published.values() if "source" in trend),
                              g548_yield.PRODUCTION_SOURCE)
                return {"weeks": weeks, "source": source}
            if station in published:
                return published[station]
        if self.weekly_databricks_snapshot:
            raise PortalError(400, "Select a G548 reporting station.")
        stations = g548_yield.REPORTING_STATIONS if all_stations else (station,)

        def weekly_station_rows(rows):
            facilities = g548_yield.format_production(row for row in rows if row["station"] in stations)["facilities"]
            formatted = [dict(row, facility=site["code"]) for site in facilities for row in site["stations"]]
            return g548_yield.highest_input_stations(formatted) if all_stations else formatted

        def saved():
            entries = self._yield_data().get("production", {})
            return {day: weekly_station_rows(entry["rows"]) for day, entry in entries.items()
                    if start.isoformat() <= day < end.isoformat()}

        def live(records):
            return {day: weekly_station_rows(g548_yield.source_rows(g548_yield.PRODUCTION_FIELDS, rows))
                    for day, rows in group_by_week(records).items()}

        parameters = {
            "first_day": (start.isoformat() + "T00:00:00Z", "TIMESTAMP"),
            "end_day": (end.isoformat() + "T00:00:00Z", "TIMESTAMP"),
        }
        if not all_stations:
            parameters["station"] = (station, "STRING")
        sql = g548_yield.REPORTING_TREND_SQL if all_stations else g548_yield.TREND_SQL
        return await self._rolling_weeks(account_id, "yield:" + station, start, end,
            sql, parameters, live, saved)

    async def _rolling_weeks(self, account_id, section, start, end, sql, parameters, formatter, saved):
        prefix = f"{self.cache_namespace}:rolling:G548:{account_id}:{end.isoformat()}:{section}"
        if self.live:
            key = f"{prefix}:{int(time()) // WEEKLY_REFRESH_SECONDS}"
            async with self.yield_lock:
                cached = await self._cached(key)
                if cached is not None:
                    return cached
                try:
                    headers = {"Authorization": "Bearer " + await self._access_token()}
                    rows = await self._query(sql, [
                        {"name": key, "value": value, "type": kind}
                        for key, (value, kind) in parameters.items()
                    ], headers, formatter)
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
                    logger.warning("G548 rolling report unavailable (%s)", type(error).__name__)
                else:
                    result = {"weeks": weekly_axis(start, end, rows)}
                    await self._save_cache(prefix, key, result)
                    return result
        rows = await asyncio.to_thread(saved)
        return {"weeks": weekly_axis(start, end, rows)}

    async def for_weekly_yield(self, account_id, week, platform=""):
        today = datetime.now(self.zone).date()
        end = self._week_end(week)
        published = await self._weekly_yield_section(end, "yield", platform)
        if published is not None:
            return published
        first = end - timedelta(days=7)
        first_day, end_day = first.isoformat(), end.isoformat()
        as_of = min(end - timedelta(days=1), today).isoformat() if first <= today else None
        iso = first.isocalendar()
        report = {"asOf": as_of, "weekId": f"{iso.year:04d}-W{iso.week:02d}", "timeZone": "UTC"}
        prefix = f"{self.cache_namespace}:weekly-nvpt:G548:{account_id}:{first_day}"
        if as_of is None:
            return report
        async with self.yield_lock:
            key = f"{prefix}:{int(time()) // WEEKLY_REFRESH_SECONDS}"
            cached = await self._cached(key)
            if cached is not None:
                return {**report, **cached}

            snapshot = await asyncio.to_thread(self._yield_data)
            data = g548_yield.saved_yields(snapshot, first_day, as_of)
            if self.live:
                try:
                    data.update(await self._live_yields(first_day, end_day, as_of))
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
                    logger.warning("G548 Databricks yield unavailable (%s)", type(error).__name__)
            if data:
                await self._save_cache(prefix, key, data)
            return {**report, **data}

    async def _live_yields(self, first_day, end_day, as_of):
        headers = {"Authorization": "Bearer " + await self._access_token()}
        queries = (
            ("production", g548_yield.PRODUCTION_SOURCE, g548_yield.PRODUCTION_SQL,
             [("first_day", first_day + "T00:00:00Z", "TIMESTAMP"), ("end_day", end_day + "T00:00:00Z", "TIMESTAMP")],
             lambda rows: g548_yield.format_production(
                 g548_yield.source_rows(g548_yield.PRODUCTION_FIELDS, rows)
             )),
            ("planning", g548_yield.PLANNING_SOURCE, g548_yield.PLANNING_SQL,
             [("as_of", as_of, "DATE")],
             lambda rows: {"rows": g548_yield.format_planning(
                 g548_yield.source_rows(g548_yield.PLANNING_FIELDS, rows), as_of
             )}),
        )
        results = await asyncio.gather(*(
            self._query(sql, [{"name": key, "value": value, "type": kind} for key, value, kind in params],
                        headers, formatter)
            for _, _, sql, params, formatter in queries
        ), return_exceptions=True)
        queried_at = datetime.now(timezone.utc).isoformat()
        data = {}
        for (name, source, _, _, _), result in zip(queries, results, strict=True):
            if isinstance(result, Exception):
                logger.warning("G548 %s yield query unavailable (%s)", name, type(result).__name__)
            else:
                data[name] = {"source": source, "mode": "live", "queriedAt": queried_at, **result}
        return data

    async def _for_period(self, account_id, period, first_day, end_day, refresh_seconds):
        response = {"timeZone": self.zone.key, "refreshSeconds": refresh_seconds}
        prefix = f"{self.cache_namespace}:{period}-test:G548:{self.zone.key}:{account_id}:{first_day.isoformat()}"

        async with self.lock:
            slot = int(time()) // refresh_seconds * refresh_seconds
            key = f"{prefix}:{slot}"
            cached = await self._cached(key)
            if cached is not None:
                return {**response, **cached, "cacheStatus": "cached"}

            data = {}
            if self.live:
                try:
                    data = await self._live_data(period, first_day, end_day)
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
                    logger.warning("G548 %s Databricks query unavailable (%s)", period, type(error).__name__)
                if period not in FAILURE_LOG_PERIODS and "mode" not in data:
                    previous = await self._cached(prefix + ":latest")
                    if previous is not None and previous["mode"] == "live":
                        return {**response, **previous, **data, "cacheStatus": "stale"}

            if "nvlinkFailureLog" not in data or (period not in FAILURE_LOG_PERIODS and "mode" not in data):
                saved = await asyncio.to_thread(self._saved, period, first_day)
                data = {**(saved or {}), **data}
            if data:
                data = {"mode": "unavailable", "queriedAt": None, "rows": [], **data}
                data["cacheSlot"] = datetime.fromtimestamp(slot, timezone.utc).isoformat()
                await self._save_cache(prefix, key, data)
                return {**response, **data}
            if self.live:
                raise PortalError(503, "The Databricks test distributions are temporarily unavailable.")
            return {**response, "mode": "unavailable", "queriedAt": None, "rows": []}
