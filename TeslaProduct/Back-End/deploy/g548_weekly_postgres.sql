-- Typed copies of the datasets shown by the G548 Weekly page.
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('g548_weekly.refresh'));
CREATE SCHEMA IF NOT EXISTS g548_weekly;

CREATE OR REPLACE VIEW g548_weekly.latest_snapshot AS
SELECT scope AS report_week, observed_at AS captured_at, fingerprint, records->0 AS page
FROM databricks_backup.latest_versions
WHERE dataset = 'g548_weekly_page';

CREATE OR REPLACE VIEW g548_weekly.report_status AS
SELECT report_week, captured_at, fingerprint, page->'yield'->>'timeZone' AS time_zone,
       page->'yield'->'production'->>'mode' AS yield_source_mode,
       page->'test-distributions'->>'mode' AS distribution_source_mode,
       (page->'yield'->'production'->>'heldCohorts')::bigint AS held_cohorts,
       (page->>'published_at')::timestamptz AS hourly_published_at
FROM g548_weekly.latest_snapshot;

CREATE MATERIALIZED VIEW IF NOT EXISTS g548_weekly.station_yield AS
WITH segments AS (
    SELECT s.report_week, s.report_week AS week_id, 'selected_week' AS display_scope,
           facility->>'code' AS facility, facility->'stations' AS rows
    FROM g548_weekly.latest_snapshot s
    CROSS JOIN LATERAL jsonb_array_elements(s.page->'yield'->'production'->'facilities') AS facility
    UNION ALL
    SELECT s.report_week, week->>'weekId', 'eight_week_trend', NULL, week->'rows'
    FROM g548_weekly.latest_snapshot s
    CROSS JOIN LATERAL jsonb_each(s.page->'yield_trends') AS trend(station, report)
    CROSS JOIN LATERAL jsonb_array_elements(trend.report->'weeks') AS week
)
SELECT s.report_week, s.week_id, s.display_scope, coalesce(s.facility, r.facility) AS facility,
       r.station, r."stationTypes" AS station_types, r.skus, r.cohorts, r.inputs,
       r."firstFailures" AS first_failures, r."adjustedFailures" AS adjusted_failures,
       r."finalFailures" AS final_failures, r.fpy, r.apy, r.lpy
FROM segments s
CROSS JOIN LATERAL jsonb_to_recordset(s.rows) AS r(
    facility text, station text, "stationTypes" text, skus text, cohorts bigint, inputs bigint,
    "firstFailures" bigint, "adjustedFailures" bigint, "finalFailures" bigint,
    fpy double precision, apy double precision, lpy double precision
)
WHERE coalesce(s.facility, r.facility) IN ('FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT')
  AND r.station IN ('AST', 'FLA', 'FCT', 'FC2', 'IOT', 'IST', 'FPF', 'NVL')
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS g548_weekly.measurement_distribution AS
WITH series AS (
    SELECT s.report_week, week->>'weekId' AS week_id, chart.source, week->'rows' AS rows
    FROM g548_weekly.latest_snapshot s
    CROSS JOIN (VALUES ('thermal'), ('nvlink-lane-ber')) AS chart(source)
    CROSS JOIN LATERAL jsonb_array_elements(s.page->chart.source->'weeks') AS week
    UNION ALL
    SELECT s.report_week, week->>'weekId', 'test-distributions', week->'rows'
    FROM g548_weekly.latest_snapshot s
    CROSS JOIN LATERAL (VALUES (s.page->'test-distributions'),
                               (s.page->'test-distributions'->'comparisonWeek')) AS section(week)
    WHERE week IS NOT NULL
)
SELECT s.report_week, s.week_id, s.source, coalesce(r.metric, 'nvlink_lane_ber') AS metric,
       r.facility, r.outcome, r."stationRuns" AS station_runs, r."archivedRuns" AS archived_runs, r.samples,
       r."values"[1] AS minimum, r."values"[2] AS q1, r."values"[3] AS median,
       r."values"[4] AS q3, r."values"[5] AS maximum, r."latestTestAt" AS latest_test_at,
       r.histogram, r.stages
FROM series s
CROSS JOIN LATERAL jsonb_to_recordset(s.rows) AS r(
    metric text, facility text, outcome text, "stationRuns" bigint, "archivedRuns" bigint, samples bigint,
    "values" double precision[], "latestTestAt" timestamptz, histogram jsonb, stages jsonb
)
WHERE s.source = 'test-distributions' AND r.metric = 'nvlink'
   OR s.source <> 'test-distributions' AND r.facility IN ('FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT')
WITH NO DATA;

CREATE OR REPLACE VIEW g548_weekly.nvlink_series AS
SELECT s.report_week, week->>'weekId' AS week_id, series.dimension, series.detail
FROM g548_weekly.latest_snapshot s
CROSS JOIN LATERAL jsonb_array_elements(s.page->'nvlink-cross-site'->'weeks') AS week
CROSS JOIN LATERAL (VALUES ('facility', week), ('vendor', week->'pcbComparison')) AS series(dimension, detail)
WHERE series.detail IS NOT NULL;

CREATE MATERIALIZED VIEW IF NOT EXISTS g548_weekly.nvlink_link_ber AS
SELECT s.report_week, s.week_id, s.dimension, r.facility, r.supplier AS vendor,
       s.detail->>'partNumber' AS board_part_number, r.outcome, r.gpu, r.link, r.metric, r.samples,
       r."values"[1] AS minimum, r."values"[2] AS q1, r."values"[3] AS median,
       r."values"[4] AS q3, r."values"[5] AS maximum,
       r."recordedLimits" AS recorded_limits, r."samplesWithLimit" AS samples_with_limit,
       r."aboveRecordedLimit" AS above_recorded_limit
FROM g548_weekly.nvlink_series s
CROSS JOIN LATERAL jsonb_to_recordset(s.detail->'rows') AS r(
    facility text, supplier text, outcome text, gpu integer, link integer, metric text, samples bigint,
    "values" double precision[], "recordedLimits" double precision[],
    "samplesWithLimit" bigint, "aboveRecordedLimit" bigint
)
WHERE r.gpu IN (0, 1) AND r.link BETWEEN 0 AND 17
  AND (r.facility IN ('FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT') OR r.supplier IN ('UMT', 'VGT'))
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS g548_weekly.nvlink_archive_coverage AS
SELECT s.report_week, s.week_id, s.dimension, r.facility, r.supplier AS vendor,
       s.detail->>'partNumber' AS board_part_number, r.outcome, r.archives
FROM g548_weekly.nvlink_series s
CROSS JOIN LATERAL jsonb_to_recordset(s.detail->'coverage') AS r(
    facility text, supplier text, outcome text, archives bigint
)
WHERE r.facility IN ('FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT')
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS g548_weekly.nvlink_failure_log AS
SELECT s.report_week, week->>'weekId' AS week_id, r.facility, r."testAt" AS test_at, r."errorCode" AS error_code,
       r.lane, r.ber, r.threshold, r."matchedLogs" AS matched_logs,
       r."values"[1] AS minimum, r."values"[2] AS q1, r."values"[3] AS median,
       r."values"[4] AS q3, r."values"[5] AS maximum
FROM g548_weekly.latest_snapshot s
CROSS JOIN LATERAL (VALUES (s.page->'test-distributions'),
                           (s.page->'test-distributions'->'comparisonWeek')) AS section(week)
CROSS JOIN LATERAL jsonb_to_recordset(week->'nvlinkFailureLog'->'rows') AS r(
    facility text, "testAt" timestamptz, "errorCode" text, lane integer,
    ber double precision, threshold double precision, "matchedLogs" bigint, "values" double precision[]
)
WHERE r.facility IN ('FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT')
WITH NO DATA;

CREATE INDEX IF NOT EXISTS g548_weekly_station_lookup
    ON g548_weekly.station_yield (report_week, week_id, facility, station);
CREATE INDEX IF NOT EXISTS g548_weekly_distribution_lookup
    ON g548_weekly.measurement_distribution (report_week, source, week_id, facility, metric);
CREATE INDEX IF NOT EXISTS g548_weekly_link_lookup
    ON g548_weekly.nvlink_link_ber (report_week, dimension, week_id, outcome, gpu, link, metric);

REFRESH MATERIALIZED VIEW g548_weekly.station_yield;
REFRESH MATERIALIZED VIEW g548_weekly.measurement_distribution;
REFRESH MATERIALIZED VIEW g548_weekly.nvlink_link_ber;
REFRESH MATERIALIZED VIEW g548_weekly.nvlink_archive_coverage;
REFRESH MATERIALIZED VIEW g548_weekly.nvlink_failure_log;

DO $grant$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'TeslaProduct'
          AND has_schema_privilege(oid, 'databricks_backup', 'USAGE')
          AND has_table_privilege(oid, 'databricks_backup.versions', 'SELECT')
    ) THEN
        GRANT USAGE ON SCHEMA g548_weekly TO "TeslaProduct";
        GRANT SELECT ON g548_weekly.report_status, g548_weekly.station_yield,
            g548_weekly.measurement_distribution, g548_weekly.nvlink_link_ber,
            g548_weekly.nvlink_archive_coverage, g548_weekly.nvlink_failure_log TO "TeslaProduct";
    END IF;
END
$grant$;

COMMIT;

