
-- Materialize the latest G548 extracts in databricks_backup. The original
-- provider rows remain addressable by source batch and one-based row position.
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('g548_analytics.refresh'));
CREATE SCHEMA IF NOT EXISTS g548_analytics;

CREATE TABLE IF NOT EXISTS g548_analytics.source_batch (
    batch_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dataset text NOT NULL,
    scope text NOT NULL,
    fingerprint text NOT NULL,
    UNIQUE (dataset, scope, fingerprint),
    FOREIGN KEY (dataset, scope, fingerprint)
        REFERENCES databricks_backup.versions (dataset, scope, fingerprint)
);

CREATE TABLE IF NOT EXISTS g548_analytics.test_distribution (
    batch_id bigint REFERENCES g548_analytics.source_batch,
    source_row bigint,
    period_start date NOT NULL,
    metric text NOT NULL,
    facility text NOT NULL,
    outcome text,
    station_runs bigint,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    latest_test_us bigint,
    PRIMARY KEY (batch_id, source_row)
);

CREATE TABLE IF NOT EXISTS g548_analytics.nvlink_failure (
    batch_id bigint REFERENCES g548_analytics.source_batch,
    source_row bigint,
    facility text NOT NULL,
    test_at_us bigint,
    errorcode text,
    lane integer,
    ber double precision,
    threshold double precision,
    matched_logs bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    PRIMARY KEY (batch_id, source_row)
);

CREATE TABLE IF NOT EXISTS g548_analytics.station_yield (
    batch_id bigint REFERENCES g548_analytics.source_batch,
    source_row bigint,
    week_start date NOT NULL,
    facility text NOT NULL,
    station text NOT NULL,
    station_types text,
    cohorts bigint,
    held_cohorts bigint,
    inputs bigint,
    first_fails bigint,
    adjusted_fails bigint,
    final_fails bigint,
    skus text,
    PRIMARY KEY (batch_id, source_row)
);

CREATE TABLE IF NOT EXISTS g548_analytics.planning_yield (
    batch_id bigint REFERENCES g548_analytics.source_batch,
    source_row bigint,
    sku text NOT NULL,
    site text,
    process text,
    sub_process text,
    effective_from date,
    effective_to date,
    publish_date date,
    fpy numeric,
    apy numeric,
    lpy numeric,
    flag text,
    id text,
    uid text,
    created_on text,
    PRIMARY KEY (batch_id, source_row)
);

CREATE TABLE IF NOT EXISTS g548_analytics.test_observation (
    batch_id bigint REFERENCES g548_analytics.source_batch,
    source_row bigint,
    device_name text,
    product text,
    facility text,
    station text,
    serial_num text,
    log_path text NOT NULL,
    outer_zip text,
    remote_zip_path text,
    member_chain text,
    mle_crc32 text,
    start_datetime_raw text,
    end_datetime_raw text,
    start_time_us bigint,
    end_time_us bigint,
    mods_run text,
    gpu_name text,
    dielet text,
    test_name text,
    virtual_test_name text,
    checkpoint text,
    background_test_num text,
    time_offset text,
    test_stage_mode text,
    final_bin text,
    final_bin_desc text,
    final_bin_ec text,
    PRIMARY KEY (batch_id, source_row)
);

CREATE INDEX IF NOT EXISTS g548_test_observation_log_path
ON g548_analytics.test_observation (log_path);

CREATE INDEX IF NOT EXISTS g548_test_observation_product_facility_time
ON g548_analytics.test_observation (product, facility, start_time_us);

CREATE TABLE IF NOT EXISTS g548_analytics.test_measurement (
    batch_id bigint,
    source_row bigint,
    metric text,
    unit text NOT NULL,
    value double precision NOT NULL,
    PRIMARY KEY (batch_id, source_row, metric),
    FOREIGN KEY (batch_id, source_row)
        REFERENCES g548_analytics.test_observation (batch_id, source_row)
);

CREATE TABLE IF NOT EXISTS g548_analytics.hbm_error (
    batch_id bigint,
    source_row bigint,
    error_type text,
    hbm_site text,
    hbm_channel text,
    stack_id text,
    hbm_partition text,
    subpartition text,
    pseudo_channel text,
    bank text,
    error_row text,
    error_col text,
    beat text,
    failing_columns text,
    ecc_source text,
    fb_error text,
    fb_vendor text,
    def text,
    ecid text,
    PRIMARY KEY (batch_id, source_row),
    FOREIGN KEY (batch_id, source_row)
        REFERENCES g548_analytics.test_observation (batch_id, source_row)
);

CREATE TEMP TABLE g548_latest_input ON COMMIT DROP AS
SELECT dataset, scope, fingerprint, records
FROM databricks_backup.latest_versions
WHERE dataset IN (
    'g548_distribution', 'g548_nvlink_failure', 'g548_nvlink_lane_ber',
    'g548_nvlink_pass_archive', 'g548_station_yield', 'g548_planning_yield',
    'g548_thermal_checkpoint', 'g548_hbm_error_detail'
)
OR (
    dataset = 'hourly_mle_databricks'
    AND origin->'tables' ? 'edsp_odp_unified.testlogs_brd_analytics_silver.sxm_thermalresistance_summary'
);

INSERT INTO g548_analytics.source_batch (dataset, scope, fingerprint)
SELECT dataset, scope, fingerprint FROM g548_latest_input
ON CONFLICT (dataset, scope, fingerprint) DO NOTHING;

CREATE TEMP TABLE g548_input_rows ON COMMIT DROP AS
SELECT b.batch_id, v.dataset, v.scope, x.source_row, x.record
FROM g548_latest_input v
JOIN g548_analytics.source_batch b USING (dataset, scope, fingerprint)
CROSS JOIN LATERAL jsonb_array_elements(v.records) WITH ORDINALITY AS x(record, source_row);

INSERT INTO g548_analytics.test_distribution (
    batch_id, source_row, period_start, metric, facility, outcome, station_runs,
    samples, minimum, q1, median, q3, maximum, latest_test_us
)
SELECT b.batch_id, b.source_row, split_part(b.scope, '/', 2)::date,
       coalesce(r.metric, 'nvlink_lane_ber'), r.facility,
       CASE WHEN b.dataset = 'g548_nvlink_pass_archive' THEN 'pass' ELSE r.outcome END,
       coalesce(r.station_runs, r.archived_runs),
       r.samples, r.minimum, r.q1, r.median, r.q3, r.maximum, r.latest_test_us
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    metric text, facility text, outcome text, station_runs bigint, archived_runs bigint,
    samples bigint, minimum double precision, q1 double precision, median double precision,
    q3 double precision, maximum double precision, latest_test_us bigint
)
WHERE b.dataset IN ('g548_distribution', 'g548_nvlink_lane_ber', 'g548_nvlink_pass_archive')
ON CONFLICT (batch_id, source_row) DO NOTHING;

INSERT INTO g548_analytics.nvlink_failure
SELECT b.batch_id, b.source_row, r.*
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    facility text, test_at_us bigint, errorcode text, lane integer, ber double precision,
    threshold double precision, matched_logs bigint, minimum double precision,
    q1 double precision, median double precision, q3 double precision, maximum double precision
)
WHERE b.dataset = 'g548_nvlink_failure'
ON CONFLICT (batch_id, source_row) DO NOTHING;

INSERT INTO g548_analytics.station_yield
SELECT b.batch_id, b.source_row, b.scope::date, r.*
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    facility text, station text, station_types text, cohorts bigint, held_cohorts bigint,
    inputs bigint, first_fails bigint, adjusted_fails bigint, final_fails bigint, skus text
)
WHERE b.dataset = 'g548_station_yield'
ON CONFLICT (batch_id, source_row) DO NOTHING;

INSERT INTO g548_analytics.planning_yield
SELECT b.batch_id, b.source_row, r.*
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    sku text, site text, process text, sub_process text, effective_from date, effective_to date,
    publish_date date, fpy numeric, apy numeric, lpy numeric, flag text, id text, uid text, created_on text
)
WHERE b.dataset = 'g548_planning_yield'
ON CONFLICT (batch_id, source_row) DO NOTHING;

INSERT INTO g548_analytics.test_observation (
    batch_id, source_row, device_name, product, facility, station, serial_num, log_path,
    outer_zip, remote_zip_path, member_chain, mle_crc32, start_datetime_raw, end_datetime_raw,
    start_time_us, end_time_us, mods_run, gpu_name, dielet, test_name, virtual_test_name,
    checkpoint, background_test_num, time_offset, test_stage_mode, final_bin, final_bin_desc, final_bin_ec
)
SELECT b.batch_id, b.source_row,
       coalesce(r.device_name, b.record->>'DEVICE_NAME'),
       coalesce(r.product, b.record->>'PRODUCT'),
       coalesce(r.facility, b.record->>'FACILITY'),
       substring(log.path FROM '(?i)[0-9]{3}-2G548-[a-z0-9]+-[a-z0-9]+_[^_/:]+_[PF]_(AST|FLA|FCT|FC2|IOT|IST|FPF|NVL)_20[0-9]{6}T'),
       coalesce(r.serial_num, b.record->>'SERIAL_NUM'), log.path,
       substring(log.path FROM '([^/:]+[.]zip)(?::|$)'),
       r.remote_zip_path, r.member_chain, r.mle_crc32,
       coalesce(r.start_datetime_raw, b.record->>'START_DATETIME'),
       coalesce(r.end_datetime_raw, b.record->>'END_DATETIME'),
       r.start_time_us, r.end_time_us, r.mods_run,
       coalesce(r.gpu_name, b.record->>'gpuname'), r.dielet,
       coalesce(r.test_name, b.record->>'test'), r.virtual_test_name, r.checkpoint,
       coalesce(r.background_test_num, b.record->>'BgTestNum'), r.time_offset,
       coalesce(r.test_stage_mode, b.record->>'TEST_STAGE_MODE'),
       coalesce(r.final_bin, b.record->>'FINAL_BIN'),
       coalesce(r.final_bin_desc, b.record->>'FINAL_BIN_DESC'), r.final_bin_ec
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    device_name text, product text, facility text, serial_num text, log_path text,
    remote_zip_path text, member_chain text, mle_crc32 text, start_datetime_raw text,
    end_datetime_raw text, start_time_us bigint, end_time_us bigint, mods_run text, gpu_name text,
    dielet text, test_name text, virtual_test_name text, checkpoint text, background_test_num text,
    time_offset text, test_stage_mode text, final_bin text, final_bin_desc text, final_bin_ec text
)
CROSS JOIN LATERAL (VALUES (coalesce(r.log_path, b.record->>'LOG_PATH'))) AS log(path)
WHERE b.dataset IN ('g548_thermal_checkpoint', 'g548_hbm_error_detail', 'hourly_mle_databricks')
ON CONFLICT (batch_id, source_row) DO NOTHING;

INSERT INTO g548_analytics.test_measurement (batch_id, source_row, metric, unit, value)
SELECT b.batch_id, b.source_row, m.key,
       CASE WHEN right(m.key, 5) = '_C_mW' THEN 'C/mW'
            WHEN right(m.key, 3) = '_mW' THEN 'mW'
            ELSE 'C' END,
       (m.value #>> '{}')::double precision
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_each(b.record) AS m(key, value)
WHERE b.dataset IN ('g548_thermal_checkpoint', 'hourly_mle_databricks')
  AND m.key ~ '^(GPU_AVG|GPU_OFFSET_MAX|MEM_MAX)_[a-zA-Z]+_(C_mW|mW|C)$'
  AND jsonb_typeof(m.value) IN ('number', 'string')
ON CONFLICT (batch_id, source_row, metric) DO NOTHING;

INSERT INTO g548_analytics.hbm_error
SELECT b.batch_id, b.source_row, r.*
FROM g548_input_rows b
CROSS JOIN LATERAL jsonb_to_record(b.record) AS r(
    error_type text, hbm_site text, hbm_channel text, stack_id text, hbm_partition text,
    subpartition text, pseudo_channel text, bank text, error_row text, error_col text,
    beat text, failing_columns text, ecc_source text, fb_error text, fb_vendor text, def text, ecid text
)
WHERE b.dataset = 'g548_hbm_error_detail'
ON CONFLICT (batch_id, source_row) DO NOTHING;

CREATE OR REPLACE VIEW g548_analytics.current_batch AS
SELECT DISTINCT ON (b.dataset, b.scope)
       b.batch_id, b.dataset, b.scope, b.fingerprint, v.observed_at, v.origin
FROM g548_analytics.source_batch b
JOIN databricks_backup.versions v USING (dataset, scope, fingerprint)
ORDER BY b.dataset, b.scope, v.observed_at DESC, v.copied_at DESC, b.fingerprint;

CREATE OR REPLACE VIEW g548_analytics.current_test_distribution AS
SELECT d.*, b.dataset, b.scope, b.observed_at
FROM g548_analytics.test_distribution d
JOIN g548_analytics.current_batch b USING (batch_id);

CREATE OR REPLACE VIEW g548_analytics.current_nvlink_failure AS
SELECT f.*, b.scope, b.observed_at
FROM g548_analytics.nvlink_failure f
JOIN g548_analytics.current_batch b USING (batch_id);

CREATE OR REPLACE VIEW g548_analytics.current_planning_yield AS
SELECT y.*, b.observed_at
FROM g548_analytics.planning_yield y
JOIN g548_analytics.current_batch b USING (batch_id);

CREATE OR REPLACE VIEW g548_analytics.current_test_measurement AS
SELECT b.dataset, b.scope, b.observed_at, b.origin->'tables' AS source_tables,
       o.*, m.metric, m.unit, m.value
FROM g548_analytics.current_batch b
JOIN g548_analytics.test_observation o USING (batch_id)
JOIN g548_analytics.test_measurement m USING (batch_id, source_row);

CREATE OR REPLACE VIEW g548_analytics.current_hbm_error AS
SELECT b.scope, b.observed_at, b.origin->'tables' AS source_tables, o.*,
       h.error_type, h.hbm_site, h.hbm_channel, h.stack_id, h.hbm_partition,
       h.subpartition, h.pseudo_channel, h.bank, h.error_row, h.error_col,
       h.beat, h.failing_columns, h.ecc_source, h.fb_error, h.fb_vendor, h.def, h.ecid
FROM g548_analytics.current_batch b
JOIN g548_analytics.test_observation o USING (batch_id)
JOIN g548_analytics.hbm_error h USING (batch_id, source_row);

CREATE OR REPLACE VIEW g548_analytics.current_station_yield AS
SELECT y.*,
       (y.inputs - y.first_fails)::numeric / nullif(y.inputs, 0) AS fpy,
       (y.inputs - y.adjusted_fails)::numeric / nullif(y.inputs, 0) AS apy,
       (y.inputs - y.final_fails)::numeric / nullif(y.inputs, 0) AS lpy,
       b.observed_at
FROM g548_analytics.station_yield y
JOIN g548_analytics.current_batch b USING (batch_id);

-- Use the existing pgAdmin reader only when it is already allowed to read
-- the source backup. This grants read access to the materialized counterpart.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'TeslaProduct'
          AND has_schema_privilege(oid, 'databricks_backup', 'USAGE')
          AND has_table_privilege(oid, 'databricks_backup.versions', 'SELECT')
    ) THEN
        GRANT USAGE ON SCHEMA g548_analytics TO "TeslaProduct";
        GRANT SELECT ON ALL TABLES IN SCHEMA g548_analytics TO "TeslaProduct";
    END IF;
END
$$;

COMMIT;
