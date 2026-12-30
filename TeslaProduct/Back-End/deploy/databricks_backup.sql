CREATE SCHEMA IF NOT EXISTS databricks_backup;

CREATE TABLE IF NOT EXISTS databricks_backup.versions (
    dataset text NOT NULL,
    scope text NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    observed_at timestamptz NOT NULL,
    copied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    fields jsonb NOT NULL CHECK (jsonb_typeof(fields) = 'array'),
    origin jsonb NOT NULL CHECK (jsonb_typeof(origin) = 'object'),
    records jsonb NOT NULL CHECK (jsonb_typeof(records) = 'array'),
    file_contents bytea,
    PRIMARY KEY (dataset, scope, fingerprint)
);

CREATE INDEX IF NOT EXISTS versions_latest
ON databricks_backup.versions (dataset, scope, observed_at DESC, copied_at DESC, fingerprint);

CREATE OR REPLACE VIEW databricks_backup.latest_versions AS
SELECT DISTINCT ON (dataset, scope) *
FROM databricks_backup.versions
ORDER BY dataset, scope, observed_at DESC, copied_at DESC, fingerprint;

CREATE OR REPLACE VIEW databricks_backup.dataset_manifest AS
SELECT dataset, scope, fingerprint, observed_at, copied_at, fields, origin,
       jsonb_array_length(records) AS row_count, octet_length(file_contents) AS file_bytes
FROM databricks_backup.latest_versions;

CREATE OR REPLACE VIEW databricks_backup.workspace_daily_totals AS
SELECT v.scope, r.zip_day, r.zip_packages, r.mle_paths, r.run_records, r.labeled_runs, r.distinct_run_labels,
       jsonb_array_length(r.facilities::jsonb)::bigint AS facilities,
       jsonb_array_length(r.products::jsonb)::bigint AS products,
       r.facilities::jsonb AS facility_names, r.products::jsonb AS product_names
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    zip_day date, zip_packages bigint, mle_paths bigint, run_records bigint, labeled_runs bigint,
    distinct_run_labels bigint, facilities text, products text
)
WHERE v.dataset = 'workspace_daily_totals';

CREATE OR REPLACE VIEW databricks_backup.workspace_facility_product_counts AS
SELECT v.scope, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    zip_day date, facility text, product_family text, zip_packages bigint, mle_paths bigint,
    run_records bigint, labeled_runs bigint, distinct_run_labels bigint
)
WHERE v.dataset = 'workspace_facility_product_counts';

CREATE OR REPLACE VIEW databricks_backup.workspace_run_labels AS
SELECT v.scope, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, run_label text)
WHERE v.dataset = 'workspace_run_labels';

CREATE OR REPLACE VIEW databricks_backup.workspace_specialized_test_names AS
SELECT v.scope, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    zip_day date, facility text, product_family text, test_category text, test_name text
)
WHERE v.dataset = 'workspace_specialized_test_names';

CREATE OR REPLACE VIEW databricks_backup.workspace_sensor_test_names AS
SELECT v.scope, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    zip_day date, facility text, product_family text, source_table text, test_name text
)
WHERE v.dataset = 'workspace_sensor_test_names';

CREATE OR REPLACE VIEW databricks_backup.workspace_sensor_names AS
SELECT v.scope, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    zip_day date, facility text, product_family text, source_table text, sensor_name text
)
WHERE v.dataset = 'workspace_sensor_names';

CREATE OR REPLACE VIEW databricks_backup.g548_distribution AS
SELECT v.scope, v.observed_at, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    metric text, facility text, samples bigint, minimum double precision, q1 double precision,
    median double precision, q3 double precision, maximum double precision, latest_test_us bigint
)
WHERE v.dataset = 'g548_distribution';

CREATE OR REPLACE VIEW databricks_backup.g548_nvlink_failure AS
SELECT v.scope, v.observed_at, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    facility text, test_at_us bigint, errorcode text, lane integer, ber double precision,
    threshold double precision, matched_logs bigint, minimum double precision, q1 double precision,
    median double precision, q3 double precision, maximum double precision
)
WHERE v.dataset = 'g548_nvlink_failure';

CREATE OR REPLACE VIEW databricks_backup.g548_station_yield AS
SELECT v.scope, v.observed_at, r.*,
       (inputs - first_fails)::numeric / nullif(inputs, 0) AS fpy,
       (inputs - adjusted_fails)::numeric / nullif(inputs, 0) AS apy,
       (inputs - final_fails)::numeric / nullif(inputs, 0) AS lpy
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    facility text, station text, station_types text, cohorts bigint, held_cohorts bigint,
    inputs bigint, first_fails bigint, adjusted_fails bigint, final_fails bigint, skus text
)
WHERE v.dataset = 'g548_station_yield';

CREATE OR REPLACE VIEW databricks_backup.g548_planning_yield AS
SELECT v.scope, v.observed_at, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    sku text, site text, process text, sub_process text, effective_from date, effective_to date,
    publish_date date, fpy numeric, apy numeric, lpy numeric, flag text, id text, uid text, created_on text
)
WHERE v.dataset = 'g548_planning_yield';

CREATE OR REPLACE VIEW databricks_backup.source_columns AS
SELECT v.scope AS source_table, v.observed_at, r.*
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(
    position integer, column_name text, data_type text, is_nullable text
)
WHERE v.dataset = 'source_catalog';

CREATE OR REPLACE VIEW databricks_backup.live_query_rows AS
SELECT v.dataset, v.scope, v.observed_at, v.origin->'tables' AS source_tables,
       r.ordinality AS row_number, r.value AS values_by_field
FROM databricks_backup.latest_versions v
CROSS JOIN LATERAL jsonb_array_elements(v.records) WITH ORDINALITY AS r(value, ordinality)
WHERE v.origin->>'kind' = 'live';
