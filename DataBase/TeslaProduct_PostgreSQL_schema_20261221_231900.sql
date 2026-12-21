--
-- PostgreSQL database dump
--

\restrict ZTWGZKwkSg1Me9kgzJJDYwee7udVqbCdql6klft8K79GOxhHBrj4IV31ZgVlEFc

-- Dumped from database version 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
-- Dumped by pg_dump version 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: databricks_backup; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA databricks_backup;


ALTER SCHEMA databricks_backup OWNER TO tesla_product;

--
-- Name: databricks_raw; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA databricks_raw;


ALTER SCHEMA databricks_raw OWNER TO tesla_product;

--
-- Name: g548; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA g548;


ALTER SCHEMA g548 OWNER TO tesla_product;

--
-- Name: g548_analytics; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA g548_analytics;


ALTER SCHEMA g548_analytics OWNER TO tesla_product;

--
-- Name: g548_raw; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA g548_raw;


ALTER SCHEMA g548_raw OWNER TO tesla_product;

--
-- Name: g548_weekly; Type: SCHEMA; Schema: -; Owner: tesla_product
--

CREATE SCHEMA g548_weekly;


ALTER SCHEMA g548_weekly OWNER TO tesla_product;

--
-- Name: iso_week_start(text); Type: FUNCTION; Schema: g548; Owner: tesla_product
--

CREATE FUNCTION g548.iso_week_start(week_id text) RETURNS date
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT anchor - (extract(isodow FROM anchor)::int - 1) + (substr(week_id, 7, 2)::int - 1) * 7
    FROM (SELECT make_date(substr(week_id, 1, 4)::int, 1, 4) AS anchor) day
$$;


ALTER FUNCTION g548.iso_week_start(week_id text) OWNER TO tesla_product;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: versions; Type: TABLE; Schema: databricks_backup; Owner: tesla_product
--

CREATE TABLE databricks_backup.versions (
    dataset text NOT NULL,
    scope text NOT NULL,
    fingerprint text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    copied_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    fields jsonb NOT NULL,
    origin jsonb NOT NULL,
    records jsonb NOT NULL,
    file_contents bytea,
    CONSTRAINT versions_fields_check CHECK ((jsonb_typeof(fields) = 'array'::text)),
    CONSTRAINT versions_fingerprint_check CHECK ((fingerprint ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT versions_origin_check CHECK ((jsonb_typeof(origin) = 'object'::text)),
    CONSTRAINT versions_records_check CHECK ((jsonb_typeof(records) = 'array'::text))
);


ALTER TABLE databricks_backup.versions OWNER TO tesla_product;

--
-- Name: latest_versions; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.latest_versions AS
 SELECT DISTINCT ON (dataset, scope) dataset,
    scope,
    fingerprint,
    observed_at,
    copied_at,
    fields,
    origin,
    records,
    file_contents
   FROM databricks_backup.versions
  ORDER BY dataset, scope, observed_at DESC, copied_at DESC, fingerprint;


ALTER VIEW databricks_backup.latest_versions OWNER TO tesla_product;

--
-- Name: dataset_manifest; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.dataset_manifest AS
 SELECT dataset,
    scope,
    fingerprint,
    observed_at,
    copied_at,
    fields,
    origin,
    jsonb_array_length(records) AS row_count,
    octet_length(file_contents) AS file_bytes
   FROM databricks_backup.latest_versions;


ALTER VIEW databricks_backup.dataset_manifest OWNER TO tesla_product;

--
-- Name: g548_distribution; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.g548_distribution AS
 SELECT v.scope,
    v.observed_at,
    r.metric,
    r.facility,
    r.samples,
    r.minimum,
    r.q1,
    r.median,
    r.q3,
    r.maximum,
    r.latest_test_us
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(metric text, facility text, samples bigint, minimum double precision, q1 double precision, median double precision, q3 double precision, maximum double precision, latest_test_us bigint))
  WHERE (v.dataset = 'g548_distribution'::text);


ALTER VIEW databricks_backup.g548_distribution OWNER TO tesla_product;

--
-- Name: g548_source_version; Type: TABLE; Schema: databricks_backup; Owner: tesla_product
--

CREATE TABLE databricks_backup.g548_source_version (
    dataset text NOT NULL,
    scope text NOT NULL,
    fingerprint text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    copied_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    fields jsonb NOT NULL,
    origin jsonb NOT NULL,
    records jsonb NOT NULL,
    file_contents bytea,
    CONSTRAINT versions_fields_check CHECK ((jsonb_typeof(fields) = 'array'::text)),
    CONSTRAINT versions_fingerprint_check CHECK ((fingerprint ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT versions_origin_check CHECK ((jsonb_typeof(origin) = 'object'::text)),
    CONSTRAINT versions_records_check CHECK ((jsonb_typeof(records) = 'array'::text))
);


ALTER TABLE databricks_backup.g548_source_version OWNER TO tesla_product;

--
-- Name: g548_latest_source_version; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.g548_latest_source_version AS
 SELECT DISTINCT ON (dataset, scope) dataset,
    scope,
    fingerprint,
    observed_at,
    copied_at,
    fields,
    origin,
    records,
    file_contents
   FROM databricks_backup.g548_source_version
  ORDER BY dataset, scope, observed_at DESC, copied_at DESC, fingerprint;


ALTER VIEW databricks_backup.g548_latest_source_version OWNER TO tesla_product;

--
-- Name: g548_nvlink_failure; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.g548_nvlink_failure AS
 SELECT v.scope,
    v.observed_at,
    r.facility,
    r.test_at_us,
    r.errorcode,
    r.lane,
    r.ber,
    r.threshold,
    r.matched_logs,
    r.minimum,
    r.q1,
    r.median,
    r.q3,
    r.maximum
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(facility text, test_at_us bigint, errorcode text, lane integer, ber double precision, threshold double precision, matched_logs bigint, minimum double precision, q1 double precision, median double precision, q3 double precision, maximum double precision))
  WHERE (v.dataset = 'g548_nvlink_failure'::text);


ALTER VIEW databricks_backup.g548_nvlink_failure OWNER TO tesla_product;

--
-- Name: g548_planning_yield; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.g548_planning_yield AS
 SELECT v.scope,
    v.observed_at,
    r.sku,
    r.site,
    r.process,
    r.sub_process,
    r.effective_from,
    r.effective_to,
    r.publish_date,
    r.fpy,
    r.apy,
    r.lpy,
    r.flag,
    r.id,
    r.uid,
    r.created_on
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(sku text, site text, process text, sub_process text, effective_from date, effective_to date, publish_date date, fpy numeric, apy numeric, lpy numeric, flag text, id text, uid text, created_on text))
  WHERE (v.dataset = 'g548_planning_yield'::text);


ALTER VIEW databricks_backup.g548_planning_yield OWNER TO tesla_product;

--
-- Name: g548_station_yield; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.g548_station_yield AS
 SELECT v.scope,
    v.observed_at,
    r.facility,
    r.station,
    r.station_types,
    r.cohorts,
    r.held_cohorts,
    r.inputs,
    r.first_fails,
    r.adjusted_fails,
    r.final_fails,
    r.skus,
    (((r.inputs - r.first_fails))::numeric / (NULLIF(r.inputs, 0))::numeric) AS fpy,
    (((r.inputs - r.adjusted_fails))::numeric / (NULLIF(r.inputs, 0))::numeric) AS apy,
    (((r.inputs - r.final_fails))::numeric / (NULLIF(r.inputs, 0))::numeric) AS lpy
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(facility text, station text, station_types text, cohorts bigint, held_cohorts bigint, inputs bigint, first_fails bigint, adjusted_fails bigint, final_fails bigint, skus text))
  WHERE (v.dataset = 'g548_station_yield'::text);


ALTER VIEW databricks_backup.g548_station_yield OWNER TO tesla_product;

--
-- Name: live_query_rows; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.live_query_rows AS
 SELECT v.dataset,
    v.scope,
    v.observed_at,
    (v.origin -> 'tables'::text) AS source_tables,
    r.ordinality AS row_number,
    r.value AS values_by_field
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_array_elements(v.records) WITH ORDINALITY r(value, ordinality))
  WHERE ((v.origin ->> 'kind'::text) = 'live'::text);


ALTER VIEW databricks_backup.live_query_rows OWNER TO tesla_product;

--
-- Name: source_columns; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.source_columns AS
 SELECT v.scope AS source_table,
    v.observed_at,
    r."position",
    r.column_name,
    r.data_type,
    r.is_nullable
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r("position" integer, column_name text, data_type text, is_nullable text))
  WHERE (v.dataset = 'source_catalog'::text);


ALTER VIEW databricks_backup.source_columns OWNER TO tesla_product;

--
-- Name: workspace_daily_totals; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_daily_totals AS
 SELECT v.scope,
    r.zip_day,
    r.zip_packages,
    r.mle_paths,
    r.run_records,
    r.labeled_runs,
    r.distinct_run_labels,
    (jsonb_array_length((r.facilities)::jsonb))::bigint AS facilities,
    (jsonb_array_length((r.products)::jsonb))::bigint AS products,
    (r.facilities)::jsonb AS facility_names,
    (r.products)::jsonb AS product_names
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, zip_packages bigint, mle_paths bigint, run_records bigint, labeled_runs bigint, distinct_run_labels bigint, facilities text, products text))
  WHERE (v.dataset = 'workspace_daily_totals'::text);


ALTER VIEW databricks_backup.workspace_daily_totals OWNER TO tesla_product;

--
-- Name: workspace_facility_product_counts; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_facility_product_counts AS
 SELECT v.scope,
    r.zip_day,
    r.facility,
    r.product_family,
    r.zip_packages,
    r.mle_paths,
    r.run_records,
    r.labeled_runs,
    r.distinct_run_labels
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, zip_packages bigint, mle_paths bigint, run_records bigint, labeled_runs bigint, distinct_run_labels bigint))
  WHERE (v.dataset = 'workspace_facility_product_counts'::text);


ALTER VIEW databricks_backup.workspace_facility_product_counts OWNER TO tesla_product;

--
-- Name: workspace_run_labels; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_run_labels AS
 SELECT v.scope,
    r.zip_day,
    r.facility,
    r.product_family,
    r.run_label
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, run_label text))
  WHERE (v.dataset = 'workspace_run_labels'::text);


ALTER VIEW databricks_backup.workspace_run_labels OWNER TO tesla_product;

--
-- Name: workspace_sensor_names; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_sensor_names AS
 SELECT v.scope,
    r.zip_day,
    r.facility,
    r.product_family,
    r.source_table,
    r.sensor_name
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, source_table text, sensor_name text))
  WHERE (v.dataset = 'workspace_sensor_names'::text);


ALTER VIEW databricks_backup.workspace_sensor_names OWNER TO tesla_product;

--
-- Name: workspace_sensor_test_names; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_sensor_test_names AS
 SELECT v.scope,
    r.zip_day,
    r.facility,
    r.product_family,
    r.source_table,
    r.test_name
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, source_table text, test_name text))
  WHERE (v.dataset = 'workspace_sensor_test_names'::text);


ALTER VIEW databricks_backup.workspace_sensor_test_names OWNER TO tesla_product;

--
-- Name: workspace_specialized_test_names; Type: VIEW; Schema: databricks_backup; Owner: tesla_product
--

CREATE VIEW databricks_backup.workspace_specialized_test_names AS
 SELECT v.scope,
    r.zip_day,
    r.facility,
    r.product_family,
    r.test_category,
    r.test_name
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_to_recordset(v.records) r(zip_day date, facility text, product_family text, test_category text, test_name text))
  WHERE (v.dataset = 'workspace_specialized_test_names'::text);


ALTER VIEW databricks_backup.workspace_specialized_test_names OWNER TO tesla_product;

--
-- Name: source_rows; Type: VIEW; Schema: databricks_raw; Owner: tesla_product
--

CREATE VIEW databricks_raw.source_rows AS
 SELECT ((v.origin -> 'tables'::text) ->> 0) AS source_table,
    v.scope,
    v.observed_at,
    r.row_no,
    r.record
   FROM (databricks_backup.latest_versions v
     CROSS JOIN LATERAL jsonb_array_elements(v.records) WITH ORDINALITY r(record, row_no))
  WHERE (v.dataset = 'g548_databricks_raw'::text);


ALTER VIEW databricks_raw.source_rows OWNER TO tesla_product;

--
-- Name: sfc_crt_material; Type: VIEW; Schema: databricks_raw; Owner: tesla_product
--

CREATE VIEW databricks_raw.sfc_crt_material AS
 SELECT scope,
    row_no,
    (record ->> 'nvsn'::text) AS board_serial,
    (record ->> 'nvpn'::text) AS board_part_number,
    (record ->> 'comp_type'::text) AS component_type,
    (record ->> 'vendor'::text) AS vendor,
    record
   FROM databricks_raw.source_rows
  WHERE (source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_material'::text);


ALTER VIEW databricks_raw.sfc_crt_material OWNER TO tesla_product;

--
-- Name: sfc_crt_process_iter; Type: VIEW; Schema: databricks_raw; Owner: tesla_product
--

CREATE VIEW databricks_raw.sfc_crt_process_iter AS
 SELECT scope,
    row_no,
    (record ->> 'test_log_name'::text) AS test_log_name,
    (record ->> 'facility_name'::text) AS facility,
    (record ->> 'result'::text) AS outcome,
    (record ->> 'start_time'::text) AS start_time,
    record
   FROM databricks_raw.source_rows
  WHERE (source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_process_iter'::text);


ALTER VIEW databricks_raw.sfc_crt_process_iter OWNER TO tesla_product;

--
-- Name: source_manifest; Type: VIEW; Schema: databricks_raw; Owner: tesla_product
--

CREATE VIEW databricks_raw.source_manifest AS
 SELECT ((origin -> 'tables'::text) ->> 0) AS source_table,
    scope,
    observed_at,
    (origin ->> 'source_statement_id'::text) AS statement_id,
    ((origin ->> 'expected_rows'::text))::bigint AS expected_rows,
    jsonb_array_length(records) AS stored_rows,
    fields
   FROM databricks_backup.latest_versions
  WHERE (dataset = 'g548_databricks_raw'::text);


ALTER VIEW databricks_raw.source_manifest OWNER TO tesla_product;

--
-- Name: test_yields_history; Type: VIEW; Schema: databricks_raw; Owner: tesla_product
--

CREATE VIEW databricks_raw.test_yields_history AS
 SELECT scope,
    row_no,
    (record ->> 'sku'::text) AS sku,
    (record ->> 'cm_site_name'::text) AS facility,
    (record ->> 'publish_date'::text) AS publish_date,
    record
   FROM databricks_raw.source_rows
  WHERE (source_table = 'edsp_odp_unified.capacity_planning_silver.test_yields_history'::text);


ALTER VIEW databricks_raw.test_yields_history OWNER TO tesla_product;

--
-- Name: G548NvlinkCoverage; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkCoverage" (
    report_week text,
    week_id text,
    dimension text,
    facility text,
    vendor text,
    board_part_number text,
    outcome text,
    archives bigint
)
PARTITION BY RANGE (g548.iso_week_start(week_id));


ALTER TABLE g548."G548NvlinkCoverage" OWNER TO tesla_product;

--
-- Name: G548NvlinkCoverage_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkCoverage_2026q4" (
    report_week text,
    week_id text,
    dimension text,
    facility text,
    vendor text,
    board_part_number text,
    outcome text,
    archives bigint
);


ALTER TABLE g548."G548NvlinkCoverage_2026q4" OWNER TO tesla_product;

--
-- Name: G548NvlinkFailureSummary; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkFailureSummary" (
    report_week text,
    week_id text,
    facility text,
    test_at timestamp with time zone,
    error_code text,
    lane integer,
    ber double precision,
    threshold double precision,
    matched_logs bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision
)
PARTITION BY RANGE (g548.iso_week_start(week_id));


ALTER TABLE g548."G548NvlinkFailureSummary" OWNER TO tesla_product;

--
-- Name: G548NvlinkFailureSummary_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkFailureSummary_2026q4" (
    report_week text,
    week_id text,
    facility text,
    test_at timestamp with time zone,
    error_code text,
    lane integer,
    ber double precision,
    threshold double precision,
    matched_logs bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision
);


ALTER TABLE g548."G548NvlinkFailureSummary_2026q4" OWNER TO tesla_product;

--
-- Name: G548NvlinkLaneWeekly; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkLaneWeekly" (
    report_week text,
    week_id text,
    source text,
    metric text,
    facility text,
    outcome text,
    station_runs bigint,
    archived_runs bigint,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    latest_test_at timestamp with time zone,
    histogram jsonb,
    stages jsonb
)
PARTITION BY RANGE (g548.iso_week_start(week_id));


ALTER TABLE g548."G548NvlinkLaneWeekly" OWNER TO tesla_product;

--
-- Name: G548NvlinkLaneWeekly_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkLaneWeekly_2026q4" (
    report_week text,
    week_id text,
    source text,
    metric text,
    facility text,
    outcome text,
    station_runs bigint,
    archived_runs bigint,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    latest_test_at timestamp with time zone,
    histogram jsonb,
    stages jsonb
);


ALTER TABLE g548."G548NvlinkLaneWeekly_2026q4" OWNER TO tesla_product;

--
-- Name: G548NvlinkWeekly; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkWeekly" (
    report_week text,
    week_id text,
    dimension text,
    facility text,
    vendor text,
    board_part_number text,
    outcome text,
    gpu integer,
    link integer,
    metric text,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    recorded_limits double precision[],
    samples_with_limit bigint,
    above_recorded_limit bigint
)
PARTITION BY RANGE (g548.iso_week_start(week_id));


ALTER TABLE g548."G548NvlinkWeekly" OWNER TO tesla_product;

--
-- Name: G548NvlinkWeekly_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548NvlinkWeekly_2026q4" (
    report_week text,
    week_id text,
    dimension text,
    facility text,
    vendor text,
    board_part_number text,
    outcome text,
    gpu integer,
    link integer,
    metric text,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    recorded_limits double precision[],
    samples_with_limit bigint,
    above_recorded_limit bigint
);


ALTER TABLE g548."G548NvlinkWeekly_2026q4" OWNER TO tesla_product;

--
-- Name: G548ThermalWeekly; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548ThermalWeekly" (
    report_week text,
    week_id text,
    source text,
    metric text,
    facility text,
    outcome text,
    station_runs bigint,
    archived_runs bigint,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    latest_test_at timestamp with time zone,
    histogram jsonb,
    stages jsonb
)
PARTITION BY RANGE (g548.iso_week_start(week_id));


ALTER TABLE g548."G548ThermalWeekly" OWNER TO tesla_product;

--
-- Name: G548ThermalWeekly_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548ThermalWeekly_2026q4" (
    report_week text,
    week_id text,
    source text,
    metric text,
    facility text,
    outcome text,
    station_runs bigint,
    archived_runs bigint,
    samples bigint,
    minimum double precision,
    q1 double precision,
    median double precision,
    q3 double precision,
    maximum double precision,
    latest_test_at timestamp with time zone,
    histogram jsonb,
    stages jsonb
);


ALTER TABLE g548."G548ThermalWeekly_2026q4" OWNER TO tesla_product;

--
-- Name: G548Yield; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548Yield" (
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
    skus text
)
PARTITION BY RANGE (week_start);


ALTER TABLE g548."G548Yield" OWNER TO tesla_product;

--
-- Name: G548Yield_2026q4; Type: TABLE; Schema: g548; Owner: tesla_product
--

CREATE TABLE g548."G548Yield_2026q4" (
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
    skus text
);


ALTER TABLE g548."G548Yield_2026q4" OWNER TO tesla_product;

--
-- Name: source_batch; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.source_batch (
    batch_id bigint NOT NULL,
    dataset text NOT NULL,
    scope text NOT NULL,
    fingerprint text NOT NULL
);


ALTER TABLE g548_analytics.source_batch OWNER TO tesla_product;

--
-- Name: current_batch; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_batch AS
 SELECT DISTINCT ON (b.dataset, b.scope) b.batch_id,
    b.dataset,
    b.scope,
    b.fingerprint,
    v.observed_at,
    v.origin
   FROM (g548_analytics.source_batch b
     JOIN databricks_backup.versions v USING (dataset, scope, fingerprint))
  ORDER BY b.dataset, b.scope, v.observed_at DESC, v.copied_at DESC, b.fingerprint;


ALTER VIEW g548_analytics.current_batch OWNER TO tesla_product;

--
-- Name: hbm_error; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.hbm_error (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    ecid text
);


ALTER TABLE g548_analytics.hbm_error OWNER TO tesla_product;

--
-- Name: test_observation; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.test_observation (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    final_bin_ec text
);


ALTER TABLE g548_analytics.test_observation OWNER TO tesla_product;

--
-- Name: current_hbm_error; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_hbm_error AS
 SELECT b.scope,
    b.observed_at,
    (b.origin -> 'tables'::text) AS source_tables,
    o.batch_id,
    o.source_row,
    o.device_name,
    o.product,
    o.facility,
    o.station,
    o.serial_num,
    o.log_path,
    o.outer_zip,
    o.remote_zip_path,
    o.member_chain,
    o.mle_crc32,
    o.start_datetime_raw,
    o.end_datetime_raw,
    o.start_time_us,
    o.end_time_us,
    o.mods_run,
    o.gpu_name,
    o.dielet,
    o.test_name,
    o.virtual_test_name,
    o.checkpoint,
    o.background_test_num,
    o.time_offset,
    o.test_stage_mode,
    o.final_bin,
    o.final_bin_desc,
    o.final_bin_ec,
    h.error_type,
    h.hbm_site,
    h.hbm_channel,
    h.stack_id,
    h.hbm_partition,
    h.subpartition,
    h.pseudo_channel,
    h.bank,
    h.error_row,
    h.error_col,
    h.beat,
    h.failing_columns,
    h.ecc_source,
    h.fb_error,
    h.fb_vendor,
    h.def,
    h.ecid
   FROM ((g548_analytics.current_batch b
     JOIN g548_analytics.test_observation o USING (batch_id))
     JOIN g548_analytics.hbm_error h USING (batch_id, source_row));


ALTER VIEW g548_analytics.current_hbm_error OWNER TO tesla_product;

--
-- Name: nvlink_failure; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.nvlink_failure (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    maximum double precision
);


ALTER TABLE g548_analytics.nvlink_failure OWNER TO tesla_product;

--
-- Name: current_nvlink_failure; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_nvlink_failure AS
 SELECT f.batch_id,
    f.source_row,
    f.facility,
    f.test_at_us,
    f.errorcode,
    f.lane,
    f.ber,
    f.threshold,
    f.matched_logs,
    f.minimum,
    f.q1,
    f.median,
    f.q3,
    f.maximum,
    b.scope,
    b.observed_at
   FROM (g548_analytics.nvlink_failure f
     JOIN g548_analytics.current_batch b USING (batch_id));


ALTER VIEW g548_analytics.current_nvlink_failure OWNER TO tesla_product;

--
-- Name: planning_yield; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.planning_yield (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    created_on text
);


ALTER TABLE g548_analytics.planning_yield OWNER TO tesla_product;

--
-- Name: current_planning_yield; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_planning_yield AS
 SELECT y.batch_id,
    y.source_row,
    y.sku,
    y.site,
    y.process,
    y.sub_process,
    y.effective_from,
    y.effective_to,
    y.publish_date,
    y.fpy,
    y.apy,
    y.lpy,
    y.flag,
    y.id,
    y.uid,
    y.created_on,
    b.observed_at
   FROM (g548_analytics.planning_yield y
     JOIN g548_analytics.current_batch b USING (batch_id));


ALTER VIEW g548_analytics.current_planning_yield OWNER TO tesla_product;

--
-- Name: station_yield; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.station_yield (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    skus text
);


ALTER TABLE g548_analytics.station_yield OWNER TO tesla_product;

--
-- Name: current_station_yield; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_station_yield AS
 SELECT y.batch_id,
    y.source_row,
    y.week_start,
    y.facility,
    y.station,
    y.station_types,
    y.cohorts,
    y.held_cohorts,
    y.inputs,
    y.first_fails,
    y.adjusted_fails,
    y.final_fails,
    y.skus,
    (((y.inputs - y.first_fails))::numeric / (NULLIF(y.inputs, 0))::numeric) AS fpy,
    (((y.inputs - y.adjusted_fails))::numeric / (NULLIF(y.inputs, 0))::numeric) AS apy,
    (((y.inputs - y.final_fails))::numeric / (NULLIF(y.inputs, 0))::numeric) AS lpy,
    b.observed_at
   FROM (g548_analytics.station_yield y
     JOIN g548_analytics.current_batch b USING (batch_id));


ALTER VIEW g548_analytics.current_station_yield OWNER TO tesla_product;

--
-- Name: test_distribution; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.test_distribution (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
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
    latest_test_us bigint
);


ALTER TABLE g548_analytics.test_distribution OWNER TO tesla_product;

--
-- Name: current_test_distribution; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_test_distribution AS
 SELECT d.batch_id,
    d.source_row,
    d.period_start,
    d.metric,
    d.facility,
    d.outcome,
    d.station_runs,
    d.samples,
    d.minimum,
    d.q1,
    d.median,
    d.q3,
    d.maximum,
    d.latest_test_us,
    b.dataset,
    b.scope,
    b.observed_at
   FROM (g548_analytics.test_distribution d
     JOIN g548_analytics.current_batch b USING (batch_id));


ALTER VIEW g548_analytics.current_test_distribution OWNER TO tesla_product;

--
-- Name: test_measurement; Type: TABLE; Schema: g548_analytics; Owner: tesla_product
--

CREATE TABLE g548_analytics.test_measurement (
    batch_id bigint NOT NULL,
    source_row bigint NOT NULL,
    metric text NOT NULL,
    unit text NOT NULL,
    value double precision NOT NULL
);


ALTER TABLE g548_analytics.test_measurement OWNER TO tesla_product;

--
-- Name: current_test_measurement; Type: VIEW; Schema: g548_analytics; Owner: tesla_product
--

CREATE VIEW g548_analytics.current_test_measurement AS
 SELECT b.dataset,
    b.scope,
    b.observed_at,
    (b.origin -> 'tables'::text) AS source_tables,
    o.batch_id,
    o.source_row,
    o.device_name,
    o.product,
    o.facility,
    o.station,
    o.serial_num,
    o.log_path,
    o.outer_zip,
    o.remote_zip_path,
    o.member_chain,
    o.mle_crc32,
    o.start_datetime_raw,
    o.end_datetime_raw,
    o.start_time_us,
    o.end_time_us,
    o.mods_run,
    o.gpu_name,
    o.dielet,
    o.test_name,
    o.virtual_test_name,
    o.checkpoint,
    o.background_test_num,
    o.time_offset,
    o.test_stage_mode,
    o.final_bin,
    o.final_bin_desc,
    o.final_bin_ec,
    m.metric,
    m.unit,
    m.value
   FROM ((g548_analytics.current_batch b
     JOIN g548_analytics.test_observation o USING (batch_id))
     JOIN g548_analytics.test_measurement m USING (batch_id, source_row));


ALTER VIEW g548_analytics.current_test_measurement OWNER TO tesla_product;

--
-- Name: source_batch_batch_id_seq; Type: SEQUENCE; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE g548_analytics.source_batch ALTER COLUMN batch_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME g548_analytics.source_batch_batch_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: G548NvlinkBer; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548NvlinkBer" (
    "DEVICE_NAME" text,
    "ECID" text,
    "TEST_PROGRAM" text,
    "TEST_STAGE" text,
    "TEST_STAGE_MODE" text,
    "TEST_SITE" text,
    "PRODUCT" text,
    "SERIAL_NUM" text,
    "FACILITY" text,
    "FINAL_BIN" text,
    "FINAL_BIN_DESC" text,
    "LOG_PATH" text,
    "START_DATETIME" text,
    "END_DATETIME" text,
    "PDI" text,
    "BIN_RESULT" text,
    "GPUNAME" text,
    "BDF" text,
    "MODS_RUN" text,
    "PREVTESTSEQ" text,
    "TESTER_NAME" text,
    "WORK_ORDER" text,
    "BUILD_REQUEST" text,
    "ProdSN" text,
    "TEST_MONTH" date,
    "PUBLISH_DATE" text,
    "LINK" text,
    "NODE" text,
    "NVLINKERRORCOUNTERINFO_FEC_BLER_1" text,
    "NVLINKERRORCOUNTERINFO_FEC_BLER_1_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER0" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER0_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER1" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER1_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_TOTAL_BER" text,
    "NVLINKERRORCOUNTERINFO_RAW_TOTAL_BER_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_CORRECTED_BITS" text,
    "NVLINKERRORCOUNTERINFO_ECC_DEC_FAILED" text,
    "RS_FEC_NON_ZERO_INDEX" integer,
    "NVLINKERRORCOUNTERINFO_ELAPSEDTIMESEC" text,
    "ONEDIAG" text,
    "LOG_TIMESTAMP" text,
    "SFC_TESTER_NAME" text,
    "CHARPARSE" text,
    "NVLINKERRORCOUNTERINFO_ECC_DEC_FAILED_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_CORRECTED_BITS_THRESHOLD" text
)
PARTITION BY RANGE ("TEST_MONTH");


ALTER TABLE g548_raw."G548NvlinkBer" OWNER TO tesla_product;

--
-- Name: G548NvlinkBer_2026q4; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548NvlinkBer_2026q4" (
    "DEVICE_NAME" text,
    "ECID" text,
    "TEST_PROGRAM" text,
    "TEST_STAGE" text,
    "TEST_STAGE_MODE" text,
    "TEST_SITE" text,
    "PRODUCT" text,
    "SERIAL_NUM" text,
    "FACILITY" text,
    "FINAL_BIN" text,
    "FINAL_BIN_DESC" text,
    "LOG_PATH" text,
    "START_DATETIME" text,
    "END_DATETIME" text,
    "PDI" text,
    "BIN_RESULT" text,
    "GPUNAME" text,
    "BDF" text,
    "MODS_RUN" text,
    "PREVTESTSEQ" text,
    "TESTER_NAME" text,
    "WORK_ORDER" text,
    "BUILD_REQUEST" text,
    "ProdSN" text,
    "TEST_MONTH" date,
    "PUBLISH_DATE" text,
    "LINK" text,
    "NODE" text,
    "NVLINKERRORCOUNTERINFO_FEC_BLER_1" text,
    "NVLINKERRORCOUNTERINFO_FEC_BLER_1_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER0" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER0_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER1" text,
    "NVLINKERRORCOUNTERINFO_RAW_LANE_BER1_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_TOTAL_BER" text,
    "NVLINKERRORCOUNTERINFO_RAW_TOTAL_BER_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_CORRECTED_BITS" text,
    "NVLINKERRORCOUNTERINFO_ECC_DEC_FAILED" text,
    "RS_FEC_NON_ZERO_INDEX" integer,
    "NVLINKERRORCOUNTERINFO_ELAPSEDTIMESEC" text,
    "ONEDIAG" text,
    "LOG_TIMESTAMP" text,
    "SFC_TESTER_NAME" text,
    "CHARPARSE" text,
    "NVLINKERRORCOUNTERINFO_ECC_DEC_FAILED_THRESHOLD" text,
    "NVLINKERRORCOUNTERINFO_RAW_CORRECTED_BITS_THRESHOLD" text
);


ALTER TABLE g548_raw."G548NvlinkBer_2026q4" OWNER TO tesla_product;

--
-- Name: G548PcbMaterial; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PcbMaterial" (
    nvsn text,
    machine text,
    start_time timestamp with time zone,
    comp_pn text,
    scomp_pn text,
    comp_type text,
    datecode text,
    lot text,
    vendor text,
    location text,
    qty integer,
    nvpn text,
    comp_sn text,
    mfg_pn text,
    mfg_sn text,
    comp_csn text,
    planning_nvpn text,
    coo text,
    comp_cpn text,
    flag_name_material text,
    cm text,
    year text,
    month text,
    indextime1 timestamp with time zone,
    indextime2 timestamp with time zone,
    indextime3 timestamp with time zone,
    source_file_path text,
    source_file_modified_at timestamp with time zone,
    source_file_size_bytes bigint,
    bronze_load_timestamp timestamp with time zone,
    bronze_batch_id text,
    bronze_micro_batch_id integer,
    created_at timestamp with time zone,
    modified_at timestamp with time zone,
    etl_id text,
    filename text,
    unique_key text
)
PARTITION BY RANGE (start_time);


ALTER TABLE g548_raw."G548PcbMaterial" OWNER TO tesla_product;

--
-- Name: G548PcbMaterial_2026q4; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PcbMaterial_2026q4" (
    nvsn text,
    machine text,
    start_time timestamp with time zone,
    comp_pn text,
    scomp_pn text,
    comp_type text,
    datecode text,
    lot text,
    vendor text,
    location text,
    qty integer,
    nvpn text,
    comp_sn text,
    mfg_pn text,
    mfg_sn text,
    comp_csn text,
    planning_nvpn text,
    coo text,
    comp_cpn text,
    flag_name_material text,
    cm text,
    year text,
    month text,
    indextime1 timestamp with time zone,
    indextime2 timestamp with time zone,
    indextime3 timestamp with time zone,
    source_file_path text,
    source_file_modified_at timestamp with time zone,
    source_file_size_bytes bigint,
    bronze_load_timestamp timestamp with time zone,
    bronze_batch_id text,
    bronze_micro_batch_id integer,
    created_at timestamp with time zone,
    modified_at timestamp with time zone,
    etl_id text,
    filename text,
    unique_key text
);


ALTER TABLE g548_raw."G548PcbMaterial_2026q4" OWNER TO tesla_product;

--
-- Name: G548PlanningYieldSource; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PlanningYieldSource" (
    "UID" text,
    adjusted_pass_yield numeric(20,4),
    begin_eff_week timestamp with time zone,
    cm_site_name text,
    created_at timestamp with time zone,
    created_on timestamp with time zone,
    end_eff_week timestamp with time zone,
    filename text,
    first_pass_yield numeric(20,4),
    last_pass_yield numeric(20,4),
    process text,
    product_group text,
    sku text,
    sub_process text,
    pdmt_last_update_date timestamp with time zone,
    flag text,
    run_id integer,
    publish_date date,
    publish_timestamp timestamp with time zone,
    consumption_status text,
    consumption_timestamp timestamp with time zone,
    consumption_attempts integer,
    last_error_message text,
    "ID" bigint
)
PARTITION BY RANGE (publish_date);


ALTER TABLE g548_raw."G548PlanningYieldSource" OWNER TO tesla_product;

--
-- Name: G548PlanningYieldSource_2026q2; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PlanningYieldSource_2026q2" (
    "UID" text,
    adjusted_pass_yield numeric(20,4),
    begin_eff_week timestamp with time zone,
    cm_site_name text,
    created_at timestamp with time zone,
    created_on timestamp with time zone,
    end_eff_week timestamp with time zone,
    filename text,
    first_pass_yield numeric(20,4),
    last_pass_yield numeric(20,4),
    process text,
    product_group text,
    sku text,
    sub_process text,
    pdmt_last_update_date timestamp with time zone,
    flag text,
    run_id integer,
    publish_date date,
    publish_timestamp timestamp with time zone,
    consumption_status text,
    consumption_timestamp timestamp with time zone,
    consumption_attempts integer,
    last_error_message text,
    "ID" bigint
);


ALTER TABLE g548_raw."G548PlanningYieldSource_2026q2" OWNER TO tesla_product;

--
-- Name: G548PlanningYieldSource_2026q3; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PlanningYieldSource_2026q3" (
    "UID" text,
    adjusted_pass_yield numeric(20,4),
    begin_eff_week timestamp with time zone,
    cm_site_name text,
    created_at timestamp with time zone,
    created_on timestamp with time zone,
    end_eff_week timestamp with time zone,
    filename text,
    first_pass_yield numeric(20,4),
    last_pass_yield numeric(20,4),
    process text,
    product_group text,
    sku text,
    sub_process text,
    pdmt_last_update_date timestamp with time zone,
    flag text,
    run_id integer,
    publish_date date,
    publish_timestamp timestamp with time zone,
    consumption_status text,
    consumption_timestamp timestamp with time zone,
    consumption_attempts integer,
    last_error_message text,
    "ID" bigint
);


ALTER TABLE g548_raw."G548PlanningYieldSource_2026q3" OWNER TO tesla_product;

--
-- Name: G548PlanningYieldSource_2026q4; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548PlanningYieldSource_2026q4" (
    "UID" text,
    adjusted_pass_yield numeric(20,4),
    begin_eff_week timestamp with time zone,
    cm_site_name text,
    created_at timestamp with time zone,
    created_on timestamp with time zone,
    end_eff_week timestamp with time zone,
    filename text,
    first_pass_yield numeric(20,4),
    last_pass_yield numeric(20,4),
    process text,
    product_group text,
    sku text,
    sub_process text,
    pdmt_last_update_date timestamp with time zone,
    flag text,
    run_id integer,
    publish_date date,
    publish_timestamp timestamp with time zone,
    consumption_status text,
    consumption_timestamp timestamp with time zone,
    consumption_attempts integer,
    last_error_message text,
    "ID" bigint
);


ALTER TABLE g548_raw."G548PlanningYieldSource_2026q4" OWNER TO tesla_product;

--
-- Name: G548SfcProcess; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548SfcProcess" (
    nvsn text,
    nvpn text,
    line_name text,
    stationid text,
    station text,
    station_type text,
    station_name text,
    start_time timestamp with time zone,
    end_time timestamp with time zone,
    result text,
    empid text,
    errorcode text,
    errorcode_description text,
    other_sn text,
    ecid text,
    diag text,
    bios text,
    interposer text,
    bin text,
    wo text,
    nvpbr text,
    test_log_name text,
    da text,
    eco text,
    dispositioncode text,
    build_phase text,
    mfg_pn text,
    mfg_sn text,
    flag_name text,
    planning_nvpn text,
    filename text,
    created_at timestamp with time zone,
    modified_at timestamp with time zone,
    etl_id text,
    etl_start_date timestamp with time zone,
    etl_end_date timestamp with time zone,
    cm text,
    month text,
    year text,
    indextime1 timestamp with time zone,
    indextime2 timestamp with time zone,
    indextime3 timestamp with time zone,
    key text,
    nvsn_mfgsn text,
    facility_name text,
    iter_asc bigint,
    iter_desc bigint,
    iter_wo_asc bigint,
    iter_wo_desc bigint
)
PARTITION BY RANGE (start_time);


ALTER TABLE g548_raw."G548SfcProcess" OWNER TO tesla_product;

--
-- Name: G548SfcProcess_2026q4; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548SfcProcess_2026q4" (
    nvsn text,
    nvpn text,
    line_name text,
    stationid text,
    station text,
    station_type text,
    station_name text,
    start_time timestamp with time zone,
    end_time timestamp with time zone,
    result text,
    empid text,
    errorcode text,
    errorcode_description text,
    other_sn text,
    ecid text,
    diag text,
    bios text,
    interposer text,
    bin text,
    wo text,
    nvpbr text,
    test_log_name text,
    da text,
    eco text,
    dispositioncode text,
    build_phase text,
    mfg_pn text,
    mfg_sn text,
    flag_name text,
    planning_nvpn text,
    filename text,
    created_at timestamp with time zone,
    modified_at timestamp with time zone,
    etl_id text,
    etl_start_date timestamp with time zone,
    etl_end_date timestamp with time zone,
    cm text,
    month text,
    year text,
    indextime1 timestamp with time zone,
    indextime2 timestamp with time zone,
    indextime3 timestamp with time zone,
    key text,
    nvsn_mfgsn text,
    facility_name text,
    iter_asc bigint,
    iter_desc bigint,
    iter_wo_asc bigint,
    iter_wo_desc bigint
);


ALTER TABLE g548_raw."G548SfcProcess_2026q4" OWNER TO tesla_product;

--
-- Name: G548Thermal; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548Thermal" (
    "DEVICE_NAME" text,
    "PRODUCT" text,
    "SERIAL_NUM" text,
    "ECID" jsonb,
    "START_DATETIME" timestamp with time zone,
    "END_DATETIME" timestamp with time zone,
    "TEST_STAGE_MODE" text,
    "TEST_SITE" text,
    "FACILITY" text,
    "FINAL_BIN" text,
    "FINAL_BIN_DESC" text,
    "PDI" text,
    "BUILD_REQUEST" text,
    "TESTER_NAME" text,
    "TEST_PROGRAM" text,
    "LOG_PATH" text,
    time_offset text,
    mods_run text,
    test text,
    checkpoint text,
    "BgTestNum" text,
    gpuname text,
    virtual_test_name text,
    "GPU_AVG_FinalPower_mW" double precision,
    "GPU_AVG_FinalR_C_mW" double precision,
    "GPU_AVG_FinalTemp_C" double precision,
    "GPU_AVG_IdlePower_mW" double precision,
    "GPU_AVG_IdleTemp_C" double precision,
    "GPU_AVG_MaxR_C_mW" double precision,
    "GPU_AVG_MinR_C_mW" double precision,
    "GPU_OFFSET_MAX_FinalPower_mW" double precision,
    "GPU_OFFSET_MAX_FinalR_C_mW" double precision,
    "GPU_OFFSET_MAX_FinalTemp_C" double precision,
    "GPU_OFFSET_MAX_IdlePower_mW" double precision,
    "GPU_OFFSET_MAX_IdleTemp_C" double precision,
    "GPU_OFFSET_MAX_MaxR_C_mW" double precision,
    "GPU_OFFSET_MAX_MinR_C_mW" double precision,
    "MEM_MAX_FinalPower_mW" double precision,
    "MEM_MAX_FinalR_C_mW" double precision,
    "MEM_MAX_FinalTemp_C" double precision,
    "MEM_MAX_IdlePower_mW" double precision,
    "MEM_MAX_IdleTemp_C" double precision,
    "MEM_MAX_MaxR_C_mW" double precision,
    "MEM_MAX_MinR_C_mW" double precision,
    test_month date,
    publish_date text,
    log_timestamp bigint,
    "TpcMasks" text,
    "TpcCount" integer,
    "CalculatedHotSpotOffset" text,
    "MaxHotSpotOffset" text,
    "ThermalHotspotSummary" text,
    "FlowSensor_Flow_Rate" text,
    "FlowSensor_Inlet_Temp" text,
    "PUBLISH_DATE_CORE" text
)
PARTITION BY RANGE ("START_DATETIME");


ALTER TABLE g548_raw."G548Thermal" OWNER TO tesla_product;

--
-- Name: G548Thermal_2026q4; Type: TABLE; Schema: g548_raw; Owner: tesla_product
--

CREATE TABLE g548_raw."G548Thermal_2026q4" (
    "DEVICE_NAME" text,
    "PRODUCT" text,
    "SERIAL_NUM" text,
    "ECID" jsonb,
    "START_DATETIME" timestamp with time zone,
    "END_DATETIME" timestamp with time zone,
    "TEST_STAGE_MODE" text,
    "TEST_SITE" text,
    "FACILITY" text,
    "FINAL_BIN" text,
    "FINAL_BIN_DESC" text,
    "PDI" text,
    "BUILD_REQUEST" text,
    "TESTER_NAME" text,
    "TEST_PROGRAM" text,
    "LOG_PATH" text,
    time_offset text,
    mods_run text,
    test text,
    checkpoint text,
    "BgTestNum" text,
    gpuname text,
    virtual_test_name text,
    "GPU_AVG_FinalPower_mW" double precision,
    "GPU_AVG_FinalR_C_mW" double precision,
    "GPU_AVG_FinalTemp_C" double precision,
    "GPU_AVG_IdlePower_mW" double precision,
    "GPU_AVG_IdleTemp_C" double precision,
    "GPU_AVG_MaxR_C_mW" double precision,
    "GPU_AVG_MinR_C_mW" double precision,
    "GPU_OFFSET_MAX_FinalPower_mW" double precision,
    "GPU_OFFSET_MAX_FinalR_C_mW" double precision,
    "GPU_OFFSET_MAX_FinalTemp_C" double precision,
    "GPU_OFFSET_MAX_IdlePower_mW" double precision,
    "GPU_OFFSET_MAX_IdleTemp_C" double precision,
    "GPU_OFFSET_MAX_MaxR_C_mW" double precision,
    "GPU_OFFSET_MAX_MinR_C_mW" double precision,
    "MEM_MAX_FinalPower_mW" double precision,
    "MEM_MAX_FinalR_C_mW" double precision,
    "MEM_MAX_FinalTemp_C" double precision,
    "MEM_MAX_IdlePower_mW" double precision,
    "MEM_MAX_IdleTemp_C" double precision,
    "MEM_MAX_MaxR_C_mW" double precision,
    "MEM_MAX_MinR_C_mW" double precision,
    test_month date,
    publish_date text,
    log_timestamp bigint,
    "TpcMasks" text,
    "TpcCount" integer,
    "CalculatedHotSpotOffset" text,
    "MaxHotSpotOffset" text,
    "ThermalHotspotSummary" text,
    "FlowSensor_Flow_Rate" text,
    "FlowSensor_Inlet_Temp" text,
    "PUBLISH_DATE_CORE" text
);


ALTER TABLE g548_raw."G548Thermal_2026q4" OWNER TO tesla_product;

--
-- Name: latest_snapshot; Type: VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE VIEW g548_weekly.latest_snapshot AS
 SELECT scope AS report_week,
    observed_at AS captured_at,
    fingerprint,
    (records -> 0) AS page
   FROM databricks_backup.latest_versions
  WHERE (dataset = 'g548_weekly_page'::text);


ALTER VIEW g548_weekly.latest_snapshot OWNER TO tesla_product;

--
-- Name: measurement_distribution; Type: MATERIALIZED VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE MATERIALIZED VIEW g548_weekly.measurement_distribution AS
 WITH series AS (
         SELECT s_1.report_week,
            (week.value ->> 'weekId'::text) AS week_id,
            chart.source,
            (week.value -> 'rows'::text) AS rows
           FROM ((g548_weekly.latest_snapshot s_1
             CROSS JOIN ( VALUES ('thermal'::text), ('nvlink-lane-ber'::text)) chart(source))
             CROSS JOIN LATERAL jsonb_array_elements(((s_1.page -> chart.source) -> 'weeks'::text)) week(value))
        UNION ALL
         SELECT s_1.report_week,
            (section.week ->> 'weekId'::text),
            'test-distributions'::text,
            (section.week -> 'rows'::text)
           FROM (g548_weekly.latest_snapshot s_1
             CROSS JOIN LATERAL ( VALUES ((s_1.page -> 'test-distributions'::text)), (((s_1.page -> 'test-distributions'::text) -> 'comparisonWeek'::text))) section(week))
          WHERE (section.week IS NOT NULL)
        )
 SELECT s.report_week,
    s.week_id,
    s.source,
    COALESCE(r.metric, 'nvlink_lane_ber'::text) AS metric,
    r.facility,
    r.outcome,
    r."stationRuns" AS station_runs,
    r."archivedRuns" AS archived_runs,
    r.samples,
    r."values"[1] AS minimum,
    r."values"[2] AS q1,
    r."values"[3] AS median,
    r."values"[4] AS q3,
    r."values"[5] AS maximum,
    r."latestTestAt" AS latest_test_at,
    r.histogram,
    r.stages
   FROM (series s
     CROSS JOIN LATERAL jsonb_to_recordset(s.rows) r(metric text, facility text, outcome text, "stationRuns" bigint, "archivedRuns" bigint, samples bigint, "values" double precision[], "latestTestAt" timestamp with time zone, histogram jsonb, stages jsonb))
  WHERE (((s.source = 'test-distributions'::text) AND (r.metric = 'nvlink'::text)) OR ((s.source <> 'test-distributions'::text) AND (r.facility = ANY (ARRAY['FXHC'::text, 'FXG'::text, 'WIN2'::text, 'FXHT'::text, 'WIDT'::text]))))
  WITH NO DATA;


ALTER MATERIALIZED VIEW g548_weekly.measurement_distribution OWNER TO tesla_product;

--
-- Name: nvlink_series; Type: VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE VIEW g548_weekly.nvlink_series AS
 SELECT s.report_week,
    (week.value ->> 'weekId'::text) AS week_id,
    series.dimension,
    series.detail
   FROM ((g548_weekly.latest_snapshot s
     CROSS JOIN LATERAL jsonb_array_elements(((s.page -> 'nvlink-cross-site'::text) -> 'weeks'::text)) week(value))
     CROSS JOIN LATERAL ( VALUES ('facility'::text,week.value), ('vendor'::text,(week.value -> 'pcbComparison'::text))) series(dimension, detail))
  WHERE (series.detail IS NOT NULL);


ALTER VIEW g548_weekly.nvlink_series OWNER TO tesla_product;

--
-- Name: nvlink_archive_coverage; Type: MATERIALIZED VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE MATERIALIZED VIEW g548_weekly.nvlink_archive_coverage AS
 SELECT s.report_week,
    s.week_id,
    s.dimension,
    r.facility,
    r.supplier AS vendor,
    (s.detail ->> 'partNumber'::text) AS board_part_number,
    r.outcome,
    r.archives
   FROM (g548_weekly.nvlink_series s
     CROSS JOIN LATERAL jsonb_to_recordset((s.detail -> 'coverage'::text)) r(facility text, supplier text, outcome text, archives bigint))
  WHERE (r.facility = ANY (ARRAY['FXHC'::text, 'FXG'::text, 'WIN2'::text, 'FXHT'::text, 'WIDT'::text]))
  WITH NO DATA;


ALTER MATERIALIZED VIEW g548_weekly.nvlink_archive_coverage OWNER TO tesla_product;

--
-- Name: nvlink_failure_log; Type: MATERIALIZED VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE MATERIALIZED VIEW g548_weekly.nvlink_failure_log AS
 SELECT s.report_week,
    (section.week ->> 'weekId'::text) AS week_id,
    r.facility,
    r."testAt" AS test_at,
    r."errorCode" AS error_code,
    r.lane,
    r.ber,
    r.threshold,
    r."matchedLogs" AS matched_logs,
    r."values"[1] AS minimum,
    r."values"[2] AS q1,
    r."values"[3] AS median,
    r."values"[4] AS q3,
    r."values"[5] AS maximum
   FROM ((g548_weekly.latest_snapshot s
     CROSS JOIN LATERAL ( VALUES ((s.page -> 'test-distributions'::text)), (((s.page -> 'test-distributions'::text) -> 'comparisonWeek'::text))) section(week))
     CROSS JOIN LATERAL jsonb_to_recordset(((section.week -> 'nvlinkFailureLog'::text) -> 'rows'::text)) r(facility text, "testAt" timestamp with time zone, "errorCode" text, lane integer, ber double precision, threshold double precision, "matchedLogs" bigint, "values" double precision[]))
  WHERE (r.facility = ANY (ARRAY['FXHC'::text, 'FXG'::text, 'WIN2'::text, 'FXHT'::text, 'WIDT'::text]))
  WITH NO DATA;


ALTER MATERIALIZED VIEW g548_weekly.nvlink_failure_log OWNER TO tesla_product;

--
-- Name: nvlink_link_ber; Type: MATERIALIZED VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE MATERIALIZED VIEW g548_weekly.nvlink_link_ber AS
 SELECT s.report_week,
    s.week_id,
    s.dimension,
    r.facility,
    r.supplier AS vendor,
    (s.detail ->> 'partNumber'::text) AS board_part_number,
    r.outcome,
    r.gpu,
    r.link,
    r.metric,
    r.samples,
    r."values"[1] AS minimum,
    r."values"[2] AS q1,
    r."values"[3] AS median,
    r."values"[4] AS q3,
    r."values"[5] AS maximum,
    r."recordedLimits" AS recorded_limits,
    r."samplesWithLimit" AS samples_with_limit,
    r."aboveRecordedLimit" AS above_recorded_limit
   FROM (g548_weekly.nvlink_series s
     CROSS JOIN LATERAL jsonb_to_recordset((s.detail -> 'rows'::text)) r(facility text, supplier text, outcome text, gpu integer, link integer, metric text, samples bigint, "values" double precision[], "recordedLimits" double precision[], "samplesWithLimit" bigint, "aboveRecordedLimit" bigint))
  WHERE ((r.gpu = ANY (ARRAY[0, 1])) AND ((r.link >= 0) AND (r.link <= 17)) AND ((r.facility = ANY (ARRAY['FXHC'::text, 'FXG'::text, 'WIN2'::text, 'FXHT'::text, 'WIDT'::text])) OR (r.supplier = ANY (ARRAY['UMT'::text, 'VGT'::text]))))
  WITH NO DATA;


ALTER MATERIALIZED VIEW g548_weekly.nvlink_link_ber OWNER TO tesla_product;

--
-- Name: report_status; Type: VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE VIEW g548_weekly.report_status AS
 SELECT report_week,
    captured_at,
    fingerprint,
    ((page -> 'yield'::text) ->> 'timeZone'::text) AS time_zone,
    (((page -> 'yield'::text) -> 'production'::text) ->> 'mode'::text) AS yield_source_mode,
    ((page -> 'test-distributions'::text) ->> 'mode'::text) AS distribution_source_mode,
    ((((page -> 'yield'::text) -> 'production'::text) ->> 'heldCohorts'::text))::bigint AS held_cohorts,
    ((page ->> 'published_at'::text))::timestamp with time zone AS hourly_published_at
   FROM g548_weekly.latest_snapshot;


ALTER VIEW g548_weekly.report_status OWNER TO tesla_product;

--
-- Name: station_yield; Type: MATERIALIZED VIEW; Schema: g548_weekly; Owner: tesla_product
--

CREATE MATERIALIZED VIEW g548_weekly.station_yield AS
 WITH segments AS (
         SELECT s_1.report_week,
            s_1.report_week AS week_id,
            'selected_week'::text AS display_scope,
            (facility.value ->> 'code'::text) AS facility,
            (facility.value -> 'stations'::text) AS rows
           FROM (g548_weekly.latest_snapshot s_1
             CROSS JOIN LATERAL jsonb_array_elements((((s_1.page -> 'yield'::text) -> 'production'::text) -> 'facilities'::text)) facility(value))
        UNION ALL
         SELECT s_1.report_week,
            (week.value ->> 'weekId'::text),
            'eight_week_trend'::text,
            NULL::text,
            (week.value -> 'rows'::text)
           FROM ((g548_weekly.latest_snapshot s_1
             CROSS JOIN LATERAL jsonb_each((s_1.page -> 'yield_trends'::text)) trend(station, report))
             CROSS JOIN LATERAL jsonb_array_elements((trend.report -> 'weeks'::text)) week(value))
        )
 SELECT s.report_week,
    s.week_id,
    s.display_scope,
    COALESCE(s.facility, r.facility) AS facility,
    r.station,
    r."stationTypes" AS station_types,
    r.skus,
    r.cohorts,
    r.inputs,
    r."firstFailures" AS first_failures,
    r."adjustedFailures" AS adjusted_failures,
    r."finalFailures" AS final_failures,
    r.fpy,
    r.apy,
    r.lpy
   FROM (segments s
     CROSS JOIN LATERAL jsonb_to_recordset(s.rows) r(facility text, station text, "stationTypes" text, skus text, cohorts bigint, inputs bigint, "firstFailures" bigint, "adjustedFailures" bigint, "finalFailures" bigint, fpy double precision, apy double precision, lpy double precision))
  WHERE ((COALESCE(s.facility, r.facility) = ANY (ARRAY['FXHC'::text, 'FXG'::text, 'WIN2'::text, 'FXHT'::text, 'WIDT'::text])) AND (r.station = ANY (ARRAY['AST'::text, 'FLA'::text, 'FCT'::text, 'FC2'::text, 'IOT'::text, 'IST'::text, 'FPF'::text, 'NVL'::text])))
  WITH NO DATA;


ALTER MATERIALIZED VIEW g548_weekly.station_yield OWNER TO tesla_product;

--
-- Name: G548NvlinkCoverage_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548NvlinkCoverage" ATTACH PARTITION g548."G548NvlinkCoverage_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548NvlinkFailureSummary_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548NvlinkFailureSummary" ATTACH PARTITION g548."G548NvlinkFailureSummary_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548NvlinkLaneWeekly_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548NvlinkLaneWeekly" ATTACH PARTITION g548."G548NvlinkLaneWeekly_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548NvlinkWeekly_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548NvlinkWeekly" ATTACH PARTITION g548."G548NvlinkWeekly_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548ThermalWeekly_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548ThermalWeekly" ATTACH PARTITION g548."G548ThermalWeekly_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548Yield_2026q4; Type: TABLE ATTACH; Schema: g548; Owner: tesla_product
--

ALTER TABLE ONLY g548."G548Yield" ATTACH PARTITION g548."G548Yield_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548NvlinkBer_2026q4; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548NvlinkBer" ATTACH PARTITION g548_raw."G548NvlinkBer_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548PcbMaterial_2026q4; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548PcbMaterial" ATTACH PARTITION g548_raw."G548PcbMaterial_2026q4" FOR VALUES FROM ('2026-10-01 00:00:00+08') TO ('2027-01-01 00:00:00+08');


--
-- Name: G548PlanningYieldSource_2026q2; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548PlanningYieldSource" ATTACH PARTITION g548_raw."G548PlanningYieldSource_2026q2" FOR VALUES FROM ('2026-04-01') TO ('2026-07-01');


--
-- Name: G548PlanningYieldSource_2026q3; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548PlanningYieldSource" ATTACH PARTITION g548_raw."G548PlanningYieldSource_2026q3" FOR VALUES FROM ('2026-07-01') TO ('2026-10-01');


--
-- Name: G548PlanningYieldSource_2026q4; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548PlanningYieldSource" ATTACH PARTITION g548_raw."G548PlanningYieldSource_2026q4" FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


--
-- Name: G548SfcProcess_2026q4; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548SfcProcess" ATTACH PARTITION g548_raw."G548SfcProcess_2026q4" FOR VALUES FROM ('2026-10-01 00:00:00+08') TO ('2027-01-01 00:00:00+08');


--
-- Name: G548Thermal_2026q4; Type: TABLE ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER TABLE ONLY g548_raw."G548Thermal" ATTACH PARTITION g548_raw."G548Thermal_2026q4" FOR VALUES FROM ('2026-10-01 00:00:00+08') TO ('2027-01-01 00:00:00+08');


--
-- Name: g548_source_version source_version_pkey; Type: CONSTRAINT; Schema: databricks_backup; Owner: tesla_product
--

ALTER TABLE ONLY databricks_backup.g548_source_version
    ADD CONSTRAINT source_version_pkey PRIMARY KEY (dataset, scope, fingerprint);


--
-- Name: versions versions_pkey; Type: CONSTRAINT; Schema: databricks_backup; Owner: tesla_product
--

ALTER TABLE ONLY databricks_backup.versions
    ADD CONSTRAINT versions_pkey PRIMARY KEY (dataset, scope, fingerprint);


--
-- Name: hbm_error hbm_error_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.hbm_error
    ADD CONSTRAINT hbm_error_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: nvlink_failure nvlink_failure_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.nvlink_failure
    ADD CONSTRAINT nvlink_failure_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: planning_yield planning_yield_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.planning_yield
    ADD CONSTRAINT planning_yield_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: source_batch source_batch_dataset_scope_fingerprint_key; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.source_batch
    ADD CONSTRAINT source_batch_dataset_scope_fingerprint_key UNIQUE (dataset, scope, fingerprint);


--
-- Name: source_batch source_batch_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.source_batch
    ADD CONSTRAINT source_batch_pkey PRIMARY KEY (batch_id);


--
-- Name: station_yield station_yield_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.station_yield
    ADD CONSTRAINT station_yield_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: test_distribution test_distribution_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_distribution
    ADD CONSTRAINT test_distribution_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: test_measurement test_measurement_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_measurement
    ADD CONSTRAINT test_measurement_pkey PRIMARY KEY (batch_id, source_row, metric);


--
-- Name: test_observation test_observation_pkey; Type: CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_observation
    ADD CONSTRAINT test_observation_pkey PRIMARY KEY (batch_id, source_row);


--
-- Name: source_version_dataset_scope_observed_at_copied_at_fingerpr_idx; Type: INDEX; Schema: databricks_backup; Owner: tesla_product
--

CREATE INDEX source_version_dataset_scope_observed_at_copied_at_fingerpr_idx ON databricks_backup.g548_source_version USING btree (dataset, scope, observed_at DESC, copied_at DESC, fingerprint);


--
-- Name: versions_latest; Type: INDEX; Schema: databricks_backup; Owner: tesla_product
--

CREATE INDEX versions_latest ON databricks_backup.versions USING btree (dataset, scope, observed_at DESC, copied_at DESC, fingerprint);


--
-- Name: G548Yield_week_start_facility_station_idx; Type: INDEX; Schema: g548; Owner: tesla_product
--

CREATE INDEX "G548Yield_week_start_facility_station_idx" ON ONLY g548."G548Yield" USING btree (week_start, facility, station);


--
-- Name: G548Yield_2026q4_week_start_facility_station_idx; Type: INDEX; Schema: g548; Owner: tesla_product
--

CREATE INDEX "G548Yield_2026q4_week_start_facility_station_idx" ON g548."G548Yield_2026q4" USING btree (week_start, facility, station);


--
-- Name: g548_test_observation_log_path; Type: INDEX; Schema: g548_analytics; Owner: tesla_product
--

CREATE INDEX g548_test_observation_log_path ON g548_analytics.test_observation USING btree (log_path);


--
-- Name: g548_test_observation_product_facility_time; Type: INDEX; Schema: g548_analytics; Owner: tesla_product
--

CREATE INDEX g548_test_observation_product_facility_time ON g548_analytics.test_observation USING btree (product, facility, start_time_us);


--
-- Name: G548Thermal_START_DATETIME_LOG_PATH_mods_run_gpuname_test_idx; Type: INDEX; Schema: g548_raw; Owner: tesla_product
--

CREATE INDEX "G548Thermal_START_DATETIME_LOG_PATH_mods_run_gpuname_test_idx" ON ONLY g548_raw."G548Thermal" USING btree ("START_DATETIME", "LOG_PATH", mods_run, gpuname, test);


--
-- Name: G548Thermal_2026q4_START_DATETIME_LOG_PATH_mods_run_gpuname_idx; Type: INDEX; Schema: g548_raw; Owner: tesla_product
--

CREATE INDEX "G548Thermal_2026q4_START_DATETIME_LOG_PATH_mods_run_gpuname_idx" ON g548_raw."G548Thermal_2026q4" USING btree ("START_DATETIME", "LOG_PATH", mods_run, gpuname, test);


--
-- Name: g548_weekly_distribution_lookup; Type: INDEX; Schema: g548_weekly; Owner: tesla_product
--

CREATE INDEX g548_weekly_distribution_lookup ON g548_weekly.measurement_distribution USING btree (report_week, source, week_id, facility, metric);


--
-- Name: g548_weekly_link_lookup; Type: INDEX; Schema: g548_weekly; Owner: tesla_product
--

CREATE INDEX g548_weekly_link_lookup ON g548_weekly.nvlink_link_ber USING btree (report_week, dimension, week_id, outcome, gpu, link, metric);


--
-- Name: g548_weekly_station_lookup; Type: INDEX; Schema: g548_weekly; Owner: tesla_product
--

CREATE INDEX g548_weekly_station_lookup ON g548_weekly.station_yield USING btree (report_week, week_id, facility, station);


--
-- Name: G548Yield_2026q4_week_start_facility_station_idx; Type: INDEX ATTACH; Schema: g548; Owner: tesla_product
--

ALTER INDEX g548."G548Yield_week_start_facility_station_idx" ATTACH PARTITION g548."G548Yield_2026q4_week_start_facility_station_idx";


--
-- Name: G548Thermal_2026q4_START_DATETIME_LOG_PATH_mods_run_gpuname_idx; Type: INDEX ATTACH; Schema: g548_raw; Owner: tesla_product
--

ALTER INDEX g548_raw."G548Thermal_START_DATETIME_LOG_PATH_mods_run_gpuname_test_idx" ATTACH PARTITION g548_raw."G548Thermal_2026q4_START_DATETIME_LOG_PATH_mods_run_gpuname_idx";


--
-- Name: hbm_error hbm_error_batch_id_source_row_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.hbm_error
    ADD CONSTRAINT hbm_error_batch_id_source_row_fkey FOREIGN KEY (batch_id, source_row) REFERENCES g548_analytics.test_observation(batch_id, source_row);


--
-- Name: nvlink_failure nvlink_failure_batch_id_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.nvlink_failure
    ADD CONSTRAINT nvlink_failure_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES g548_analytics.source_batch(batch_id);


--
-- Name: planning_yield planning_yield_batch_id_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.planning_yield
    ADD CONSTRAINT planning_yield_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES g548_analytics.source_batch(batch_id);


--
-- Name: source_batch source_batch_dataset_scope_fingerprint_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.source_batch
    ADD CONSTRAINT source_batch_dataset_scope_fingerprint_fkey FOREIGN KEY (dataset, scope, fingerprint) REFERENCES databricks_backup.versions(dataset, scope, fingerprint);


--
-- Name: station_yield station_yield_batch_id_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.station_yield
    ADD CONSTRAINT station_yield_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES g548_analytics.source_batch(batch_id);


--
-- Name: test_distribution test_distribution_batch_id_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_distribution
    ADD CONSTRAINT test_distribution_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES g548_analytics.source_batch(batch_id);


--
-- Name: test_measurement test_measurement_batch_id_source_row_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_measurement
    ADD CONSTRAINT test_measurement_batch_id_source_row_fkey FOREIGN KEY (batch_id, source_row) REFERENCES g548_analytics.test_observation(batch_id, source_row);


--
-- Name: test_observation test_observation_batch_id_fkey; Type: FK CONSTRAINT; Schema: g548_analytics; Owner: tesla_product
--

ALTER TABLE ONLY g548_analytics.test_observation
    ADD CONSTRAINT test_observation_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES g548_analytics.source_batch(batch_id);


--
-- Name: SCHEMA databricks_backup; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA databricks_backup TO "TeslaProduct";


--
-- Name: SCHEMA databricks_raw; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA databricks_raw TO "TeslaProduct";


--
-- Name: SCHEMA g548; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA g548 TO "TeslaProduct";


--
-- Name: SCHEMA g548_analytics; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA g548_analytics TO "TeslaProduct";


--
-- Name: SCHEMA g548_raw; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA g548_raw TO "TeslaProduct";


--
-- Name: SCHEMA g548_weekly; Type: ACL; Schema: -; Owner: tesla_product
--

GRANT USAGE ON SCHEMA g548_weekly TO "TeslaProduct";


--
-- Name: TABLE versions; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.versions TO "TeslaProduct";


--
-- Name: TABLE latest_versions; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.latest_versions TO "TeslaProduct";


--
-- Name: TABLE dataset_manifest; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.dataset_manifest TO "TeslaProduct";


--
-- Name: TABLE g548_distribution; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_distribution TO "TeslaProduct";


--
-- Name: TABLE g548_source_version; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_source_version TO "TeslaProduct";


--
-- Name: TABLE g548_latest_source_version; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_latest_source_version TO "TeslaProduct";


--
-- Name: TABLE g548_nvlink_failure; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_nvlink_failure TO "TeslaProduct";


--
-- Name: TABLE g548_planning_yield; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_planning_yield TO "TeslaProduct";


--
-- Name: TABLE g548_station_yield; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.g548_station_yield TO "TeslaProduct";


--
-- Name: TABLE live_query_rows; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.live_query_rows TO "TeslaProduct";


--
-- Name: TABLE source_columns; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.source_columns TO "TeslaProduct";


--
-- Name: TABLE workspace_daily_totals; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_daily_totals TO "TeslaProduct";


--
-- Name: TABLE workspace_facility_product_counts; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_facility_product_counts TO "TeslaProduct";


--
-- Name: TABLE workspace_run_labels; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_run_labels TO "TeslaProduct";


--
-- Name: TABLE workspace_sensor_names; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_sensor_names TO "TeslaProduct";


--
-- Name: TABLE workspace_sensor_test_names; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_sensor_test_names TO "TeslaProduct";


--
-- Name: TABLE workspace_specialized_test_names; Type: ACL; Schema: databricks_backup; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_backup.workspace_specialized_test_names TO "TeslaProduct";


--
-- Name: TABLE source_rows; Type: ACL; Schema: databricks_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_raw.source_rows TO "TeslaProduct";


--
-- Name: TABLE sfc_crt_material; Type: ACL; Schema: databricks_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_raw.sfc_crt_material TO "TeslaProduct";


--
-- Name: TABLE sfc_crt_process_iter; Type: ACL; Schema: databricks_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_raw.sfc_crt_process_iter TO "TeslaProduct";


--
-- Name: TABLE source_manifest; Type: ACL; Schema: databricks_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_raw.source_manifest TO "TeslaProduct";


--
-- Name: TABLE test_yields_history; Type: ACL; Schema: databricks_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE databricks_raw.test_yields_history TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkCoverage"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkCoverage" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkCoverage_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkCoverage_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkFailureSummary"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkFailureSummary" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkFailureSummary_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkFailureSummary_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkLaneWeekly"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkLaneWeekly" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkLaneWeekly_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkLaneWeekly_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkWeekly"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkWeekly" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkWeekly_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548NvlinkWeekly_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548ThermalWeekly"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548ThermalWeekly" TO "TeslaProduct";


--
-- Name: TABLE "G548ThermalWeekly_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548ThermalWeekly_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548Yield"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548Yield" TO "TeslaProduct";


--
-- Name: TABLE "G548Yield_2026q4"; Type: ACL; Schema: g548; Owner: tesla_product
--

GRANT SELECT ON TABLE g548."G548Yield_2026q4" TO "TeslaProduct";


--
-- Name: TABLE source_batch; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.source_batch TO "TeslaProduct";


--
-- Name: TABLE current_batch; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_batch TO "TeslaProduct";


--
-- Name: TABLE hbm_error; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.hbm_error TO "TeslaProduct";


--
-- Name: TABLE test_observation; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.test_observation TO "TeslaProduct";


--
-- Name: TABLE current_hbm_error; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_hbm_error TO "TeslaProduct";


--
-- Name: TABLE nvlink_failure; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.nvlink_failure TO "TeslaProduct";


--
-- Name: TABLE current_nvlink_failure; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_nvlink_failure TO "TeslaProduct";


--
-- Name: TABLE planning_yield; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.planning_yield TO "TeslaProduct";


--
-- Name: TABLE current_planning_yield; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_planning_yield TO "TeslaProduct";


--
-- Name: TABLE station_yield; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.station_yield TO "TeslaProduct";


--
-- Name: TABLE current_station_yield; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_station_yield TO "TeslaProduct";


--
-- Name: TABLE test_distribution; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.test_distribution TO "TeslaProduct";


--
-- Name: TABLE current_test_distribution; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_test_distribution TO "TeslaProduct";


--
-- Name: TABLE test_measurement; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.test_measurement TO "TeslaProduct";


--
-- Name: TABLE current_test_measurement; Type: ACL; Schema: g548_analytics; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_analytics.current_test_measurement TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkBer"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548NvlinkBer" TO "TeslaProduct";


--
-- Name: TABLE "G548NvlinkBer_2026q4"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548NvlinkBer_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548PcbMaterial"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PcbMaterial" TO "TeslaProduct";


--
-- Name: TABLE "G548PcbMaterial_2026q4"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PcbMaterial_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548PlanningYieldSource"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PlanningYieldSource" TO "TeslaProduct";


--
-- Name: TABLE "G548PlanningYieldSource_2026q2"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PlanningYieldSource_2026q2" TO "TeslaProduct";


--
-- Name: TABLE "G548PlanningYieldSource_2026q3"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PlanningYieldSource_2026q3" TO "TeslaProduct";


--
-- Name: TABLE "G548PlanningYieldSource_2026q4"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548PlanningYieldSource_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548SfcProcess"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548SfcProcess" TO "TeslaProduct";


--
-- Name: TABLE "G548SfcProcess_2026q4"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548SfcProcess_2026q4" TO "TeslaProduct";


--
-- Name: TABLE "G548Thermal"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548Thermal" TO "TeslaProduct";


--
-- Name: TABLE "G548Thermal_2026q4"; Type: ACL; Schema: g548_raw; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_raw."G548Thermal_2026q4" TO "TeslaProduct";


--
-- Name: TABLE measurement_distribution; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.measurement_distribution TO "TeslaProduct";


--
-- Name: TABLE nvlink_archive_coverage; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.nvlink_archive_coverage TO "TeslaProduct";


--
-- Name: TABLE nvlink_failure_log; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.nvlink_failure_log TO "TeslaProduct";


--
-- Name: TABLE nvlink_link_ber; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.nvlink_link_ber TO "TeslaProduct";


--
-- Name: TABLE report_status; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.report_status TO "TeslaProduct";


--
-- Name: TABLE station_yield; Type: ACL; Schema: g548_weekly; Owner: tesla_product
--

GRANT SELECT ON TABLE g548_weekly.station_yield TO "TeslaProduct";


--
-- Name: DEFAULT PRIVILEGES FOR TABLES; Type: DEFAULT ACL; Schema: databricks_backup; Owner: tesla_product
--

ALTER DEFAULT PRIVILEGES FOR ROLE tesla_product IN SCHEMA databricks_backup GRANT SELECT ON TABLES TO "TeslaProduct";


--
-- PostgreSQL database dump complete
--

\unrestrict ZTWGZKwkSg1Me9kgzJJDYwee7udVqbCdql6klft8K79GOxhHBrj4IV31ZgVlEFc

