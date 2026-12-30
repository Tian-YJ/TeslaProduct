-- Copy the currently available G548 datasets, keeping source field names and values.
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL TIME ZONE 'Asia/Shanghai';
SELECT pg_advisory_xact_lock(hashtext('g548.product_schema_migration'));
CREATE SCHEMA g548;

CREATE TABLE g548.source_version (LIKE databricks_backup.versions INCLUDING ALL);
INSERT INTO g548.source_version
SELECT * FROM databricks_backup.versions WHERE left(dataset, 5) = 'g548_' OR
      (dataset = 'portal_snapshot' AND scope IN ('daily_distributions','weekly_distributions','yield','hourly_weekly'));

CREATE VIEW g548.latest_source_version AS
SELECT DISTINCT ON (dataset, scope) *
FROM g548.source_version
ORDER BY dataset, scope, observed_at DESC, copied_at DESC, fingerprint;

CREATE FUNCTION g548.iso_week_start(week_id text) RETURNS date
LANGUAGE sql IMMUTABLE STRICT AS $week$
    SELECT anchor - (extract(isodow FROM anchor)::int - 1) + (substr(week_id, 7, 2)::int - 1) * 7
    FROM (SELECT make_date(substr(week_id, 1, 4)::int, 1, 4) AS anchor) day
$week$;

CREATE TABLE g548."G548Yield" (LIKE g548_analytics.station_yield)
    PARTITION BY RANGE (week_start);
ALTER TABLE g548."G548Yield" DROP COLUMN batch_id, DROP COLUMN source_row;
CREATE TABLE g548."G548Yield_2026q4" PARTITION OF g548."G548Yield"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548Yield"
SELECT week_start, facility, station, station_types, cohorts, held_cohorts, inputs, first_fails, adjusted_fails, final_fails, skus FROM g548_analytics.current_station_yield;
CREATE INDEX ON g548."G548Yield" (week_start, facility, station);

CREATE TABLE g548."G548ThermalWeekly" (LIKE g548_weekly.measurement_distribution)
    PARTITION BY RANGE (g548.iso_week_start(week_id));
CREATE TABLE g548."G548ThermalWeekly_2026q4" PARTITION OF g548."G548ThermalWeekly"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548ThermalWeekly" SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'thermal';

CREATE TABLE g548."G548NvlinkLaneWeekly" (LIKE g548_weekly.measurement_distribution)
    PARTITION BY RANGE (g548.iso_week_start(week_id));
CREATE TABLE g548."G548NvlinkLaneWeekly_2026q4" PARTITION OF g548."G548NvlinkLaneWeekly"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548NvlinkLaneWeekly" SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'nvlink-lane-ber';

CREATE TABLE g548."G548NvlinkWeekly" (LIKE g548_weekly.nvlink_link_ber)
    PARTITION BY RANGE (g548.iso_week_start(week_id));
CREATE TABLE g548."G548NvlinkWeekly_2026q4" PARTITION OF g548."G548NvlinkWeekly"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548NvlinkWeekly" SELECT * FROM g548_weekly.nvlink_link_ber ;

CREATE TABLE g548."G548NvlinkCoverage" (LIKE g548_weekly.nvlink_archive_coverage)
    PARTITION BY RANGE (g548.iso_week_start(week_id));
CREATE TABLE g548."G548NvlinkCoverage_2026q4" PARTITION OF g548."G548NvlinkCoverage"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548NvlinkCoverage" SELECT * FROM g548_weekly.nvlink_archive_coverage ;

CREATE TABLE g548."G548NvlinkFailureSummary" (LIKE g548_weekly.nvlink_failure_log)
    PARTITION BY RANGE (g548.iso_week_start(week_id));
CREATE TABLE g548."G548NvlinkFailureSummary_2026q4" PARTITION OF g548."G548NvlinkFailureSummary"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548NvlinkFailureSummary" SELECT * FROM g548_weekly.nvlink_failure_log ;

CREATE TABLE g548."G548SfcProcess" (
    "nvsn" text,
    "nvpn" text,
    "line_name" text,
    "stationid" text,
    "station" text,
    "station_type" text,
    "station_name" text,
    "start_time" timestamptz,
    "end_time" timestamptz,
    "result" text,
    "empid" text,
    "errorcode" text,
    "errorcode_description" text,
    "other_sn" text,
    "ecid" text,
    "diag" text,
    "bios" text,
    "interposer" text,
    "bin" text,
    "wo" text,
    "nvpbr" text,
    "test_log_name" text,
    "da" text,
    "eco" text,
    "dispositioncode" text,
    "build_phase" text,
    "mfg_pn" text,
    "mfg_sn" text,
    "flag_name" text,
    "planning_nvpn" text,
    "filename" text,
    "created_at" timestamptz,
    "modified_at" timestamptz,
    "etl_id" text,
    "etl_start_date" timestamptz,
    "etl_end_date" timestamptz,
    "cm" text,
    "month" text,
    "year" text,
    "indextime1" timestamptz,
    "indextime2" timestamptz,
    "indextime3" timestamptz,
    "key" text,
    "nvsn_mfgsn" text,
    "facility_name" text,
    "iter_asc" bigint,
    "iter_desc" bigint,
    "iter_wo_asc" bigint,
    "iter_wo_desc" bigint
) PARTITION BY RANGE ("start_time");
CREATE TABLE g548."G548SfcProcess_2026q4" PARTITION OF g548."G548SfcProcess"
    FOR VALUES FROM ('2026-10-01 00:00:00+08:00') TO ('2027-01-01 00:00:00+08:00');
INSERT INTO g548."G548SfcProcess"
SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548SfcProcess", s.record) r
WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_process_iter';

CREATE TABLE g548."G548PcbMaterial" (
    "nvsn" text,
    "machine" text,
    "start_time" timestamptz,
    "comp_pn" text,
    "scomp_pn" text,
    "comp_type" text,
    "datecode" text,
    "lot" text,
    "vendor" text,
    "location" text,
    "qty" integer,
    "nvpn" text,
    "comp_sn" text,
    "mfg_pn" text,
    "mfg_sn" text,
    "comp_csn" text,
    "planning_nvpn" text,
    "coo" text,
    "comp_cpn" text,
    "flag_name_material" text,
    "cm" text,
    "year" text,
    "month" text,
    "indextime1" timestamptz,
    "indextime2" timestamptz,
    "indextime3" timestamptz,
    "source_file_path" text,
    "source_file_modified_at" timestamptz,
    "source_file_size_bytes" bigint,
    "bronze_load_timestamp" timestamptz,
    "bronze_batch_id" text,
    "bronze_micro_batch_id" integer,
    "created_at" timestamptz,
    "modified_at" timestamptz,
    "etl_id" text,
    "filename" text,
    "unique_key" text
) PARTITION BY RANGE ("start_time");
CREATE TABLE g548."G548PcbMaterial_2026q4" PARTITION OF g548."G548PcbMaterial"
    FOR VALUES FROM ('2026-10-01 00:00:00+08:00') TO ('2027-01-01 00:00:00+08:00');
INSERT INTO g548."G548PcbMaterial"
SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PcbMaterial", s.record) r
WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_material';

CREATE TABLE g548."G548PlanningYieldSource" (
    "UID" text,
    "adjusted_pass_yield" numeric(20,4),
    "begin_eff_week" timestamptz,
    "cm_site_name" text,
    "created_at" timestamptz,
    "created_on" timestamptz,
    "end_eff_week" timestamptz,
    "filename" text,
    "first_pass_yield" numeric(20,4),
    "last_pass_yield" numeric(20,4),
    "process" text,
    "product_group" text,
    "sku" text,
    "sub_process" text,
    "pdmt_last_update_date" timestamptz,
    "flag" text,
    "run_id" integer,
    "publish_date" date,
    "publish_timestamp" timestamptz,
    "consumption_status" text,
    "consumption_timestamp" timestamptz,
    "consumption_attempts" integer,
    "last_error_message" text,
    "ID" bigint
) PARTITION BY RANGE ("publish_date");
CREATE TABLE g548."G548PlanningYieldSource_2026q2" PARTITION OF g548."G548PlanningYieldSource"
    FOR VALUES FROM ('2026-04-01') TO ('2026-07-01');
CREATE TABLE g548."G548PlanningYieldSource_2026q3" PARTITION OF g548."G548PlanningYieldSource"
    FOR VALUES FROM ('2026-07-01') TO ('2026-10-01');
CREATE TABLE g548."G548PlanningYieldSource_2026q4" PARTITION OF g548."G548PlanningYieldSource"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');
INSERT INTO g548."G548PlanningYieldSource"
SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PlanningYieldSource", s.record) r
WHERE s.source_table = 'edsp_odp_unified.capacity_planning_silver.test_yields_history';

CREATE TABLE g548."G548Thermal" (
    "DEVICE_NAME" text,
    "PRODUCT" text,
    "SERIAL_NUM" text,
    "ECID" jsonb,
    "START_DATETIME" timestamptz,
    "END_DATETIME" timestamptz,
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
    "time_offset" text,
    "mods_run" text,
    "test" text,
    "checkpoint" text,
    "BgTestNum" text,
    "gpuname" text,
    "virtual_test_name" text,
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
    "test_month" date,
    "publish_date" text,
    "log_timestamp" bigint,
    "TpcMasks" text,
    "TpcCount" integer,
    "CalculatedHotSpotOffset" text,
    "MaxHotSpotOffset" text,
    "ThermalHotspotSummary" text,
    "FlowSensor_Flow_Rate" text,
    "FlowSensor_Inlet_Temp" text,
    "PUBLISH_DATE_CORE" text
) PARTITION BY RANGE ("START_DATETIME");
CREATE TABLE g548."G548Thermal_2026q4" PARTITION OF g548."G548Thermal"
    FOR VALUES FROM ('2026-10-01 00:00:00+08:00') TO ('2027-01-01 00:00:00+08:00');


CREATE TABLE g548."G548NvlinkBer" (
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
) PARTITION BY RANGE ("TEST_MONTH");
CREATE TABLE g548."G548NvlinkBer_2026q4" PARTITION OF g548."G548NvlinkBer"
    FOR VALUES FROM ('2026-10-01') TO ('2027-01-01');


CREATE INDEX ON g548."G548Thermal" ("START_DATETIME", "LOG_PATH", mods_run, gpuname, test);

DO $verify$
BEGIN
    IF EXISTS ((SELECT * FROM g548.source_version EXCEPT ALL SELECT * FROM databricks_backup.versions WHERE left(dataset, 5) = 'g548_' OR
      (dataset = 'portal_snapshot' AND scope IN ('daily_distributions','weekly_distributions','yield','hourly_weekly'))) UNION ALL (SELECT * FROM databricks_backup.versions WHERE left(dataset, 5) = 'g548_' OR
      (dataset = 'portal_snapshot' AND scope IN ('daily_distributions','weekly_distributions','yield','hourly_weekly')) EXCEPT ALL SELECT * FROM g548.source_version)) THEN
        RAISE EXCEPTION 'G548 migration changed values in source versions';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548Yield" EXCEPT ALL SELECT week_start, facility, station, station_types, cohorts, held_cohorts, inputs, first_fails, adjusted_fails, final_fails, skus FROM g548_analytics.current_station_yield) UNION ALL (SELECT week_start, facility, station, station_types, cohorts, held_cohorts, inputs, first_fails, adjusted_fails, final_fails, skus FROM g548_analytics.current_station_yield EXCEPT ALL SELECT * FROM g548."G548Yield")) THEN
        RAISE EXCEPTION 'G548 migration changed values in production yield';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548ThermalWeekly" EXCEPT ALL SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'thermal') UNION ALL (SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'thermal' EXCEPT ALL SELECT * FROM g548."G548ThermalWeekly")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548ThermalWeekly';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548NvlinkLaneWeekly" EXCEPT ALL SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'nvlink-lane-ber') UNION ALL (SELECT * FROM g548_weekly.measurement_distribution WHERE source = 'nvlink-lane-ber' EXCEPT ALL SELECT * FROM g548."G548NvlinkLaneWeekly")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548NvlinkLaneWeekly';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548NvlinkWeekly" EXCEPT ALL SELECT * FROM g548_weekly.nvlink_link_ber ) UNION ALL (SELECT * FROM g548_weekly.nvlink_link_ber  EXCEPT ALL SELECT * FROM g548."G548NvlinkWeekly")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548NvlinkWeekly';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548NvlinkCoverage" EXCEPT ALL SELECT * FROM g548_weekly.nvlink_archive_coverage ) UNION ALL (SELECT * FROM g548_weekly.nvlink_archive_coverage  EXCEPT ALL SELECT * FROM g548."G548NvlinkCoverage")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548NvlinkCoverage';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548NvlinkFailureSummary" EXCEPT ALL SELECT * FROM g548_weekly.nvlink_failure_log ) UNION ALL (SELECT * FROM g548_weekly.nvlink_failure_log  EXCEPT ALL SELECT * FROM g548."G548NvlinkFailureSummary")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548NvlinkFailureSummary';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548SfcProcess" EXCEPT ALL SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548SfcProcess",s.record) r WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_process_iter') UNION ALL (SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548SfcProcess",s.record) r WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_process_iter' EXCEPT ALL SELECT * FROM g548."G548SfcProcess")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548SfcProcess';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548PcbMaterial" EXCEPT ALL SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PcbMaterial",s.record) r WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_material') UNION ALL (SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PcbMaterial",s.record) r WHERE s.source_table = 'edsp_odp_unified.sfc_silver.sfc_crt_material' EXCEPT ALL SELECT * FROM g548."G548PcbMaterial")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548PcbMaterial';
    END IF;
    IF EXISTS ((SELECT * FROM g548."G548PlanningYieldSource" EXCEPT ALL SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PlanningYieldSource",s.record) r WHERE s.source_table = 'edsp_odp_unified.capacity_planning_silver.test_yields_history') UNION ALL (SELECT r.* FROM databricks_raw.source_rows s
CROSS JOIN LATERAL jsonb_populate_record(NULL::g548."G548PlanningYieldSource",s.record) r WHERE s.source_table = 'edsp_odp_unified.capacity_planning_silver.test_yields_history' EXCEPT ALL SELECT * FROM g548."G548PlanningYieldSource")) THEN
        RAISE EXCEPTION 'G548 migration changed values in G548PlanningYieldSource';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'TeslaProduct'
          AND has_schema_privilege(oid, 'databricks_backup', 'USAGE')
          AND has_table_privilege(oid, 'databricks_backup.versions', 'SELECT')
    ) THEN
        GRANT USAGE ON SCHEMA g548 TO "TeslaProduct";
        GRANT SELECT ON ALL TABLES IN SCHEMA g548 TO "TeslaProduct";
    END IF;
END
$verify$;
COMMIT;

