BEGIN;
SET LOCAL lock_timeout = '10s';
SELECT pg_advisory_xact_lock(hashtext('g548.split_raw_schema'));

CREATE SCHEMA g548_raw;

DO $move_raw$
DECLARE
    raw_name text;
    root regclass;
    part record;
    before_rows jsonb;
    after_rows jsonb;
BEGIN
    FOREACH raw_name IN ARRAY ARRAY[
        'G548SfcProcess', 'G548PcbMaterial', 'G548PlanningYieldSource', 'G548Thermal', 'G548NvlinkBer'
    ] LOOP
        root := format('g548.%I', raw_name)::regclass;
        EXECUTE format(
            'SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)) FROM %s t',
            root
        ) INTO before_rows;
        FOR part IN
            SELECT relid FROM pg_partition_tree(root) ORDER BY level DESC, relid::oid
        LOOP
            EXECUTE format('ALTER TABLE %s SET SCHEMA g548_raw', part.relid);
        END LOOP;
        IF root <> format('g548_raw.%I', raw_name)::regclass OR EXISTS (
            SELECT 1 FROM pg_partition_tree(root) p JOIN pg_class c ON c.oid = p.relid
            WHERE c.relnamespace <> 'g548_raw'::regnamespace
        ) THEN
            RAISE EXCEPTION 'Raw table or partition did not migrate: %', raw_name;
        END IF;
        EXECUTE format(
            'SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)) FROM %s t',
            root
        ) INTO after_rows;
        IF before_rows IS DISTINCT FROM after_rows THEN
            RAISE EXCEPTION 'Source rows changed during migration: %', raw_name;
        END IF;
    END LOOP;

    IF EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'TeslaProduct'
        AND has_schema_privilege(oid, 'g548', 'USAGE')
        AND has_table_privilege(oid, 'g548_raw."G548SfcProcess"', 'SELECT')
    ) THEN
        GRANT USAGE ON SCHEMA g548_raw TO "TeslaProduct";
    END IF;
END
$move_raw$;

ALTER TABLE g548.source_version SET SCHEMA databricks_backup;
ALTER TABLE databricks_backup.source_version RENAME TO g548_source_version;
ALTER VIEW g548.latest_source_version SET SCHEMA databricks_backup;
ALTER VIEW databricks_backup.latest_source_version RENAME TO g548_latest_source_version;

-- Keeps running API processes on the previous release compatible during rollout.
CREATE VIEW g548.latest_source_version AS
SELECT * FROM databricks_backup.g548_latest_source_version;

DO $reader$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'TeslaProduct'
        AND has_schema_privilege(oid, 'g548', 'USAGE')
        AND has_table_privilege(oid, 'databricks_backup.g548_latest_source_version', 'SELECT')
    ) THEN
        GRANT SELECT ON g548.latest_source_version TO "TeslaProduct";
    END IF;
END
$reader$;

COMMIT;

