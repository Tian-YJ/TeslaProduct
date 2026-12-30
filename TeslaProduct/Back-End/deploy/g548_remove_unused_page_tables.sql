-- Remove the unused ErrorCode copy and the empty test catalog.
BEGIN;
SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(hashtext('g548.product_schema_migration'));

DO $verify$
BEGIN
    IF to_regclass('g548."G548ErrorCode"') IS NOT NULL THEN
        LOCK TABLE g548."G548ErrorCode" IN ACCESS EXCLUSIVE MODE;
        LOCK TABLE g548_raw."G548SfcProcess" IN SHARE MODE;
        IF EXISTS (
            SELECT * FROM g548."G548ErrorCode"
            EXCEPT ALL
            SELECT * FROM g548_raw."G548SfcProcess"
        ) THEN
            RAISE EXCEPTION 'G548ErrorCode contains rows missing from the raw SFC backup';
        END IF;
        DROP TABLE g548."G548ErrorCode" RESTRICT;
    END IF;

    IF to_regclass('g548."G548TestData"') IS NOT NULL THEN
        LOCK TABLE g548."G548TestData" IN ACCESS EXCLUSIVE MODE;
        IF EXISTS (SELECT 1 FROM g548."G548TestData") THEN
            RAISE EXCEPTION 'G548TestData is not empty';
        END IF;
        DROP TABLE g548."G548TestData" RESTRICT;
    END IF;
END
$verify$;

COMMIT;
