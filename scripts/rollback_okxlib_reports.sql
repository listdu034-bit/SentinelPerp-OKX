-- Rollback for scripts/migrate_okxlib_reports.sql.
-- Deploy rollback order: roll back application code first, then run this script.
-- Never touches public.* or okxlib.library_cycles.

BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS okxlib.library_cycle_reports;

COMMIT;
