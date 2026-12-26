-- Roll back isolated OKX v3 cycle library schema without touching public.*.

BEGIN;
SET LOCAL lock_timeout = '2s';

DROP SCHEMA IF EXISTS okxlib CASCADE;

COMMIT;
