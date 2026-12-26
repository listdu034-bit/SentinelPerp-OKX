-- Isolated OKX v3 deep per-cycle reports table (okxlib.library_cycle_reports).
-- Zero locks or mutations on public.* tables; public.library_cycles and live
-- trading paths remain completely untouched.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS okxlib.library_cycle_reports (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cycle_id BIGINT NOT NULL UNIQUE
        CONSTRAINT library_cycle_reports_cycle_id_fkey
        REFERENCES okxlib.library_cycles(id) ON DELETE CASCADE,
    version INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'pending'
        CONSTRAINT library_cycle_reports_status_check
        CHECK (status IN (
            'pending', 'running', 'written',
            'passed', 'flagged', 'failed'
        )),
    mode TEXT NOT NULL DEFAULT 'full'
        CONSTRAINT library_cycle_reports_mode_check
        CHECK (mode IN ('full', 'light')),
    claim_token TEXT,
    pack JSONB,
    report JSONB,
    markdown TEXT,
    audit JSONB,
    lead_note TEXT,
    writer_model TEXT,
    auditor_model TEXT,
    prompt_version TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    rewrite_count INTEGER NOT NULL DEFAULT 0,
    claimed_until TIMESTAMPTZ,
    next_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_cycle_start_at TIMESTAMPTZ,
    last_cycle_extreme_at TIMESTAMPTZ,
    last_cycle_end_at TIMESTAMPTZ,
    last_cycle_extreme_price DOUBLE PRECISION,
    last_cycle_low_price DOUBLE PRECISION,
    last_cycle_status TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    user_feedback JSONB
);

CREATE INDEX IF NOT EXISTS idx_okxlib_cycle_reports_status_next
    ON okxlib.library_cycle_reports (status, next_at, id);

CREATE INDEX IF NOT EXISTS idx_okxlib_cycle_reports_updated
    ON okxlib.library_cycle_reports (updated_at DESC);

COMMIT;
