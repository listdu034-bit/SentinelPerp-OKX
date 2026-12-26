-- Isolated OKX v3 cycle library schema (okxlib.*).
-- Zero locks or mutations on public.* tables; public.library_cycles and live
-- trading paths remain completely untouched.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS okxlib;

CREATE TABLE IF NOT EXISTS okxlib.library_cycles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL
        CONSTRAINT library_cycles_direction_check
        CHECK (direction IN ('up', 'down')),
    kind TEXT NOT NULL
        CONSTRAINT library_cycles_kind_check
        CHECK (kind IN ('fast', 'multi')),
    status TEXT NOT NULL
        CONSTRAINT library_cycles_status_check
        CHECK (status IN ('open', 'complete', 'abandoned', 'rejected', 'superseded')),
    start_at TIMESTAMPTZ NOT NULL,
    start_price DOUBLE PRECISION,
    trigger_at TIMESTAMPTZ NOT NULL,
    extreme_at TIMESTAMPTZ NOT NULL,
    extreme_price DOUBLE PRECISION,
    low_at TIMESTAMPTZ,
    low_price DOUBLE PRECISION,
    end_at TIMESTAMPTZ,
    end_reason TEXT
        CONSTRAINT library_cycles_end_reason_check
        CHECK (end_reason IN ('round_trip', 'settled', 'stale', 'unverified')),
    evaluated_at TIMESTAMPTZ,
    base30 DOUBLE PRECISION,
    move_pct DOUBLE PRECISION,
    fall_pct DOUBLE PRECISION,
    hours_up DOUBLE PRECISION,
    hours_down DOUBLE PRECISION,
    sources TEXT[] NOT NULL DEFAULT ARRAY['detector']::text[]
        CONSTRAINT library_cycles_sources_check
        CHECK (sources <@ ARRAY['detector', 'legacy', 'superseded_detector']::text[]),
    prior_high_close DOUBLE PRECISION,
    breakout_at TIMESTAMPTZ,
    profile JSONB,
    top_at TIMESTAMPTZ GENERATED ALWAYS AS (extreme_at) STORED,
    top_price DOUBLE PRECISION GENERATED ALWAYS AS (extreme_price) STORED,
    rise_pct DOUBLE PRECISION GENERATED ALWAYS AS (move_pct * 100) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT library_cycles_completion_check CHECK ((status = 'open') = (end_at IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_one_open
    ON okxlib.library_cycles (symbol, direction)
    WHERE status = 'open';

CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_detector_trigger
    ON okxlib.library_cycles (symbol, direction, trigger_at)
    WHERE 'detector' = ANY(sources);

CREATE INDEX IF NOT EXISTS library_cycles_recent
    ON okxlib.library_cycles (trigger_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS library_cycles_complete_top
    ON okxlib.library_cycles (top_at DESC, id DESC)
    WHERE direction = 'up' AND status = 'complete';

CREATE INDEX IF NOT EXISTS library_cycles_symbol_status
    ON okxlib.library_cycles (symbol, status, trigger_at DESC);

CREATE TABLE IF NOT EXISTS okxlib.library_cycle_reviews (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cycle_id BIGINT
        CONSTRAINT library_cycle_reviews_cycle_id_fkey
        REFERENCES okxlib.library_cycles(id) ON DELETE SET NULL,
    symbol TEXT NOT NULL,
    trigger_at TIMESTAMPTZ NOT NULL,
    verdict TEXT NOT NULL
        CONSTRAINT library_cycle_reviews_verdict_check
        CHECK (verdict IN (
            'keep', 'adjust', 'reject', 'merge_next', 'invalid', 'error'
        )),
    error TEXT,
    old_bounds JSONB,
    new_bounds JSONB,
    reason TEXT,
    model TEXT,
    prompt_version TEXT,
    raw JSONB,
    reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    applied BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_library_cycle_reviews_cycle_id
    ON okxlib.library_cycle_reviews (cycle_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_library_cycle_reviews_symbol_trigger
    ON okxlib.library_cycle_reviews (symbol, trigger_at, id DESC);

CREATE TABLE IF NOT EXISTS okxlib.library_cycle_review_claims (
    cycle_id BIGINT PRIMARY KEY
        CONSTRAINT library_cycle_review_claims_cycle_id_fkey
        REFERENCES okxlib.library_cycles(id) ON DELETE CASCADE,
    claimed_until TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0
        CONSTRAINT library_cycle_review_claims_attempts_check
        CHECK (attempts >= 0 AND attempts <= 3),
    stage TEXT NOT NULL DEFAULT 'initial'
        CONSTRAINT library_cycle_review_claims_stage_check
        CHECK (stage IN ('initial', 'invalid_retry', 'tiebreaker')),
    state JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_library_cycle_review_claims_until
    ON okxlib.library_cycle_review_claims (claimed_until);

CREATE TABLE IF NOT EXISTS okxlib.library_cycle_feedback (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cycle_id BIGINT
        CONSTRAINT library_cycle_feedback_cycle_id_fkey
        REFERENCES okxlib.library_cycles(id) ON DELETE SET NULL,
    symbol TEXT NOT NULL,
    trigger_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL
        CONSTRAINT library_cycle_feedback_source_check
        CHECK (source IN ('user', 'rule', 'disagreement')),
    label TEXT NOT NULL
        CONSTRAINT library_cycle_feedback_label_check
        CHECK (label IN ('wrong', 'right')),
    note TEXT,
    bounds JSONB,
    signature JSONB,
    pivots_summary TEXT,
    verdict TEXT,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ,
    resolved_review_id BIGINT
        CONSTRAINT library_cycle_feedback_resolved_review_id_fkey
        REFERENCES okxlib.library_cycle_reviews(id) ON DELETE SET NULL,
    resolution_note TEXT
);

CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_cycle_id
    ON okxlib.library_cycle_feedback (cycle_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_sym_trig
    ON okxlib.library_cycle_feedback (symbol, trigger_at, id DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_library_cycle_feedback_open_user
    ON okxlib.library_cycle_feedback (cycle_id)
    WHERE source = 'user' AND resolved_at IS NULL AND cycle_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_library_cycle_feedback_source_created
    ON okxlib.library_cycle_feedback (source, created_at DESC);

COMMIT;
