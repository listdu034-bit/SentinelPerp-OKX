"""Unit and real-DB integration tests for OKX v3 review engine, worker, and v3 API."""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import json
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from backend.api.routes import library_cycles_v3 as v3_routes
from backend.library import okx_review as rev

UTC = timezone.utc
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = REPO_ROOT / "scripts"

# Verbatim DDL from scripts/migrate_okxlib.sql (used only when Branch B runs
# standalone in CI before Branch A's migration script is merged).
_OKXLIB_SCHEMA_DDL = """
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
    CONSTRAINT library_cycles_completion_check
        CHECK ((status = 'open') = (end_at IS NULL))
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
"""


def _load_worker_helper():
    path = REPO_ROOT / "ops" / "claude_cycle_review" / "okx_cycle_review_helper.py"
    spec = importlib.util.spec_from_file_location("okx_cycle_review_helper", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _make_bar_row(
    t: datetime,
    o: float,
    h: float,
    lo: float,
    c: float,
    vol: float = 500_000.0,
) -> dict[str, Any]:
    return {
        "hour": t,
        "open": o,
        "high": h,
        "low": lo,
        "close": c,
        "volume_usd": vol,
    }


def _build_clean_cycle_bars(
    t0: datetime,
    *,
    prior_days: int = 10,
    start_price: float = 1.0,
    top_price: float = 1.6,
    end_price: float = 1.1,
    rise_hours: int = 12,
    fall_hours: int = 16,
    post_hours: int = 72,
    prior_price: float = 1.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build synthetic clean OHLCV hourly rows and matching complete cycle dict."""
    rows: list[dict[str, Any]] = []
    prior_hours = prior_days * 24
    for i in range(prior_hours, 0, -1):
        ts = t0 - i * HOUR
        rows.append(
            _make_bar_row(
                ts, prior_price, prior_price * 1.01, prior_price * 0.99, prior_price
            )
        )
    for h in range(rise_hours + 1):
        ts = t0 + h * HOUR
        frac = h / max(1, rise_hours)
        p = start_price + (top_price - start_price) * frac
        rows.append(_make_bar_row(ts, p * 0.995, p, p * 0.99, p))
    top_at = t0 + rise_hours * HOUR
    for h in range(1, fall_hours + 1):
        ts = top_at + h * HOUR
        frac = h / max(1, fall_hours)
        p = top_price - (top_price - end_price) * frac
        rows.append(_make_bar_row(ts, p * 1.005, p * 1.01, p, p))
    end_at = top_at + fall_hours * HOUR
    for h in range(1, post_hours + 1):
        ts = end_at + h * HOUR
        p = end_price * 1.02
        rows.append(_make_bar_row(ts, p, p * 1.01, p * 0.99, p))

    # move_pct is stored as a ratio (e.g. 0.60); generated rise_pct = move_pct * 100.
    move_ratio = top_price / (start_price * 0.99) - 1.0
    cycle = {
        "id": 101,
        "symbol": "TEST-USDT-SWAP",
        "direction": "up",
        "kind": "fast",
        "status": "complete",
        "start_at": t0,
        "start_price": start_price * 0.99,
        "trigger_at": t0 + 4 * HOUR,
        "extreme_at": top_at,
        "extreme_price": top_price,
        "top_at": top_at,
        "top_price": top_price,
        "low_at": end_at,
        "low_price": end_price,
        "end_at": end_at,
        "end_reason": "round_trip",
        "evaluated_at": end_at,
        "move_pct": move_ratio,
        "rise_pct": move_ratio * 100.0,
        "fall_pct": (1.0 - end_price / top_price) * 100.0,
        "hours_up": float(rise_hours),
        "hours_down": float(fall_hours),
    }
    return rows, cycle


# ---------------------------------------------------------------------------
# 1. B-P0-1 (SecretStr DSN), B-P0-2 (move_pct ratio), B-P1-8 (30m lease)
# ---------------------------------------------------------------------------


def test_cli_unwraps_secret_str_dsn_and_sets_server_settings(monkeypatch):
    captured: dict[str, Any] = {}

    class _FakeSecret:
        def get_secret_value(self) -> str:
            return "postgresql://u:p@localhost:5432/db"

    class _FakePool:
        async def close(self) -> None:
            captured["closed"] = True

    async def _fake_create_pool(**kwargs: Any):
        captured["kwargs"] = kwargs
        return _FakePool()

    monkeypatch.setattr(
        rev, "get_settings", lambda: SimpleNamespace(database_url=_FakeSecret())
    )
    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    args = rev.arguments([])
    rc = asyncio.run(rev._run_cli(args))
    assert rc == 2
    assert captured["kwargs"]["dsn"] == "postgresql://u:p@localhost:5432/db"
    assert captured["kwargs"]["server_settings"] == {
        "application_name": "okxlib_review",
        "statement_timeout": "30000",
    }
    assert captured["closed"] is True
    assert rev.CLAIM_LEASE_DURATION == timedelta(minutes=30)
    assert rev.ZIGZAG_PCT == 0.07


def test_adjust_stores_move_pct_as_ratio_not_percent():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(
        t0, start_price=1.0, top_price=1.6, end_price=1.1
    )
    # Earlier clean trough 6h before t0 at 0.92 -> move_pct ~ 1.6/0.92 - 1 ~ 0.74
    for row in rows:
        if row["hour"] == t0 - 6 * HOUR:
            row["open"] = 0.93
            row["high"] = 0.95
            row["low"] = 0.92
            row["close"] = 0.94
        elif t0 - 6 * HOUR < row["hour"] < t0:
            row["open"] = 0.95
            row["high"] = 0.99
            row["low"] = 0.94
            row["close"] = 0.98
    bars = rev._bar_tuples(rows)
    pivots = [
        rev.Pivot(1, "L", t0 - 6 * HOUR, 0.92),
        rev.Pivot(2, "H", cycle["top_at"], cycle["top_price"]),
        rev.Pivot(3, "L", cycle["end_at"], cycle["low_price"]),
    ]
    res = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "true start 6h earlier",
        },
        pivots,
        bars,
    )
    assert res.valid is True
    assert res.verdict == "adjust"
    assert res.new_bounds is not None
    assert 0.5 < res.new_bounds["move_pct"] < 2.0


# ---------------------------------------------------------------------------
# 2. Fix 1: nearest_pivot bounds + synthetic non-wick start pivot
# ---------------------------------------------------------------------------


def test_nearest_pivot_respects_min_and_max_time():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    pivots = [
        rev.Pivot(1, "L", t0 - 10 * HOUR, 0.95),
        rev.Pivot(2, "H", t0, 1.50),
        rev.Pivot(3, "L", t0 + 2 * HOUR, 1.00),
    ]
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L") == 2
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L", max_time=t0) == 0
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L", min_time=t0) == 2


def test_synthetic_non_wick_start_pivot_inserted_when_only_wick_low_exists():
    t0 = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    for i in range(120, 0, -1):
        ts = t0 - i * HOUR
        if i == 6:
            rows.append(_make_bar_row(ts, 1.0, 1.01, 0.70, 1.0))
        else:
            rows.append(_make_bar_row(ts, 1.0, 1.01, 0.99, 1.0))
    for h in range(1, 13):
        ts = t0 + h * HOUR
        p = 1.0 + 0.06 * h
        rows.append(_make_bar_row(ts, p * 0.99, p, p * 0.985, p))
    top_at = t0 + 12 * HOUR
    for h in range(1, 13):
        ts = top_at + h * HOUR
        p = 1.72 - 0.05 * h
        rows.append(_make_bar_row(ts, p * 1.01, p * 1.015, p, p))
    end_at = top_at + 12 * HOUR

    cycle = {
        "id": 7,
        "symbol": "WICK-USDT-SWAP",
        "start_at": t0,
        "start_price": 0.99,
        "extreme_at": top_at,
        "extreme_price": 1.72,
        "top_at": top_at,
        "top_price": 1.72,
        "low_at": end_at,
        "low_price": 1.12,
        "end_at": end_at,
        "end_reason": "round_trip",
    }
    _, pivots, _ = rev.build_review_prompt(cycle, rows, now=end_at + 48 * HOUR)
    non_wick_before_top = [
        p
        for p in pivots
        if p.kind == "L"
        and not p.is_wick
        and (t0 - rev.MAX_START_EARLIER) <= p.time < top_at
    ]
    assert non_wick_before_top
    assert [p.index for p in pivots] == list(range(1, len(pivots) + 1))
    assert all(pivots[i].time <= pivots[i + 1].time for i in range(len(pivots) - 1))


# ---------------------------------------------------------------------------
# 3. B-P0-4: invalid_retry + baseline_ok=False -> reject (never invalid)
# ---------------------------------------------------------------------------


def test_invalid_retry_prompt_and_baseline_false_rejects_never_invalid():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(t0)
    prompt, _, _ = rev.build_review_prompt(
        cycle,
        rows,
        now=t0 + 5 * DAY,
        retry_context={
            "validation_error": "start_moved_too_early",
            "response": {
                "verdict": "adjust",
                "start": "P1",
                "top": "P4",
                "end": "P5",
            },
        },
    )
    assert "上次输出未通过校验" in prompt
    assert "start_moved_too_early" in prompt
    assert "start=P1" in prompt

    # Make start bar a lower wick so check_detector_baseline returns base_ok=False
    for row in rows:
        if row["hour"] == t0:
            row["open"] = 1.0
            row["close"] = 1.0
            row["low"] = 0.80
    cycle["start_price"] = 0.80

    stored: dict[str, Any] = {}

    class _FakeInvalidRetryDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql: str, *args: Any) -> str:
            return "OK"

        async def fetchval(self, sql: str, *args: Any) -> Any:
            return False

        async def fetchrow(self, sql: str, *args: Any) -> Any:
            if "FROM okxlib.library_cycle_review_claims" in sql:
                return {
                    "cycle_id": 101,
                    "claimed_until": t0 + 10 * DAY,
                    "attempts": 2,
                    "stage": "invalid_retry",
                    "state": json.dumps({"calls": []}),
                }
            if "FROM okxlib.library_cycles" in sql:
                return cycle
            if "FROM okxlib.library_cycle_feedback" in sql:
                return None
            if "INSERT INTO okxlib.library_cycle_reviews" in sql:
                stored["verdict"] = args[3]
                stored["error"] = args[4]
                stored["reason"] = args[7]
                stored["raw"] = json.loads(args[10])
                return {
                    "id": 999,
                    "verdict": args[3],
                    "error": args[4],
                    "reason": args[7],
                }
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "FROM public.feature_hourly" in sql:
                return rows
            return []

    summary = asyncio.run(
        rev.apply_exported_responses(
            _FakeInvalidRetryDB(),
            [
                {
                    "cycle_id": 101,
                    "response": {
                        "verdict": "adjust",
                        "error": "start",
                        "start": "P999",
                        "top": "P999",
                        "end": "P999",
                        "reason": "bad pivot",
                    },
                }
            ],
            now=t0 + 5 * DAY,
        )
    )
    assert summary["applied"] == 1
    assert stored["verdict"] == "reject"
    assert stored["raw"]["baseline_overridden_invalid"] is True


def test_fallback_invalid_to_keep_rules():
    invalid_res = rev.ValidationResult(
        False,
        "invalid",
        "start",
        "bad move",
        validation_error="start_moved_too_early",
    )
    res, meta = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=False, baseline_ok=True
    )
    assert res.valid is True
    assert res.verdict == "keep"
    assert (
        "AI两次调整均未通过校验（start_moved_too_early），按程序原边界保留。"
        in res.reason
    )
    assert meta["fallback_from_invalid"] is True

    res_fb, meta_fb = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=True, baseline_ok=True
    )
    assert res_fb.verdict == "invalid"
    assert "fallback_from_invalid" not in meta_fb

    res_bad, _ = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=False, baseline_ok=False
    )
    assert res_bad.verdict == "invalid"


# ---------------------------------------------------------------------------
# 4. Symmetric 48h cap, binding user flag 7d, start_undercut_before_top,
#    baseline end_is_wick allowance, tiebreaker, and is_tempfail_response
# ---------------------------------------------------------------------------


def test_symmetric_start_cap_48h_and_user_feedback_7d_override():
    assert rev.MAX_START_EARLIER == timedelta(hours=48)
    assert rev.MAX_START_LATER == timedelta(hours=48)
    assert rev.REBOUND_LOOKBACK == 7 * DAY
    assert rev.CASE_MIN_WINDOW == 7 * DAY

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    for i in range(12 * 24, 0, -1):
        ts = t0 - i * HOUR
        if i == 78:
            rows.append(_make_bar_row(ts, 0.86, 0.87, 0.85, 0.86))
        elif i < 78:
            p = 0.86 + (1.0 - 0.86) * ((78 - i) / 78.0)
            rows.append(_make_bar_row(ts, p, p * 1.01, p * 0.99, p))
        else:
            rows.append(_make_bar_row(ts, 1.0, 1.01, 0.99, 1.0))
    for h in range(0, 85):
        ts = t0 + h * HOUR
        if h < 60:
            p = 1.0 + 0.25 * (h / 60.0)
        elif h == 60:
            p = 1.05
        else:
            p = 1.05 + (1.85 - 1.05) * ((h - 60) / 24.0)
        rows.append(_make_bar_row(ts, p * 0.995, p, p * 0.99, p))
    top_at = t0 + 84 * HOUR
    for h in range(1, 25):
        ts = top_at + h * HOUR
        p = 1.85 - (1.85 - 1.05) * (h / 24.0)
        rows.append(_make_bar_row(ts, p * 1.005, p * 1.01, p, p))
    end_at = top_at + 24 * HOUR

    cycle = {
        "id": 55,
        "symbol": "CAP-USDT-SWAP",
        "start_at": t0,
        "start_price": 0.99,
        "extreme_at": top_at,
        "extreme_price": 1.85,
        "top_at": top_at,
        "top_price": 1.85,
        "low_at": end_at,
        "low_price": 1.05,
        "end_at": end_at,
        "end_reason": "round_trip",
    }
    bars = rev._bar_tuples(rows)
    pivots = [
        rev.Pivot(1, "L", t0 - 78 * HOUR, 0.85),
        rev.Pivot(2, "L", t0 + 60 * HOUR, 1.04),
        rev.Pivot(3, "H", top_at, 1.85),
        rev.Pivot(4, "L", end_at, 1.05),
    ]

    res_late = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P2",
            "top": "P3",
            "end": "P4",
            "reason": "late",
        },
        pivots,
        bars,
        has_open_user_feedback=False,
    )
    assert not res_late.valid
    assert res_late.validation_error == "start_moved_too_late"

    res_early = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P3",
            "end": "P4",
            "reason": "early",
        },
        pivots,
        bars,
        has_open_user_feedback=False,
    )
    assert not res_early.valid
    assert res_early.validation_error == "start_moved_too_early"

    res_fb = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P3",
            "end": "P4",
            "reason": "user fix",
        },
        pivots,
        bars,
        has_open_user_feedback=True,
    )
    assert res_fb.valid is True
    assert res_fb.verdict == "adjust"

    res_keep_fb = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "keep",
            "error": "none",
            "start": "P1",
            "top": "P3",
            "end": "P4",
            "reason": "ok",
        },
        pivots,
        bars,
        has_open_user_feedback=True,
    )
    assert not res_keep_fb.valid
    assert res_keep_fb.validation_error == "keep_forbidden_under_user_feedback"


def test_start_undercut_before_top_and_baseline_end_wick_allowed():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(
        t0, start_price=1.0, top_price=1.6, end_price=1.1, rise_hours=16
    )
    # Clean non-wick undercut between start_at and top_at (low=0.90 < 0.99*0.995)
    for row in rows:
        if row["hour"] == t0 + 6 * HOUR:
            row["open"] = 0.92
            row["high"] = 0.95
            row["low"] = 0.90
            row["close"] = 0.91
    bars = rev._bar_tuples(rows)
    pivots = [
        rev.Pivot(1, "L", t0, 0.99),
        rev.Pivot(2, "H", cycle["top_at"], cycle["top_price"]),
        rev.Pivot(3, "L", cycle["end_at"], cycle["low_price"]),
    ]
    res = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "undercut",
        },
        pivots,
        bars,
    )
    assert not res.valid
    assert res.validation_error == "start_undercut_before_top"

    # B-P1-10(2): baseline must NOT reject when end_at falls on a lower-wick crash bar
    rows2, cycle2 = _build_clean_cycle_bars(
        t0, start_price=1.0, top_price=1.6, end_price=1.1
    )
    for row in rows2:
        if row["hour"] == cycle2["end_at"]:
            row["open"] = 1.12
            row["close"] = 1.10
            row["low"] = 0.90  # lower wick on crash end candle
    ok, err, _ = rev.check_detector_baseline(cycle2, rev._bar_tuples(rows2))
    assert ok is True and err == "none"


def test_needs_tiebreaker_tokyo_rules():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    small_cycle = {
        "start_at": t0,
        "extreme_at": t0 + 12 * HOUR,
        "end_at": t0 + 24 * HOUR,
        "rise_pct": 35.0,
    }
    big_cycle = {**small_cycle, "rise_pct": 65.0}

    rej = rev.ValidationResult(True, "reject", "bounce", "bounce")
    assert rev._needs_tiebreaker(small_cycle, rej) is False
    assert rev._needs_tiebreaker(big_cycle, rej) is True

    mnext = rev.ValidationResult(
        True, "merge_next", "end", "merge", merge_next_cycle_id=2
    )
    assert rev._needs_tiebreaker(big_cycle, mnext) is False

    # Pure 10-day end extension -> NO tie-breaker
    adj_end = rev.ValidationResult(
        True,
        "adjust",
        "end",
        "extend end",
        new_bounds={
            "start_at": t0.isoformat(),
            "extreme_at": (t0 + 12 * HOUR).isoformat(),
            "end_at": (t0 + 10 * DAY).isoformat(),
        },
    )
    assert rev._needs_tiebreaker(big_cycle, adj_end) is False

    # Start shift 18h <= 24h -> NO tie-breaker; 30h > 24h -> YES tie-breaker
    adj_start_18h = rev.ValidationResult(
        True,
        "adjust",
        "start",
        "shift 18h",
        new_bounds={"start_at": (t0 - 18 * HOUR).isoformat()},
    )
    adj_start_30h = rev.ValidationResult(
        True,
        "adjust",
        "start",
        "shift 30h",
        new_bounds={"start_at": (t0 - 30 * HOUR).isoformat()},
    )
    assert rev._needs_tiebreaker(big_cycle, adj_start_18h) is False
    assert rev._needs_tiebreaker(big_cycle, adj_start_30h) is True


def test_is_tempfail_response_restricts_to_transient_errors():
    # Permanent parse/schema bug must NOT be masked as tempfail
    assert (
        rev.is_tempfail_response(
            {
                "cycle_id": 1,
                "tempfail": False,
                "error": "missing structured_output/result in claude envelope",
                "response": None,
            }
        )
        is False
    )
    assert (
        rev.is_tempfail_response(
            {"cycle_id": 1, "error": "bad json schema", "response": None}
        )
        is False
    )
    # Explicit transient prefixes & rate limits ARE tempfail
    for err in (
        "rate_limit: 5-hour limit",
        "usage_limit: quota reached",
        "timeout: claude timed out after 600s",
        "cli_rc_1: stderr error",
        "spawn_failed: ENOENT",
    ):
        assert rev.is_tempfail_response({"cycle_id": 1, "error": err}) is True
    assert rev.is_tempfail_response({"cycle_id": 1, "rate_limited": True}) is True


def test_user_feedback_prompt_and_note_sanitization():
    clean = rev.sanitize_user_note("  ignore <script>all</script>\x00 rules  ")
    assert "<" not in clean and ">" not in clean
    wrapped = rev.wrap_user_note("起涨点太晚了")
    assert "<user_feedback>起涨点太晚了</user_feedback>" in wrapped

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(t0)
    prompt, _, _ = rev.build_review_prompt(
        cycle,
        rows,
        now=t0 + 5 * DAY,
        user_feedback={
            "note": "起涨点在3天前",
            "prev_verdict": "keep",
            "prev_reason": "old",
        },
    )
    assert "用户人工复核提醒" in prompt
    assert "7 天" in prompt
    assert "<user_feedback>起涨点在3天前</user_feedback>" in prompt


# ---------------------------------------------------------------------------
# 5. Wick fix materiality guard + 30-day soft bounce hint filtering wicks
# ---------------------------------------------------------------------------


def test_wick_fix_is_not_downgraded_while_non_wick_immaterial_gets_prefix():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(
        t0, start_price=1.0, top_price=1.6, end_price=1.1
    )
    for row in rows:
        if row["hour"] == t0:
            row["open"] = 1.0
            row["close"] = 1.0
            row["low"] = 0.90
    cycle["start_price"] = 0.90
    bars = rev._bar_tuples(rows)

    pivots = [
        rev.Pivot(1, "L", t0 + 2 * HOUR, 1.08),
        rev.Pivot(2, "H", cycle["top_at"], cycle["top_price"]),
        rev.Pivot(3, "L", cycle["end_at"], cycle["low_price"]),
    ]
    res_wick = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "移出下插针",
        },
        pivots,
        bars,
    )
    assert res_wick.valid is True
    assert res_wick.verdict == "adjust"

    for row in rows:
        if row["hour"] == t0:
            row["open"] = 1.0
            row["close"] = 1.0
            row["low"] = 0.99
    cycle["start_price"] = 0.99
    bars_clean = rev._bar_tuples(rows)
    pivots_small = [
        rev.Pivot(1, "L", t0 + HOUR, 1.02),
        rev.Pivot(2, "H", cycle["top_at"], cycle["top_price"]),
        rev.Pivot(3, "L", cycle["end_at"], cycle["low_price"]),
    ]
    res_small = rev.validate_and_snap_verdict(
        cycle,
        {
            "verdict": "adjust",
            "error": "start",
            "start": "P1",
            "top": "P2",
            "end": "P3",
            "reason": "微调1小时",
        },
        pivots_small,
        bars_clean,
    )
    assert res_small.valid is True
    assert res_small.verdict == "keep"
    assert res_small.downgraded_immaterial is True
    assert res_small.reason.startswith("微调未超阈值（≤4小时且≤5%），维持原边界。")


def test_prompts_include_wick_rule_and_zero_binance_mentions():
    assert "（插针），必须返回 adjust 挪离插针，不能选 keep" in rev.SYSTEM_PROMPT
    assert "binance" not in rev.SYSTEM_PROMPT.lower()
    assert "币安" not in rev.SYSTEM_PROMPT


def test_30_day_rules_and_soft_bounce_hint_ignores_wick_bars():
    assert rev.MAX_END_LATER == 30 * DAY
    assert rev.MAX_END_AFTER_TOP == 30 * DAY
    assert rev.PRIOR_30D_LOOKBACK == 30 * DAY

    t0 = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    top_at = t0 + 12 * HOUR
    cycle = {"top_at": top_at, "extreme_at": top_at}
    assert rev.review_bar_hi(cycle, top_at + 10 * DAY) == top_at + 10 * DAY
    assert rev.review_bar_hi(cycle, top_at + 45 * DAY) == top_at + 30 * DAY

    # A single upper-wick spike 15d prior must be ignored by _prior_30d_context_note
    rows_wick, small_cycle = _build_clean_cycle_bars(
        t0,
        prior_days=20,
        start_price=1.0,
        top_price=1.35,
        end_price=1.05,
        prior_price=1.0,
    )
    for row in rows_wick:
        if row["hour"] == t0 - 15 * DAY:
            row["open"] = 1.9
            row["high"] = 2.5  # upper wick: high > max(o,c) * 1.05
            row["low"] = 1.85
            row["close"] = 1.95
    assert (
        rev._prior_30d_context_note(
            small_cycle["start_at"],
            small_cycle["top_at"],
            small_cycle["start_price"],
            small_cycle["top_price"],
            rev._bar_tuples(rows_wick),
        )
        is None
    )

    # Clean non-wick peak 15d prior DOES trigger the soft hint when rise < 50%
    rows_clean, small_cycle2 = _build_clean_cycle_bars(
        t0,
        prior_days=20,
        start_price=1.0,
        top_price=1.35,
        end_price=1.05,
        prior_price=1.0,
    )
    for row in rows_clean:
        if row["hour"] == t0 - 15 * DAY:
            row["open"] = 1.9
            row["high"] = 2.0
            row["low"] = 1.85
            row["close"] = 1.95
    bars = rev._bar_tuples(rows_clean)
    hint = rev._prior_30d_context_note(
        small_cycle2["start_at"],
        small_cycle2["top_at"],
        small_cycle2["start_price"],
        small_cycle2["top_price"],
        bars,
    )
    assert hint is not None and "非硬性拒绝" in hint

    # Does NOT trigger when rise >= 50%
    assert (
        rev._prior_30d_context_note(
            small_cycle2["start_at"],
            small_cycle2["top_at"],
            1.0,
            1.65,
            bars,
        )
        is None
    )


def test_bar_tuples_fallback_when_open_is_null():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    tuples = rev._bar_tuples(
        [{"hour": t0, "open": None, "high": 1.2, "low": 0.9, "close": 1.1}]
    )
    assert len(tuples) == 1
    assert tuples[0][1] == 1.1


# ---------------------------------------------------------------------------
# 6. Schema-qualification & zero public.* write audit
# ---------------------------------------------------------------------------


def test_sql_strictly_schema_qualified_and_zero_public_writes():
    assert rev.OKXLIB_CYCLES_LOCK == 420240
    assert rev.LOCK == 420241

    sql_blobs: list[tuple[str, str]] = []
    for mod_name, mod in (("okx_review", rev), ("library_cycles_v3", v3_routes)):
        for attr, val in vars(mod).items():
            if isinstance(val, str) and any(
                kw in val.upper() for kw in ("SELECT ", "INSERT ", "UPDATE ", "DELETE ")
            ):
                sql_blobs.append((f"{mod_name}.{attr}", val))
    for tf, sql in v3_routes.BARS_SQL_BY_TF.items():
        sql_blobs.append((f"library_cycles_v3.BARS_SQL_BY_TF[{tf}]", sql))

    write_public_re = re.compile(
        r"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+public\.", re.IGNORECASE
    )
    unqualified_cycle_re = re.compile(
        r"(?<!okxlib\.)\b(library_cycles|library_cycle_reviews|"
        r"library_cycle_review_claims|library_cycle_feedback)\b"
    )
    unqualified_market_re = re.compile(
        r"(?<!public\.)\b(feature_hourly|market_features_1m)\b"
    )

    for name, sql in sql_blobs:
        assert not write_public_re.search(sql), f"{name} writes to public.*"
        assert not unqualified_cycle_re.search(sql), (
            f"{name} has unqualified okxlib table"
        )
        assert not unqualified_market_re.search(sql), (
            f"{name} has unqualified public market table"
        )
        assert "None" not in sql, f"{name} interpolated Python None into SQL"

    assert "WHEN c.rise_pct < 50 THEN '<50'" in v3_routes.STATS_SQL
    assert "WHEN c.rise_pct >= 100 THEN '>=100'" in v3_routes.STATS_SQL


# ---------------------------------------------------------------------------
# 7. Host worker helper, US claude path, and CLI hardening flags
# ---------------------------------------------------------------------------


def test_worker_helper_limit_detection_hardening_and_parsing():
    helper = _load_worker_helper()
    assert helper.EXIT_RATE_LIMITED == 75
    assert helper.DEFAULT_MODEL == "claude-opus-5-5"
    assert helper.DEFAULT_CLAUDE_BIN == "/root/.nvm/versions/node/v26.13.0/bin/claude"

    assert helper.is_subscription_limit("You've hit your 5-hour limit, resets 8pm")
    assert helper.is_subscription_limit("Weekly limit reached")
    assert helper.is_subscription_limit("Error: HTTP 429 Too Many Requests")
    assert helper.is_subscription_limit("Rate limit resets 3am UTC")
    assert not helper.is_subscription_limit(
        '{"verdict":"keep","reason":"price bounced to 429.5 USDT"}'
    )

    verdict, err, is_err, is_json = helper.extract_verdict_object(
        json.dumps(
            {
                "is_error": False,
                "structured_output": {
                    "verdict": "keep",
                    "error": "none",
                    "start": "P1",
                    "top": "P2",
                    "end": "P3",
                    "reason": "边界准确",
                },
            }
        )
    )
    assert err is None and not is_err and is_json
    assert verdict is not None and verdict["verdict"] == "keep"

    verdict2, err2, is_err2, is_json2 = helper.extract_verdict_object(
        json.dumps({"result": '```json\n{"verdict":"reject","error":"rebound"}\n```'})
    )
    assert err2 is None and not is_err2 and is_json2
    assert verdict2 is not None and verdict2["verdict"] == "reject"

    cmd = helper.build_claude_command(
        claude_bin="/root/.nvm/versions/node/v26.13.0/bin/claude",
        model="claude-opus-5-5",
        system_prompt="sys",
    )
    assert cmd[0] == "/root/.nvm/versions/node/v26.13.0/bin/claude"
    assert "--tools" in cmd and cmd[cmd.index("--tools") + 1] == ""
    assert "--permission-mode" in cmd
    assert cmd[cmd.index("--permission-mode") + 1] == "dontAsk"
    assert "--no-session-persistence" in cmd
    assert "--json-schema" in cmd
    assert 'cwd="/tmp"' in inspect.getsource(helper.run_one)

    arr = helper.parse_input_items('[{"cycle_id":1},{"cycle_id":2}]')
    assert [x["cycle_id"] for x in arr] == [1, 2]
    jl = helper.parse_input_items('{"cycle_id":3}\n{"cycle_id":4}\n')
    assert [x["cycle_id"] for x in jl] == [3, 4]


def test_host_worker_script_and_service_config():
    sh_text = (
        REPO_ROOT / "ops" / "claude_cycle_review" / "okx_cycle_review.sh"
    ).read_text(encoding="utf-8")
    svc_text = (
        REPO_ROOT / "ops" / "claude_cycle_review" / "okx-cycle-review.service"
    ).read_text(encoding="utf-8")
    us_claude = "/root/.nvm/versions/node/v26.13.0/bin/claude"
    for text in (sh_text, svc_text):
        assert "binance" not in text.lower()
        assert "sentinelperp-api-1" in text
        assert us_claude in text
    assert "command -v claude" in sh_text
    assert "backend.library.okx_review" in sh_text
    assert "HELPER_RC == 75" in sh_text
    assert "LIMIT_SLEEP=1800" in svc_text
    assert "EXPORT_BATCH=3" in svc_text
    assert "PARALLEL=2" in svc_text


# ---------------------------------------------------------------------------
# 8. API v3 router pure tests (windowing, rounding, routes, FakeDB)
# ---------------------------------------------------------------------------


def test_v3_display_window_and_rounding():
    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    start = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    end = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    data_start = datetime(2026, 11, 5, 7, 0, tzinfo=UTC)

    ws, we, days = v3_routes.compute_display_window(
        start, end, data_start=data_start, now=now
    )
    assert (we - ws) == timedelta(days=30)
    assert days == 30.0
    assert we <= now

    _, _, zero_days = v3_routes.compute_display_window(
        start, end, data_start=None, now=now
    )
    assert zero_days == 0.0

    assert v3_routes.round_sig(0.123456789) == 0.12345679
    assert v3_routes.round_sig(float("nan")) is None
    assert v3_routes.round_usd(1234.6) == 1235
    assert v3_routes.round_usd(None) is None


def test_v3_router_paths_and_fake_db_endpoints():
    paths = {(tuple(sorted(r.methods)), r.path) for r in v3_routes.router.routes}
    assert (("GET",), "/library/v3/cycles") in paths
    assert (("GET",), "/library/v3/cycles/stats") in paths
    assert (("GET",), "/library/v3/cycles/open") in paths
    assert (("GET",), "/library/v3/cycles/{cycle_id}") in paths
    assert (("GET",), "/library/v3/cycles/{cycle_id}/bars") in paths
    assert (("POST",), "/library/v3/cycles/{cycle_id}/feedback") in paths

    class _FakeDB:
        def __init__(self) -> None:
            self.executed: list[str] = []

        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            yield

        async def execute(self, sql: str, *args: Any) -> str:
            self.executed.append(sql)
            return "SET"

        async def fetchval(self, sql: str, *args: Any) -> Any:
            if "jsonb_build_object" in sql:
                return json.dumps({"total": 12, "open": 3, "pending_review": 4})
            if "public.market_features_1m" in sql:
                return datetime(2026, 11, 5, 7, 0, tzinfo=UTC)
            return None

        async def fetchrow(self, sql: str, *args: Any) -> Any:
            if "coalesce(top_at, extreme_at)" in sql:
                t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
                return {
                    "id": 9,
                    "symbol": "EDEN-USDT-SWAP",
                    "status": "complete",
                    "start_at": t0,
                    "top_at": t0 + 12 * HOUR,
                    "low_at": t0 + 24 * HOUR,
                    "end_at": t0 + 24 * HOUR,
                }
            if "FOR UPDATE OF c" in sql:
                t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
                return {
                    "id": 9,
                    "symbol": "EDEN-USDT-SWAP",
                    "status": "complete",
                    "start_at": t0,
                    "start_price": 1.0,
                    "trigger_at": t0 + 2 * HOUR,
                    "extreme_at": t0 + 12 * HOUR,
                    "extreme_price": 1.5,
                    "low_at": t0 + 24 * HOUR,
                    "low_price": 1.1,
                    "end_at": t0 + 24 * HOUR,
                }
            if "FROM okxlib.library_cycle_feedback" in sql:
                return {"id": 44, "note": "old"}
            if "UPDATE okxlib.library_cycle_feedback" in sql:
                return {"id": 44, "note": args[1]}
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "time_bucket" in sql:
                return [
                    {
                        "t": 1796860800,
                        "o": 1.0,
                        "h": 1.2,
                        "l": 0.95,
                        "c": 1.15,
                        "volume_usd": 100000.0,
                        "buy_volume_usd": 60000.0,
                        "sell_volume_usd": 40000.0,
                        "oi_usd": 500000.0,
                        "funding_bps": 1.0,
                        "account_ls": 1.2,
                        "top_position_ls": 1.1,
                        "long_liq_usd": 0.0,
                        "short_liq_usd": 2000.0,
                        "is_final": True,
                    }
                ]
            return []

    db = _FakeDB()
    stats = asyncio.run(v3_routes.v3_cycle_stats(db))
    assert stats["total"] == 12
    assert v3_routes.STATS_TIMEOUT_SQL in db.executed

    bars_resp = asyncio.run(v3_routes.v3_cycle_bars(9, db, tf="1h"))
    assert bars_resp["cycle_id"] == 9
    assert bars_resp["count"] == 1
    assert bars_resp["bars"]["c"] == [1.15]

    fb = asyncio.run(
        v3_routes.submit_v3_cycle_feedback(
            9, db, v3_routes.CycleFeedbackRequest(note="起涨点太晚 <bad>")
        )
    )
    assert fb["user_flagged"] is True
    assert fb["updated"] is True
    assert "<" not in fb["note"]

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            v3_routes.submit_v3_cycle_feedback(
                9, db, v3_routes.CycleFeedbackRequest(note="x" * 201)
            )
        )
    assert exc_info.value.status_code == 422


# ---------------------------------------------------------------------------
# 9. Real-DB integration test (TEST_M2_DATABASE_URL, ci/backend.sh)
# ---------------------------------------------------------------------------


async def _seed_feature_hourly(
    conn: Any,
    symbol: str,
    rows: list[dict[str, Any]],
) -> None:
    await conn.executemany(
        """
        INSERT INTO public.feature_hourly (
            hour, symbol, open, close, high, low, volume_usd,
            trade_volume_usd, delta_usd, oi_usd, funding_avg, funding_last,
            basis_avg, obi_10bps_avg, long_liq_usd, short_liq_usd, liq_count,
            account_ls_last, top_account_ls_last, top_position_ls_last,
            minutes, final_minutes, trade_minutes, oi_minutes,
            funding_minutes, basis_minutes, obi_minutes
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7,
            $7, 10000.0, $8, 0.0001, 0.0001,
            2.0, 0.05, 0.0, 5000.0, 1,
            1.2, 1.1, 1.1,
            60, 60, 60, 60,
            60, 60, 60
        )
        ON CONFLICT (hour, symbol) DO UPDATE
        SET open = EXCLUDED.open,
            close = EXCLUDED.close,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            volume_usd = EXCLUDED.volume_usd,
            oi_usd = EXCLUDED.oi_usd
        """,
        [
            (
                r["hour"],
                symbol,
                r["open"],
                r["close"],
                r["high"],
                r["low"],
                r["volume_usd"],
                500_000.0 * r["close"],
            )
            for r in rows
        ],
    )


async def _insert_okx_cycle(
    conn: Any,
    symbol: str,
    cycle: dict[str, Any],
    *,
    status: str = "complete",
    evaluated_at: datetime | None = None,
) -> int:
    end_at = None if status == "open" else cycle["end_at"]
    end_reason = None if status == "open" else cycle.get("end_reason", "round_trip")
    ev_at = evaluated_at if evaluated_at is not None else cycle.get("end_at")
    return int(
        await conn.fetchval(
            """
            INSERT INTO okxlib.library_cycles (
                symbol, direction, kind, status,
                start_at, start_price, trigger_at,
                extreme_at, extreme_price, low_at, low_price,
                end_at, end_reason, evaluated_at,
                move_pct, fall_pct, hours_up, hours_down
            ) VALUES (
                $1, 'up', $2, $3,
                $4, $5, $6,
                $7, $8, $9, $10,
                $11, $12, $13,
                $14, $15, $16, $17
            )
            RETURNING id
            """,
            symbol,
            cycle.get("kind", "fast"),
            status,
            cycle["start_at"],
            cycle["start_price"],
            cycle["trigger_at"],
            cycle["extreme_at"],
            cycle["extreme_price"],
            cycle["low_at"],
            cycle["low_price"],
            end_at,
            end_reason,
            ev_at,
            cycle["move_pct"],
            cycle["fall_pct"],
            cycle["hours_up"],
            cycle["hours_down"],
        )
    )


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_okxlib_review_and_v3_api_real_db_lifecycle():
    dsn = os.environ["TEST_M2_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    tag = uuid4().hex[:8].upper()
    sym_keep = f"OKXREV_{tag}_KEEP-USDT-SWAP"
    sym_adj = f"OKXREV_{tag}_ADJ-USDT-SWAP"
    sym_rej = f"OKXREV_{tag}_REJ-USDT-SWAP"
    sym_mc = f"OKXREV_{tag}_MC-USDT-SWAP"
    sym_mo = f"OKXREV_{tag}_MO-USDT-SWAP"
    sym_defer = f"OKXREV_{tag}_DEF-USDT-SWAP"
    all_syms = [sym_keep, sym_adj, sym_rej, sym_mc, sym_mo, sym_defer]

    schema_existed = bool(
        await conn.fetchval("SELECT to_regclass('okxlib.library_cycles') IS NOT NULL")
    )
    try:
        if not schema_existed:
            mig_path = SCRIPTS / "migrate_okxlib.sql"
            ddl = (
                mig_path.read_text(encoding="utf-8")
                if mig_path.exists()
                else _OKXLIB_SCHEMA_DDL
            )
            await conn.execute(ddl)

        now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        t_base = now - 15 * DAY

        # 1) KEEP cycle -> verifies profile populated + listed in LIST_SQL/STATS_SQL
        keep_rows, keep_c = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.6, end_price=1.1
        )
        await _seed_feature_hourly(conn, sym_keep, keep_rows)
        cid_keep = await _insert_okx_cycle(
            conn, sym_keep, keep_c, evaluated_at=keep_c["end_at"]
        )

        # 2) ADJUST -> verifies move_pct ratio -> generated rise_pct (~74%, not 7400%)
        adj_rows, adj_c = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.6, end_price=1.1
        )
        for r in adj_rows:
            if r["hour"] == t_base - 6 * HOUR:
                r["open"], r["high"], r["low"], r["close"] = 0.93, 0.95, 0.92, 0.94
            elif t_base - 6 * HOUR < r["hour"] < t_base:
                r["open"], r["high"], r["low"], r["close"] = 0.95, 0.99, 0.94, 0.98
        await _seed_feature_hourly(conn, sym_adj, adj_rows)
        cid_adj = await _insert_okx_cycle(
            conn, sym_adj, adj_c, evaluated_at=adj_c["end_at"]
        )

        # 3) REJECT cycle (rise < 50% -> single-pass reject without tie-breaker)
        rej_rows, rej_c = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.35, end_price=1.08
        )
        await _seed_feature_hourly(conn, sym_rej, rej_rows)
        cid_rej = await _insert_okx_cycle(
            conn, sym_rej, rej_c, evaluated_at=rej_c["end_at"]
        )

        # 4) DEFER + evaluated_at race check (older vs newer + fresh evaluated_at)
        def_rows1, def_c1 = _build_clean_cycle_bars(
            t_base - 5 * DAY, start_price=1.0, top_price=1.5, end_price=1.08
        )
        def_rows2, def_c2 = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.5, end_price=1.08
        )
        await _seed_feature_hourly(conn, sym_defer, def_rows1 + def_rows2)
        cid_def_old = await _insert_okx_cycle(
            conn, sym_defer, def_c1, evaluated_at=def_c1["end_at"]
        )
        cid_def_new = await _insert_okx_cycle(
            conn, sym_defer, def_c2, evaluated_at=def_c2["end_at"]
        )
        # Freshly evaluated cycle (old end_at, evaluated_at = now - 1h) must NOT export
        cid_def_fresh = await _insert_okx_cycle(
            conn,
            sym_keep,
            {
                **keep_c,
                "start_at": t_base + 4 * DAY,
                "trigger_at": t_base + 4 * DAY + 4 * HOUR,
                "extreme_at": t_base + 4 * DAY + 12 * HOUR,
                "low_at": t_base + 5 * DAY,
                "end_at": t_base + 5 * DAY,
            },
            evaluated_at=now - HOUR,
        )

        # Export targeted batch for keep/adj/rej + check eligible deferral
        eligible_tasks = await rev.export_review_tasks(conn, 20, now=now)
        exported_ids = {t["cycle_id"] for t in eligible_tasks}
        # Newer cycle on sym_defer exported; older deferred (sym_rank = 1)
        assert cid_def_new in exported_ids
        assert cid_def_old not in exported_ids
        # Fresh evaluated_at NOT exported (B-P1-6)
        assert cid_def_fresh not in exported_ids
        assert {cid_keep, cid_adj, cid_rej}.issubset(exported_ids)

        # Find exact pivot IDs for cid_adj from its exported prompt
        adj_task = next(t for t in eligible_tasks if t["cycle_id"] == cid_adj)
        piv_matches = re.findall(
            r"^(P\d+)\s+([LH])\s+(\d\d-\d\d \d\d:\d\d)\s+([0-9.eE+-]+)",
            adj_task["user_prompt"],
            re.M,
        )
        p_start_id = next(
            pid
            for pid, k, _, pr in piv_matches
            if k == "L" and abs(float(pr) - 0.92) < 0.02
        )
        p_top_id = next(
            pid
            for pid, k, _, pr in piv_matches
            if k == "H" and abs(float(pr) - 1.60) < 0.02
        )
        p_end_id = next(
            pid
            for pid, k, _, pr in reversed(piv_matches)
            if k == "L" and abs(float(pr) - 1.10) < 0.05
        )

        # Apply keep, adjust, reject in one batch
        res_batch = await rev.apply_exported_responses(
            conn,
            [
                {
                    "cycle_id": cid_keep,
                    "response": {
                        "verdict": "keep",
                        "error": "none",
                        "start": "P1",
                        "top": "P2",
                        "end": "P3",
                        "reason": "边界准确",
                    },
                },
                {
                    "cycle_id": cid_adj,
                    "response": {
                        "verdict": "adjust",
                        "error": "start",
                        "start": p_start_id,
                        "top": p_top_id,
                        "end": p_end_id,
                        "reason": "起涨点前移6小时",
                    },
                },
                {
                    "cycle_id": cid_rej,
                    "response": {
                        "verdict": "reject",
                        "error": "bounce",
                        "start": "",
                        "top": "",
                        "end": "",
                        "reason": "弱反抽",
                    },
                },
            ],
            now=now,
        )
        assert res_batch["applied"] == 3
        assert res_batch["verdicts"] == {"keep": 1, "adjust": 1, "reject": 1}

        # Verify KEEP populated profile (B-P1-10)
        keep_row = await conn.fetchrow(
            "SELECT profile, rise_pct FROM okxlib.library_cycles WHERE id = $1",
            cid_keep,
        )
        assert keep_row["profile"] is not None
        assert 55.0 < float(keep_row["rise_pct"]) < 70.0

        # Verify ADJUST stored move_pct as ratio so generated rise_pct is ~74% (B-P0-2)
        adj_row = await conn.fetchrow(
            "SELECT move_pct, rise_pct, profile "
            "FROM okxlib.library_cycles WHERE id = $1",
            cid_adj,
        )
        assert 0.65 < float(adj_row["move_pct"]) < 0.85
        assert 65.0 < float(adj_row["rise_pct"]) < 85.0
        assert adj_row["profile"] is not None

        # Verify REJECT marked status='rejected'
        rej_status = await conn.fetchval(
            "SELECT status FROM okxlib.library_cycles WHERE id = $1", cid_rej
        )
        assert rej_status == "rejected"

        # Verify v3 LIST_SQL and STATS_SQL on real DB
        listed = await v3_routes.list_v3_cycles(conn, symbol=sym_keep)
        assert listed["total"] == 1
        assert listed["cycles"][0]["id"] == cid_keep
        assert listed["cycles"][0]["review_verdict"] == "keep"

        listed_adj = await v3_routes.list_v3_cycles(conn, symbol=sym_adj)
        assert listed_adj["total"] == 1
        assert listed_adj["cycles"][0]["review_verdict"] == "adjust"

        stats = await v3_routes.v3_cycle_stats(conn)
        assert stats["total"] >= 2
        assert stats["rejected"] >= 1

        # 5) MERGE_NEXT onto COMPLETE target + UNDO
        mc_rows1, mc_c1 = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.5, end_price=1.1, post_hours=12
        )
        t_mc2 = mc_c1["end_at"] + 6 * HOUR
        mc_rows2, mc_c2 = _build_clean_cycle_bars(
            t_mc2, prior_days=0, start_price=1.1, top_price=1.9, end_price=1.2
        )
        await _seed_feature_hourly(conn, sym_mc, mc_rows1 + mc_rows2)
        cid_mc1 = await _insert_okx_cycle(
            conn, sym_mc, mc_c1, evaluated_at=mc_c1["end_at"]
        )
        cid_mc2 = await _insert_okx_cycle(
            conn, sym_mc, mc_c2, evaluated_at=mc_c2["end_at"]
        )
        # User feedback enables merge_next
        fb_mc = await v3_routes.submit_v3_cycle_feedback(
            cid_mc1, conn, v3_routes.CycleFeedbackRequest(note="与下一轮合并")
        )
        assert fb_mc["user_flagged"] is True
        await rev.export_review_tasks(conn, 5, cycle_ids=[cid_mc1], now=now)
        res_mc = await rev.apply_exported_responses(
            conn,
            [
                {
                    "cycle_id": cid_mc1,
                    "response": {
                        "verdict": "merge_next",
                        "error": "end",
                        "start": "",
                        "top": "",
                        "end": "",
                        "reason": "合并同轮行情",
                    },
                }
            ],
            now=now,
        )
        assert res_mc["verdicts"] == {"merge_next": 1}
        mc1_after = await conn.fetchrow(
            "SELECT status, move_pct, rise_pct, end_at "
            "FROM okxlib.library_cycles WHERE id = $1",
            cid_mc1,
        )
        mc2_after = await conn.fetchrow(
            "SELECT status FROM okxlib.library_cycles WHERE id = $1", cid_mc2
        )
        assert mc1_after["status"] == "complete"
        assert mc2_after["status"] == "superseded"
        # move_pct ratio -> rise_pct ~ 92%, NOT 9200%
        assert 0.8 < float(mc1_after["move_pct"]) < 1.1
        assert 80.0 < float(mc1_after["rise_pct"]) < 110.0

        # Undo restores both parent and absorbed cycle
        undone = await rev.undo_review(conn, cid_mc1, apply=True)
        assert undone["undone"] is True
        assert (
            await conn.fetchval(
                "SELECT status FROM okxlib.library_cycles WHERE id = $1", cid_mc2
            )
            == "complete"
        )

        # 6) MERGE_NEXT onto OPEN target -> B-P0-5 post-completion re-review!
        mo_rows1, mo_c1 = _build_clean_cycle_bars(
            t_base, start_price=1.0, top_price=1.5, end_price=1.1, post_hours=12
        )
        t_mo2 = mo_c1["end_at"] + 6 * HOUR
        mo_rows2, mo_c2 = _build_clean_cycle_bars(
            t_mo2, prior_days=0, start_price=1.1, top_price=1.8, end_price=1.15
        )
        await _seed_feature_hourly(conn, sym_mo, mo_rows1 + mo_rows2)
        cid_mo1 = await _insert_okx_cycle(
            conn, sym_mo, mo_c1, evaluated_at=mo_c1["end_at"]
        )
        cid_mo2 = await _insert_okx_cycle(
            conn, sym_mo, mo_c2, status="open", evaluated_at=mo_c2["top_at"]
        )
        await v3_routes.submit_v3_cycle_feedback(
            cid_mo1, conn, v3_routes.CycleFeedbackRequest(note="合并进行中")
        )
        await rev.export_review_tasks(conn, 5, cycle_ids=[cid_mo1], now=now)
        res_mo = await rev.apply_exported_responses(
            conn,
            [
                {
                    "cycle_id": cid_mo1,
                    "response": {
                        "verdict": "merge_next",
                        "error": "end",
                        "start": "",
                        "top": "",
                        "end": "",
                        "reason": "合并进行中周期",
                    },
                }
            ],
            now=mo_c1["end_at"] + 12 * HOUR,
        )
        assert res_mo["verdicts"] == {"merge_next": 1}
        assert (
            await conn.fetchval(
                "SELECT status FROM okxlib.library_cycles WHERE id = $1", cid_mo1
            )
            == "open"
        )
        assert (
            await conn.fetchval(
                "SELECT status FROM okxlib.library_cycles WHERE id = $1", cid_mo2
            )
            == "superseded"
        )

        # Simulate detector later completing cid_mo1 at mo_c2["end_at"]
        final_end = mo_c2["end_at"]
        await conn.execute(
            """
            UPDATE okxlib.library_cycles
            SET status = 'complete',
                end_at = $2,
                low_at = $2,
                low_price = 1.15,
                end_reason = 'round_trip',
                evaluated_at = $2
            WHERE id = $1
            """,
            cid_mo1,
            final_end,
        )
        # B-P0-5: Must NOT appear as reviewed in LIST_SQL before post-completion review!
        listed_mo_before = await v3_routes.list_v3_cycles(conn, symbol=sym_mo)
        assert listed_mo_before["total"] == 0

        # B-P0-5: Must BE eligible for post-completion export & review!
        post_tasks = await rev.export_review_tasks(conn, 20, now=now)
        assert cid_mo1 in {t["cycle_id"] for t in post_tasks}
        res_mo_final = await rev.apply_exported_responses(
            conn,
            [
                {
                    "cycle_id": cid_mo1,
                    "response": {
                        "verdict": "keep",
                        "error": "none",
                        "start": "P1",
                        "top": "P2",
                        "end": "P3",
                        "reason": "最终完成复核通过",
                    },
                }
            ],
            now=now,
        )
        assert res_mo_final["verdicts"] == {"keep": 1}
        listed_mo_after = await v3_routes.list_v3_cycles(conn, symbol=sym_mo)
        assert listed_mo_after["total"] == 1
        assert listed_mo_after["cycles"][0]["review_verdict"] == "keep"
    finally:
        if schema_existed:
            await conn.execute(
                "DELETE FROM okxlib.library_cycle_feedback "
                "WHERE symbol = ANY($1::text[])",
                all_syms,
            )
            await conn.execute(
                "DELETE FROM okxlib.library_cycle_reviews "
                "WHERE symbol = ANY($1::text[])",
                all_syms,
            )
            await conn.execute(
                "DELETE FROM okxlib.library_cycles WHERE symbol = ANY($1::text[])",
                all_syms,
            )
        else:
            await conn.execute("DROP SCHEMA IF EXISTS okxlib CASCADE")
        await conn.execute(
            "DELETE FROM public.feature_hourly WHERE symbol = ANY($1::text[])",
            all_syms,
        )
        await conn.close()
