"""Pure unit tests for OKX v3 review engine, host worker helper, and v3 API routes."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from fastapi import HTTPException

from backend.api.routes import library_cycles_v3 as v3_routes
from backend.library import okx_review as rev

UTC = timezone.utc
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
REPO_ROOT = Path(__file__).resolve().parents[1]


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
    # Rise from t0 to t0 + rise_hours
    for h in range(rise_hours + 1):
        ts = t0 + h * HOUR
        frac = h / max(1, rise_hours)
        p = start_price + (top_price - start_price) * frac
        rows.append(_make_bar_row(ts, p * 0.995, p, p * 0.99, p))
    top_at = t0 + rise_hours * HOUR
    # Fall from top_at + 1h to top_at + fall_hours
    for h in range(1, fall_hours + 1):
        ts = top_at + h * HOUR
        frac = h / max(1, fall_hours)
        p = top_price - (top_price - end_price) * frac
        rows.append(_make_bar_row(ts, p * 1.005, p * 1.01, p, p))
    end_at = top_at + fall_hours * HOUR
    # Flat post-cycle
    for h in range(1, post_hours + 1):
        ts = end_at + h * HOUR
        p = end_price * 1.02
        rows.append(_make_bar_row(ts, p, p * 1.01, p * 0.99, p))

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
        "move_pct": (top_price / (start_price * 0.99) - 1.0) * 100.0,
        "fall_pct": (1.0 - end_price / top_price) * 100.0,
        "hours_up": float(rise_hours),
        "hours_down": float(fall_hours),
    }
    return rows, cycle


# ---------------------------------------------------------------------------
# 1. Fix 1: nearest_pivot bounds + synthetic non-wick start pivot
# ---------------------------------------------------------------------------


def test_nearest_pivot_respects_min_and_max_time():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    pivots = [
        rev.Pivot(1, "L", t0 - 10 * HOUR, 0.95),
        rev.Pivot(2, "H", t0, 1.50),
        rev.Pivot(3, "L", t0 + 2 * HOUR, 1.00),
    ]
    # Unbounded nearest L to t0 - 1h would pick P3 (3h away vs 9h away).
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L") == 2
    # Bounded by max_time=top_at (t0) must pick P1.
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L", max_time=t0) == 0
    # Bounded by min_time=top_at (t0) must pick P3.
    assert rev.nearest_pivot(pivots, t0 - HOUR, "L", min_time=t0) == 2


def test_synthetic_non_wick_start_pivot_inserted_when_only_wick_low_exists():
    t0 = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    # 5 days flat at 1.0, then a deep lower-wick crash bar at t0 - 6h,
    # then a clean climb starting at t0.
    for i in range(120, 0, -1):
        ts = t0 - i * HOUR
        if i == 6:
            # Lower wick: open=1.0, close=1.0, low=0.70 (body_lo > low * 1.05)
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
    assert non_wick_before_top, "Expected a synthetic non-wick L pivot before top_at"
    assert [p.index for p in pivots] == list(range(1, len(pivots) + 1))
    assert all(pivots[i].time <= pivots[i + 1].time for i in range(len(pivots) - 1))


# ---------------------------------------------------------------------------
# 2. Fix 2: invalid_retry prompt injection + second-attempt keep fallback
# ---------------------------------------------------------------------------


def test_invalid_retry_prompt_injects_validation_error():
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


def test_fallback_invalid_to_keep_rules():
    invalid_res = rev.ValidationResult(
        False,
        "invalid",
        "start",
        "bad move",
        validation_error="start_moved_too_early",
    )
    # Normal cycle with valid baseline -> falls back to keep
    res, meta = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=False, baseline_ok=True
    )
    assert res.valid is True
    assert res.verdict == "keep"
    assert "AI两次调整均未通过校验（start_moved_too_early），按程序原边界保留。" in res.reason
    assert meta["fallback_from_invalid"] is True

    # Open user feedback -> must NOT fall back to keep
    res_fb, meta_fb = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=True, baseline_ok=True
    )
    assert res_fb.verdict == "invalid"
    assert "fallback_from_invalid" not in meta_fb

    # Invalid baseline -> must NOT fall back to keep
    res_bad, _ = rev._fallback_invalid_to_keep(
        invalid_res, {"calls": []}, has_open_user_feedback=False, baseline_ok=False
    )
    assert res_bad.verdict == "invalid"


# ---------------------------------------------------------------------------
# 3 & 4. Fix 3 (symmetric 48h cap) + Fix 4 (binding user flag 7d cap & no keep)
# ---------------------------------------------------------------------------


def test_symmetric_start_cap_48h_and_user_feedback_7d_override():
    assert rev.MAX_START_EARLIER == timedelta(hours=48)
    assert rev.MAX_START_LATER == timedelta(hours=48)
    assert rev.REBOUND_LOOKBACK == 7 * DAY
    assert rev.CASE_MIN_WINDOW == 7 * DAY

    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    # 12 days prior at 1.0, then a trough 78h before t0 at 0.85, rising steadily
    # through t0 (1.0) to top at t0 + 72h (1.80), then falling to 1.05.
    for i in range(12 * 24, 0, -1):
        ts = t0 - i * HOUR
        if i == 78:
            rows.append(_make_bar_row(ts, 0.86, 0.87, 0.85, 0.86))
        elif i < 78:
            p = 0.86 + (1.0 - 0.86) * ((78 - i) / 78.0)
            rows.append(_make_bar_row(ts, p, p * 1.01, p * 0.99, p))
        else:
            rows.append(_make_bar_row(ts, 1.0, 1.01, 0.99, 1.0))
    # Secondary dip 60h after t0 before top at t0 + 84h (for start_moved_too_late)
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

    # Moving start 60h LATER without user feedback -> start_moved_too_late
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

    # Moving start 78h EARLIER without user feedback -> start_moved_too_early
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

    # Same -78h move WITH open user feedback -> allowed (7d cap)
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

    # keep is forbidden under open user feedback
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
        user_feedback={"note": "起涨点在3天前", "prev_verdict": "keep", "prev_reason": "old"},
    )
    assert "用户人工复核提醒" in prompt
    assert "7 天" in prompt
    assert "<user_feedback>起涨点在3天前</user_feedback>" in prompt


# ---------------------------------------------------------------------------
# 5. Fix 5: wick fix materiality guard + immaterial prefix + no Binance mention
# ---------------------------------------------------------------------------


def test_wick_fix_is_not_downgraded_while_non_wick_immaterial_gets_prefix():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    rows, cycle = _build_clean_cycle_bars(
        t0, start_price=1.0, top_price=1.6, end_price=1.1
    )
    # Make the original start bar at t0 a lower wick (open=1.0, close=1.0, low=0.90)
    for row in rows:
        if row["hour"] == t0:
            row["open"] = 1.0
            row["close"] = 1.0
            row["low"] = 0.90
    cycle["start_price"] = 0.90
    bars = rev._bar_tuples(rows)

    # Move start by only +2h (<=4h) and +2% (<=5%) off the wick bar -> MUST stay adjust!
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

    # Restore t0 as clean non-wick bar; +1h / <5% shift downgrades to keep with prefix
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


# ---------------------------------------------------------------------------
# 6. 30-day end extension, review_bar_hi, and prior 30d soft bounce hint
# ---------------------------------------------------------------------------


def test_30_day_rules_and_soft_bounce_hint():
    assert rev.MAX_END_LATER == 30 * DAY
    assert rev.MAX_END_AFTER_TOP == 30 * DAY
    assert rev.PRIOR_30D_LOOKBACK == 30 * DAY

    t0 = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    top_at = t0 + 12 * HOUR
    cycle = {"top_at": top_at, "extreme_at": top_at}
    assert rev.review_bar_hi(cycle, top_at + 10 * DAY) == top_at + 10 * DAY
    assert rev.review_bar_hi(cycle, top_at + 45 * DAY) == top_at + 30 * DAY

    # Soft bounce hint triggers when rise < 50% and prior 30d peak >= 1.15 * top_close
    rows, small_cycle = _build_clean_cycle_bars(
        t0,
        prior_days=20,
        start_price=1.0,
        top_price=1.35,
        end_price=1.05,
        prior_price=1.0,
    )
    # Higher peak 15d before start_at (outside 7d Rule 8, inside 30d soft hint)
    for row in rows:
        if row["hour"] == t0 - 15 * DAY:
            row["open"] = 1.9
            row["high"] = 2.0
            row["low"] = 1.85
            row["close"] = 1.95
    bars = rev._bar_tuples(rows)
    hint = rev._prior_30d_context_note(
        small_cycle["start_at"],
        small_cycle["top_at"],
        small_cycle["start_price"],
        small_cycle["top_price"],
        bars,
    )
    assert hint is not None and "非硬性拒绝" in hint

    # Does NOT trigger when rise >= 50%
    no_hint = rev._prior_30d_context_note(
        small_cycle["start_at"],
        small_cycle["top_at"],
        1.0,
        1.65,
        bars,
    )
    assert no_hint is None


def test_bar_tuples_fallback_when_open_is_null():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    tuples = rev._bar_tuples(
        [{"hour": t0, "open": None, "high": 1.2, "low": 0.9, "close": 1.1}]
    )
    assert len(tuples) == 1
    assert tuples[0][1] == 1.1  # open falls back to close


# ---------------------------------------------------------------------------
# 7. Schema-qualification & zero public.* write audit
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
        assert not unqualified_cycle_re.search(
            sql
        ), f"{name} has unqualified okxlib table"
        assert not unqualified_market_re.search(
            sql
        ), f"{name} has unqualified public market table"


# ---------------------------------------------------------------------------
# 8. Host worker helper & shell/systemd configuration
# ---------------------------------------------------------------------------


def test_worker_helper_limit_detection_and_parsing():
    helper = _load_worker_helper()
    assert helper.EXIT_RATE_LIMITED == 75
    assert helper.DEFAULT_MODEL == "claude-opus-5-5"

    assert helper.is_subscription_limit("You've hit your 5-hour limit, resets 8pm")
    assert helper.is_subscription_limit("Weekly limit reached")
    assert helper.is_subscription_limit("Error: HTTP 429 Too Many Requests")
    assert helper.is_subscription_limit("Rate limit resets 3am UTC")
    assert not helper.is_subscription_limit(
        '{"verdict":"keep","reason":"price bounced to 429.5 USDT"}'
    )

    # Structured output envelope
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

    # Fenced JSON inside result
    verdict2, err2, is_err2, is_json2 = helper.extract_verdict_object(
        json.dumps({"result": '```json\n{"verdict":"reject","error":"rebound"}\n```'})
    )
    assert err2 is None and not is_err2 and is_json2
    assert verdict2 is not None and verdict2["verdict"] == "reject"

    # CLI command disables tools and passes schema
    cmd = helper.build_claude_command(
        claude_bin="/root/.local/bin/claude",
        model="claude-opus-5-5",
        system_prompt="sys",
    )
    assert cmd[0] == "/root/.local/bin/claude"
    assert "--tools" in cmd and cmd[cmd.index("--tools") + 1] == ""
    assert "--no-session-persistence" in cmd
    assert "--json-schema" in cmd

    # Input parser accepts both JSON array and JSONL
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
    for text in (sh_text, svc_text):
        assert "binance" not in text.lower()
        assert "sentinelperp-api-1" in text
        assert "/root/.local/bin/claude" in text
    assert "backend.library.okx_review" in sh_text
    assert "HELPER_RC == 75" in sh_text
    assert "LIMIT_SLEEP=1800" in svc_text
    assert "EXPORT_BATCH=3" in svc_text
    assert "PARALLEL=2" in svc_text


# ---------------------------------------------------------------------------
# 9. API v3 router pure tests (windowing, rounding, routes, FakeDB)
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

    # Missing data_start -> 0.0 days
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
            if "CYCLE_FOR_BARS" in sql or "coalesce(top_at, extreme_at)" in sql:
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
