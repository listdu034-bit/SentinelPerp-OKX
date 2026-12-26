"""Isolated OKX v3 cycle library: Tokyo rules + wick-safe detector on okxlib.*.

All writes target schema-qualified ``okxlib.*`` tables only. Reads of
``public.feature_hourly`` are strictly read-only. ``public.library_cycles`` and
every live-trading path remain untouched.

CLI usage:
  python -m backend.library.okx_v3 --dry-run [--symbols SYM1,SYM2] [--start ISO]
  python -m backend.library.okx_v3 --apply [--symbols SYM1,SYM2] [--start ISO]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
from collections import defaultdict, deque
from collections.abc import Mapping, Sequence
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from itertools import batched, groupby
from time import perf_counter
from typing import Any

import asyncpg

from backend.features.hourly import HOUR, floor_hour
from backend.library.cycle_detector import (
    BASE_HOURS,
    DAY,
    ROUND_TRIP_TAIL,
    Cycle,
    detect,
    ready_before,
)
from backend.library.cycles import MINUTE, final_minute
from backend.library.okx_reports import invalidate_cycle_report

OKXLIB_LOCK = 420240
CASE_MIN_WINDOW = 7 * DAY
REBOUND_LOOKBACK = 7 * DAY
REBOUND_MIN_PRIOR_BARS = 72
STATUS_ORDER = ("open", "complete", "abandoned", "rejected", "superseded")

FIELDS = tuple(field.name for field in fields(Cycle) if field.name != "id")
VALUE_COLUMNS = (
    *FIELDS,
    "kind",
    "status",
    "move_pct",
    "fall_pct",
    "hours_up",
    "hours_down",
)
NAMES = ", ".join(VALUE_COLUMNS)
BINDINGS = ", ".join(f"${index}" for index in range(1, len(VALUE_COLUMNS) + 1))
UPDATE = ", ".join(f"{col} = EXCLUDED.{col}" for col in VALUE_COLUMNS)

_REVIEW_GUARD = (
    "(okxlib.library_cycles.status = 'open' "
    "OR (okxlib.library_cycles.status NOT IN ('rejected', 'superseded') "
    "AND NOT EXISTS ("
    "SELECT 1 FROM okxlib.library_cycle_reviews r "
    "WHERE r.cycle_id = okxlib.library_cycles.id AND r.applied IS TRUE"
    ")))"
)

UPSERT_CYCLE_SQL = f"""
INSERT INTO okxlib.library_cycles ({NAMES}, sources)
VALUES ({BINDINGS}, ARRAY['detector'])
ON CONFLICT (symbol, direction, trigger_at) WHERE 'detector' = ANY(sources)
DO UPDATE SET {UPDATE}, updated_at = now()
WHERE {_REVIEW_GUARD}
RETURNING *
"""

UPDATE_CYCLE_SQL = f"""
UPDATE okxlib.library_cycles
SET ({NAMES}) = ({BINDINGS}), updated_at = now()
WHERE id = ${len(VALUE_COLUMNS) + 1} AND {_REVIEW_GUARD}
RETURNING *
"""

HOURS_SQL = """
SELECT symbol, hour, coalesce(open, close) AS open, high, low, close, volume_usd
FROM public.feature_hourly
WHERE symbol = ANY($1::text[]) AND hour >= $2 AND hour < $3
ORDER BY symbol, hour
"""

EARLIEST_HOURS_SQL = """
SELECT s.symbol, h.earliest
FROM unnest($1::text[]) AS s(symbol)
CROSS JOIN LATERAL (
    SELECT hour AS earliest
    FROM public.feature_hourly
    WHERE symbol = s.symbol
    ORDER BY hour ASC
    LIMIT 1
) h
"""

UPDATE_REBOUND_GATE_SQL = """
UPDATE okxlib.library_cycles
SET prior_high_close = $2, breakout_at = $3, updated_at = now()
WHERE id = $1
RETURNING *
"""

OKXLIB_EARLIEST_CTE_SQL = """
earliest_by_sym AS (
    SELECT s.symbol, fh.earliest
    FROM (
        SELECT DISTINCT symbol
        FROM okxlib.library_cycles
        WHERE direction = 'up' AND status <> 'superseded'
    ) s
    LEFT JOIN LATERAL (
        SELECT min(hour) AS earliest
        FROM public.feature_hourly
        WHERE symbol = s.symbol
    ) fh ON true
)
"""


def okxlib_case_window_joins(earliest_expr: str = "e.earliest") -> str:
    """SQL LATERAL joins computing (win_start, win_end) matching case_window()."""
    return f"""
CROSS JOIN LATERAL (
    SELECT CASE
        WHEN c.end_at IS NULL THEN NULL
        ELSE GREATEST(
            0,
            ceil(
                extract(epoch FROM (
                    interval '7 days' - GREATEST(interval '0', c.end_at - c.start_at)
                )) / 3600.0
            )::int
        )
    END AS missing_h
) mw
CROSS JOIN LATERAL (
    SELECT
        (mw.missing_h / 2) * interval '1 hour' AS pad_before,
        (mw.missing_h - (mw.missing_h / 2)) * interval '1 hour' AS pad_after,
        CASE
            WHEN {earliest_expr} IS NULL THEN NULL
            ELSE LEAST({earliest_expr}, c.start_at)
        END AS eff_earliest
) pad
CROSS JOIN LATERAL (
    SELECT
        CASE
            WHEN mw.missing_h IS NULL THEN NULL
            WHEN mw.missing_h <= 0 THEN c.start_at
            WHEN pad.eff_earliest IS NOT NULL
                 AND c.start_at - pad.pad_before < pad.eff_earliest
                THEN pad.eff_earliest
            ELSE c.start_at - pad.pad_before
        END AS win_start,
        CASE
            WHEN mw.missing_h IS NULL THEN NULL
            WHEN mw.missing_h <= 0 THEN c.end_at
            WHEN pad.eff_earliest IS NOT NULL
                 AND c.start_at - pad.pad_before < pad.eff_earliest
                THEN c.end_at + pad.pad_after
                     + (pad.eff_earliest - (c.start_at - pad.pad_before))
            ELSE c.end_at + pad.pad_after
        END AS win_end
) win
"""


def case_window(
    start_at: datetime,
    end_at: datetime,
    *,
    earliest: datetime | None = None,
) -> tuple[datetime, datetime]:
    """Return the >=7-day padded (win_start, win_end) for a completed cycle."""
    duration = max(timedelta(0), end_at - start_at)
    missing = CASE_MIN_WINDOW - duration
    if missing <= timedelta(0):
        return start_at, end_at
    missing_h = int((missing + HOUR - timedelta(microseconds=1)) // HOUR)
    pad_before = (missing_h // 2) * HOUR
    pad_after = (missing_h - missing_h // 2) * HOUR
    win_start = start_at - pad_before
    win_end = end_at + pad_after
    if earliest is not None:
        eff_earliest = min(earliest, start_at)
        if win_start < eff_earliest:
            shortfall = eff_earliest - win_start
            win_start = eff_earliest
            win_end = win_end + shortfall
    return win_start, win_end


def _finite_pos(value: Any) -> bool:
    if value is None:
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num) and num > 0


def compute_rebound_gate(
    start_at: datetime,
    extreme_at: datetime,
    bars: Sequence[Mapping[str, Any]],
    *,
    prior_high_close: float | None = None,
    breakout_at: datetime | None = None,
    recompute_prior: bool = False,
) -> tuple[float | None, datetime | None]:
    """Compute causal (prior_high_close, breakout_at) for Tokyo Rule 8 (7d rebound).

    - prior_high_close: max finite positive hourly close in [start_at - 7d, start_at),
      or None when fewer than 72 valid hourly bars exist (new listing exempt).
    - breakout_at: earliest finalized hourly bar in [start_at, extreme_at] whose close
      is strictly greater than prior_high_close, or None until then (or new listings).
    """
    if recompute_prior:
        prior_lo = start_at - REBOUND_LOOKBACK
        prior_closes = [
            float(bar["close"])
            for bar in bars
            if prior_lo <= bar["hour"] < start_at and _finite_pos(bar["close"])
        ]
        prior_hi = (
            None if len(prior_closes) < REBOUND_MIN_PRIOR_BARS else max(prior_closes)
        )
    else:
        prior_hi = float(prior_high_close) if prior_high_close is not None else None

    if prior_hi is None:
        return None, None

    if (
        not recompute_prior
        and breakout_at is not None
        and start_at <= breakout_at <= extreme_at
    ):
        return prior_hi, breakout_at

    rise_bars = [
        bar
        for bar in bars
        if start_at <= bar["hour"] <= extreme_at and _finite_pos(bar["close"])
    ]
    rise_bars.sort(key=lambda bar: bar["hour"])
    for bar in rise_bars:
        if float(bar["close"]) > prior_hi:
            return prior_hi, bar["hour"]
    return prior_hi, None


def is_rebound_gated_out(cycle: Mapping[str, Any]) -> bool:
    """True when a cycle has a prior 7d high close and has not broken above it."""
    prior_hi = cycle["prior_high_close"] if "prior_high_close" in cycle else None
    breakout_at = cycle["breakout_at"] if "breakout_at" in cycle else None
    return prior_hi is not None and breakout_at is None


def detect_okx_v3(
    symbol: str,
    rows,
    *,
    start: datetime | None = None,
    existing=(),
    complete_from: datetime | None = None,
):
    """Run cycle_detector.detect() with Tokyo rules + wick-safe mode enabled."""
    return detect(
        symbol,
        rows,
        start=start,
        existing=existing,
        complete_from=complete_from,
        use_base_trigger=False,
        rt_tail=ROUND_TRIP_TAIL,
        split_on_new_high=True,
        ignore_wicks=True,
    )


async def earliest_hours(db, symbols: Sequence[str]) -> dict[str, datetime]:
    unique = sorted(set(symbols))
    if not unique:
        return {}
    rows = await db.fetch(EARLIEST_HOURS_SQL, unique)
    return {row["symbol"]: row["earliest"] for row in rows}


async def save_cycle(db, cycle: Cycle):
    values = tuple(getattr(cycle, column) for column in VALUE_COLUMNS)
    if cycle.id is not None:
        return await db.fetchrow(UPDATE_CYCLE_SQL, *values, cycle.id)
    return await db.fetchrow(UPSERT_CYCLE_SQL, *values)


async def _sync_rebound_gate(
    db,
    saved,
    rows: Sequence[Mapping[str, Any]],
    *,
    prior=None,
    loaded_from: datetime | None = None,
):
    prior_lo = saved["start_at"] - REBOUND_LOOKBACK
    recompute_prior = (
        prior is None
        or prior["start_at"] != saved["start_at"]
        or saved["prior_high_close"] is None
    )
    bars_for_gate: Sequence[Mapping[str, Any]] = rows
    if recompute_prior and loaded_from is not None and prior_lo < loaded_from:
        extra = await db.fetch(HOURS_SQL, [saved["symbol"]], prior_lo, loaded_from)
        bars_for_gate = [*extra, *rows]

    prior_hi, breakout_at = compute_rebound_gate(
        saved["start_at"],
        saved["extreme_at"],
        bars_for_gate,
        prior_high_close=saved["prior_high_close"],
        breakout_at=saved["breakout_at"],
        recompute_prior=recompute_prior,
    )
    if saved["prior_high_close"] != prior_hi or saved["breakout_at"] != breakout_at:
        saved = await db.fetchrow(
            UPDATE_REBOUND_GATE_SQL,
            saved["id"],
            prior_hi,
            breakout_at,
        )
    return saved


async def _populate_rebound_gate(db, cycle_rows: Sequence[Mapping[str, Any]]) -> dict:
    by_symbol: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in cycle_rows:
        by_symbol[row["symbol"]].append(row)
    updated = {}
    for symbol, sym_rows in by_symbol.items():
        lo = min(r["start_at"] for r in sym_rows) - REBOUND_LOOKBACK
        hi = max(r["extreme_at"] for r in sym_rows) + HOUR
        bars = await db.fetch(HOURS_SQL, [symbol], lo, hi)
        for row in sym_rows:
            prior_hi, breakout_at = compute_rebound_gate(
                row["start_at"],
                row["extreme_at"],
                bars,
                recompute_prior=True,
            )
            if row["prior_high_close"] != prior_hi or row["breakout_at"] != breakout_at:
                row = await db.fetchrow(
                    UPDATE_REBOUND_GATE_SQL,
                    row["id"],
                    prior_hi,
                    breakout_at,
                )
            updated[row["id"]] = row
    return updated


async def supersede_cycle(
    db,
    cycle_id: int,
    *,
    reason: str = "superseded by re-detection",
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Mark an okxlib cycle superseded without deleting it (preserves full undo)."""
    as_of = now or datetime.now(timezone.utc)
    row = await db.fetchrow(
        """
        UPDATE okxlib.library_cycles
        SET status = 'superseded',
            sources = array_replace(sources, 'detector', 'superseded_detector'),
            end_at = coalesce(end_at, evaluated_at, trigger_at),
            updated_at = now()
        WHERE id = $1
        RETURNING *
        """,
        cycle_id,
    )
    if row is None:
        return None

    reviews_unapplied = 0
    if await db.fetchval(
        "SELECT to_regclass('okxlib.library_cycle_reviews') IS NOT NULL"
    ):
        res = await db.execute(
            "UPDATE okxlib.library_cycle_reviews SET applied = FALSE "
            "WHERE cycle_id = $1 AND applied IS TRUE",
            cycle_id,
        )
        reviews_unapplied = int(res.rsplit(" ", 1)[1])

    if await db.fetchval(
        "SELECT to_regclass('okxlib.library_cycle_review_claims') IS NOT NULL"
    ):
        await db.execute(
            "DELETE FROM okxlib.library_cycle_review_claims WHERE cycle_id = $1",
            cycle_id,
        )

    resolved_feedback_ids: list[int] = []
    if await db.fetchval(
        "SELECT to_regclass('okxlib.library_cycle_feedback') IS NOT NULL"
    ):
        fb_rows = await db.fetch(
            """
            UPDATE okxlib.library_cycle_feedback
            SET resolved_at = $2,
                resolved_review_id = NULL,
                resolution_note = $3
            WHERE cycle_id = $1
              AND source = 'user'
              AND resolved_at IS NULL
            RETURNING id
            """,
            cycle_id,
            as_of,
            reason,
        )
        resolved_feedback_ids = [int(r["id"]) for r in fb_rows]

    await invalidate_cycle_report(db, int(cycle_id))

    return {
        "cycle_id": int(cycle_id),
        "reviews_unapplied": reviews_unapplied,
        "resolved_feedback_ids": resolved_feedback_ids,
    }


async def run_okxlib_hourly(db, now: datetime) -> dict[str, Any]:
    """Hourly detector tick for okxlib.* (runs under OKXLIB_LOCK in M2Runtime)."""
    began = perf_counter()
    await db.execute("SET LOCAL statement_timeout = '30s'")
    through = final_minute(now)
    end = floor_hour(through + MINUTE)
    start = end - 48 * HOUR

    names = await db.fetch(
        "SELECT DISTINCT symbol FROM public.feature_hourly "
        "WHERE hour >= $1 AND hour < $2",
        start,
        end,
    )
    open_rows = await db.fetch(
        "SELECT * FROM okxlib.library_cycles "
        "WHERE direction = 'up' AND status = 'open' "
        "ORDER BY trigger_at, id"
    )
    pending = {row["id"]: row for row in open_rows}
    start = min(
        [
            start,
            *(
                row["evaluated_at"] + HOUR
                for row in pending.values()
                if row["evaluated_at"] is not None
            ),
        ]
    )
    closed_rows = await db.fetch(
        "SELECT * FROM okxlib.library_cycles "
        "WHERE direction = 'up' "
        "AND status NOT IN ('open', 'superseded') "
        "AND coalesce(evaluated_at, end_at) >= $1 "
        "AND (status = 'rejected' OR end_reason IS DISTINCT FROM 'unverified') "
        "ORDER BY trigger_at, id",
        start,
    )
    stored = sorted(
        [*open_rows, *closed_rows],
        key=lambda row: (row["trigger_at"], row["id"]),
    )
    existing: dict[str, list[Cycle]] = {}
    for row in stored:
        existing.setdefault(row["symbol"], []).append(
            Cycle(**{key: row[key] for key in (*FIELDS, "id")})
        )

    read_start = min(
        [
            start - BASE_HOURS * HOUR - REBOUND_LOOKBACK,
            *(row["extreme_at"] for row in pending.values()),
            *(row["start_at"] - REBOUND_LOOKBACK for row in pending.values()),
        ]
    )
    complete_from = read_start + BASE_HOURS * HOUR
    updated = 0

    for batch in batched(sorted({row["symbol"] for row in names}), 30):
        data = await db.fetch(HOURS_SQL, list(batch), read_start, end)
        for symbol, group in groupby(data, key=lambda row: row["symbol"]):
            rows = list(group)
            complete = complete_from
            if not ready_before(rows, start, complete_from):
                older = await db.fetch(
                    HOURS_SQL,
                    [symbol],
                    datetime.min.replace(tzinfo=timezone.utc),
                    read_start,
                )
                rows = [*older, *rows]
                complete = None
            for cycle in detect_okx_v3(
                symbol,
                rows,
                start=start,
                existing=existing.get(symbol, ()),
                complete_from=complete,
            ):
                prior = pending.get(cycle.id)
                if prior is not None and prior["evaluated_at"] == cycle.evaluated_at:
                    continue
                saved = await save_cycle(db, cycle)
                if saved is None:
                    if cycle.id is not None:
                        pending.pop(cycle.id, None)
                    continue
                saved = await _sync_rebound_gate(
                    db,
                    saved,
                    rows,
                    prior=prior,
                    loaded_from=None if complete is None else read_start,
                )
                pending[saved["id"]] = saved
                updated += 1

    return {
        "symbols": len(names),
        "cycles": len(pending),
        "updated": updated,
        "seconds": round(perf_counter() - began, 3),
    }


def _parse_iso_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_symbols(raw: str | None) -> list[str] | None:
    """Parse comma-separated symbol list preserving order without duplicates."""
    if raw is None:
        return None
    symbols: list[str] = []
    seen: set[str] = set()
    for part in raw.split(","):
        sym = part.strip()
        if not sym:
            continue
        if sym not in seen:
            seen.add(sym)
            symbols.append(sym)
    if not symbols:
        raise ValueError("at least one symbol is required for --symbols")
    return symbols


def _cycle_key(item) -> tuple:
    if isinstance(item, Mapping):
        return (
            item["trigger_at"],
            item["start_at"],
            item["extreme_at"],
            item["end_at"],
        )
    return (item.trigger_at, item.start_at, item.extreme_at, item.end_at)


def _decode_json_map(value: Any) -> dict | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return dict(value) if isinstance(value, Mapping) else None


def _parse_bound_ts(value: Any, fallback: datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return _parse_iso_utc(value)
    return fallback


def _bounds_triple(bounds: Mapping | None) -> tuple | None:
    if not bounds or not bounds.get("start_at") or not bounds.get("extreme_at"):
        return None
    start_at = _parse_bound_ts(bounds.get("start_at"), None)
    extreme_at = _parse_bound_ts(bounds.get("extreme_at"), None)
    end_at = _parse_bound_ts(bounds.get("end_at"), None) if "end_at" in bounds else None
    if start_at is None or extreme_at is None:
        return None
    return (start_at, extreme_at, end_at)


def _stored_detector_key(row: Mapping, reviews: Sequence[Mapping] = ()) -> tuple:
    """Recover raw detector (trigger_at, start_at, extreme_at, end_at) for a row."""
    applied_reviews = [r for r in reviews if r.get("applied")]
    if applied_reviews:
        applied_reviews.sort(key=lambda r: int(r["id"]))
        earliest_applied = next(
            (r for r in applied_reviews if _decode_json_map(r.get("old_bounds"))),
            None,
        )
        if earliest_applied is not None:
            cur_old = _decode_json_map(earliest_applied.get("old_bounds"))
            cur_id = int(earliest_applied["id"])
            prior_adjusts = sorted(
                (
                    r
                    for r in reviews
                    if int(r["id"]) < cur_id and r.get("verdict") == "adjust"
                ),
                key=lambda r: int(r["id"]),
                reverse=True,
            )
            for prev in prior_adjusts:
                prev_new = _decode_json_map(prev.get("new_bounds"))
                prev_old = _decode_json_map(prev.get("old_bounds"))
                if (
                    prev_new is not None
                    and prev_old is not None
                    and _bounds_triple(prev_new) is not None
                    and _bounds_triple(prev_new) == _bounds_triple(cur_old)
                ):
                    cur_old = prev_old
            if cur_old is not None:
                start_at = (
                    _parse_bound_ts(cur_old.get("start_at"), row["start_at"])
                    if "start_at" in cur_old
                    else row["start_at"]
                )
                extreme_at = (
                    _parse_bound_ts(cur_old.get("extreme_at"), row["extreme_at"])
                    if "extreme_at" in cur_old
                    else row["extreme_at"]
                )
                end_at = (
                    _parse_bound_ts(cur_old.get("end_at"), row["end_at"])
                    if "end_at" in cur_old
                    else row["end_at"]
                )
                return (row["trigger_at"], start_at, extreme_at, end_at)
    return _cycle_key(row)


def _diff_cycle_item(item) -> dict[str, Any]:
    if isinstance(item, Mapping):
        cid = int(item["id"]) if item.get("id") is not None else None
        status = item["status"]
        start_at = item["start_at"].isoformat()
        start_price = float(item["start_price"])
        top_at = item["extreme_at"].isoformat()
        top_price = float(item["extreme_price"])
        end_at = item["end_at"].isoformat() if item["end_at"] is not None else None
        end_reason = item.get("end_reason")
        trigger_at = item["trigger_at"].isoformat()
    else:
        cid = item.id
        status = item.status
        start_at = item.start_at.isoformat()
        start_price = float(item.start_price)
        top_at = item.extreme_at.isoformat()
        top_price = float(item.extreme_price)
        end_at = item.end_at.isoformat() if item.end_at is not None else None
        end_reason = item.end_reason
        trigger_at = item.trigger_at.isoformat()
    rise_pct = (
        round((top_price / start_price - 1.0) * 100.0, 2) if start_price > 0 else None
    )
    return {
        "id": cid,
        "status": status,
        "start_at": start_at,
        "start_price": start_price,
        "top_at": top_at,
        "top_price": top_price,
        "end_at": end_at,
        "end_reason": end_reason,
        "trigger_at": trigger_at,
        "rise_pct": rise_pct,
    }


async def history(
    db,
    end: datetime,
    *,
    start: datetime | None = None,
    symbols: Sequence[str] | None = None,
):
    """Stream OKX v3 cycles from public.feature_hourly (1 symbol per query)."""
    oldest = await db.fetchval("SELECT min(hour) FROM public.feature_hourly")
    if oldest is None:
        return
    read_from = max(oldest, start - BASE_HOURS * HOUR) if start is not None else oldest
    if symbols is not None:
        symbol_list = sorted(set(symbols))
        names = (
            await db.fetch(
                "SELECT DISTINCT symbol FROM public.feature_hourly "
                "WHERE symbol = ANY($1::text[]) ORDER BY symbol",
                symbol_list,
            )
            if symbol_list
            else []
        )
    else:
        names = await db.fetch(
            "SELECT DISTINCT symbol FROM public.feature_hourly ORDER BY symbol"
        )
    for batch in batched((row["symbol"] for row in names), 1):
        hours = await db.fetch(HOURS_SQL, list(batch), read_from, end)
        for symbol, rows in groupby(hours, key=lambda row: row["symbol"]):
            for cycle in detect_okx_v3(symbol, rows, start=start):
                yield cycle


async def backfill_okxlib(
    db,
    now: datetime,
    *,
    apply: bool = False,
    start: datetime | None = None,
    symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Replay OKX v3 detection against public.feature_hourly into okxlib.library_cycles.

    In dry-run mode (``apply=False``), runs strictly read-only and prints per-symbol
    stored vs new cycles with zero writes. In ``apply=True`` mode, unchanged rows keep
    their id and reviews, changed rows are marked ``superseded`` (never deleted), and
    new cycles are inserted with causal 7d rebound gates.
    """
    symbol_list = (
        list(dict.fromkeys(s.strip() for s in symbols if s.strip()))
        if symbols is not None
        else None
    )
    if symbol_list is not None and not symbol_list:
        raise ValueError("at least one symbol is required")

    began = perf_counter()
    through = final_minute(now)
    end = floor_hour(through + MINUTE)

    async with db.transaction(isolation="repeatable_read", readonly=True):
        if symbol_list is not None:
            stored_rows = [
                dict(r)
                for r in await db.fetch(
                    "SELECT * FROM okxlib.library_cycles "
                    "WHERE direction = 'up' "
                    "AND 'detector' = ANY(sources) "
                    "AND status <> 'superseded' "
                    "AND symbol = ANY($1::text[]) "
                    "ORDER BY symbol, trigger_at, id",
                    symbol_list,
                )
            ]
        else:
            stored_rows = [
                dict(r)
                for r in await db.fetch(
                    "SELECT * FROM okxlib.library_cycles "
                    "WHERE direction = 'up' "
                    "AND 'detector' = ANY(sources) "
                    "AND status <> 'superseded' "
                    "ORDER BY symbol, trigger_at, id"
                )
            ]
        reviews_by_cycle: dict[int, list[dict]] = defaultdict(list)
        if stored_rows and await db.fetchval(
            "SELECT to_regclass('okxlib.library_cycle_reviews') IS NOT NULL"
        ):
            rev_rows = await db.fetch(
                "SELECT id, cycle_id, verdict, applied, old_bounds, new_bounds "
                "FROM okxlib.library_cycle_reviews "
                "WHERE cycle_id = ANY($1::bigint[]) "
                "ORDER BY id ASC",
                [int(r["id"]) for r in stored_rows],
            )
            for rev in rev_rows:
                reviews_by_cycle[int(rev["cycle_id"])].append(dict(rev))

        detected_by_symbol: dict[str, list[Cycle]] = defaultdict(list)
        async for cycle in history(db, end, start=start, symbols=symbol_list):
            detected_by_symbol[cycle.symbol].append(cycle)

    stored_by_symbol: dict[str, list[dict]] = defaultdict(list)
    for row in stored_rows:
        stored_by_symbol[row["symbol"]].append(row)

    ordered_symbols = (
        symbol_list
        if symbol_list is not None
        else sorted(set(stored_by_symbol) | set(detected_by_symbol))
    )

    per_symbol_plans = []
    for sym in ordered_symbols:
        old_rows = stored_by_symbol.get(sym, [])
        detected = detected_by_symbol.get(sym, [])
        existing_by_key: dict[tuple, deque[dict]] = defaultdict(deque)
        for row in old_rows:
            revs = reviews_by_cycle.get(int(row["id"]), ())
            existing_by_key[_stored_detector_key(row, revs)].append(row)

        kept_rows = []
        new_to_insert = []
        for cycle in detected:
            bucket = existing_by_key.get(_cycle_key(cycle))
            if bucket:
                kept_rows.append(bucket.popleft())
            else:
                new_to_insert.append(cycle)

        old_to_supersede = sorted(
            (row for bucket in existing_by_key.values() for row in bucket),
            key=lambda r: (r["trigger_at"], r["id"]),
        )
        per_symbol_plans.append(
            {
                "symbol": sym,
                "old_rows": old_rows,
                "detected": detected,
                "kept_rows": kept_rows,
                "old_to_supersede": old_to_supersede,
                "new_to_insert": new_to_insert,
            }
        )

    per_symbol_report = []
    changed_symbols = []
    for sym_plan in per_symbol_plans:
        sym = sym_plan["symbol"]
        to_supersede = sym_plan["old_to_supersede"]
        to_insert = sym_plan["new_to_insert"]
        changed = bool(to_supersede or to_insert)
        if changed:
            changed_symbols.append(sym)
        superseded_ids: list[int] = []
        inserted_ids: list[int] = []

        if apply and changed:
            async with db.transaction():
                await db.execute("SELECT pg_advisory_xact_lock($1)", OKXLIB_LOCK)
                for old_row in to_supersede:
                    await supersede_cycle(
                        db,
                        int(old_row["id"]),
                        reason="superseded by re-detection",
                        now=now,
                    )
                    superseded_ids.append(int(old_row["id"]))

                saved_rows = []
                for cycle in to_insert:
                    cycle.id = None
                    saved = await save_cycle(db, cycle)
                    if saved is not None:
                        saved_rows.append(saved)

                if saved_rows:
                    updated_by_id = await _populate_rebound_gate(db, saved_rows)
                    inserted_ids = [
                        int(updated_by_id.get(s["id"], s)["id"]) for s in saved_rows
                    ]

        entry: dict[str, Any] = {
            "symbol": sym,
            "changed": changed,
            "stored": [_diff_cycle_item(r) for r in sym_plan["old_rows"]],
            "new": [_diff_cycle_item(c) for c in sym_plan["detected"]],
            "kept": len(sym_plan["kept_rows"]),
            "to_supersede": len(to_supersede),
            "to_insert": len(to_insert),
        }
        if apply:
            entry["superseded_ids"] = superseded_ids
            entry["inserted_ids"] = inserted_ids
        per_symbol_report.append(entry)

    counts_by_status = {status: 0 for status in STATUS_ORDER}
    if apply:
        db_counts = await db.fetch(
            "SELECT status, count(*) AS cnt FROM okxlib.library_cycles "
            "WHERE direction = 'up' GROUP BY status"
        )
        for row in db_counts:
            counts_by_status[row["status"]] = int(row["cnt"])
    else:
        for sym_plan in per_symbol_plans:
            for cycle in sym_plan["detected"]:
                counts_by_status[cycle.status] = (
                    counts_by_status.get(cycle.status, 0) + 1
                )

    return {
        "mode": "apply" if apply else "dry-run",
        "start": start.isoformat() if start is not None else None,
        "symbols": symbol_list,
        "totals": {
            "symbols_checked": len(ordered_symbols),
            "changed_symbols": len(changed_symbols),
            "kept": sum(e["kept"] for e in per_symbol_report),
            "superseded": sum(e["to_supersede"] for e in per_symbol_report),
            "inserted": sum(e["to_insert"] for e in per_symbol_report),
            "stored_cycles": sum(len(e["stored"]) for e in per_symbol_report),
            "new_cycles": sum(len(e["new"]) for e in per_symbol_report),
        },
        "changed_symbols": changed_symbols,
        "counts_by_status": counts_by_status,
        "per_symbol": per_symbol_report,
        "seconds": round(perf_counter() - began, 3),
    }


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="read-only replay printing per-symbol stored vs new cycles (default)",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="persist detected cycles into okxlib.library_cycles (supersedes changed)",
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="comma-separated OKX symbols (e.g. EDEN-USDT-SWAP,BTW-USDT-SWAP)",
    )
    parser.add_argument(
        "--start",
        default=None,
        help="UTC ISO start for replay (defaults to oldest public.feature_hourly)",
    )
    args = parser.parse_args(argv)
    if args.symbols is not None:
        try:
            args.symbol_list = parse_symbols(args.symbols)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        args.symbol_list = None
    args.start_dt = _parse_iso_utc(args.start) if args.start is not None else None
    return args


async def main(argv=None):
    args = arguments(argv)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={
            "application_name": "okxlib_v3",
            "statement_timeout": "30000",
        },
    )
    try:
        payload = await backfill_okxlib(
            db,
            datetime.now(timezone.utc),
            apply=args.apply,
            start=args.start_dt,
            symbols=args.symbol_list,
        )
        print(json.dumps(payload, indent=2))
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
