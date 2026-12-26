"""Read-only API routes for isolated ``okxlib`` OKX v3 cycle library.

Mounted under ``/api`` by ``backend/api/main.py`` (prefix ``/library/v3/cycles``).
All cycle/review/feedback SQL is explicitly schema-qualified ``okxlib.*``; all
market feature reads target ``public.feature_hourly`` and
``public.market_features_1m`` strictly read-only. Zero writes to ``public.*``.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from backend.api.dependencies import get_db
from backend.library.cycle_detector import DAY
from backend.library.cycle_matches import RISE_BUCKETS
from backend.library.cycle_profiles import segments
from backend.library.cycle_types import CYCLE_TYPE_SQL
from backend.library.okx_reports import TAG_LABELS_ZH
from backend.library.okx_review import (
    BARS_SQL,
    FINAL_DELAY,
    INSERT_FEEDBACK_SQL,
    MAX_USER_NOTE_LEN,
    OKXLIB_WINDOW_JOINS,
    REBOUND_LOOKBACK,
    WINDOW_PAD,
    _bar_tuples,
    build_pivots_summary,
    compute_cycle_signature,
    sanitize_user_note,
    snapshot_bounds,
    zigzag,
)

UTC = timezone.utc

router = APIRouter(prefix="/library/v3/cycles")
DB = Annotated[Any, Depends(get_db)]

CycleType = Literal["squeeze", "new_money", "other"]
BarTf = Literal["1m", "15m", "1h", "1d"]

DISPLAY_WINDOW = timedelta(days=30)
BARS_TIMEOUT_SQL = "SET LOCAL statement_timeout = '10s'"
BARS_1M_TIMEOUT_SQL = "SET LOCAL statement_timeout = '20s'"
STATS_TIMEOUT_SQL = "SET LOCAL statement_timeout = '5s'"
BARS_TIMEOUT_SQL_BY_TF: dict[BarTf, str] = {
    "1m": BARS_1M_TIMEOUT_SQL,
    "15m": BARS_TIMEOUT_SQL,
    "1h": BARS_TIMEOUT_SQL,
    "1d": BARS_TIMEOUT_SQL,
}

COMPLETE = (
    "c.direction = 'up' AND c.status = 'complete' "
    "AND c.end_at IS NOT NULL AND coalesce(c.end_reason, '') <> 'unverified'"
)
REVIEWED_VERDICTS = "('keep', 'adjust', 'merge_next')"
FINAL_DELAY_HOURS = int(FINAL_DELAY.total_seconds() // 3600)

LIST_COLUMNS = """
c.id, c.symbol, c.kind, c.status, c.start_at, c.start_price, c.trigger_at,
c.top_at, c.top_price, c.low_at, c.low_price, c.end_at, c.end_reason,
c.rise_pct, c.fall_pct, c.hours_up, c.hours_down
"""

LATEST_APPLIED_REVIEW_JOIN = """
LEFT JOIN LATERAL (
    SELECT r.verdict AS review_verdict,
           r.error AS review_error,
           r.reason AS review_reason,
           r.model AS review_model,
           r.reviewed_at
    FROM okxlib.library_cycle_reviews r
    WHERE r.cycle_id = c.id
      AND r.applied IS TRUE
      AND NOT (
          r.verdict = 'merge_next'
          AND ((r.new_bounds->>'end_at') IS NULL OR r.reviewed_at < c.end_at)
      )
    ORDER BY r.id DESC
    LIMIT 1
) rev ON true
"""

OPEN_FEEDBACK_JOIN = """
LEFT JOIN LATERAL (
    SELECT f.id, f.note
    FROM okxlib.library_cycle_feedback f
    WHERE f.cycle_id = c.id
      AND f.source = 'user'
      AND f.resolved_at IS NULL
    ORDER BY f.id DESC
    LIMIT 1
) uf ON true
"""

LIST_SQL = f"""
WITH filtered AS (
    SELECT {LIST_COLUMNS},
           {CYCLE_TYPE_SQL} AS type,
           rev.review_verdict,
           rev.review_error,
           rev.review_reason,
           rev.review_model,
           rev.reviewed_at,
           uf.id IS NOT NULL AS user_flagged,
           uf.note AS user_feedback_note,
           win.win_start AS window_start,
           win.win_end AS window_end
    FROM okxlib.library_cycles c
    {OKXLIB_WINDOW_JOINS}
    {LATEST_APPLIED_REVIEW_JOIN}
    {OPEN_FEEDBACK_JOIN}
    WHERE {COMPLETE}
      AND coalesce(c.evaluated_at, c.end_at)
          <= now() - INTERVAL '{FINAL_DELAY_HOURS} hours'
      AND win.win_end IS NOT NULL
      AND win.win_end <= now()
      AND ($5::boolean OR rev.review_verdict IN {REVIEWED_VERDICTS})
      AND ($1::text IS NULL OR c.symbol = $1)
      AND ($4::text IS NULL OR ({CYCLE_TYPE_SQL}) = $4)
), page AS (
    SELECT * FROM filtered
    ORDER BY top_at DESC, id DESC
    LIMIT $2 OFFSET $3
)
SELECT p.*, totals.total
FROM (SELECT count(*) AS total FROM filtered) totals
LEFT JOIN page p ON true
ORDER BY p.top_at DESC, p.id DESC
"""


def _rise_bucket_sql(alias: str = "c") -> str:
    clauses = []
    for label, lo, hi in RISE_BUCKETS:
        if lo is None and hi is not None:
            clauses.append(f"WHEN {alias}.rise_pct < {hi} THEN '{label}'")
        elif hi is None and lo is not None:
            clauses.append(f"WHEN {alias}.rise_pct >= {lo} THEN '{label}'")
        elif lo is not None and hi is not None:
            clauses.append(
                f"WHEN {alias}.rise_pct >= {lo} AND {alias}.rise_pct < {hi} "
                f"THEN '{label}'"
            )
    return "CASE " + " ".join(clauses) + " ELSE 'other' END"


STATS_SQL = f"""
WITH reviewed AS (
    SELECT c.id, c.rise_pct, c.fall_pct, c.hours_up, c.hours_down,
           c.end_reason,
           {CYCLE_TYPE_SQL} AS type,
           {_rise_bucket_sql("c")} AS rise_bucket
    FROM okxlib.library_cycles c
    {OKXLIB_WINDOW_JOINS}
    {LATEST_APPLIED_REVIEW_JOIN}
    WHERE {COMPLETE}
      AND coalesce(c.evaluated_at, c.end_at)
          <= now() - INTERVAL '{FINAL_DELAY_HOURS} hours'
      AND win.win_end IS NOT NULL
      AND win.win_end <= now()
      AND rev.review_verdict IN {REVIEWED_VERDICTS}
), counts AS (
    SELECT
        count(*) FILTER (
            WHERE direction = 'up' AND status = 'open'
              AND NOT (prior_high_close IS NOT NULL AND breakout_at IS NULL)
        ) AS open_count,
        count(*) FILTER (
            WHERE direction = 'up' AND status = 'rejected'
        ) AS rejected_count,
        count(*) FILTER (
            WHERE direction = 'up' AND status = 'complete'
              AND end_at IS NOT NULL
              AND coalesce(end_reason, '') <> 'unverified'
              AND NOT EXISTS (
                  SELECT 1 FROM okxlib.library_cycle_reviews r
                  WHERE r.cycle_id = okxlib.library_cycles.id
                    AND r.verdict <> 'error'
                    AND NOT (
                        r.verdict = 'merge_next'
                        AND (
                            (r.new_bounds->>'end_at') IS NULL
                            OR r.reviewed_at < okxlib.library_cycles.end_at
                        )
                    )
              )
        ) AS pending_review
    FROM okxlib.library_cycles
), by_rise AS (
    SELECT coalesce(jsonb_object_agg(rise_bucket, cnt), '{{}}'::jsonb) AS m
    FROM (SELECT rise_bucket, count(*) AS cnt FROM reviewed GROUP BY rise_bucket) x
), by_type AS (
    SELECT coalesce(jsonb_object_agg(type, cnt), '{{}}'::jsonb) AS m
    FROM (SELECT type, count(*) AS cnt FROM reviewed GROUP BY type) x
)
SELECT jsonb_build_object(
    'total', (SELECT count(*) FROM reviewed),
    'median_rise_pct', (
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY rise_pct) FROM reviewed
    ),
    'median_fall_pct', (
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct) FROM reviewed
    ),
    'median_hours_up', (
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_up) FROM reviewed
    ),
    'median_hours_down', (
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down) FROM reviewed
    ),
    'round_trip_pct', (
        SELECT CASE WHEN count(*) = 0 THEN NULL
                    ELSE 100.0 * count(*) FILTER (WHERE end_reason = 'round_trip')
                         / count(*)
               END
        FROM reviewed
    ),
    'by_rise', (SELECT m FROM by_rise),
    'by_type', (SELECT m FROM by_type),
    'open', (SELECT open_count FROM counts),
    'rejected', (SELECT rejected_count FROM counts),
    'pending_review', (SELECT pending_review FROM counts),
    'as_of', now()
)
"""

OPEN_CYCLES_SQL = """
SELECT c.id, c.symbol, c.kind, c.status, c.start_at, c.start_price,
       c.trigger_at, c.top_at, c.top_price, c.low_at, c.low_price,
       c.rise_pct, c.fall_pct, c.hours_up, c.hours_down,
       c.evaluated_at, c.prior_high_close, c.breakout_at,
       latest.hour AS latest_hour,
       latest.close AS latest_close
FROM okxlib.library_cycles c
LEFT JOIN LATERAL (
    SELECT h.hour, h.close
    FROM public.feature_hourly h
    WHERE h.symbol = c.symbol
      AND h.close IS NOT NULL
      AND h.close > 0
    ORDER BY h.hour DESC
    LIMIT 1
) latest ON true
WHERE c.direction = 'up'
  AND c.status = 'open'
  AND NOT (c.prior_high_close IS NOT NULL AND c.breakout_at IS NULL)
  AND ($1::text IS NULL OR c.symbol = $1)
ORDER BY c.trigger_at DESC, c.id DESC
"""

DETAIL_SQL = f"""
SELECT {LIST_COLUMNS},
       c.evaluated_at, c.prior_high_close, c.breakout_at, c.profile,
       {CYCLE_TYPE_SQL} AS type,
       rev.review_verdict,
       rev.review_error,
       rev.review_reason,
       rev.review_model,
       rev.reviewed_at,
       uf.id IS NOT NULL AS user_flagged,
       uf.note AS user_feedback_note,
       win.win_start AS window_start,
       win.win_end AS window_end
FROM okxlib.library_cycles c
{OKXLIB_WINDOW_JOINS}
{LATEST_APPLIED_REVIEW_JOIN}
{OPEN_FEEDBACK_JOIN}
WHERE c.id = $1
  AND c.direction = 'up'
  AND c.status IN ('complete', 'open')
"""

HOURLY_SERIES_SQL = """
SELECT hour, open, high, low, close, volume_usd,
       oi_usd,
       oi_usd / nullif(close, 0) AS oi_coin,
       funding_avg * 10000.0 AS funding_bps,
       basis_avg AS basis_bps,
       obi_10bps_avg AS obi,
       account_ls_last AS account_ls,
       top_account_ls_last AS top_account_ls,
       top_position_ls_last AS top_position_ls,
       long_liq_usd,
       short_liq_usd
FROM public.feature_hourly
WHERE symbol = $1 AND hour >= $2 AND hour <= $3
ORDER BY hour ASC
"""

# ---------------------------------------------------------------------------
# 30-day multi-TF bars SQL (reads okxlib.library_cycles + public.market_features_1m)
# ---------------------------------------------------------------------------

CYCLE_FOR_BARS_SQL = """
SELECT id, symbol, status, start_at,
       coalesce(top_at, extreme_at) AS top_at,
       low_at, end_at
FROM okxlib.library_cycles
WHERE id = $1
  AND direction = 'up'
  AND status IN ('complete', 'open')
"""

DATA_START_SQL = """
SELECT time
FROM public.market_features_1m
WHERE symbol = $1
ORDER BY time ASC
LIMIT 1
"""

BARS_1M_SQL = """
SELECT
    EXTRACT(EPOCH FROM time)::bigint AS t,
    price_open AS o,
    price_high AS h,
    price_low AS l,
    price_close AS c,
    CASE WHEN trade_status IN ('VALID', 'ZERO') THEN volume_usd ELSE NULL END
        AS volume_usd,
    CASE WHEN oi_status = 'VALID' AND oi_usd > 0 THEN oi_usd ELSE NULL END
        AS oi_usd,
    CASE WHEN funding_status = 'VALID' AND funding_rate IS NOT NULL
         THEN funding_rate * 10000.0 ELSE NULL END
        AS funding_bps,
    CASE WHEN account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
         THEN account_ls_ratio ELSE NULL END
        AS account_ls,
    CASE WHEN top_position_ls_status = 'VALID' AND top_position_ls_ratio IS NOT NULL
         THEN top_position_ls_ratio ELSE NULL END
        AS top_position_ls,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(long_liq_usd, 0.0) ELSE NULL END
        AS long_liq_usd,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(short_liq_usd, 0.0) ELSE NULL END
        AS short_liq_usd
FROM public.market_features_1m
WHERE symbol = $1
  AND time >= $2
  AND time <= $3
ORDER BY time ASC
"""


def _bucket_bars_sql(interval_literal: str) -> str:
    return f"""
SELECT
    EXTRACT(EPOCH FROM bucket)::bigint AS t,
    (array_agg(price_open ORDER BY time)
        FILTER (WHERE price_open IS NOT NULL))[1] AS o,
    max(price_high) AS h,
    min(price_low) AS l,
    (array_agg(price_close ORDER BY time DESC)
        FILTER (WHERE price_close IS NOT NULL))[1] AS c,
    sum(volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS volume_usd,
    sum(buy_volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS buy_volume_usd,
    sum(sell_volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS sell_volume_usd,
    (array_agg(oi_usd ORDER BY time DESC)
        FILTER (WHERE oi_status = 'VALID' AND oi_usd > 0))[1] AS oi_usd,
    (array_agg(funding_rate * 10000.0 ORDER BY time DESC)
        FILTER (WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL))[1]
        AS funding_bps,
    (array_agg(account_ls_ratio ORDER BY time DESC)
        FILTER (WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL))[1]
        AS account_ls,
    (array_agg(top_position_ls_ratio ORDER BY time DESC)
        FILTER (
            WHERE top_position_ls_status = 'VALID'
              AND top_position_ls_ratio IS NOT NULL
        ))[1]
        AS top_position_ls,
    CASE
        WHEN bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
             AND NOT bool_or(liq_status = 'NOT_COLLECTED')
        THEN coalesce(
            sum(long_liq_usd ORDER BY time)
                FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
            0.0
        )
        ELSE NULL
    END AS long_liq_usd,
    CASE
        WHEN bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
             AND NOT bool_or(liq_status = 'NOT_COLLECTED')
        THEN coalesce(
            sum(short_liq_usd ORDER BY time)
                FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
            0.0
        )
        ELSE NULL
    END AS short_liq_usd,
    (array_agg(coalesce(is_final, FALSE) ORDER BY time DESC))[1] AS is_final
FROM (
    SELECT
        time_bucket(
            INTERVAL '{interval_literal}',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        time,
        price_open,
        price_high,
        price_low,
        price_close,
        volume_usd,
        buy_volume_usd,
        sell_volume_usd,
        trade_status,
        oi_usd,
        oi_status,
        funding_rate,
        funding_status,
        account_ls_ratio,
        account_ls_status,
        top_position_ls_ratio,
        top_position_ls_status,
        long_liq_usd,
        short_liq_usd,
        liq_status,
        is_final
    FROM public.market_features_1m
    WHERE symbol = $1
      AND time >= $2
      AND time <= $3
) src
GROUP BY bucket
ORDER BY bucket ASC
"""


BARS_SQL_BY_TF: dict[BarTf, str] = {
    "1m": BARS_1M_SQL,
    "15m": _bucket_bars_sql("15 minutes"),
    "1h": _bucket_bars_sql("1 hour"),
    "1d": _bucket_bars_sql("1 day"),
}

COLUMN_NAMES_1M = (
    "t",
    "o",
    "h",
    "l",
    "c",
    "volume_usd",
    "oi_usd",
    "funding_bps",
    "account_ls",
    "top_position_ls",
    "long_liq_usd",
    "short_liq_usd",
)

COLUMN_NAMES = (
    "t",
    "o",
    "h",
    "l",
    "c",
    "volume_usd",
    "buy_volume_usd",
    "sell_volume_usd",
    "oi_usd",
    "funding_bps",
    "account_ls",
    "top_position_ls",
    "long_liq_usd",
    "short_liq_usd",
    "is_final",
)


# ---------------------------------------------------------------------------
# Pure formatting & 30-day window helpers
# ---------------------------------------------------------------------------


def _decode_json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _floor_minute(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(second=0, microsecond=0)


def compute_display_window(
    start_at: datetime,
    span_end: datetime | None,
    *,
    data_start: datetime | None,
    now: datetime,
) -> tuple[datetime, datetime, float]:
    """Return ``(window_start, window_end, data_days)`` for the 30-day chart."""
    now_min = _floor_minute(now)
    s = start_at.astimezone(UTC)
    e = (span_end if span_end is not None else now_min).astimezone(UTC)
    if e < s:
        e = s
    if e > now_min:
        e = now_min
    if s > e:
        s = e

    span = e - s
    if span >= DISPLAY_WINDOW:
        win_start, win_end = s, e
    else:
        missing = DISPLAY_WINDOW - span
        half_before = timedelta(seconds=int(missing.total_seconds()) // 2)
        half_after = missing - half_before
        win_start = s - half_before
        win_end = e + half_after
        if win_end > now_min:
            overflow = win_end - now_min
            win_end = now_min
            win_start -= overflow

    if data_start is None:
        return win_start, win_end, 0.0

    ds = data_start.astimezone(UTC)
    if span >= DISPLAY_WINDOW:
        win_start = max(ds, win_start)
        win_end = min(now_min, win_end)
    elif win_start < ds:
        overflow = ds - win_start
        win_start = ds
        win_end = min(now_min, win_end + overflow)

    if win_end < win_start:
        win_start = win_end

    data_days = round(max(0.0, (win_end - win_start).total_seconds() / 86400.0), 2)
    return win_start, win_end, data_days


def _finite_float(value: Any) -> float | None:
    if value is None:
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def round_sig(value: Any, sig: int = 8) -> float | None:
    """Round a finite float to ``sig`` significant digits."""
    f = _finite_float(value)
    if f is None:
        return None
    if f == 0.0:
        return 0.0
    return float(f"{f:.{sig}g}")


def round_usd(value: Any) -> int | None:
    """Round a finite USD amount to whole dollars."""
    f = _finite_float(value)
    if f is None:
        return None
    return int(round(f))


def _round_dec(value: Any, digits: int = 4) -> float | None:
    f = _finite_float(value)
    if f is None:
        return None
    return round(f, digits)


def _pack_bars_1m(rows: list[Any]) -> dict[str, list[Any]]:
    cols: dict[str, list[Any]] = {name: [] for name in COLUMN_NAMES_1M}
    for row in rows:
        cols["t"].append(int(row["t"]))
        cols["o"].append(round_sig(row["o"]))
        cols["h"].append(round_sig(row["h"]))
        cols["l"].append(round_sig(row["l"]))
        cols["c"].append(round_sig(row["c"]))
        cols["volume_usd"].append(round_usd(row["volume_usd"]))
        cols["oi_usd"].append(round_usd(row["oi_usd"]))
        cols["funding_bps"].append(_round_dec(row["funding_bps"]))
        cols["account_ls"].append(_round_dec(row["account_ls"]))
        cols["top_position_ls"].append(_round_dec(row["top_position_ls"]))
        cols["long_liq_usd"].append(round_usd(row["long_liq_usd"]))
        cols["short_liq_usd"].append(round_usd(row["short_liq_usd"]))
    return cols


def _pack_bars(rows: list[Any]) -> dict[str, list[Any]]:
    cols: dict[str, list[Any]] = {name: [] for name in COLUMN_NAMES}
    for row in rows:
        cols["t"].append(int(row["t"]))
        cols["o"].append(_finite_float(row["o"]))
        cols["h"].append(_finite_float(row["h"]))
        cols["l"].append(_finite_float(row["l"]))
        cols["c"].append(_finite_float(row["c"]))
        cols["volume_usd"].append(_finite_float(row["volume_usd"]))
        cols["buy_volume_usd"].append(_finite_float(row["buy_volume_usd"]))
        cols["sell_volume_usd"].append(_finite_float(row["sell_volume_usd"]))
        cols["oi_usd"].append(_finite_float(row["oi_usd"]))
        cols["funding_bps"].append(_finite_float(row["funding_bps"]))
        cols["account_ls"].append(_finite_float(row["account_ls"]))
        cols["top_position_ls"].append(_finite_float(row["top_position_ls"]))
        cols["long_liq_usd"].append(_finite_float(row["long_liq_usd"]))
        cols["short_liq_usd"].append(_finite_float(row["short_liq_usd"]))
        cols["is_final"].append(bool(row["is_final"]))
    return cols


def _iso(dt: datetime | None) -> str | None:
    return dt.astimezone(UTC).isoformat() if dt is not None else None


async def read_v3_cycle_bars(
    db: Any,
    cycle_id: int,
    tf: BarTf = "1h",
    *,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Load 30-day multi-TF bars for an okxlib cycle from public.market_features_1m."""
    if tf not in BARS_SQL_BY_TF:
        raise ValueError(f"Unsupported tf: {tf}")
    now_dt = now if now is not None else datetime.now(UTC)

    async with db.transaction(readonly=True):
        await db.execute(BARS_TIMEOUT_SQL_BY_TF[tf])
        cycle = await db.fetchrow(CYCLE_FOR_BARS_SQL, cycle_id)
        if cycle is None:
            return None
        symbol = cycle["symbol"]
        data_start = await db.fetchval(DATA_START_SQL, symbol)
        span_end = cycle["low_at"] or cycle["end_at"]
        win_start, win_end, data_days = compute_display_window(
            cycle["start_at"],
            span_end,
            data_start=data_start,
            now=now_dt,
        )
        if data_start is None:
            rows: list[Any] = []
        else:
            rows = await db.fetch(BARS_SQL_BY_TF[tf], symbol, win_start, win_end)

    bars = _pack_bars_1m(rows) if tf == "1m" else _pack_bars(rows)
    return {
        "cycle_id": int(cycle["id"]),
        "symbol": symbol,
        "status": cycle["status"],
        "tf": tf,
        "window_start": _iso(win_start),
        "window_end": _iso(win_end),
        "data_days": data_days,
        "marks": {
            "start_at": _iso(cycle["start_at"]),
            "top_at": _iso(cycle["top_at"]),
            "low_at": _iso(cycle["low_at"]),
        },
        "count": len(bars["t"]),
        "bars": bars,
    }


# ---------------------------------------------------------------------------
# FastAPI endpoints
# ---------------------------------------------------------------------------


class CycleFeedbackRequest(BaseModel):
    note: str | None = None


@router.get("")
async def list_v3_cycles(
    db: DB,
    symbol: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
    cycle_type: Annotated[CycleType | None, Query(alias="type")] = None,
    include_unreviewed: bool = False,
):
    rows = await db.fetch(
        LIST_SQL,
        symbol,
        limit,
        offset,
        cycle_type,
        include_unreviewed,
    )
    cycles: list[dict[str, Any]] = []
    for row in rows:
        if row["id"] is None:
            continue
        item = {k: v for k, v in dict(row).items() if k != "total"}
        item["user_flagged"] = bool(item.get("user_flagged"))
        cycles.append(item)
    return {
        "cycles": cycles,
        "limit": limit,
        "offset": offset,
        "total": int(rows[0]["total"]) if rows else 0,
    }


@router.get("/stats")
async def v3_cycle_stats(db: DB):
    async with db.transaction(readonly=True):
        await db.execute(STATS_TIMEOUT_SQL)
        return _decode_json(await db.fetchval(STATS_SQL))


@router.get("/open")
async def open_v3_cycles(
    db: DB,
    symbol: Annotated[str | None, Query(max_length=100)] = None,
):
    now_utc = datetime.now(UTC)
    async with db.transaction(readonly=True):
        await db.execute(STATS_TIMEOUT_SQL)
        rows = await db.fetch(OPEN_CYCLES_SQL, symbol)

    items: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        top_p = _finite_float(item.get("top_price"))
        latest_c = _finite_float(item.get("latest_close"))
        if top_p and top_p > 0 and latest_c and latest_c > 0:
            item["drawdown_from_top_pct"] = round((1.0 - latest_c / top_p) * 100.0, 2)
        else:
            item["drawdown_from_top_pct"] = None
        start_at = item.get("start_at")
        top_at = item.get("top_at")
        if isinstance(start_at, datetime):
            item["hours_since_start"] = round(
                max(0.0, (now_utc - start_at.astimezone(UTC)).total_seconds() / 3600.0),
                1,
            )
        if isinstance(top_at, datetime):
            item["hours_since_top"] = round(
                max(0.0, (now_utc - top_at.astimezone(UTC)).total_seconds() / 3600.0),
                1,
            )
        items.append(item)
    return {
        "cycles": items,
        "total": len(items),
        "as_of": now_utc.isoformat(),
    }


PASSED_REPORT_SQL = """
SELECT r.status,
       r.markdown,
       r.report,
       r.writer_model,
       r.updated_at,
       r.last_cycle_start_at,
       r.last_cycle_extreme_at,
       r.last_cycle_end_at,
       c.start_at,
       c.extreme_at,
       c.end_at
FROM okxlib.library_cycle_reports r
JOIN okxlib.library_cycles c ON c.id = r.cycle_id
WHERE r.cycle_id = $1
  AND r.status = 'passed'
  AND c.direction = 'up'
  AND c.status = 'complete'
  AND c.end_at IS NOT NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND EXISTS (
      SELECT 1 FROM okxlib.library_cycle_reviews rev
      WHERE rev.cycle_id = c.id
        AND rev.applied IS TRUE
        AND (
            rev.verdict IN ('keep', 'adjust')
            OR (
                rev.verdict = 'merge_next'
                AND (rev.new_bounds->>'end_at') IS NOT NULL
            )
        )
  )
"""


async def read_v3_cycle_report(db: Any, cycle_id: int) -> dict[str, Any] | None:
    """Return lead-approved ``passed`` report payload, or ``None`` if unavailable."""
    try:
        row = await db.fetchrow(PASSED_REPORT_SQL, cycle_id)
    except asyncpg.UndefinedTableError:
        return None
    if row is None:
        return None
    if (
        (
            row["last_cycle_start_at"] is not None
            and row["last_cycle_start_at"] != row["start_at"]
        )
        or (
            row["last_cycle_extreme_at"] is not None
            and row["last_cycle_extreme_at"] != row["extreme_at"]
        )
        or (
            row["last_cycle_end_at"] is not None
            and row["last_cycle_end_at"] != row["end_at"]
        )
    ):
        return None
    report_obj = _decode_json(row["report"])
    if isinstance(report_obj, dict):
        existing_labels = report_obj.get("tag_labels")
        merged_labels = (
            dict(existing_labels) if isinstance(existing_labels, dict) else {}
        )
        merged_labels.update(TAG_LABELS_ZH)
        report_obj = {**report_obj, "tag_labels": merged_labels}
    return {
        "status": "passed",
        "markdown": str(row["markdown"] or ""),
        "report": report_obj,
        "writer_model": row["writer_model"],
        "updated_at": _iso(row["updated_at"]),
    }


@router.get("/{cycle_id}/report")
async def v3_cycle_report(cycle_id: int, db: DB):
    payload = await read_v3_cycle_report(db, cycle_id)
    if payload is None:
        raise HTTPException(404, "Report not found")
    return payload


@router.get("/{cycle_id}/bars")
async def v3_cycle_bars(
    cycle_id: int,
    db: DB,
    tf: Annotated[BarTf, Query()] = "1h",
):
    payload = await read_v3_cycle_bars(db, cycle_id, tf=tf)
    if payload is None:
        raise HTTPException(404, "Cycle not found")
    return payload


@router.get("/{cycle_id}")
async def v3_cycle_detail(cycle_id: int, db: DB):
    row = await db.fetchrow(DETAIL_SQL, cycle_id)
    if row is None:
        raise HTTPException(404, "Cycle not found")
    cycle = dict(row)
    cycle["profile"] = _decode_json(cycle.get("profile"))
    cycle["user_flagged"] = bool(cycle.get("user_flagged"))
    cycle["segments"] = segments(cycle)
    series_lo = cycle["segments"]["pre"][0]
    end_ref = cycle["low_at"] or cycle["evaluated_at"] or cycle["top_at"]
    series_hi = end_ref + DAY
    if cycle.get("window_start") is not None:
        series_lo = min(series_lo, cycle["window_start"])
    if cycle.get("window_end") is not None:
        series_hi = max(series_hi, cycle["window_end"])

    hourly_rows = await db.fetch(
        HOURLY_SERIES_SQL,
        cycle["symbol"],
        series_lo,
        series_hi,
    )
    cycle["hourly"] = [dict(bar) for bar in hourly_rows]
    return cycle


@router.post("/{cycle_id}/feedback")
async def submit_v3_cycle_feedback(
    cycle_id: int,
    db: DB,
    body: CycleFeedbackRequest | None = None,
):
    raw_note = body.note if body is not None else None
    if raw_note is not None and len(raw_note.strip()) > MAX_USER_NOTE_LEN:
        raise HTTPException(422, f"补充说明最多 {MAX_USER_NOTE_LEN} 字")
    clean_note = sanitize_user_note(raw_note)
    note_val = clean_note or None

    async with db.transaction():
        cycle_row = await db.fetchrow(
            f"""
            SELECT c.*
            FROM okxlib.library_cycles c
            WHERE c.id = $1 AND {COMPLETE}
            FOR UPDATE OF c
            """,
            cycle_id,
        )
        if cycle_row is None:
            raise HTTPException(404, "Cycle not found")

        existing = await db.fetchrow(
            "SELECT id, note FROM okxlib.library_cycle_feedback "
            "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL "
            "ORDER BY id DESC LIMIT 1 FOR UPDATE",
            cycle_id,
        )
        if existing is not None:
            updated_row = await db.fetchrow(
                "UPDATE okxlib.library_cycle_feedback SET note = $2 WHERE id = $1 "
                "RETURNING id, note",
                existing["id"],
                note_val,
            )
            fb_id = int(updated_row["id"])
            stored_note = updated_row["note"]
            updated = True
        else:
            cycle = dict(cycle_row)
            bar_lo = cycle["start_at"] - REBOUND_LOOKBACK
            bar_hi = cycle["end_at"] + WINDOW_PAD
            bar_rows = await db.fetch(BARS_SQL, cycle["symbol"], bar_lo, bar_hi)
            bars = _bar_tuples(bar_rows)
            sig = compute_cycle_signature(cycle, bars)
            piv_sum = build_pivots_summary(
                zigzag(bars), cycle["start_at"], cycle.get("end_at")
            )
            prev_rev = await db.fetchrow(
                "SELECT verdict, reason FROM okxlib.library_cycle_reviews "
                "WHERE cycle_id = $1 AND verdict <> 'error' "
                "ORDER BY id DESC LIMIT 1",
                cycle_id,
            )
            inserted = await db.fetchrow(
                INSERT_FEEDBACK_SQL,
                cycle_id,
                cycle["symbol"],
                cycle["trigger_at"],
                "user",
                "wrong",
                note_val,
                json.dumps(snapshot_bounds(cycle), allow_nan=False),
                json.dumps(sig, allow_nan=False),
                piv_sum or None,
                prev_rev["verdict"] if prev_rev is not None else None,
                prev_rev["reason"] if prev_rev is not None else None,
            )
            fb_id = int(inserted["id"])
            stored_note = inserted["note"]
            updated = False

    return {
        "id": fb_id,
        "cycle_id": cycle_id,
        "user_flagged": True,
        "note": stored_note,
        "updated": updated,
    }
