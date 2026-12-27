"""Frozen v2 research study for Decision 52: OKX perp trading rules.

Implements Decision 52 section "v2 — FROZEN" (after advisor review):
- Strict causal features from ``public.market_features_1m`` (same-minute
  ``oi_coin = oi_usd / price_close``); NO ``top_position_ls``, NO liq ratios.
- Train: 2026-11-09 13:00 → 2026-12-04 23:00 UTC; 72h embargo;
  Holdout: 2026-12-08 00:00 → 2026-12-21 23:00 UTC.
- Excludes BTC/ETH, collector downtime (2026-11-12 09:35 → 2026-11-14 03:36 UTC),
  <80% lookback coverage, <48 valid minutes per bar for used inputs, and
  trades whose 72h path crosses downtime (censored).
- Execution at ``t + 15m`` 1m open; primary cost 0.30% RT (0.10%/0.50% sens.);
  1 signal / coin / 24h; liquidity gate (6h 10bps depth >= $2,000 and
  24h volume >= $500k).
- Pool B + 8 pre-registered rules (E1, E2, F1, F2, X1, X2, S1, S2) + exit
  benchmarks (fixed 72h, trailing -15%, exit_signals.py) + T4 journal compare.
- Read-only DB extraction in per-symbol per-day chunks with
  ``SET statement_timeout = 20000`` and 0.2s sleep; caches hourly frames to
  ``--out/cache`` (csv.gz) for offline reruns.

Usage:
    python -m backend.research.okx_rules_52 --out /tmp/rules52 [--offline]
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import gzip
import json
import math
import os
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import Random
from statistics import median
from typing import Any

import asyncpg

from backend.config.settings import get_settings
from backend.opportunities.exit_signals import (
    ExitTrigger,
    find_earliest_causal_exit,
    load_historical_exit_events,
)

UTC = timezone.utc
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
MINUTE = timedelta(minutes=1)

# ---------------------------------------------------------------------------
# Frozen v2 constants (pre-registered before inspecting hourly data)
# ---------------------------------------------------------------------------

TRAIN_START = datetime(2026, 11, 9, 13, 0, tzinfo=UTC)
TRAIN_END = datetime(2026, 12, 4, 23, 0, tzinfo=UTC)
HOLDOUT_START = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
HOLDOUT_END = datetime(2026, 12, 21, 23, 0, tzinfo=UTC)

# 7d lookback before TRAIN_START; 72h + 1h maturity after HOLDOUT_END
FETCH_START = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
FETCH_END = datetime(2026, 12, 25, 2, 0, tzinfo=UTC)

DOWNTIME_START = datetime(2026, 11, 12, 9, 35, tzinfo=UTC)
DOWNTIME_END = datetime(2026, 11, 14, 3, 36, tzinfo=UTC)

EXCLUDED_SYMBOLS: frozenset[str] = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})

MIN_HOUR_VALID_MINUTES = 48
MIN_LOOKBACK_COVERAGE = 0.80
VOL_LOOKBACK_HOURS = 167  # [t-7d, t-1h) prior to current bar [t-1h, t)
HORIZON_HOURS = 72
COOLDOWN_HOURS = 24
ENTRY_DELAY_MINUTES = 15

MIN_DEPTH_6H_USD = 2000.0
MIN_VOL_24H_USD = 500_000.0

PRIMARY_COST = 0.0030
COST_LEVELS: tuple[float, ...] = (0.0030, 0.0010, 0.0050)
COST_LABELS: dict[float, str] = {
    0.0030: "30bp",
    0.0010: "10bp",
    0.0050: "50bp",
}

LONG_TARGET_PCT = 0.20
LONG_STOP_PCT = 0.10
SHORT_TARGET_PCT = 0.20
SHORT_MAX_STOP_PCT = 0.20
TRAIL_STOP_PCT = 0.15

# Decision 52 v2.1 Tokyo-style exit & OKX neutral funding sensitivity
TOKYO_STOP_PCT = 0.05
TOKYO_BREAKEVEN_TRIGGER_PCT = 0.10
TOKYO_TRAIL_PCT = 0.20
OKX_NEUTRAL_FUNDING_RATE = 0.0001  # 0.01%

DEFAULT_BOOTSTRAP_SAMPLES = 2000
DEFAULT_SEED = 52
DEFAULT_CHUNK_SLEEP = 0.2
STATEMENT_TIMEOUT_MS = 20000

RULE_ORDER: tuple[str, ...] = (
    "B",
    "E1",
    "E2",
    "F1_kept",
    "F1_vetoed",
    "F2_kept",
    "F2_vetoed",
    "X1",
    "X2",
    "X_fixed_72h",
    "X_trail_15",
    "X_exit_signals",
    "S1",
    "S2",
    "P1",
    "P1_72h",
    "P1_fr_gt_1bp",
    "P1_fr_gt_1bp_72h",
    "P2",
    "P2_72h",
)
PRIMARY_RULES: tuple[str, ...] = (
    "E1",
    "E2",
    "F1",
    "F2",
    "X1",
    "X2",
    "S1",
    "S2",
    "P1",
    "P2",
)

RULE_TITLES_ZH: dict[str, str] = {
    "B": "基准池 B（触发池，+20%/-10%/72h）",
    "E1": "E1 延续做多（B + 账户多空≤-10% + delta>0 + 费率≤0.03%）",
    "E2": "E2 早期做多（ret6h∈[5%,15%) + vol×10 + OI≥20% + acc≤-5% + delta>1%）",
    "F1": "F1 追涨过滤（B 中剔除 acc_ls_chg_6h ≥ +5%）",
    "F1_kept": "F1 保留集（B 剔除 F1）",
    "F1_vetoed": "F1 否决集（B 命中 acc_ls_chg_6h ≥ +5%）",
    "F2": "F2 派发过滤（B 中剔除 delta3h<0 & obi3h<0 & close≥0.97×24h高）",
    "F2_kept": "F2 保留集（B 剔除 F2）",
    "F2_vetoed": "F2 否决集（B 命中派发条件）",
    "X1": "X1 减仓离场（B 持仓，OI3h≤-8% & delta3h<0 & basis<t-6h）",
    "X2": "X2 吸收离场（B 持仓，距新高≥3h & delta3h<0 & obi3h<0）",
    "X_fixed_72h": "基准退出：固定持有 72h（同 B 入场）",
    "X_trail_15": "基准退出：移动止损 -15%（同 B 入场）",
    "X_exit_signals": "基准退出：现有 exit_signals.py（同 B 入场）",
    "S1": "S1 破位做空（72h涨≥30%+回撤≥10%+距高≥3h+OI6h≥5%+delta6h<0+basis<0）",
    "S2": "S2 破位做空·追涨人群（同 S1，acc_ls_chg_6h≥+5% 替代 basis<0）",
    "P1": "P1 溢价逼空做多（ret6h≥10%+acc≤-15%+OI≥3%+费率>0+基差>0，东京退出无时限）",
    "P1_72h": "P1 溢价逼空做多（72h 上限变体）",
    "P1_fr_gt_1bp": "P1 敏感性（费率>0.01% 高于OKX中性，东京退出无时限）",
    "P1_fr_gt_1bp_72h": "P1 敏感性（费率>0.01%，72h 上限）",
    "P2": "P2 负费率/负基差否决（同 P1 基底但费率<0 或基差<0，禁多规则，无时限）",
    "P2_72h": "P2 负费率/负基差否决（72h 上限变体）",
}

# ---------------------------------------------------------------------------
# Read-only SQL (explicit UTC bounds, per-symbol per-day chunks)
# ---------------------------------------------------------------------------

DISCOVER_SYMBOLS_SQL = """
SELECT DISTINCT symbol
FROM public.feature_hourly
WHERE hour >= $1::timestamptz
  AND hour < $2::timestamptz
  AND symbol LIKE '%-USDT-SWAP'
  AND symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP')
ORDER BY symbol
"""

EXTRACT_HOURLY_CHUNK_SQL = """
SELECT
    date_trunc('hour', time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS hour,
    count(*)::int AS minutes,
    count(*) FILTER (
        WHERE price_close > 0 AND price_close < 'Infinity'
    )::int AS price_minutes,
    (array_agg(coalesce(price_open, price_close) ORDER BY time ASC) FILTER (
        WHERE coalesce(price_open, price_close) > 0
          AND coalesce(price_open, price_close) < 'Infinity'
    ))[1] AS open,
    max(coalesce(price_high, price_close)) FILTER (
        WHERE coalesce(price_high, price_close) > 0
          AND coalesce(price_high, price_close) < 'Infinity'
    ) AS high,
    min(coalesce(price_low, price_close)) FILTER (
        WHERE coalesce(price_low, price_close) > 0
          AND coalesce(price_low, price_close) < 'Infinity'
    ) AS low,
    (array_agg(price_close ORDER BY time DESC) FILTER (
        WHERE price_close > 0 AND price_close < 'Infinity'
    ))[1] AS close,
    (array_agg(coalesce(price_open, price_close) ORDER BY time ASC) FILTER (
        WHERE extract(minute FROM time AT TIME ZONE 'UTC') = 15
          AND coalesce(price_open, price_close) > 0
          AND coalesce(price_open, price_close) < 'Infinity'
    ))[1] AS open_15m,
    max(coalesce(price_high, price_close)) FILTER (
        WHERE extract(minute FROM time AT TIME ZONE 'UTC') >= 15
          AND coalesce(price_high, price_close) > 0
          AND coalesce(price_high, price_close) < 'Infinity'
    ) AS post15_high,
    min(coalesce(price_low, price_close)) FILTER (
        WHERE extract(minute FROM time AT TIME ZONE 'UTC') >= 15
          AND coalesce(price_low, price_close) > 0
          AND coalesce(price_low, price_close) < 'Infinity'
    ) AS post15_low,
    count(*) FILTER (
        WHERE trade_status IN ('VALID', 'ZERO')
    )::int AS trade_minutes,
    sum(volume_usd) FILTER (
        WHERE trade_status IN ('VALID', 'ZERO')
          AND volume_usd >= 0 AND volume_usd < 'Infinity'
    ) AS volume_usd,
    sum(
        CASE
            WHEN buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
                 AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
                 AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity'
                THEN buy_volume_usd - sell_volume_usd
            WHEN delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity'
                THEN delta_usd
            ELSE NULL
        END
    ) FILTER (
        WHERE trade_status IN ('VALID', 'ZERO')
    ) AS delta_usd,
    sum(volume_usd) FILTER (
        WHERE trade_status IN ('VALID', 'ZERO')
          AND volume_usd >= 0 AND volume_usd < 'Infinity'
          AND (
              (buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
               AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
               AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity')
              OR (delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity')
          )
    ) AS delta_paired_volume_usd,
    count(*) FILTER (
        WHERE oi_status = 'VALID'
          AND oi_usd > 0 AND oi_usd < 'Infinity'
          AND price_close > 0 AND price_close < 'Infinity'
    )::int AS oi_minutes,
    (array_agg(oi_usd / price_close ORDER BY time DESC) FILTER (
        WHERE oi_status = 'VALID'
          AND oi_usd > 0 AND oi_usd < 'Infinity'
          AND price_close > 0 AND price_close < 'Infinity'
    ))[1] AS oi_coin,
    count(*) FILTER (
        WHERE account_ls_status = 'VALID'
          AND account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
    )::int AS acc_ls_minutes,
    (array_agg(account_ls_ratio ORDER BY time DESC) FILTER (
        WHERE account_ls_status = 'VALID'
          AND account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
    ))[1] AS account_ls,
    count(*) FILTER (
        WHERE funding_status = 'VALID'
          AND funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
    )::int AS funding_minutes,
    (array_agg(funding_rate ORDER BY time DESC) FILTER (
        WHERE funding_status = 'VALID'
          AND funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
    ))[1] AS funding_last,
    count(*) FILTER (
        WHERE basis_status = 'VALID'
          AND basis_mark_index_bps IS NOT NULL
          AND abs(basis_mark_index_bps) < 'Infinity'
    )::int AS basis_minutes,
    avg(basis_mark_index_bps) FILTER (
        WHERE basis_status = 'VALID'
          AND basis_mark_index_bps IS NOT NULL
          AND abs(basis_mark_index_bps) < 'Infinity'
    ) AS basis_1h,
    count(*) FILTER (
        WHERE obi_10bps_status IN ('VALID', 'ZERO')
          AND bid_depth_10bps_usd >= 0 AND bid_depth_10bps_usd < 'Infinity'
          AND ask_depth_10bps_usd >= 0 AND ask_depth_10bps_usd < 'Infinity'
    )::int AS book_minutes,
    avg(bid_depth_10bps_usd + ask_depth_10bps_usd) FILTER (
        WHERE obi_10bps_status IN ('VALID', 'ZERO')
          AND bid_depth_10bps_usd >= 0 AND bid_depth_10bps_usd < 'Infinity'
          AND ask_depth_10bps_usd >= 0 AND ask_depth_10bps_usd < 'Infinity'
    ) AS depth_10bps_usd,
    count(*) FILTER (
        WHERE obi_10bps_status = 'VALID'
          AND obi_10bps IS NOT NULL AND abs(obi_10bps) < 'Infinity'
    )::int AS obi_valid_minutes,
    avg(obi_10bps) FILTER (
        WHERE obi_10bps_status = 'VALID'
          AND obi_10bps IS NOT NULL AND abs(obi_10bps) < 'Infinity'
    ) AS obi_1h
FROM public.market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
GROUP BY 1
ORDER BY 1 ASC
"""

T4_JOURNAL_SQL = """
SELECT
    symbol,
    first_at,
    paper_short_status,
    paper_short_e1a_net_pct,
    paper_short_e1b_net_pct,
    paper_short_e1a_reason,
    paper_short_e1b_reason
FROM public.cycle_type_events
WHERE kind = 'top'
  AND type = 't4_long_crowd'
  AND first_at >= $1::timestamptz
  AND first_at <= $2::timestamptz
ORDER BY first_at ASC
"""

CACHE_COLUMNS: tuple[str, ...] = (
    "hour",
    "minutes",
    "price_minutes",
    "open",
    "high",
    "low",
    "close",
    "open_15m",
    "post15_high",
    "post15_low",
    "trade_minutes",
    "volume_usd",
    "delta_usd",
    "delta_paired_volume_usd",
    "oi_minutes",
    "oi_coin",
    "acc_ls_minutes",
    "account_ls",
    "funding_minutes",
    "funding_last",
    "basis_minutes",
    "basis_1h",
    "book_minutes",
    "depth_10bps_usd",
    "obi_valid_minutes",
    "obi_1h",
)

# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass(slots=True, frozen=True)
class HourlyBar:
    """One UTC hour ``[hour, hour + 1h)`` aggregated from market_features_1m."""

    hour: datetime
    minutes: int
    price_minutes: int
    open: float | None
    high: float | None
    low: float | None
    close: float | None
    open_15m: float | None
    post15_high: float | None
    post15_low: float | None
    trade_minutes: int
    volume_usd: float | None
    delta_usd: float | None
    delta_paired_volume_usd: float | None
    oi_minutes: int
    oi_coin: float | None
    acc_ls_minutes: int
    account_ls: float | None
    funding_minutes: int
    funding_last: float | None
    basis_minutes: int
    basis_1h: float | None
    book_minutes: int
    depth_10bps_usd: float | None
    obi_valid_minutes: int
    obi_1h: float | None


@dataclass(slots=True, frozen=True)
class FeatureSnapshot:
    """Strictly causal features at hour close ``signal_time = bar.hour + 1h``."""

    symbol: str
    signal_time: datetime
    bar_index: int
    close: float | None
    ret_6h: float | None
    ret_24h: float | None
    vol_x: float | None
    oi_chg_6h: float | None
    oi_chg_3h: float | None
    acc_ls_chg_6h: float | None
    delta_ratio_3h: float | None
    delta_ratio_6h: float | None
    funding_last: float | None
    basis_1h: float | None
    basis_1h_lag6: float | None
    obi_3h: float | None
    depth_6h: float | None
    vol_24h: float | None
    high_24h: float | None
    high_72h: float | None
    running_high_72h: float | None
    hours_since_new_high_72h: int | None
    rally_from_72h_low: float | None


@dataclass(slots=True, frozen=True)
class TradeRecord:
    """One simulated trade for a rule or benchmark."""

    rule: str
    split: str
    symbol: str
    direction: str  # "long" | "short"
    signal_time: datetime
    entry_time: datetime
    entry_price: float
    exit_time: datetime
    exit_price: float
    exit_reason: str
    gross_return: float
    hold_hours: float


# ---------------------------------------------------------------------------
# Helpers: UTC, finite, coverage, downtime, split
# ---------------------------------------------------------------------------


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def _finite(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _finite_pos(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num > 0.0 else None


def _finite_nonneg(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num >= 0.0 else None


def _int_nonneg(val: Any) -> int:
    if val is None or val == "":
        return 0
    try:
        return max(0, int(float(val)))
    except (TypeError, ValueError):
        return 0


def classify_split(signal_time: datetime) -> str | None:
    """Return ``'train'`` or ``'holdout'``, or ``None`` if embargo/out-of-range."""
    t = _as_utc(signal_time)
    if TRAIN_START <= t <= TRAIN_END:
        return "train"
    if HOLDOUT_START <= t <= HOLDOUT_END:
        return "holdout"
    return None


def overlaps_downtime(start_utc: datetime, end_utc: datetime) -> bool:
    """Return True if half-open interval ``[start_utc, end_utc)`` overlaps downtime."""
    s = _as_utc(start_utc)
    e = _as_utc(end_utc)
    return s < DOWNTIME_END and e > DOWNTIME_START


def signal_in_downtime(signal_time: datetime) -> bool:
    """Return True if closing hour ``[t-1h, t)`` or entry ``t+15m`` hits downtime."""
    t = _as_utc(signal_time)
    if overlaps_downtime(t - HOUR, t):
        return True
    entry_t = t + timedelta(minutes=ENTRY_DELAY_MINUTES)
    return DOWNTIME_START <= entry_t < DOWNTIME_END


def trade_path_crosses_downtime(entry_time: datetime) -> bool:
    """Return True if fixed 72h trade window ``[entry, entry+72h]`` hits downtime."""
    e = _as_utc(entry_time)
    return overlaps_downtime(e, e + timedelta(hours=HORIZON_HOURS))


def bar_from_mapping(raw: Mapping[str, Any]) -> HourlyBar:
    """Normalize a DB row or cached CSV dict into an ``HourlyBar``."""
    return HourlyBar(
        hour=_as_utc(raw["hour"]),
        minutes=_int_nonneg(raw.get("minutes")),
        price_minutes=_int_nonneg(raw.get("price_minutes")),
        open=_finite_pos(raw.get("open")),
        high=_finite_pos(raw.get("high")),
        low=_finite_pos(raw.get("low")),
        close=_finite_pos(raw.get("close")),
        open_15m=_finite_pos(raw.get("open_15m")),
        post15_high=_finite_pos(raw.get("post15_high")),
        post15_low=_finite_pos(raw.get("post15_low")),
        trade_minutes=_int_nonneg(raw.get("trade_minutes")),
        volume_usd=_finite_nonneg(raw.get("volume_usd")),
        delta_usd=_finite(raw.get("delta_usd")),
        delta_paired_volume_usd=_finite_nonneg(raw.get("delta_paired_volume_usd")),
        oi_minutes=_int_nonneg(raw.get("oi_minutes")),
        oi_coin=_finite_pos(raw.get("oi_coin")),
        acc_ls_minutes=_int_nonneg(raw.get("acc_ls_minutes")),
        account_ls=_finite_pos(raw.get("account_ls")),
        funding_minutes=_int_nonneg(raw.get("funding_minutes")),
        funding_last=_finite(raw.get("funding_last")),
        basis_minutes=_int_nonneg(raw.get("basis_minutes")),
        basis_1h=_finite(raw.get("basis_1h")),
        book_minutes=_int_nonneg(raw.get("book_minutes")),
        depth_10bps_usd=_finite_nonneg(raw.get("depth_10bps_usd")),
        obi_valid_minutes=_int_nonneg(raw.get("obi_valid_minutes")),
        obi_1h=_finite(raw.get("obi_1h")),
    )


def bar_to_dict(bar: HourlyBar) -> dict[str, Any]:
    return {
        "hour": bar.hour.isoformat(),
        "minutes": bar.minutes,
        "price_minutes": bar.price_minutes,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "open_15m": bar.open_15m,
        "post15_high": bar.post15_high,
        "post15_low": bar.post15_low,
        "trade_minutes": bar.trade_minutes,
        "volume_usd": bar.volume_usd,
        "delta_usd": bar.delta_usd,
        "delta_paired_volume_usd": bar.delta_paired_volume_usd,
        "oi_minutes": bar.oi_minutes,
        "oi_coin": bar.oi_coin,
        "acc_ls_minutes": bar.acc_ls_minutes,
        "account_ls": bar.account_ls,
        "funding_minutes": bar.funding_minutes,
        "funding_last": bar.funding_last,
        "basis_minutes": bar.basis_minutes,
        "basis_1h": bar.basis_1h,
        "book_minutes": bar.book_minutes,
        "depth_10bps_usd": bar.depth_10bps_usd,
        "obi_valid_minutes": bar.obi_valid_minutes,
        "obi_1h": bar.obi_1h,
    }


# ---------------------------------------------------------------------------
# Causal feature computation
# ---------------------------------------------------------------------------


def _window_bars(
    by_hour: Mapping[datetime, HourlyBar],
    end_hour_inclusive: datetime,
    hours: int,
) -> list[HourlyBar | None]:
    """Return ``hours`` hourly slots ending at ``end_hour_inclusive`` (oldest first)."""
    start_h = end_hour_inclusive - timedelta(hours=hours - 1)
    return [by_hour.get(start_h + timedelta(hours=k)) for k in range(hours)]


def _window_coverage_ok(
    slots: Sequence[HourlyBar | None],
    attr: str,
    *,
    min_cov: float = MIN_LOOKBACK_COVERAGE,
) -> bool:
    if not slots:
        return False
    valid = sum(getattr(b, attr) if b is not None else 0 for b in slots)
    return valid >= min_cov * (len(slots) * 60)


def compute_features_for_symbol(
    symbol: str,
    bars: Sequence[HourlyBar],
) -> tuple[dict[datetime, HourlyBar], dict[datetime, FeatureSnapshot]]:
    """Compute strictly causal features at every bar close ``t = bar.hour + 1h``."""
    ordered = sorted(bars, key=lambda b: b.hour)
    by_hour: dict[datetime, HourlyBar] = {b.hour: b for b in ordered}
    snaps: dict[datetime, FeatureSnapshot] = {}

    for idx, bar in enumerate(ordered):
        h = bar.hour
        signal_time = h + HOUR
        cur_close = bar.close if bar.price_minutes >= MIN_HOUR_VALID_MINUTES else None

        # Price returns & trailing highs
        ret_6h: float | None = None
        b_m6 = by_hour.get(h - 6 * HOUR)
        if (
            cur_close is not None
            and b_m6 is not None
            and b_m6.price_minutes >= MIN_HOUR_VALID_MINUTES
            and b_m6.close is not None
            and _window_coverage_ok(_window_bars(by_hour, h, 6), "price_minutes")
        ):
            ret_6h = cur_close / b_m6.close - 1.0

        ret_24h: float | None = None
        b_m24 = by_hour.get(h - 24 * HOUR)
        w24 = _window_bars(by_hour, h, 24)
        w24_px_ok = cur_close is not None and _window_coverage_ok(w24, "price_minutes")
        if (
            w24_px_ok
            and b_m24 is not None
            and b_m24.price_minutes >= MIN_HOUR_VALID_MINUTES
            and b_m24.close is not None
            and cur_close is not None
        ):
            ret_24h = cur_close / b_m24.close - 1.0

        high_24h: float | None = None
        if w24_px_ok:
            highs24 = [
                b.high
                for b in w24
                if b is not None
                and b.price_minutes >= MIN_HOUR_VALID_MINUTES
                and b.high is not None
            ]
            if highs24:
                high_24h = max(highs24)

        w72 = _window_bars(by_hour, h, 72)
        w72_px_ok = cur_close is not None and _window_coverage_ok(w72, "price_minutes")
        high_72h: float | None = None
        running_high_72h: float | None = None
        hours_since_new_high_72h: int | None = None
        rally_from_72h_low: float | None = None
        if w72_px_ok:
            highs72 = [
                b.high
                for b in w72
                if b is not None
                and b.price_minutes >= MIN_HOUR_VALID_MINUTES
                and b.high is not None
            ]
            if highs72:
                high_72h = max(highs72)
            valid_closes_72: list[tuple[int, float]] = [
                (pos, b.close)
                for pos, b in enumerate(w72)
                if b is not None
                and b.price_minutes >= MIN_HOUR_VALID_MINUTES
                and b.close is not None
            ]
            if valid_closes_72:
                max_c = max(c for _, c in valid_closes_72)
                # Latest bar in 72h window that matched running high close H
                h_pos = max(pos for pos, c in valid_closes_72 if c >= max_c - 1e-12)
                running_high_72h = max_c
                hours_since_new_high_72h = (len(w72) - 1) - h_pos
                lows_pre = [
                    b.low
                    for b in w72[: h_pos + 1]
                    if b is not None
                    and b.price_minutes >= MIN_HOUR_VALID_MINUTES
                    and b.low is not None
                ]
                if lows_pre and min(lows_pre) > 0.0:
                    rally_from_72h_low = max_c / min(lows_pre) - 1.0

        # Volume multiple vol_x = vol_1h / mean(vol_1h over t-7d..t-1h)
        vol_x: float | None = None
        if (
            bar.trade_minutes >= MIN_HOUR_VALID_MINUTES
            and bar.volume_usd is not None
        ):
            w_prior_7d = _window_bars(by_hour, h - HOUR, VOL_LOOKBACK_HOURS)
            if _window_coverage_ok(w_prior_7d, "trade_minutes"):
                prior_vols = [
                    b.volume_usd
                    for b in w_prior_7d
                    if b is not None
                    and b.trade_minutes >= MIN_HOUR_VALID_MINUTES
                    and b.volume_usd is not None
                ]
                if prior_vols:
                    mean_v = sum(prior_vols) / len(prior_vols)
                    if mean_v > 0.0:
                        vol_x = bar.volume_usd / mean_v

        # 24h volume (liquidity gate)
        vol_24h: float | None = None
        if bar.trade_minutes >= MIN_HOUR_VALID_MINUTES and _window_coverage_ok(
            w24, "trade_minutes"
        ):
            vols24 = [
                b.volume_usd
                for b in w24
                if b is not None
                and b.trade_minutes > 0
                and b.volume_usd is not None
            ]
            if vols24:
                vol_24h = sum(vols24)

        # Delta ratios (paired numerator & denominator over valid trade bars)
        def _delta_ratio(k: int) -> float | None:
            if bar.trade_minutes < MIN_HOUR_VALID_MINUTES:
                return None
            wk = _window_bars(by_hour, h, k)
            if not _window_coverage_ok(wk, "trade_minutes"):
                return None
            d_sum = 0.0
            v_sum = 0.0
            for b in wk:
                if (
                    b is not None
                    and b.trade_minutes > 0
                    and b.delta_usd is not None
                    and b.delta_paired_volume_usd is not None
                    and b.delta_paired_volume_usd > 0.0
                ):
                    d_sum += b.delta_usd
                    v_sum += b.delta_paired_volume_usd
            return (d_sum / v_sum) if v_sum > 0.0 else None

        delta_ratio_3h = _delta_ratio(3)
        delta_ratio_6h = _delta_ratio(6)

        # OI coin changes (same-minute oi_coin = oi_usd / price_close)
        oi_chg_6h: float | None = None
        oi_chg_3h: float | None = None
        if bar.oi_minutes >= MIN_HOUR_VALID_MINUTES and bar.oi_coin is not None:
            if (
                b_m6 is not None
                and b_m6.oi_minutes >= MIN_HOUR_VALID_MINUTES
                and b_m6.oi_coin is not None
                and _window_coverage_ok(_window_bars(by_hour, h, 6), "oi_minutes")
            ):
                oi_chg_6h = bar.oi_coin / b_m6.oi_coin - 1.0
            b_m3 = by_hour.get(h - 3 * HOUR)
            if (
                b_m3 is not None
                and b_m3.oi_minutes >= MIN_HOUR_VALID_MINUTES
                and b_m3.oi_coin is not None
                and _window_coverage_ok(_window_bars(by_hour, h, 3), "oi_minutes")
            ):
                oi_chg_3h = bar.oi_coin / b_m3.oi_coin - 1.0

        # Account L/S change 6h (NO top_position_ls anywhere)
        acc_ls_chg_6h: float | None = None
        if (
            bar.acc_ls_minutes >= MIN_HOUR_VALID_MINUTES
            and bar.account_ls is not None
            and b_m6 is not None
            and b_m6.acc_ls_minutes >= MIN_HOUR_VALID_MINUTES
            and b_m6.account_ls is not None
            and _window_coverage_ok(_window_bars(by_hour, h, 6), "acc_ls_minutes")
        ):
            acc_ls_chg_6h = bar.account_ls / b_m6.account_ls - 1.0

        # Funding last & basis 1h (and basis_1h at t-6h)
        funding_last = (
            bar.funding_last
            if bar.funding_minutes >= MIN_HOUR_VALID_MINUTES
            else None
        )
        basis_1h = bar.basis_1h if bar.basis_minutes >= MIN_HOUR_VALID_MINUTES else None
        basis_1h_lag6: float | None = None
        if (
            basis_1h is not None
            and b_m6 is not None
            and b_m6.basis_minutes >= MIN_HOUR_VALID_MINUTES
            and b_m6.basis_1h is not None
            and _window_coverage_ok(_window_bars(by_hour, h, 6), "basis_minutes")
        ):
            basis_1h_lag6 = b_m6.basis_1h

        # OBI 3h (mean of VALID obi)
        obi_3h: float | None = None
        if bar.obi_valid_minutes >= MIN_HOUR_VALID_MINUTES:
            w3 = _window_bars(by_hour, h, 3)
            if _window_coverage_ok(w3, "obi_valid_minutes"):
                num = 0.0
                den = 0
                for b in w3:
                    if (
                        b is not None
                        and b.obi_valid_minutes > 0
                        and b.obi_1h is not None
                    ):
                        num += b.obi_1h * b.obi_valid_minutes
                        den += b.obi_valid_minutes
                if den > 0:
                    obi_3h = num / den

        # Mean 10bps depth (bid+ask) over prior 6h (liquidity gate)
        depth_6h: float | None = None
        if bar.book_minutes >= MIN_HOUR_VALID_MINUTES:
            w6 = _window_bars(by_hour, h, 6)
            if _window_coverage_ok(w6, "book_minutes"):
                d_num = 0.0
                d_den = 0
                for b in w6:
                    if (
                        b is not None
                        and b.book_minutes > 0
                        and b.depth_10bps_usd is not None
                    ):
                        d_num += b.depth_10bps_usd * b.book_minutes
                        d_den += b.book_minutes
                if d_den > 0:
                    depth_6h = d_num / d_den

        snaps[signal_time] = FeatureSnapshot(
            symbol=symbol,
            signal_time=signal_time,
            bar_index=idx,
            close=cur_close,
            ret_6h=ret_6h,
            ret_24h=ret_24h,
            vol_x=vol_x,
            oi_chg_6h=oi_chg_6h,
            oi_chg_3h=oi_chg_3h,
            acc_ls_chg_6h=acc_ls_chg_6h,
            delta_ratio_3h=delta_ratio_3h,
            delta_ratio_6h=delta_ratio_6h,
            funding_last=funding_last,
            basis_1h=basis_1h,
            basis_1h_lag6=basis_1h_lag6,
            obi_3h=obi_3h,
            depth_6h=depth_6h,
            vol_24h=vol_24h,
            high_24h=high_24h,
            high_72h=high_72h,
            running_high_72h=running_high_72h,
            hours_since_new_high_72h=hours_since_new_high_72h,
            rally_from_72h_low=rally_from_72h_low,
        )
    return by_hour, snaps


# ---------------------------------------------------------------------------
# Rule condition predicates (exact v2 — FROZEN definitions)
# ---------------------------------------------------------------------------


def passes_liquidity_gate(snap: FeatureSnapshot) -> bool:
    return (
        snap.depth_6h is not None
        and snap.depth_6h >= MIN_DEPTH_6H_USD
        and snap.vol_24h is not None
        and snap.vol_24h >= MIN_VOL_24H_USD
    )


def matches_base_pool_b(snap: FeatureSnapshot) -> bool:
    """Base trigger B: ret_6h>=10%, vol_x>=5, oi_chg_6h>=15%, close>0.80*high_72h."""
    return (
        snap.close is not None
        and snap.ret_6h is not None
        and snap.ret_6h >= 0.10
        and snap.vol_x is not None
        and snap.vol_x >= 5.0
        and snap.oi_chg_6h is not None
        and snap.oi_chg_6h >= 0.15
        and snap.high_72h is not None
        and snap.close > 0.80 * snap.high_72h
    )


def matches_e1(snap: FeatureSnapshot) -> bool:
    """E1 continuation long: B + acc_ls_chg_6h<=-10% + delta_ratio_6h>0 + fr<=0.03%."""
    return (
        matches_base_pool_b(snap)
        and snap.acc_ls_chg_6h is not None
        and snap.acc_ls_chg_6h <= -0.10
        and snap.delta_ratio_6h is not None
        and snap.delta_ratio_6h > 0.0
        and snap.funding_last is not None
        and snap.funding_last <= 0.0003
    )


def matches_e2(snap: FeatureSnapshot) -> bool:
    """E2 early long: ret6h in [5%,15%), vol_x>=10, oi6h>=20%, acc<=-5%, delta6h>1%."""
    return (
        snap.ret_6h is not None
        and 0.05 <= snap.ret_6h < 0.15
        and snap.vol_x is not None
        and snap.vol_x >= 10.0
        and snap.oi_chg_6h is not None
        and snap.oi_chg_6h >= 0.20
        and snap.acc_ls_chg_6h is not None
        and snap.acc_ls_chg_6h <= -0.05
        and snap.delta_ratio_6h is not None
        and snap.delta_ratio_6h > 0.01
    )


def matches_f1_veto(snap: FeatureSnapshot) -> bool | None:
    """F1 fomo veto within B: acc_ls_chg_6h >= +5%. None if input unavailable."""
    if snap.acc_ls_chg_6h is None:
        return None
    return snap.acc_ls_chg_6h >= 0.05


def matches_f2_veto(snap: FeatureSnapshot) -> bool | None:
    """F2 distribution veto: delta_ratio_3h<0 & obi_3h<0 & close>=0.97*high_24h."""
    if (
        snap.delta_ratio_3h is None
        or snap.obi_3h is None
        or snap.close is None
        or snap.high_24h is None
    ):
        return None
    return (
        snap.delta_ratio_3h < 0.0
        and snap.obi_3h < 0.0
        and snap.close >= 0.97 * snap.high_24h
    )


def matches_x1_exit(snap: FeatureSnapshot) -> bool:
    """X1 unwind exit: oi_chg_3h<=-8% & delta_ratio_3h<0 & basis_1h<basis_1h(t-6h)."""
    return (
        snap.oi_chg_3h is not None
        and snap.oi_chg_3h <= -0.08
        and snap.delta_ratio_3h is not None
        and snap.delta_ratio_3h < 0.0
        and snap.basis_1h is not None
        and snap.basis_1h_lag6 is not None
        and snap.basis_1h < snap.basis_1h_lag6
    )


def matches_x2_exit(snap: FeatureSnapshot, hours_since_new_high: int) -> bool:
    """X2 absorption exit: hours_since_new_high>=3 & delta_ratio_3h<0 & obi_3h<0."""
    return (
        hours_since_new_high >= 3
        and snap.delta_ratio_3h is not None
        and snap.delta_ratio_3h < 0.0
        and snap.obi_3h is not None
        and snap.obi_3h < 0.0
    )


def _matches_s_core(snap: FeatureSnapshot) -> bool:
    return (
        snap.close is not None
        and snap.running_high_72h is not None
        and snap.rally_from_72h_low is not None
        and snap.rally_from_72h_low >= 0.30
        and snap.close <= 0.90 * snap.running_high_72h
        and snap.hours_since_new_high_72h is not None
        and snap.hours_since_new_high_72h >= 3
        and snap.oi_chg_6h is not None
        and snap.oi_chg_6h >= 0.05
        and snap.delta_ratio_6h is not None
        and snap.delta_ratio_6h < 0.0
    )


def matches_s1(snap: FeatureSnapshot) -> bool:
    """S1 breakdown short: core + basis_1h < 0."""
    return _matches_s_core(snap) and snap.basis_1h is not None and snap.basis_1h < 0.0


def matches_s2(snap: FeatureSnapshot) -> bool:
    """S2 breakdown short: core + acc_ls_chg_6h >= +5%."""
    return (
        _matches_s_core(snap)
        and snap.acc_ls_chg_6h is not None
        and snap.acc_ls_chg_6h >= 0.05
    )


def _matches_p_base(snap: FeatureSnapshot) -> bool:
    return (
        snap.ret_6h is not None
        and snap.ret_6h >= 0.10
        and snap.acc_ls_chg_6h is not None
        and snap.acc_ls_chg_6h <= -0.15
        and snap.oi_chg_6h is not None
        and snap.oi_chg_6h >= 0.03
        and snap.funding_last is not None
        and snap.basis_1h is not None
    )


def matches_p1(snap: FeatureSnapshot) -> bool:
    """P1 premium squeeze long: base + funding_last > 0 + basis_1h > 0."""
    return (
        _matches_p_base(snap)
        and snap.funding_last is not None
        and snap.funding_last > 0.0
        and snap.basis_1h is not None
        and snap.basis_1h > 0.0
    )


def matches_p1_fr_gt_1bp(snap: FeatureSnapshot) -> bool:
    """P1 sensitivity: funding_last > 0.01% (above OKX neutral) + basis_1h > 0."""
    return (
        _matches_p_base(snap)
        and snap.funding_last is not None
        and snap.funding_last > OKX_NEUTRAL_FUNDING_RATE
        and snap.basis_1h is not None
        and snap.basis_1h > 0.0
    )


def matches_p2(snap: FeatureSnapshot) -> bool:
    """P2 negative-funding veto: same base as P1 but funding_last < 0 or basis < 0."""
    return (
        _matches_p_base(snap)
        and snap.funding_last is not None
        and snap.basis_1h is not None
        and (snap.funding_last < 0.0 or snap.basis_1h < 0.0)
    )


# ---------------------------------------------------------------------------
# Trade simulation (t+15m entry, conservative stop-first bracket, exits)
# ---------------------------------------------------------------------------


def _resolve_timeout_exit(
    by_hour: Mapping[datetime, HourlyBar],
    signal_time: datetime,
) -> tuple[datetime, float] | None:
    """Exit price at ``t + 72h + 15m`` open (fallback: ``t + 72h`` bar close)."""
    end_t = signal_time + timedelta(hours=HORIZON_HOURS)
    end_bar = by_hour.get(end_t)
    if end_bar is not None and end_bar.open_15m is not None:
        return end_t + timedelta(minutes=ENTRY_DELAY_MINUTES), end_bar.open_15m
    prev_bar = by_hour.get(end_t - HOUR)
    if prev_bar is not None and prev_bar.close is not None:
        return end_t, prev_bar.close
    return None


def _resolve_delayed_exit(
    by_hour: Mapping[datetime, HourlyBar],
    trigger_time: datetime,
) -> tuple[datetime, float] | None:
    """Exit at ``trigger_time + 15m`` open (fallback: closing bar close)."""
    bar_at = by_hour.get(trigger_time)
    if bar_at is not None and bar_at.open_15m is not None:
        return trigger_time + timedelta(minutes=ENTRY_DELAY_MINUTES), bar_at.open_15m
    prev_bar = by_hour.get(trigger_time - HOUR)
    if prev_bar is not None and prev_bar.close is not None:
        return trigger_time, prev_bar.close
    return None


def _iter_post_entry_hl(
    by_hour: Mapping[datetime, HourlyBar],
    signal_time: datetime,
) -> list[tuple[datetime, float, float, float | None]]:
    """Return ``(bar_close_time, high, low, close)`` for post-entry hours in 72h."""
    out: list[tuple[datetime, float, float, float | None]] = []
    # First partial hour [t + 15m, t + 1h)
    first_bar = by_hour.get(signal_time)
    if (
        first_bar is not None
        and first_bar.post15_high is not None
        and first_bar.post15_low is not None
    ):
        out.append(
            (
                signal_time + HOUR,
                first_bar.post15_high,
                first_bar.post15_low,
                first_bar.close,
            )
        )
    # Subsequent full hours [t + 1h, t + 72h)
    for k in range(1, HORIZON_HOURS):
        bh = signal_time + k * HOUR
        bar = by_hour.get(bh)
        if bar is None or bar.high is None or bar.low is None:
            continue
        out.append((bh + HOUR, bar.high, bar.low, bar.close))
    return out


def simulate_long_bracket(
    rule: str,
    split: str,
    symbol: str,
    signal_time: datetime,
    by_hour: Mapping[datetime, HourlyBar],
) -> TradeRecord | None:
    """Long at ``t+15m`` open; bracket ``+20% / -10%`` (stop-first), else 72h."""
    entry_bar = by_hour.get(signal_time)
    if entry_bar is None or entry_bar.open_15m is None:
        return None
    entry_time = signal_time + timedelta(minutes=ENTRY_DELAY_MINUTES)
    entry_price = entry_bar.open_15m
    target_px = entry_price * (1.0 + LONG_TARGET_PCT)
    stop_px = entry_price * (1.0 - LONG_STOP_PCT)

    for bar_end, hi, lo, _ in _iter_post_entry_hl(by_hour, signal_time):
        hit_stop = lo <= stop_px
        hit_target = hi >= target_px
        if hit_stop:
            gross = (stop_px - entry_price) / entry_price
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="long",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=stop_px,
                exit_reason="stop",
                gross_return=gross,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )
        if hit_target:
            gross = (target_px - entry_price) / entry_price
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="long",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=target_px,
                exit_reason="target",
                gross_return=gross,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )

    resolved = _resolve_timeout_exit(by_hour, signal_time)
    if resolved is None:
        return None
    exit_time, exit_price = resolved
    return TradeRecord(
        rule=rule,
        split=split,
        symbol=symbol,
        direction="long",
        signal_time=signal_time,
        entry_time=entry_time,
        entry_price=entry_price,
        exit_time=exit_time,
        exit_price=exit_price,
        exit_reason="time_72h",
        gross_return=(exit_price - entry_price) / entry_price,
        hold_hours=(exit_time - entry_time).total_seconds() / 3600.0,
    )


def simulate_short_bracket(
    rule: str,
    split: str,
    symbol: str,
    signal_time: datetime,
    running_high_h: float,
    by_hour: Mapping[datetime, HourlyBar],
) -> TradeRecord | None:
    """Short at ``t+15m`` open; stop ``min(H, entry+20%)``, target -20%, else 72h."""
    entry_bar = by_hour.get(signal_time)
    if entry_bar is None or entry_bar.open_15m is None:
        return None
    entry_time = signal_time + timedelta(minutes=ENTRY_DELAY_MINUTES)
    entry_price = entry_bar.open_15m
    stop_px = min(running_high_h, entry_price * (1.0 + SHORT_MAX_STOP_PCT))
    target_px = entry_price * (1.0 - SHORT_TARGET_PCT)

    # Conservative: if price already crossed above H during the 15m lag, immediate stop
    if entry_price >= stop_px:
        return TradeRecord(
            rule=rule,
            split=split,
            symbol=symbol,
            direction="short",
            signal_time=signal_time,
            entry_time=entry_time,
            entry_price=entry_price,
            exit_time=entry_time,
            exit_price=entry_price,
            exit_reason="stop_at_entry",
            gross_return=0.0,
            hold_hours=0.0,
        )

    for bar_end, hi, lo, _ in _iter_post_entry_hl(by_hour, signal_time):
        hit_stop = hi >= stop_px
        hit_target = lo <= target_px
        if hit_stop:
            gross = (entry_price - stop_px) / entry_price
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="short",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=stop_px,
                exit_reason="stop",
                gross_return=gross,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )
        if hit_target:
            gross = (entry_price - target_px) / entry_price
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="short",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=target_px,
                exit_reason="target",
                gross_return=gross,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )

    resolved = _resolve_timeout_exit(by_hour, signal_time)
    if resolved is None:
        return None
    exit_time, exit_price = resolved
    return TradeRecord(
        rule=rule,
        split=split,
        symbol=symbol,
        direction="short",
        signal_time=signal_time,
        entry_time=entry_time,
        entry_price=entry_price,
        exit_time=exit_time,
        exit_price=exit_price,
        exit_reason="time_72h",
        gross_return=(entry_price - exit_price) / entry_price,
        hold_hours=(exit_time - entry_time).total_seconds() / 3600.0,
    )


def simulate_long_exit_variants(
    split: str,
    symbol: str,
    signal_time: datetime,
    by_hour: Mapping[datetime, HourlyBar],
    snaps: Mapping[datetime, FeatureSnapshot],
    exit_triggers: Sequence[ExitTrigger],
) -> dict[str, TradeRecord]:
    """Evaluate X1, X2, fixed 72h, trailing -15%, and exit_signals.py on one B entry."""
    entry_bar = by_hour.get(signal_time)
    if entry_bar is None or entry_bar.open_15m is None:
        return {}
    timeout = _resolve_timeout_exit(by_hour, signal_time)
    if timeout is None:
        return {}
    entry_time = signal_time + timedelta(minutes=ENTRY_DELAY_MINUTES)
    entry_price = entry_bar.open_15m
    to_time, to_price = timeout
    out: dict[str, TradeRecord] = {}

    def _rec(rule: str, x_time: datetime, x_price: float, reason: str) -> TradeRecord:
        return TradeRecord(
            rule=rule,
            split=split,
            symbol=symbol,
            direction="long",
            signal_time=signal_time,
            entry_time=entry_time,
            entry_price=entry_price,
            exit_time=x_time,
            exit_price=x_price,
            exit_reason=reason,
            gross_return=(x_price - entry_price) / entry_price,
            hold_hours=(x_time - entry_time).total_seconds() / 3600.0,
        )

    # 1) Fixed 72h hold
    out["X_fixed_72h"] = _rec("X_fixed_72h", to_time, to_price, "time_72h")

    # 2) Trailing -15% stop (causal: check prior running high before updating)
    run_high = entry_price
    trail_exit: tuple[datetime, float, str] | None = None
    for bar_end, hi, lo, cl in _iter_post_entry_hl(by_hour, signal_time):
        stop_px = run_high * (1.0 - TRAIL_STOP_PCT)
        if lo <= stop_px:
            trail_exit = (bar_end, stop_px, "trail_15")
            break
        if hi > run_high:
            run_high = hi
            new_stop = run_high * (1.0 - TRAIL_STOP_PCT)
            if cl is not None and cl <= new_stop:
                trail_exit = (bar_end, new_stop, "trail_15")
                break
    if trail_exit is not None:
        out["X_trail_15"] = _rec("X_trail_15", *trail_exit)
    else:
        out["X_trail_15"] = _rec("X_trail_15", to_time, to_price, "time_72h")

    # 3) X1 unwind exit (evaluated at closed hours t+1h .. t+71h)
    x1_done: TradeRecord | None = None
    for k in range(1, HORIZON_HOURS):
        tk = signal_time + k * HOUR
        snap_k = snaps.get(tk)
        if snap_k is not None and matches_x1_exit(snap_k):
            ex = _resolve_delayed_exit(by_hour, tk)
            if ex is not None:
                x1_done = _rec("X1", ex[0], ex[1], "x1_unwind")
                break
    out["X1"] = x1_done or _rec("X1", to_time, to_price, "time_72h")

    # 4) X2 absorption exit (running high close H since trigger)
    trig_snap = snaps.get(signal_time)
    run_close_h = (
        trig_snap.close
        if trig_snap is not None and trig_snap.close is not None
        else entry_price
    )
    last_high_t = signal_time
    x2_done: TradeRecord | None = None
    for k in range(1, HORIZON_HOURS):
        tk = signal_time + k * HOUR
        snap_k = snaps.get(tk)
        if snap_k is None:
            continue
        if snap_k.close is not None and snap_k.close > run_close_h:
            run_close_h = snap_k.close
            last_high_t = tk
        hrs_since_hi = int((tk - last_high_t).total_seconds() // 3600)
        if matches_x2_exit(snap_k, hrs_since_hi):
            ex = _resolve_delayed_exit(by_hour, tk)
            if ex is not None:
                x2_done = _rec("X2", ex[0], ex[1], "x2_absorption")
                break
    out["X2"] = x2_done or _rec("X2", to_time, to_price, "time_72h")

    # 5) Existing exit_signals.py causal replay on same B entry
    earliest = find_earliest_causal_exit(
        list(exit_triggers),
        after=entry_time,
        until=to_time,
    )
    x_sig_done: TradeRecord | None = None
    if earliest is not None:
        # Execute at next available hour bar close / +15m open after event_at
        ev_hour = earliest.event_at.replace(minute=0, second=0, microsecond=0)
        ex_hour = ev_hour if earliest.event_at.minute < 15 else (ev_hour + HOUR)
        ex = _resolve_delayed_exit(by_hour, ex_hour)
        if ex is not None and entry_time < ex[0] <= to_time:
            x_sig_done = _rec(
                "X_exit_signals", ex[0], ex[1], f"exit_signal:{earliest.signal}"
            )
    out["X_exit_signals"] = x_sig_done or _rec(
        "X_exit_signals", to_time, to_price, "time_72h"
    )
    return out


def simulate_tokyo_long_exit(
    rule: str,
    split: str,
    symbol: str,
    signal_time: datetime,
    by_hour: Mapping[datetime, HourlyBar],
    *,
    max_hours: int | None = None,
    end_limit: datetime | None = None,
) -> TradeRecord | None:
    """Tokyo-style long exit: -5% stop, breakeven after +10%, trail -20% from high.

    When ``max_hours`` is None, walks until the last bar before ``end_limit``
    (or end of series) and marks to market at the last close. When ``max_hours``
    is set (e.g. 72), exits at the timeout bar if still open.
    """
    entry_bar = by_hour.get(signal_time)
    if entry_bar is None or entry_bar.open_15m is None:
        return None
    entry_time = signal_time + timedelta(minutes=ENTRY_DELAY_MINUTES)
    entry_price = entry_bar.open_15m
    init_stop = entry_price * (1.0 - TOKYO_STOP_PCT)
    be_trigger = entry_price * (1.0 + TOKYO_BREAKEVEN_TRIGGER_PCT)

    bars_seq: list[tuple[datetime, float, float, float | None]] = []
    if (
        entry_bar.post15_high is not None
        and entry_bar.post15_low is not None
    ):
        bars_seq.append(
            (
                signal_time + HOUR,
                entry_bar.post15_high,
                entry_bar.post15_low,
                entry_bar.close,
            )
        )

    if max_hours is not None:
        for k in range(1, max_hours):
            bh = signal_time + k * HOUR
            if end_limit is not None and bh >= end_limit:
                break
            bar = by_hour.get(bh)
            if bar is None or bar.high is None or bar.low is None:
                continue
            bars_seq.append((bh + HOUR, bar.high, bar.low, bar.close))
    else:
        for bh in sorted(by_hour):
            if bh <= signal_time:
                continue
            if end_limit is not None and bh >= end_limit:
                break
            bar = by_hour[bh]
            if bar.high is None or bar.low is None:
                continue
            bars_seq.append((bh + HOUR, bar.high, bar.low, bar.close))

    run_high = entry_price
    breakeven_armed = False
    last_close: tuple[datetime, float] | None = (
        (signal_time + HOUR, entry_bar.close) if entry_bar.close is not None else None
    )

    def _stop_level_and_reason() -> tuple[float, str]:
        if not breakeven_armed:
            return init_stop, "stop_5pct"
        trail_stop = run_high * (1.0 - TOKYO_TRAIL_PCT)
        if trail_stop > entry_price:
            return trail_stop, "trail_20"
        return entry_price, "breakeven"

    for bar_end, hi, lo, cl in bars_seq:
        if cl is not None:
            last_close = (bar_end, cl)
        cur_stop, cur_reason = _stop_level_and_reason()
        if lo <= cur_stop:
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="long",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=cur_stop,
                exit_reason=cur_reason,
                gross_return=(cur_stop - entry_price) / entry_price,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )
        if hi > run_high:
            run_high = hi
            if run_high >= be_trigger:
                breakeven_armed = True
        new_stop, new_reason = _stop_level_and_reason()
        if cl is not None and cl <= new_stop:
            return TradeRecord(
                rule=rule,
                split=split,
                symbol=symbol,
                direction="long",
                signal_time=signal_time,
                entry_time=entry_time,
                entry_price=entry_price,
                exit_time=bar_end,
                exit_price=new_stop,
                exit_reason=new_reason,
                gross_return=(new_stop - entry_price) / entry_price,
                hold_hours=(bar_end - entry_time).total_seconds() / 3600.0,
            )

    if max_hours is not None:
        resolved = _resolve_timeout_exit(by_hour, signal_time)
        if resolved is None:
            return None
        ex_t, ex_p = resolved
        ex_reason = f"time_{max_hours}h"
    else:
        if last_close is None:
            return None
        ex_t, ex_p = last_close
        ex_reason = "mark_last_close"

    return TradeRecord(
        rule=rule,
        split=split,
        symbol=symbol,
        direction="long",
        signal_time=signal_time,
        entry_time=entry_time,
        entry_price=entry_price,
        exit_time=ex_t,
        exit_price=ex_p,
        exit_reason=ex_reason,
        gross_return=(ex_p - entry_price) / entry_price,
        hold_hours=(ex_t - entry_time).total_seconds() / 3600.0,
    )


# ---------------------------------------------------------------------------
# Full backtest engine over hourly frames
# ---------------------------------------------------------------------------


def run_study_on_frames(
    frames_by_symbol: Mapping[str, Sequence[HourlyBar]],
    *,
    exit_events_by_symbol: Mapping[str, Sequence[ExitTrigger]] | None = None,
    t4_journal_rows: Sequence[Mapping[str, Any]] = (),
    n_bootstrap: int = DEFAULT_BOOTSTRAP_SAMPLES,
    seed: int = DEFAULT_SEED,
) -> tuple[dict[str, Any], list[TradeRecord]]:
    """Run all 8 frozen v2 rules + Pool B + benchmarks on cached/synthetic frames."""
    exit_map = exit_events_by_symbol or {}
    all_trades: list[TradeRecord] = []
    by_rule_split: dict[str, dict[str, list[TradeRecord]]] = {
        r: {"train": [], "holdout": []} for r in RULE_ORDER
    }

    counts: dict[str, int] = defaultdict(int)
    symbols_used: list[str] = []

    for sym in sorted(frames_by_symbol):
        if sym in EXCLUDED_SYMBOLS:
            counts["excluded_symbols"] += 1
            continue
        raw_bars = frames_by_symbol[sym]
        if not raw_bars:
            continue
        symbols_used.append(sym)
        by_hour, snaps = compute_features_for_symbol(sym, raw_bars)
        sym_triggers = exit_map.get(sym, ())

        # Independent 24h cooldown per standalone rule
        last_fired: dict[str, datetime] = {}

        for sig_t in sorted(snaps):
            split = classify_split(sig_t)
            if split is None:
                if TRAIN_END < sig_t < HOLDOUT_START:
                    counts["embargo_hours_skipped"] += 1
                continue
            counts[f"eval_hours_{split}"] += 1

            if signal_in_downtime(sig_t):
                counts["downtime_signal_hours_excluded"] += 1
                continue

            entry_t = sig_t + timedelta(minutes=ENTRY_DELAY_MINUTES)
            if trade_path_crosses_downtime(entry_t):
                counts["downtime_path_censored_hours"] += 1
                continue

            snap = snaps[sig_t]
            if not passes_liquidity_gate(snap):
                counts["liquidity_gate_skipped"] += 1
                continue

            def _cooldown_ok(key: str) -> bool:
                prev = last_fired.get(key)
                return prev is None or (sig_t - prev) >= timedelta(hours=COOLDOWN_HOURS)

            # Pool B -> also drives F1, F2, and X1/X2/benchmarks
            if matches_base_pool_b(snap) and _cooldown_ok("B"):
                tr_b = simulate_long_bracket("B", split, sym, sig_t, by_hour)
                if tr_b is not None:
                    last_fired["B"] = sig_t
                    by_rule_split["B"][split].append(tr_b)
                    all_trades.append(tr_b)

                    f1 = matches_f1_veto(snap)
                    if f1 is not None:
                        f1_key = "F1_vetoed" if f1 else "F1_kept"
                        tr_f1 = TradeRecord(
                            rule=f1_key,
                            split=tr_b.split,
                            symbol=tr_b.symbol,
                            direction=tr_b.direction,
                            signal_time=tr_b.signal_time,
                            entry_time=tr_b.entry_time,
                            entry_price=tr_b.entry_price,
                            exit_time=tr_b.exit_time,
                            exit_price=tr_b.exit_price,
                            exit_reason=tr_b.exit_reason,
                            gross_return=tr_b.gross_return,
                            hold_hours=tr_b.hold_hours,
                        )
                        by_rule_split[f1_key][split].append(tr_f1)
                        all_trades.append(tr_f1)

                    f2 = matches_f2_veto(snap)
                    if f2 is not None:
                        f2_key = "F2_vetoed" if f2 else "F2_kept"
                        tr_f2 = TradeRecord(
                            rule=f2_key,
                            split=tr_b.split,
                            symbol=tr_b.symbol,
                            direction=tr_b.direction,
                            signal_time=tr_b.signal_time,
                            entry_time=tr_b.entry_time,
                            entry_price=tr_b.entry_price,
                            exit_time=tr_b.exit_time,
                            exit_price=tr_b.exit_price,
                            exit_reason=tr_b.exit_reason,
                            gross_return=tr_b.gross_return,
                            hold_hours=tr_b.hold_hours,
                        )
                        by_rule_split[f2_key][split].append(tr_f2)
                        all_trades.append(tr_f2)

                    x_vars = simulate_long_exit_variants(
                        split, sym, sig_t, by_hour, snaps, sym_triggers
                    )
                    for xk, xtr in x_vars.items():
                        by_rule_split[xk][split].append(xtr)
                        all_trades.append(xtr)

            # E1 continuation long
            if matches_e1(snap) and _cooldown_ok("E1"):
                tr_e1 = simulate_long_bracket("E1", split, sym, sig_t, by_hour)
                if tr_e1 is not None:
                    last_fired["E1"] = sig_t
                    by_rule_split["E1"][split].append(tr_e1)
                    all_trades.append(tr_e1)

            # E2 early long
            if matches_e2(snap) and _cooldown_ok("E2"):
                tr_e2 = simulate_long_bracket("E2", split, sym, sig_t, by_hour)
                if tr_e2 is not None:
                    last_fired["E2"] = sig_t
                    by_rule_split["E2"][split].append(tr_e2)
                    all_trades.append(tr_e2)

            # S1 breakdown short
            if (
                matches_s1(snap)
                and snap.running_high_72h is not None
                and _cooldown_ok("S1")
            ):
                tr_s1 = simulate_short_bracket(
                    "S1", split, sym, sig_t, snap.running_high_72h, by_hour
                )
                if tr_s1 is not None:
                    last_fired["S1"] = sig_t
                    by_rule_split["S1"][split].append(tr_s1)
                    all_trades.append(tr_s1)

            # S2 breakdown short (fomo crowd)
            if (
                matches_s2(snap)
                and snap.running_high_72h is not None
                and _cooldown_ok("S2")
            ):
                tr_s2 = simulate_short_bracket(
                    "S2", split, sym, sig_t, snap.running_high_72h, by_hour
                )
                if tr_s2 is not None:
                    last_fired["S2"] = sig_t
                    by_rule_split["S2"][split].append(tr_s2)
                    all_trades.append(tr_s2)

            # v2.1 P1 premium squeeze long (Tokyo exit, no cap + 72h cap)
            p_end_limit = HOLDOUT_START if split == "train" else None
            if matches_p1(snap) and _cooldown_ok("P1"):
                tr_p1 = simulate_tokyo_long_exit(
                    "P1", split, sym, sig_t, by_hour, end_limit=p_end_limit
                )
                tr_p1_72 = simulate_tokyo_long_exit(
                    "P1_72h",
                    split,
                    sym,
                    sig_t,
                    by_hour,
                    max_hours=HORIZON_HOURS,
                    end_limit=p_end_limit,
                )
                if tr_p1 is not None:
                    last_fired["P1"] = sig_t
                    by_rule_split["P1"][split].append(tr_p1)
                    all_trades.append(tr_p1)
                    if tr_p1_72 is not None:
                        by_rule_split["P1_72h"][split].append(tr_p1_72)
                        all_trades.append(tr_p1_72)

            # v2.1 P1 sensitivity: funding_last > 0.01% (above OKX neutral)
            if matches_p1_fr_gt_1bp(snap) and _cooldown_ok("P1_fr_gt_1bp"):
                tr_p1s = simulate_tokyo_long_exit(
                    "P1_fr_gt_1bp", split, sym, sig_t, by_hour, end_limit=p_end_limit
                )
                tr_p1s_72 = simulate_tokyo_long_exit(
                    "P1_fr_gt_1bp_72h",
                    split,
                    sym,
                    sig_t,
                    by_hour,
                    max_hours=HORIZON_HOURS,
                    end_limit=p_end_limit,
                )
                if tr_p1s is not None:
                    last_fired["P1_fr_gt_1bp"] = sig_t
                    by_rule_split["P1_fr_gt_1bp"][split].append(tr_p1s)
                    all_trades.append(tr_p1s)
                    if tr_p1s_72 is not None:
                        by_rule_split["P1_fr_gt_1bp_72h"][split].append(tr_p1s_72)
                        all_trades.append(tr_p1s_72)

            # v2.1 P2 negative-funding/negative-basis veto ("don't long" rule)
            if matches_p2(snap) and _cooldown_ok("P2"):
                tr_p2 = simulate_tokyo_long_exit(
                    "P2", split, sym, sig_t, by_hour, end_limit=p_end_limit
                )
                tr_p2_72 = simulate_tokyo_long_exit(
                    "P2_72h",
                    split,
                    sym,
                    sig_t,
                    by_hour,
                    max_hours=HORIZON_HOURS,
                    end_limit=p_end_limit,
                )
                if tr_p2 is not None:
                    last_fired["P2"] = sig_t
                    by_rule_split["P2"][split].append(tr_p2)
                    all_trades.append(tr_p2)
                    if tr_p2_72 is not None:
                        by_rule_split["P2_72h"][split].append(tr_p2_72)
                        all_trades.append(tr_p2_72)

    # Summarize all rules across all splits and all 3 cost levels
    metrics_by_rule: dict[str, dict[str, dict[str, dict[str, Any]]]] = {}
    for r_idx, rule in enumerate(RULE_ORDER):
        metrics_by_rule[rule] = {}
        for s_idx, split in enumerate(("train", "holdout")):
            metrics_by_rule[rule][split] = {}
            trades = by_rule_split[rule][split]
            for c_idx, cost in enumerate(COST_LEVELS):
                c_key = COST_LABELS[cost]
                boot_seed = seed + r_idx * 1000 + s_idx * 100 + c_idx * 10
                metrics_by_rule[rule][split][c_key] = summarize_trades(
                    trades,
                    cost=cost,
                    n_bootstrap=n_bootstrap,
                    seed=boot_seed,
                )

    verdicts = evaluate_pass_bar(metrics_by_rule)
    t4_summary = summarize_t4_journal(t4_journal_rows)

    summary: dict[str, Any] = {
        "study": "decision_52_v2.1_frozen",
        "rules_tested_count": len(PRIMARY_RULES),
        "periods_utc": {
            "train_start": TRAIN_START.isoformat(),
            "train_end": TRAIN_END.isoformat(),
            "holdout_start": HOLDOUT_START.isoformat(),
            "holdout_end": HOLDOUT_END.isoformat(),
            "downtime_start": DOWNTIME_START.isoformat(),
            "downtime_end": DOWNTIME_END.isoformat(),
        },
        "parameters": {
            "entry_delay_minutes": ENTRY_DELAY_MINUTES,
            "primary_cost": PRIMARY_COST,
            "cost_levels": list(COST_LEVELS),
            "cooldown_hours": COOLDOWN_HOURS,
            "horizon_hours": HORIZON_HOURS,
            "min_hour_valid_minutes": MIN_HOUR_VALID_MINUTES,
            "min_lookback_coverage": MIN_LOOKBACK_COVERAGE,
            "min_depth_6h_usd": MIN_DEPTH_6H_USD,
            "min_vol_24h_usd": MIN_VOL_24H_USD,
            "bootstrap_samples": n_bootstrap,
            "seed": seed,
        },
        "symbols_count": len(symbols_used),
        "symbols": symbols_used,
        "counts": dict(counts),
        "metrics": metrics_by_rule,
        "verdicts": verdicts,
        "t4_journal": t4_summary,
    }
    return summary, all_trades


# ---------------------------------------------------------------------------
# Metrics, day-clustered bootstrap, concentration checks, and pass bar
# ---------------------------------------------------------------------------


def _percentile_sorted(sorted_vals: Sequence[float], q: float) -> float:
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def day_clustered_bootstrap_ci(
    day_returns: Mapping[str, Sequence[float]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP_SAMPLES,
    seed: int = DEFAULT_SEED,
) -> tuple[list[float | None], list[float | None]]:
    """Return ``(ci95, ci90)`` for trade-weighted mean via day-cluster resampling."""
    days = sorted(day_returns)
    d_cnt = len(days)
    if d_cnt == 0 or n_bootstrap <= 0:
        return [None, None], [None, None]
    day_sums = [sum(day_returns[d]) for d in days]
    day_ns = [len(day_returns[d]) for d in days]
    rng = Random(seed)
    means: list[float] = []
    for _ in range(n_bootstrap):
        tot_ret = 0.0
        tot_n = 0
        for _ in range(d_cnt):
            j = rng.randrange(d_cnt)
            tot_ret += day_sums[j]
            tot_n += day_ns[j]
        if tot_n > 0:
            means.append(tot_ret / tot_n)
    if not means:
        return [None, None], [None, None]
    means.sort()
    ci95 = [
        round(_percentile_sorted(means, 0.025), 6),
        round(_percentile_sorted(means, 0.975), 6),
    ]
    ci90 = [
        round(_percentile_sorted(means, 0.05), 6),
        round(_percentile_sorted(means, 0.95), 6),
    ]
    return ci95, ci90


def summarize_trades(
    trades: Sequence[TradeRecord],
    *,
    cost: float,
    n_bootstrap: int = DEFAULT_BOOTSTRAP_SAMPLES,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """Compute full v2 metrics for a trade list at a given round-trip cost."""
    n = len(trades)
    if n == 0:
        return {
            "n": 0,
            "days": 0,
            "coins": 0,
            "mean_net": None,
            "median_net": None,
            "ci95": [None, None],
            "ci90": [None, None],
            "pf": None,
            "pf_infinite": False,
            "trimmed_mean_net": None,
            "hit_rate": None,
            "target_hit_rate": None,
            "pos_day_frac": None,
            "drop_best_day_mean": None,
            "best_day": None,
            "drop_best_coin_mean": None,
            "best_coin": None,
            "max_coin_pnl_share": None,
            "max_coin_trade_share": None,
            "exit_reasons": {},
        }

    nets = [tr.gross_return - cost for tr in trades]
    mean_net = sum(nets) / n
    med_net = median(nets)

    by_day: dict[str, list[float]] = defaultdict(list)
    by_coin: dict[str, list[float]] = defaultdict(list)
    reasons: dict[str, int] = defaultdict(int)
    for tr, net in zip(trades, nets, strict=True):
        day_key = tr.signal_time.astimezone(UTC).strftime("%Y-%m-%d")
        by_day[day_key].append(net)
        by_coin[tr.symbol].append(net)
        reasons[tr.exit_reason] += 1

    ci95, ci90 = day_clustered_bootstrap_ci(by_day, n_bootstrap=n_bootstrap, seed=seed)

    gains = sum(x for x in nets if x > 0.0)
    losses = -sum(x for x in nets if x < 0.0)
    if losses > 0.0:
        pf: float | None = round(gains / losses, 4)
        pf_inf = False
    elif gains > 0.0:
        pf = None
        pf_inf = True
    else:
        pf = 0.0
        pf_inf = False

    trimmed: float | None = None
    if n > 2:
        sorted_desc = sorted(nets, reverse=True)
        trimmed = round(sum(sorted_desc[2:]) / (n - 2), 6)

    hit_rate = sum(1 for x in nets if x > 0.0) / n
    target_hit_rate = sum(1 for tr in trades if tr.exit_reason == "target") / n
    pos_days = sum(1 for vals in by_day.values() if sum(vals) > 0.0)
    pos_day_frac = pos_days / len(by_day)

    # Drop single best calendar day (highest summed net PnL)
    best_day = max(by_day, key=lambda d: (sum(by_day[d]), d))
    drop_day_nets = [
        net for d, vals in by_day.items() if d != best_day for net in vals
    ]
    drop_best_day_mean = (
        round(sum(drop_day_nets) / len(drop_day_nets), 6) if drop_day_nets else None
    )

    # Drop single best coin (highest summed net PnL) & max coin PnL share
    best_coin = max(by_coin, key=lambda c: (sum(by_coin[c]), c))
    drop_coin_nets = [
        net for c, vals in by_coin.items() if c != best_coin for net in vals
    ]
    drop_best_coin_mean = (
        round(sum(drop_coin_nets) / len(drop_coin_nets), 6) if drop_coin_nets else None
    )
    total_pnl = sum(nets)
    best_coin_pnl = sum(by_coin[best_coin])
    max_coin_pnl_share = (
        round(best_coin_pnl / total_pnl, 4) if total_pnl > 0.0 else None
    )
    max_coin_trade_share = round(max(len(vals) for vals in by_coin.values()) / n, 4)

    return {
        "n": n,
        "days": len(by_day),
        "coins": len(by_coin),
        "mean_net": round(mean_net, 6),
        "median_net": round(med_net, 6),
        "ci95": ci95,
        "ci90": ci90,
        "pf": pf,
        "pf_infinite": pf_inf,
        "trimmed_mean_net": trimmed,
        "hit_rate": round(hit_rate, 4),
        "target_hit_rate": round(target_hit_rate, 4),
        "pos_day_frac": round(pos_day_frac, 4),
        "drop_best_day_mean": drop_best_day_mean,
        "best_day": best_day,
        "drop_best_coin_mean": drop_best_coin_mean,
        "best_coin": best_coin,
        "max_coin_pnl_share": max_coin_pnl_share,
        "max_coin_trade_share": max_coin_trade_share,
        "exit_reasons": dict(sorted(reasons.items())),
    }


def _check_train_bar(m: Mapping[str, Any]) -> tuple[dict[str, bool], list[str]]:
    pf_ok = bool(m["pf_infinite"]) or (m["pf"] is not None and m["pf"] >= 1.3)
    checks = {
        "n>=30": m["n"] >= 30,
        "mean>0": m["mean_net"] is not None and m["mean_net"] > 0.0,
        "ci95_lo>0": m["ci95"][0] is not None and m["ci95"][0] > 0.0,
        "pf>=1.3": pf_ok,
        "trimmed>0": m["trimmed_mean_net"] is not None and m["trimmed_mean_net"] > 0.0,
        "drop_best_day>0": (
            m["drop_best_day_mean"] is not None and m["drop_best_day_mean"] > 0.0
        ),
        "drop_best_coin>0": (
            m["drop_best_coin_mean"] is not None and m["drop_best_coin_mean"] > 0.0
        ),
        "coin_share<=30%": (
            m["max_coin_pnl_share"] is not None and m["max_coin_pnl_share"] <= 0.30
        ),
    }
    return checks, [k for k, ok in checks.items() if not ok]


def _check_holdout_bar(m: Mapping[str, Any]) -> tuple[dict[str, bool], list[str]]:
    pf_ok = bool(m["pf_infinite"]) or (m["pf"] is not None and m["pf"] >= 1.2)
    checks = {
        "n>=15": m["n"] >= 15,
        "days>=5": m["days"] >= 5,
        "mean>0": m["mean_net"] is not None and m["mean_net"] > 0.0,
        "ci90_lo>0": m["ci90"][0] is not None and m["ci90"][0] > 0.0,
        "pf>=1.2": pf_ok,
        "pos_days>=60%": m["pos_day_frac"] is not None and m["pos_day_frac"] >= 0.60,
        "drop_best_day>0": (
            m["drop_best_day_mean"] is not None and m["drop_best_day_mean"] > 0.0
        ),
        "drop_best_coin>0": (
            m["drop_best_coin_mean"] is not None and m["drop_best_coin_mean"] > 0.0
        ),
        "coin_share<=30%": (
            m["max_coin_pnl_share"] is not None and m["max_coin_pnl_share"] <= 0.30
        ),
    }
    return checks, [k for k, ok in checks.items() if not ok]


def evaluate_pass_bar(
    metrics_by_rule: Mapping[str, Mapping[str, Mapping[str, Mapping[str, Any]]]],
) -> dict[str, dict[str, Any]]:
    """Evaluate frozen v2.1 pass bar (at primary 30bp cost) for all 10 rules."""
    c_key = COST_LABELS[PRIMARY_COST]
    verdicts: dict[str, dict[str, Any]] = {}
    n_rules = len(PRIMARY_RULES)

    for rule in PRIMARY_RULES:
        metric_key = f"{rule}_kept" if rule in ("F1", "F2") else rule
        m_tr = metrics_by_rule[metric_key]["train"][c_key]
        m_ho = metrics_by_rule[metric_key]["holdout"][c_key]

        if rule == "P2":
            # v2.1 P2 ("don't long"): Pass = net negative in BOTH splits
            tr_checks = {
                "n>0": m_tr["n"] > 0,
                "mean<0": m_tr["mean_net"] is not None and m_tr["mean_net"] < 0.0,
            }
            ho_checks = {
                "n>0": m_ho["n"] > 0,
                "mean<0": m_ho["mean_net"] is not None and m_ho["mean_net"] < 0.0,
            }
            tr_fails = [k for k, ok in tr_checks.items() if not ok]
            ho_fails = [k for k, ok in ho_checks.items() if not ok]
            pass_tr = len(tr_fails) == 0
            pass_ho = len(ho_fails) == 0
            verdicts[rule] = {
                "passed_train": pass_tr,
                "passed_holdout": pass_ho,
                "passed_overall": pass_tr and pass_ho,
                "rules_tested": n_rules,
                "train_checks": tr_checks,
                "holdout_checks": ho_checks,
                "train_failed": tr_fails,
                "holdout_failed": ho_fails,
            }
            continue

        tr_checks, tr_fails = _check_train_bar(m_tr)
        ho_checks, ho_fails = _check_holdout_bar(m_ho)

        extra_tr: dict[str, bool] = {}
        extra_ho: dict[str, bool] = {}

        if rule in ("F1", "F2"):
            veto_key = f"{rule}_vetoed"
            for split_name, m_kept, extra in (
                ("train", m_tr, extra_tr),
                ("holdout", m_ho, extra_ho),
            ):
                m_b = metrics_by_rule["B"][split_name][c_key]
                m_v = metrics_by_rule[veto_key][split_name][c_key]
                extra["beats_B"] = (
                    m_kept["mean_net"] is not None
                    and m_b["mean_net"] is not None
                    and m_kept["mean_net"] > m_b["mean_net"]
                )
                extra["vetoed_net_neg"] = (
                    m_v["mean_net"] is not None and m_v["mean_net"] < 0.0
                )

        if rule in ("X1", "X2"):
            for split_name, m_x, extra in (
                ("train", m_tr, extra_tr),
                ("holdout", m_ho, extra_ho),
            ):
                for bench in ("X_fixed_72h", "X_trail_15", "X_exit_signals"):
                    m_bm = metrics_by_rule[bench][split_name][c_key]
                    extra[f"beats_{bench}"] = (
                        m_x["mean_net"] is not None
                        and m_bm["mean_net"] is not None
                        and m_x["mean_net"] > m_bm["mean_net"]
                    )

        tr_checks.update(extra_tr)
        ho_checks.update(extra_ho)
        tr_fails.extend(k for k, ok in extra_tr.items() if not ok)
        ho_fails.extend(k for k, ok in extra_ho.items() if not ok)

        pass_tr = len(tr_fails) == 0
        pass_ho = len(ho_fails) == 0
        verdicts[rule] = {
            "passed_train": pass_tr,
            "passed_holdout": pass_ho,
            "passed_overall": pass_tr and pass_ho,
            "rules_tested": n_rules,
            "train_checks": tr_checks,
            "holdout_checks": ho_checks,
            "train_failed": tr_fails,
            "holdout_failed": ho_fails,
        }
    return verdicts


def summarize_t4_journal(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Summarize existing T4 paper short journal rows for S1/S2 comparison."""
    out: dict[str, dict[str, Any]] = {}
    for split_name, lo, hi in (
        ("train", TRAIN_START, TRAIN_END),
        ("holdout", HOLDOUT_START, HOLDOUT_END),
        ("all_window", TRAIN_START, HOLDOUT_END),
    ):
        sub = [
            r
            for r in rows
            if r.get("first_at") is not None
            and lo <= _as_utc(r["first_at"]) <= hi
        ]
        e1a = [
            float(r["paper_short_e1a_net_pct"]) / 100.0
            for r in sub
            if _finite(r.get("paper_short_e1a_net_pct")) is not None
        ]
        e1b = [
            float(r["paper_short_e1b_net_pct"]) / 100.0
            for r in sub
            if _finite(r.get("paper_short_e1b_net_pct")) is not None
        ]
        out[split_name] = {
            "n_events": len(sub),
            "n_e1a": len(e1a),
            "e1a_mean_net": round(sum(e1a) / len(e1a), 6) if e1a else None,
            "e1a_median_net": round(median(e1a), 6) if e1a else None,
            "e1a_hit_rate": (
                round(sum(1 for x in e1a if x > 0.0) / len(e1a), 4) if e1a else None
            ),
            "n_e1b": len(e1b),
            "e1b_mean_net": round(sum(e1b) / len(e1b), 6) if e1b else None,
        }
    return out


# ---------------------------------------------------------------------------
# Report rendering (Chinese markdown) & CSV / JSON writers
# ---------------------------------------------------------------------------


def _fmt_pct(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "—"
    return f"{val * 100.0:+.{digits}f}%"


def _fmt_rate(val: float | None) -> str:
    if val is None:
        return "—"
    return f"{val * 100.0:.1f}%"


def _fmt_pf(m: Mapping[str, Any]) -> str:
    if m.get("pf_infinite"):
        return "∞"
    if m.get("pf") is None:
        return "—"
    return f"{float(m['pf']):.2f}"


def _fmt_ci(ci: Sequence[float | None]) -> str:
    if len(ci) != 2 or ci[0] is None or ci[1] is None:
        return "—"
    return f"[{ci[0] * 100.0:+.2f}%, {ci[1] * 100.0:+.2f}%]"


def render_report_md(summary: Mapping[str, Any]) -> str:
    """Render Decision 52 v2 study results into a plain, candid Chinese report."""
    lines: list[str] = []
    p = summary["periods_utc"]
    params = summary["parameters"]
    counts = summary["counts"]
    metrics = summary["metrics"]
    verdicts = summary["verdicts"]

    n_rules = int(summary.get("rules_tested_count") or len(PRIMARY_RULES))
    passed_rules = [r for r in PRIMARY_RULES if verdicts[r]["passed_overall"]]
    lines.append("# 决策 52（v2.1 冻结版）OKX 永续合约交易规则研究报告")
    lines.append("")
    lines.append(
        f"## 1. 结论总览（主成本 0.30% 双边，t+15m 开盘入场，共检验 {n_rules} 条规则）"
    )
    if passed_rules:
        passed_str = "、".join(f"{r}（共检验 {n_rules} 条规则）" for r in passed_rules)
        lines.append(
            "- **通过全部门槛（仅限进入前瞻模拟盘跟踪，禁止直接实盘）**："
            f"{passed_str}"
        )
    else:
        lines.append(
            f"- **结论：{n_rules} 条预注册规则无一同时通过训练集与样本外全部门槛。**"
        )
    lines.append(
        f"- 覆盖币种：**{summary['symbols_count']}** 个 OKX USDT 永续"
        "（已剔除 BTC/ETH）；"
        f"训练集 `{p['train_start'][:16]}` → `{p['train_end'][:16]}` UTC，"
        "72h 隔离期，"
        f"样本外 `{p['holdout_start'][:16]}` → `{p['holdout_end'][:16]}` UTC。"
    )
    lines.append(
        f"- 数据清洗与删失：隔离期跳过 {counts.get('embargo_hours_skipped', 0)} 小时，"
        f"停机时段剔除信号 {counts.get('downtime_signal_hours_excluded', 0)} 小时，"
        f"72h 路径跨停机删失 {counts.get('downtime_path_censored_hours', 0)} 小时，"
        f"流动性门槛跳过 {counts.get('liquidity_gate_skipped', 0)} 小时。"
    )
    lines.append(
        "- 执行与方法：小时收盘 t 触发 → t+15m 分钟开盘入场；冷却 1 次/币/24h；"
        f"流动性门槛 6h 10bps 深度 ≥ ${params['min_depth_6h_usd']:,.0f} 且 "
        f"24h 成交 ≥ ${params['min_vol_24h_usd']:,.0f}；按日聚类 Bootstrap"
        f"（{params['bootstrap_samples']} 次，种子 {params['seed']}）；"
        "同 K 线止损优先。"
    )
    lines.append("")

    lines.append(
        f"## 2. {n_rules} 条规则验收判定（0.30% 主成本，逐项透明列出失败原因）"
    )
    lines.append("")
    lines.append("| 规则 | 训练集 | 样本外 | 总结 | 失败项（训练集 / 样本外） |")
    lines.append("|---|---|---|---|---|")
    for rule in PRIMARY_RULES:
        v = verdicts[rule]
        tr_s = "通过" if v["passed_train"] else "未通过"
        ho_s = "通过" if v["passed_holdout"] else "未通过"
        ov_s = (
            f"**通过**（共检验 {n_rules} 条规则）"
            if v["passed_overall"]
            else "未通过"
        )
        tr_f = ", ".join(v["train_failed"]) if v["train_failed"] else "无"
        ho_f = ", ".join(v["holdout_failed"]) if v["holdout_failed"] else "无"
        lines.append(f"| {rule} | {tr_s} | {ho_s} | {ov_s} | 训：{tr_f}；外：{ho_f} |")
    lines.append("")

    for split_name, split_zh in (("train", "训练集"), ("holdout", "样本外")):
        ci_field = "ci95" if split_name == "train" else "ci90"
        ci_label = "95% 日聚类 CI" if split_name == "train" else "90% 日聚类 CI"
        sec_num = 1 if split_name == "train" else 2
        lines.append(f"## 3.{sec_num} {split_zh}明细（含全部 3 档成本与基准池 B）")
        for cost in COST_LEVELS:
            ck = COST_LABELS[cost]
            tag = "（主成本）" if cost == PRIMARY_COST else "（敏感性）"
            lines.append("")
            lines.append(f"### {split_zh} · 成本 {cost * 100:.2f}% {tag}")
            lines.append("")
            lines.append(
                f"| 规则 | n | 活跃日 | 均值净收益 | 中位数 | {ci_label} | PF "
                "| 去头2均值 | 胜率 | 盈利日占比 | 去最佳日 | 去最佳币 "
                "| 最大单币PnL占比 |"
            )
            lines.append(
                "|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|"
            )
            for rule in RULE_ORDER:
                m = metrics[rule][split_name][ck]
                lines.append(
                    f"| {rule} | {m['n']} | {m['days']} | {_fmt_pct(m['mean_net'])} "
                    f"| {_fmt_pct(m['median_net'])} | {_fmt_ci(m[ci_field])} "
                    f"| {_fmt_pf(m)} | {_fmt_pct(m['trimmed_mean_net'])} "
                    f"| {_fmt_rate(m['hit_rate'])} | {_fmt_rate(m['pos_day_frac'])} "
                    f"| {_fmt_pct(m['drop_best_day_mean'])} "
                    f"| {_fmt_pct(m['drop_best_coin_mean'])} "
                    f"| {_fmt_rate(m['max_coin_pnl_share'])} |"
                )
        lines.append("")

    # Family-specific comparisons at 30bp primary cost
    ck = COST_LABELS[PRIMARY_COST]
    lines.append("## 4. 分家族专项对比（主成本 0.30%）")
    lines.append("")
    lines.append("### 4.1 否决过滤 F1 / F2 vs 基准池 B")
    for f_rule in ("F1", "F2"):
        lines.append(f"- **{RULE_TITLES_ZH[f_rule]}**")
        for split_name, split_zh in (("train", "训练集"), ("holdout", "样本外")):
            mb = metrics["B"][split_name][ck]
            mk = metrics[f"{f_rule}_kept"][split_name][ck]
            mv = metrics[f"{f_rule}_vetoed"][split_name][ck]
            lines.append(
                f"  - {split_zh}：B 均值 {_fmt_pct(mb['mean_net'])} (n={mb['n']}) → "
                f"剔除后 {_fmt_pct(mk['mean_net'])} (n={mk['n']})；"
                f"被否决集 {_fmt_pct(mv['mean_net'])} (n={mv['n']})"
            )
    lines.append("")

    lines.append("### 4.2 退出规则 X1 / X2 vs 三项退出基准（相同 B 入场）")
    for split_name, split_zh in (("train", "训练集"), ("holdout", "样本外")):
        parts = [
            f"{k}={_fmt_pct(metrics[k][split_name][ck]['mean_net'])}"
            f"(n={metrics[k][split_name][ck]['n']})"
            for k in ("X1", "X2", "X_fixed_72h", "X_trail_15", "X_exit_signals")
        ]
        lines.append(f"- {split_zh}：" + "；".join(parts))
    lines.append("")

    lines.append("### 4.3 破位做空 S1 / S2 vs 现有 T4 模拟盘记录")
    t4 = summary.get("t4_journal") or {}
    for split_name, split_zh in (("train", "训练集"), ("holdout", "样本外")):
        ms1 = metrics["S1"][split_name][ck]
        ms2 = metrics["S2"][split_name][ck]
        mt4 = t4.get(split_name) or {}
        lines.append(
            f"- {split_zh}：S1 {_fmt_pct(ms1['mean_net'])} (n={ms1['n']}, "
            f"PF={_fmt_pf(ms1)})；"
            f"S2 {_fmt_pct(ms2['mean_net'])} (n={ms2['n']}, PF={_fmt_pf(ms2)})；"
            f"T4 记录 n={mt4.get('n_events', 0)}（已结算 e1a n={mt4.get('n_e1a', 0)}，"
            f"均值 {_fmt_pct(mt4.get('e1a_mean_net'))}）"
        )
    lines.append("")

    lines.append("### 4.4 东京线索复现：P1 溢价逼空做多 / P2 负费率否决（v2.1）")
    lines.append(
        "- 提示：OKX 与币安覆盖相同数周及相同市场行情，本节为部分复现而非独立样本。"
    )
    for split_name, split_zh in (("train", "训练集"), ("holdout", "样本外")):
        p_parts = [
            f"{k}={_fmt_pct(metrics[k][split_name][ck]['mean_net'])}"
            f"(n={metrics[k][split_name][ck]['n']})"
            for k in (
                "P1",
                "P1_72h",
                "P1_fr_gt_1bp",
                "P1_fr_gt_1bp_72h",
                "P2",
                "P2_72h",
            )
        ]
        lines.append(f"- {split_zh}：" + "；".join(p_parts))
    lines.append("")
    return "\n".join(lines)


def write_trades_csv(path: Path, trades: Sequence[TradeRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "rule",
        "split",
        "symbol",
        "direction",
        "signal_time",
        "entry_time",
        "entry_price",
        "exit_time",
        "exit_price",
        "exit_reason",
        "hold_hours",
        "gross_return",
        "net_30bp",
        "net_10bp",
        "net_50bp",
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for tr in trades:
            writer.writerow(
                {
                    "rule": tr.rule,
                    "split": tr.split,
                    "symbol": tr.symbol,
                    "direction": tr.direction,
                    "signal_time": tr.signal_time.isoformat(),
                    "entry_time": tr.entry_time.isoformat(),
                    "entry_price": f"{tr.entry_price:.8g}",
                    "exit_time": tr.exit_time.isoformat(),
                    "exit_price": f"{tr.exit_price:.8g}",
                    "exit_reason": tr.exit_reason,
                    "hold_hours": f"{tr.hold_hours:.2f}",
                    "gross_return": f"{tr.gross_return:.6f}",
                    "net_30bp": f"{tr.gross_return - 0.0030:.6f}",
                    "net_10bp": f"{tr.gross_return - 0.0010:.6f}",
                    "net_50bp": f"{tr.gross_return - 0.0050:.6f}",
                }
            )


# ---------------------------------------------------------------------------
# Cache I/O (csv.gz) & Read-only DB extraction (per-symbol per-day chunks)
# ---------------------------------------------------------------------------


def _symbol_cache_path(cache_dir: Path, symbol: str) -> Path:
    safe = symbol.replace("/", "_")
    return cache_dir / "hourly" / f"{safe}.csv.gz"


def save_symbol_cache(cache_dir: Path, symbol: str, bars: Sequence[HourlyBar]) -> Path:
    path = _symbol_cache_path(cache_dir, symbol)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(CACHE_COLUMNS))
        writer.writeheader()
        for bar in sorted(bars, key=lambda b: b.hour):
            writer.writerow(bar_to_dict(bar))
    return path


def load_symbol_cache(cache_dir: Path, symbol: str) -> list[HourlyBar]:
    path = _symbol_cache_path(cache_dir, symbol)
    bars: list[HourlyBar] = []
    with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            bars.append(bar_from_mapping(row))
    return bars


def _resolve_dsn() -> str:
    try:
        raw = get_settings().database_url
        val = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw)
        if val:
            return val
    except Exception:
        pass
    return os.environ["DATABASE_URL"]


def _day_chunks(
    start_utc: datetime,
    end_utc: datetime,
) -> list[tuple[datetime, datetime]]:
    chunks: list[tuple[datetime, datetime]] = []
    cur = start_utc
    while cur < end_utc:
        nxt = min(cur + DAY, end_utc)
        chunks.append((cur, nxt))
        cur = nxt
    return chunks


async def extract_or_load_frames(
    out_dir: Path,
    *,
    offline: bool = False,
    chunk_sleep: float = DEFAULT_CHUNK_SLEEP,
    symbols_filter: Sequence[str] | None = None,
) -> tuple[
    dict[str, list[HourlyBar]],
    dict[str, list[ExitTrigger]],
    list[dict[str, Any]],
]:
    """Load cached hourly frames or extract read-only from DB per symbol/day."""
    cache_dir = out_dir / "cache"
    manifest_path = cache_dir / "symbols.json"
    exits_path = cache_dir / "exit_events.json"
    t4_path = cache_dir / "t4_journal.json"

    if manifest_path.exists() and exits_path.exists() and t4_path.exists():
        cached_syms: list[str] = json.loads(manifest_path.read_text(encoding="utf-8"))
        target_syms = (
            [s for s in cached_syms if s in set(symbols_filter)]
            if symbols_filter
            else cached_syms
        )
        if target_syms and all(
            _symbol_cache_path(cache_dir, s).exists() for s in target_syms
        ):
            frames = {s: load_symbol_cache(cache_dir, s) for s in target_syms}
            exits_map = _load_exit_events_cache(exits_path)
            t4_rows = json.loads(t4_path.read_text(encoding="utf-8"))
            return frames, exits_map, t4_rows

    if offline:
        if not manifest_path.exists():
            raise FileNotFoundError(
                f"Offline mode requested but cache manifest missing: {manifest_path}"
            )
        symbols: list[str] = json.loads(manifest_path.read_text(encoding="utf-8"))
        if symbols_filter:
            allow = set(symbols_filter)
            symbols = [s for s in symbols if s in allow]
        frames = {
            s: load_symbol_cache(cache_dir, s)
            for s in symbols
            if _symbol_cache_path(cache_dir, s).exists()
        }
        exits_map = _load_exit_events_cache(exits_path)
        t4_rows = (
            json.loads(t4_path.read_text(encoding="utf-8"))
            if t4_path.exists()
            else []
        )
        return frames, exits_map, t4_rows

    cache_dir.mkdir(parents=True, exist_ok=True)
    conn = await asyncpg.connect(_resolve_dsn())
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")

        if manifest_path.exists() and not symbols_filter:
            symbols = json.loads(manifest_path.read_text(encoding="utf-8"))
        else:
            sym_rows = await conn.fetch(DISCOVER_SYMBOLS_SQL, FETCH_START, FETCH_END)
            symbols = [
                str(r["symbol"])
                for r in sym_rows
                if str(r["symbol"]) not in EXCLUDED_SYMBOLS
            ]
            if symbols_filter:
                allow = set(symbols_filter)
                symbols = [s for s in symbols if s in allow]
            if not symbols_filter:
                manifest_path.write_text(
                    json.dumps(symbols, indent=2), encoding="utf-8"
                )

        chunks = _day_chunks(FETCH_START, FETCH_END)
        frames: dict[str, list[HourlyBar]] = {}
        for sym in symbols:
            if sym in EXCLUDED_SYMBOLS:
                continue
            cpath = _symbol_cache_path(cache_dir, sym)
            if cpath.exists():
                frames[sym] = load_symbol_cache(cache_dir, sym)
                continue
            sym_bars: list[HourlyBar] = []
            for c_start, c_end in chunks:
                rows = await conn.fetch(EXTRACT_HOURLY_CHUNK_SQL, sym, c_start, c_end)
                for row in rows:
                    sym_bars.append(bar_from_mapping(dict(row)))
                if chunk_sleep > 0:
                    await asyncio.sleep(chunk_sleep)
            save_symbol_cache(cache_dir, sym, sym_bars)
            frames[sym] = sym_bars

        # Historical exit_signals.py events (fail-soft if table unavailable)
        if exits_path.exists():
            exits_map = _load_exit_events_cache(exits_path)
        else:
            exits_map = {}
            try:
                loaded = await load_historical_exit_events(
                    conn, list(frames), TRAIN_START, FETCH_END
                )
                exits_map = dict(loaded)
            except Exception:
                exits_map = {}
            _save_exit_events_cache(exits_path, exits_map)

        # T4 paper short journal rows (fail-soft if table/columns unavailable)
        if t4_path.exists():
            t4_rows = json.loads(t4_path.read_text(encoding="utf-8"))
        else:
            t4_rows = []
            try:
                rows_t4 = await conn.fetch(T4_JOURNAL_SQL, TRAIN_START, HOLDOUT_END)
                for r in rows_t4:
                    d = dict(r)
                    if isinstance(d.get("first_at"), datetime):
                        d["first_at"] = d["first_at"].isoformat()
                    t4_rows.append(d)
            except Exception:
                t4_rows = []
            t4_path.write_text(
                json.dumps(t4_rows, ensure_ascii=False, indent=2), encoding="utf-8"
            )
    finally:
        await conn.close()
    return frames, exits_map, t4_rows


def _save_exit_events_cache(
    path: Path,
    events: Mapping[str, Sequence[ExitTrigger]],
) -> None:
    payload = {
        sym: [
            {"signal": t.signal, "event_at": t.event_at.isoformat()} for t in trigs
        ]
        for sym, trigs in events.items()
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _load_exit_events_cache(path: Path) -> dict[str, list[ExitTrigger]]:
    if not path.exists():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    return {
        sym: [
            ExitTrigger(signal=str(it["signal"]), event_at=_as_utc(it["event_at"]))
            for it in items
        ]
        for sym, items in raw.items()
    }


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Decision 52 v2 frozen OKX rules study (read-only + cached)."
    )
    parser.add_argument(
        "--out",
        required=True,
        help="Output directory for cache/, summary.json, report.md, trades.csv",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Use cached hourly csv.gz files in --out/cache without DB queries",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=DEFAULT_CHUNK_SLEEP,
        help="Sleep seconds between per-symbol per-day DB chunks (default 0.2)",
    )
    parser.add_argument(
        "--bootstrap",
        type=int,
        default=DEFAULT_BOOTSTRAP_SAMPLES,
        help="Day-clustered bootstrap sample count (default 2000)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help="Deterministic random seed for bootstrap (default 52)",
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="Optional comma-separated symbol subset for debugging",
    )
    return parser.parse_args(argv)


async def run_cli(args: argparse.Namespace) -> dict[str, Any]:
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    sym_filter = (
        [s.strip() for s in args.symbols.split(",") if s.strip()]
        if args.symbols
        else None
    )
    frames, exits_map, t4_rows = await extract_or_load_frames(
        out_dir,
        offline=bool(args.offline),
        chunk_sleep=float(args.sleep),
        symbols_filter=sym_filter,
    )
    summary, trades = run_study_on_frames(
        frames,
        exit_events_by_symbol=exits_map,
        t4_journal_rows=t4_rows,
        n_bootstrap=int(args.bootstrap),
        seed=int(args.seed),
    )
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out_dir / "report.md").write_text(render_report_md(summary), encoding="utf-8")
    write_trades_csv(out_dir / "trades.csv", trades)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run_cli(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
