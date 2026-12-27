"""Decision 53: Replicate Tokyo's R1 / R2 shadow signals on OKX history.

Mirrors ``tokyo-shared/main:backend/opportunities/shadow_signals.py`` adapted
for US OKX ``public.market_features_1m``:
- R1 空头拥挤点火 (long entry): first minute t where
  ``r15(t) = close(t)/close(t-15m) - 1 >= +3%`` (and not at ``t - 1m``);
  state at ``s = t - 15m``: ``frh < -0.5 bps/h``, causal 7d 15m ``acc_q <= 20%``,
  same-minute coin OI 24h change ``oi24 > +3%``. Deduped 1 per coin per 24h.
  Evaluates BOTH paired paper long (entry ``open(t+2m)``, exit first of
  15% trailing stop / R2 next-min open / 72h) AND doc-75 bracket
  (+10% / -5% / 24h), with discrete funding carry and 0.3% round-trip cost,
  compared against same-day matched ``normal`` up pushes.
- R2 高位杀空结束 (long exit / don't chase): 30d price percentile ``p30 >= 85%``
  AND ``r7d > +30%`` AND ``acc_q <= 20%`` AND ``frh < 0``. Deduped 1 per
  ``(coin, group)`` per 24h. Outcome: 48h long total return (incl. funding) vs
  matched ``control``, ``dn10`` share within 48h, and shadow exit comparison.
- OKX adaptations: ``frh = funding_rate * 1e4 / 8`` (primary 8h) plus 4h
  sensitivity; same-minute ``oic = oi_usd / price_close``; causal percentiles
  (bars ``<= s``); excludes BTC/ETH, 11-12 09:35..11-14 03:36 UTC downtime,
  <80% valid-minute lookbacks, and downtime-crossing outcomes (censored).
- No liquidity gate (mirrors Tokyo), plus ``dv7 >= $1M`` subset; window
  2026-11-09 13:00 -> 2026-12-21 23:00 UTC, split at 12-05 00:00 and ex-12-05/06.
- Read-only DB in per-symbol per-day chunks (``SET statement_timeout = 20000``),
  caching 15m bars and needed 1m windows as ``csv.gz`` in ``DIR/cache``.

Usage:
    python -m backend.research.okx_r1r2 --out /tmp/r1r2 [--offline] [--sleep 0.1]
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import gc
import gzip
import json
import math
from array import array
from bisect import bisect_right
from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from random import Random
from statistics import median
from typing import Any

import asyncpg

from backend.research.okx_rules_52 import (
    DAY,
    DOWNTIME_END,
    DOWNTIME_START,
    EXCLUDED_SYMBOLS,
    HOUR,
    MINUTE,
    STATEMENT_TIMEOUT_MS,
    UTC,
    _as_utc,
    _day_chunks,
    _finite,
    _finite_nonneg,
    _finite_pos,
    _int_nonneg,
    _resolve_dsn,
    day_clustered_bootstrap_ci,
)

# ---------------------------------------------------------------------------
# Frozen Decision 53 / Tokyo R1-R2 constants
# ---------------------------------------------------------------------------

BAR15 = timedelta(minutes=15)

EVENT_START = datetime(2026, 11, 9, 13, 0, tzinfo=UTC)
EVENT_END = datetime(2026, 12, 21, 23, 0, tzinfo=UTC)
SPLIT_MID = datetime(2026, 12, 5, 0, 0, tzinfo=UTC)
EXCLUDED_DATES_1205_06: frozenset[str] = frozenset({"2026-12-05", "2026-12-06"})

# 30d prior for p30 warmup; 72h + 1h after EVENT_END for outcome maturity
BARS15_EARLIEST_UTC = datetime(2026, 10, 10, 0, 0, tzinfo=UTC)
OUTCOME_END_UTC = datetime(2026, 12, 25, 1, 0, tzinfo=UTC)

FFILL_PRICE_MINS = 5
FFILL_OIC_MINS = 10
FFILL_ACC_MINS = 10
FFILL_FRH_MINS = 600

MIN_ACC_SAMPLES_7D = 200
MIN_P30_BARS_20D = 1920  # 20d * 96 15m bars
MIN_DV24_MINS = 1200
MIN_DV7_WINDOWS = 288  # 3d * 96 15m bars
MIN_LOOKBACK_COVERAGE = 0.80

PUSH_THRESHOLD = 0.03
R1_FRH_MAX_BPS = -0.5
R1_ACC_Q_MAX = 0.20
R1_OI24_MIN = 0.03
LONG_KEG_FRH_MIN_BPS = 0.5
LONG_KEG_ACC_Q_MIN = 0.85
LONG_KEG_OI24_MIN = 0.05

R2_P30_MIN = 0.85
R2_R7D_MIN = 0.30
R2_ACC_Q_MAX = 0.20
R2_CROWD_LONG_ACC_Q = 0.80
R2_CROWD_LONG_FRH = 0.125

LIQ_1M_USD = 1_000_000.0
LIQ_5M_USD = 5_000_000.0

DEDUPE_WINDOW = timedelta(hours=24)
FEE_ROUND_TRIP = 0.003
ENTRY_DELAY_MINS = 2
PAIRED_TRAIL_PCT = 0.15
BRACKET_TP_PCT = 0.10
BRACKET_SL_PCT = 0.05
BRACKET_HORIZON_MINS = 1440  # 24h
HORIZON_48H_MINS = 2880  # 48h
HORIZON_72H_MINS = 4320  # 72h

DEFAULT_SLEEP = 0.1
DEFAULT_BOOTSTRAP = 2000
DEFAULT_SEED = 53

# Decision 54 v2 — FROZEN dynamic position state machine constants
STATE_CHECK_STEP_MINS = 5
STATE_EXIT_DELAY_PRIMARY_MINS = 2
STATE_EXIT_DELAY_SENS_MINS = 6
STATE_SAFETY_SL_PCT = 0.05
STATE_SAFETY_TRAIL_PCT = 0.20
STATE_SAFETY_HORIZON_MINS = HORIZON_72H_MINS
STATE_FUNDING_EXIT_RATE = 0.0005  # +0.05% per settlement (decimal)
STATE_S1_PRICE_FLOOR_PCT = -0.03
STATE_S2_PX30_MIN = 0.03
STATE_S2_OI30_MAX = -0.02
STATE_S3_LS_UP_MIN = 0.10
STATE_S3_PX30_MAX = -0.03
STATE_S4_PX60_MAX = -0.03
STATE_TRADE_VALID_STATUSES: frozenset[str] = frozenset({"VALID", "ZERO"})
STATE_LIQ_VALID_STATUSES: frozenset[str] = frozenset(
    {"OBSERVED", "NONE_OBSERVED", "VALID"}
)
STATE_RANDOM_DRAWS = 20
STATE_MIN_EXITS_TOTAL = 15
STATE_MIN_EXITS_PER_HALF = 5
DEC54_EX1205_START = datetime(2026, 12, 5, 0, 0, tzinfo=UTC)
DEC54_EX1205_END = datetime(2026, 12, 7, 0, 0, tzinfo=UTC)
STATE_SLICE_NAMES: tuple[str, ...] = (
    "all",
    "half1",
    "half2",
    "ex_1205_06_path",
    "dv7_1m",
)
STATE_CONTROL_KEYS: tuple[str, ...] = ("a", "b", "c", "d", "d2")

# ---------------------------------------------------------------------------
# Read-only SQL (every query bounded by symbol + explicit UTC time)
# ---------------------------------------------------------------------------

DISCOVER_SYMBOL_BOUNDS_SQL = """
SELECT
    symbol,
    min(hour) AS first_hour,
    max(hour) AS last_hour
FROM public.feature_hourly
WHERE hour >= $1::timestamptz
  AND hour < $2::timestamptz
  AND symbol LIKE '%-USDT-SWAP'
  AND symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP')
GROUP BY symbol
ORDER BY symbol
"""

EXTRACT_BARS15_CHUNK_SQL = """
SELECT
    (
        date_trunc('hour', time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
        + (floor(extract(minute FROM time AT TIME ZONE 'UTC') / 15.0)::int
           * INTERVAL '15 minutes')
    ) AS tb,
    (array_agg(coalesce(price_open, price_close) ORDER BY time ASC) FILTER (
        WHERE coalesce(price_open, price_close) > 0
          AND coalesce(price_open, price_close) < 'Infinity'
    ))[1] AS o,
    max(coalesce(price_high, price_close)) FILTER (
        WHERE coalesce(price_high, price_close) > 0
          AND coalesce(price_high, price_close) < 'Infinity'
    ) AS h,
    min(coalesce(price_low, price_close)) FILTER (
        WHERE coalesce(price_low, price_close) > 0
          AND coalesce(price_low, price_close) < 'Infinity'
    ) AS l,
    (array_agg(price_close ORDER BY time DESC) FILTER (
        WHERE price_close > 0 AND price_close < 'Infinity'
    ))[1] AS c,
    coalesce(
        sum(volume_usd) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
        ),
        0.0
    ) AS vol_usd,
    (array_agg(account_ls_ratio ORDER BY time DESC) FILTER (
        WHERE account_ls_status = 'VALID'
          AND account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
    ))[1] AS acc,
    (array_agg(funding_rate ORDER BY time DESC) FILTER (
        WHERE funding_status = 'VALID'
          AND funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
    ))[1] AS fr,
    (array_agg(oi_usd / price_close ORDER BY time DESC) FILTER (
        WHERE oi_status = 'VALID'
          AND oi_usd > 0 AND oi_usd < 'Infinity'
          AND price_close > 0 AND price_close < 'Infinity'
    ))[1] AS oic,
    count(*)::int AS valid_mins,
    count(*) FILTER (
        WHERE price_close > 0 AND price_close < 'Infinity'
    )::int AS price_mins,
    count(*) FILTER (
        WHERE trade_status IN ('VALID', 'ZERO')
    )::int AS trade_mins,
    count(*) FILTER (
        WHERE oi_status = 'VALID'
          AND oi_usd > 0 AND oi_usd < 'Infinity'
          AND price_close > 0 AND price_close < 'Infinity'
    )::int AS oi_mins,
    count(*) FILTER (
        WHERE account_ls_status = 'VALID'
          AND account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
    )::int AS acc_mins,
    count(*) FILTER (
        WHERE funding_status = 'VALID'
          AND funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
    )::int AS funding_mins
FROM public.market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
GROUP BY 1
ORDER BY 1 ASC
"""

EXTRACT_1M_CHUNK_SQL = """
SELECT
    time,
    price_open,
    price_high,
    price_low,
    price_close,
    oi_usd,
    oi_status,
    account_ls_ratio,
    account_ls_status,
    funding_rate,
    funding_status,
    trade_status,
    volume_usd,
    CASE
        WHEN buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
             AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
             AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity'
            THEN buy_volume_usd - sell_volume_usd
        WHEN delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity'
            THEN delta_usd
        ELSE NULL
    END AS delta_usd,
    short_liq_usd,
    liq_status
FROM public.market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
ORDER BY time ASC
"""

BAR15_COLUMNS: tuple[str, ...] = (
    "tb",
    "o",
    "h",
    "l",
    "c",
    "vol_usd",
    "acc",
    "fr",
    "oic",
    "valid_mins",
    "price_mins",
    "trade_mins",
    "oi_mins",
    "acc_mins",
    "funding_mins",
)

M1_COLUMNS: tuple[str, ...] = (
    "time",
    "price_open",
    "price_high",
    "price_low",
    "price_close",
    "oi_usd",
    "oi_status",
    "account_ls_ratio",
    "account_ls_status",
    "funding_rate",
    "funding_status",
    "trade_status",
    "volume_usd",
    "delta_usd",
    "short_liq_usd",
    "liq_status",
)

# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass(slots=True, frozen=True)
class Bar15:
    """One 15-minute bar ``[tb, tb + 15m)`` rolled up from market_features_1m."""

    tb: datetime
    o: float | None
    h: float | None
    low: float | None
    c: float | None
    vol_usd: float
    acc: float | None
    fr: float | None  # raw OKX funding_rate (per settlement, decimal)
    oic: float | None  # same-minute oi_usd / price_close
    valid_mins: int
    price_mins: int
    trade_mins: int
    oi_mins: int
    acc_mins: int
    funding_mins: int


@dataclass(slots=True, frozen=True)
class MinuteRow:
    """One 1-minute row from public.market_features_1m."""

    time: datetime
    price_open: float | None
    price_high: float | None
    price_low: float | None
    price_close: float | None
    oi_usd: float | None
    oi_status: str | None
    account_ls_ratio: float | None
    account_ls_status: str | None
    funding_rate: float | None
    funding_status: str | None
    trade_status: str | None
    volume_usd: float | None = None
    delta_usd: float | None = None
    short_liq_usd: float | None = None
    liq_status: str | None = None


@dataclass(slots=True)
class SignalEvent:
    """One detected R1 (Signal A) or R2 (Signal B) event or control."""

    signal: str  # "R1" | "R2"
    group: str  # R1: short_keg/normal/long_keg; R2: crowded/control
    symbol: str
    t: datetime
    price_c: float
    dv7_usd: float | None
    liq_1m: bool
    frh: float | None
    acc: float | None
    acc_q: float | None
    oi24: float | None
    r15: float | None
    p30: float | None
    r7d: float | None
    # R2 outcomes (populated on R2 events)
    entry_price: float | None = None
    p48h: float | None = None
    carry48h: float | None = None
    tot48h: float | None = None
    dn10_48h: bool | None = None
    missed_up10_48h: bool | None = None
    exit_now_tot: float | None = None
    exit_trail8_tot: float | None = None
    exit_trail15_tot: float | None = None


@dataclass(slots=True, frozen=True)
class TradeRecord:
    """One simulated R1 (or normal-control) long trade."""

    model: str  # "paired" | "bracket"
    group: str  # "short_keg" | "normal" | "long_keg"
    symbol: str
    t: datetime
    entry_time: datetime
    entry_price: float
    exit_time: datetime
    exit_price: float
    exit_reason: str
    hold_minutes: int
    gross_ret: float
    carry: float
    net_ret: float
    liq_1m: bool
    dv7_usd: float | None


@dataclass(slots=True)
class StateTradeRecord:
    """Decision 54 v2 dynamic state-machine trade + paired controls (a,b,c,d,d2)."""

    pool: str  # "r1" | "normal"
    symbol: str
    t: datetime
    entry_time: datetime
    entry_price: float
    exit_time: datetime
    exit_price: float
    exit_reason: str
    hold_minutes: int
    gross_ret: float
    carry_8h: float
    net_8h: float
    net_price_only: float
    s2_seen: bool
    s2_first_min: int | None
    s2_short_liq_flag: bool
    trigger_min: int | None
    marks_s1: int
    marks_s2: int
    marks_s3: int
    marks_s4: int
    marks_neutral: int
    liq_1m: bool
    dv7_usd: float | None
    # +6m fill sensitivity
    t6m_exit_reason: str | None = None
    t6m_net_8h: float | None = None
    t6m_net_price_only: float | None = None
    # Paired controls (a: paired, b: bracket, c: safety, d: random, d2: price-only)
    ctrl_a_net_8h: float | None = None
    ctrl_a_net_price: float | None = None
    ctrl_b_net_8h: float | None = None
    ctrl_b_net_price: float | None = None
    ctrl_c_exit_reason: str | None = None
    ctrl_c_exit_price: float | None = None
    ctrl_c_net_8h: float | None = None
    ctrl_c_net_price: float | None = None
    ctrl_d_net_8h: float | None = None
    ctrl_d_net_price: float | None = None
    ctrl_d2_exit_reason: str | None = None
    ctrl_d2_net_8h: float | None = None
    ctrl_d2_net_price: float | None = None


# ---------------------------------------------------------------------------
# Pure feature helpers (mirroring Tokyo shadow_signals.py)
# ---------------------------------------------------------------------------


def floor_15m(ts: datetime) -> datetime:
    u = _as_utc(ts)
    return u.replace(minute=(u.minute // 15) * 15, second=0, microsecond=0)


def funding_to_bps_per_hour(
    funding_rate: float | None,
    *,
    interval_hours: int = 8,
) -> float | None:
    """Convert OKX per-settlement funding_rate (decimal) to bps/h."""
    if funding_rate is None or not math.isfinite(funding_rate) or interval_hours <= 0:
        return None
    return funding_rate * 10000.0 / float(interval_hours)


def minute_in_downtime(ts: datetime) -> bool:
    u = _as_utc(ts)
    return DOWNTIME_START <= u < DOWNTIME_END


def interval_crosses_downtime(start_t: datetime, end_t: datetime) -> bool:
    s = _as_utc(start_t)
    e = _as_utc(end_t)
    return s < DOWNTIME_END and e > DOWNTIME_START


def ffill_values(
    values: Sequence[float | None],
    limit: int,
    *,
    seed: float | None = None,
) -> list[float | None]:
    """Forward-fill ``None`` values up to ``limit`` steps (exact pandas ffill)."""
    out: list[float | None] = []
    last = seed
    missing_run = 0 if seed is not None else limit + 1
    for v in values:
        if v is not None and math.isfinite(v):
            last = float(v)
            missing_run = 0
            out.append(last)
        else:
            missing_run += 1
            if last is not None and missing_run <= limit:
                out.append(last)
            else:
                out.append(None)
    return out


def compute_acc_rank_pct(
    trailing_accs: Sequence[float | None],
    current_acc: float | None,
    *,
    min_periods: int = MIN_ACC_SAMPLES_7D,
) -> float | None:
    """Exact causal ``rolling('7D').rank(pct=True)`` average-tie percentile."""
    if current_acc is None or not math.isfinite(current_acc):
        return None
    valid = [float(v) for v in trailing_accs if v is not None and math.isfinite(v)]
    if len(valid) < min_periods:
        return None
    less = sum(1 for v in valid if v < current_acc)
    eq = sum(1 for v in valid if v == current_acc)
    if eq == 0:
        # Live 1m acc not equal to any 15m bar value: rank as if appended
        return (less + 1.0) / (len(valid) + 1.0)
    return (less + (eq + 1) / 2.0) / len(valid)


def compute_p30(
    current_c: float | None,
    min30: float | None,
    max30: float | None,
    cnt30: int,
    *,
    min_periods: int = MIN_P30_BARS_20D,
) -> float | None:
    if (
        current_c is None
        or min30 is None
        or max30 is None
        or cnt30 < min_periods
        or max30 <= min30
    ):
        return None
    return (current_c - min30) / (max30 - min30)


def compute_dv7_from_bars15(
    bars_in_8d: Sequence[Bar15],
    mark: datetime,
    *,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_windows: int = MIN_DV7_WINDOWS,
) -> float | None:
    """Causal median of trailing-7d rolling 24h volume sums on 15m bars."""
    by_tb = {b.tb: b for b in bars_in_8d}
    start_tb = mark - timedelta(days=8) + BAR15
    total_slots = 8 * 96
    vols_mins = [
        (
            (b.vol_usd, b.valid_mins)
            if (b := by_tb.get(start_tb + i * BAR15)) is not None
            else (0.0, 0)
        )
        for i in range(total_slots)
    ]
    dv24_vals: list[float] = []
    vol_sum = 0.0
    min_sum = 0
    for i, (v, m) in enumerate(vols_mins):
        vol_sum += v
        min_sum += m
        if i >= 96:
            old_v, old_m = vols_mins[i - 96]
            vol_sum -= old_v
            min_sum -= old_m
        if i >= total_slots - 672 and min_sum >= min_dv24_mins:
            dv24_vals.append(vol_sum)
    if len(dv24_vals) < min_windows:
        return None
    return float(median(dv24_vals))


def classify_r1_group(
    frh: float | None,
    acc_q: float | None,
    oi24: float | None,
) -> str:
    """Classify R1 state at ``s = t - 15m`` (short_keg / long_keg / normal)."""
    if (
        frh is not None
        and acc_q is not None
        and oi24 is not None
        and math.isfinite(frh)
        and math.isfinite(acc_q)
        and math.isfinite(oi24)
    ):
        if frh < R1_FRH_MAX_BPS and acc_q <= R1_ACC_Q_MAX and oi24 > R1_OI24_MIN:
            return "short_keg"
        if (
            frh >= LONG_KEG_FRH_MIN_BPS
            and acc_q >= LONG_KEG_ACC_Q_MIN
            and oi24 > LONG_KEG_OI24_MIN
        ):
            return "long_keg"
    return "normal"


def classify_r2_group(
    p30: float | None,
    r7d: float | None,
    acc_q: float | None,
    frh: float | None,
) -> str | None:
    """Classify R2 at minute ``t`` (crowded / control / None)."""
    if any(v is None or not math.isfinite(v) for v in (p30, r7d, acc_q, frh)):
        return None
    assert p30 is not None and r7d is not None and acc_q is not None and frh is not None
    if not (p30 >= R2_P30_MIN and r7d > R2_R7D_MIN):
        return None
    if acc_q <= R2_ACC_Q_MAX and frh < 0.0:
        return "crowded"
    if acc_q >= R2_CROWD_LONG_ACC_Q and frh > R2_CROWD_LONG_FRH:
        return None
    return "control"


def is_r1_first_crossing(
    r15_prev: float | None,
    r15_cur: float | None,
    *,
    threshold: float = PUSH_THRESHOLD,
) -> bool:
    """Return True on first minute t where ``r15(t) >= threshold`` (not at t-1m)."""
    if r15_cur is None or not math.isfinite(r15_cur) or r15_cur < threshold:
        return False
    prev_hit = (
        r15_prev is not None and math.isfinite(r15_prev) and r15_prev >= threshold
    )
    return not prev_hit


# ---------------------------------------------------------------------------
# Causal 15m state index for fast per-symbol lookups
# ---------------------------------------------------------------------------


class Bars15Index:
    """Strictly causal index over one symbol's sorted 15-minute bars."""

    def __init__(self, bars: Sequence[Bar15]) -> None:
        self.bars: list[Bar15] = sorted(bars, key=lambda b: b.tb)
        self.tbs: list[datetime] = [b.tb for b in self.bars]
        self.by_tb: dict[datetime, Bar15] = {b.tb: b for b in self.bars}

    def slice_window(self, lo_excl: datetime, hi_incl: datetime) -> list[Bar15]:
        left = bisect_right(self.tbs, lo_excl)
        right = bisect_right(self.tbs, hi_incl)
        return self.bars[left:right]

    def state_at_mark(
        self,
        mark_tb: datetime,
        *,
        funding_interval_hours: int = 8,
        min_acc_samples: int = MIN_ACC_SAMPLES_7D,
        min_p30_bars: int = MIN_P30_BARS_20D,
        min_dv24_mins: int = MIN_DV24_MINS,
        min_dv7_windows: int = MIN_DV7_WINDOWS,
    ) -> dict[str, Any]:
        """Compute causal 15m state using ONLY bars with ``tb <= mark_tb``."""
        b0 = self.by_tb.get(mark_tb)
        b1 = self.by_tb.get(mark_tb - BAR15)
        c_cur = (
            b0.c
            if (b0 is not None and b0.c is not None)
            else (b1.c if b1 is not None else None)
        )
        acc_cur = (
            b0.acc
            if (b0 is not None and b0.acc is not None)
            else (b1.acc if b1 is not None else None)
        )
        oic_cur = (
            b0.oic
            if (b0 is not None and b0.oic is not None)
            else (b1.oic if b1 is not None else None)
        )

        # Latest valid funding within 600m <= mark_tb
        fr_cur: float | None = None
        fr_lo = mark_tb - timedelta(minutes=FFILL_FRH_MINS) - BAR15
        for b in reversed(self.slice_window(fr_lo, mark_tb)):
            if b.fr is not None:
                fr_cur = b.fr
                break
        frh_cur = funding_to_bps_per_hour(fr_cur, interval_hours=funding_interval_hours)

        # 24h-ago coin OI & 24h coverage
        b_o24 = self.by_tb.get(mark_tb - DAY) or self.by_tb.get(mark_tb - DAY - BAR15)
        oic_24h = b_o24.oic if b_o24 is not None else None
        oi24 = (
            (oic_cur / oic_24h - 1.0)
            if (oic_cur is not None and oic_24h is not None and oic_24h > 0)
            else None
        )
        w24 = self.slice_window(mark_tb - DAY, mark_tb)
        px_cov_24h = sum(b.price_mins for b in w24) / 1440.0
        oi_cov_24h = sum(b.oi_mins for b in w24) / 1440.0

        # 7d trailing bars: acc_q, c_7d, 7d coverage
        w7 = self.slice_window(mark_tb - 7 * DAY, mark_tb)
        acc_cov_7d = sum(b.acc_mins for b in w7) / (7 * 1440.0)
        px_cov_7d = sum(b.price_mins for b in w7) / (7 * 1440.0)
        acc_q = compute_acc_rank_pct(
            [b.acc for b in w7], acc_cur, min_periods=min_acc_samples
        )
        b_7d = self.by_tb.get(mark_tb - 7 * DAY) or self.by_tb.get(
            mark_tb - 7 * DAY - BAR15
        )
        c_7d = b_7d.c if b_7d is not None else None

        # 30d trailing bars: min30, max30, cnt30, observed coverage
        w30 = self.slice_window(mark_tb - 30 * DAY, mark_tb)
        c30 = [b.c for b in w30 if b.c is not None]
        cnt30 = len(c30)
        min30 = min(c30) if c30 else None
        max30 = max(c30) if c30 else None
        px_cov_30d_obs = (
            sum(b.price_mins for b in w30) / (len(w30) * 15.0) if w30 else 0.0
        )

        # 7d median daily volume (dv7_usd) for liq_1m subset reporting
        w8 = self.slice_window(mark_tb - 8 * DAY, mark_tb)
        dv7 = compute_dv7_from_bars15(
            w8, mark_tb, min_dv24_mins=min_dv24_mins, min_windows=min_dv7_windows
        )

        return {
            "c_cur": c_cur,
            "acc_cur": acc_cur,
            "acc_q": acc_q,
            "oic_cur": oic_cur,
            "oic_24h": oic_24h,
            "oi24": oi24,
            "fr_cur": fr_cur,
            "frh_cur": frh_cur,
            "c_7d": c_7d,
            "min30": min30,
            "max30": max30,
            "cnt30": cnt30,
            "min_p30_bars": min_p30_bars,
            "px_cov_24h": px_cov_24h,
            "oi_cov_24h": oi_cov_24h,
            "acc_cov_7d": acc_cov_7d,
            "px_cov_7d": px_cov_7d,
            "px_cov_30d_obs": px_cov_30d_obs,
            "dv7_usd": dv7,
            "liq_1m": bool(dv7 is not None and dv7 >= LIQ_1M_USD),
        }


# ---------------------------------------------------------------------------
# Funding carry & 1-minute outcome / trade simulation
# ---------------------------------------------------------------------------


def compute_settlement_carry(
    m1_by_ts: Mapping[datetime, MinuteRow],
    entry_t: datetime,
    exit_t: datetime,
    *,
    side: int = 1,
    interval_hours: int = 8,
) -> tuple[float, int]:
    """Discrete OKX funding carry over ``(entry_t, exit_t]`` every ``interval_hours``.

    Sign convention (identical to Tokyo shadow_signals.py):
      - ``side = +1`` (long): receives ``-funding_rate`` (gains when funding < 0).
    """
    if exit_t <= entry_t or interval_hours <= 0:
        return 0.0, 0
    cur = entry_t.replace(minute=0, second=0, microsecond=0)
    if cur <= entry_t:
        cur += HOUR
    total_carry = 0.0
    settlements = 0
    while cur <= exit_t:
        if cur.hour % interval_hours == 0:
            fr: float | None = None
            for back in range(6):
                probe = m1_by_ts.get(cur - back * MINUTE)
                if (
                    probe is not None
                    and probe.funding_status == "VALID"
                    and probe.funding_rate is not None
                ):
                    fr = probe.funding_rate
                    break
            if fr is not None:
                total_carry += -side * fr
                settlements += 1
        cur += HOUR
    return total_carry, settlements


def _entry_price_at(
    m1_by_ts: Mapping[datetime, MinuteRow],
    entry_t: datetime,
) -> float | None:
    row = m1_by_ts.get(entry_t)
    if row is None:
        return None
    return row.price_open if row.price_open is not None else row.price_close


def _horizon_close(
    m1_by_ts: Mapping[datetime, MinuteRow],
    target_t: datetime,
) -> float | None:
    for back in range(FFILL_PRICE_MINS + 1):
        row = m1_by_ts.get(target_t - back * MINUTE)
        if row is not None and row.price_close is not None:
            return row.price_close
    return None


def _first_hit(
    arr: Sequence[float | None],
    threshold: float,
    *,
    above: bool,
) -> int:
    for idx, val in enumerate(arr):
        if val is None or not math.isfinite(val):
            continue
        if (val >= threshold) if above else (val <= threshold):
            return idx
    return 999_999


def simulate_r1_paired_trade(
    ev: SignalEvent,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    r2_times: Sequence[datetime],
    interval_hours: int = 8,
    trail_pct: float = PAIRED_TRAIL_PCT,
    horizon_mins: int = HORIZON_72H_MINS,
) -> TradeRecord | None:
    """Paired paper long for R1/normal: open(t+2m), exit trail15 / R2 / 72h."""
    entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
    entry = _entry_price_at(m1_by_ts, entry_t)
    if entry is None:
        return None
    timeout_t = entry_t + horizon_mins * MINUTE

    r2_exit_t: datetime | None = None
    for cand in sorted(r2_times):
        if ev.t < cand < timeout_t:
            r2_exit_t = max(entry_t, cand + MINUTE)
            break

    peak = entry
    last_c: float | None = entry
    miss = 0
    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        r = m1_by_ts.get(bar_t)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c

        # 1) 15% trailing stop against peak established prior to bar_t
        stop_level = peak * (1.0 - trail_pct)
        if l_eff is not None and l_eff <= stop_level:
            ret = stop_level / entry - 1.0
            carry, _ = compute_settlement_carry(
                m1_by_ts, entry_t, bar_t, side=1, interval_hours=interval_hours
            )
            return TradeRecord(
                model="paired",
                group=ev.group,
                symbol=ev.symbol,
                t=ev.t,
                entry_time=entry_t,
                entry_price=entry,
                exit_time=bar_t,
                exit_price=stop_level,
                exit_reason="trail15",
                hold_minutes=k,
                gross_ret=ret,
                carry=carry,
                net_ret=ret + carry - FEE_ROUND_TRIP,
                liq_1m=ev.liq_1m,
                dv7_usd=ev.dv7_usd,
            )

        # 2) R2 firing on the same coin -> exit at open of next minute
        if r2_exit_t is not None and bar_t == r2_exit_t:
            exit_px = _entry_price_at(m1_by_ts, bar_t)
            if exit_px is None:
                exit_px = last_c
            if exit_px is not None:
                ret = exit_px / entry - 1.0
                carry, _ = compute_settlement_carry(
                    m1_by_ts, entry_t, bar_t, side=1, interval_hours=interval_hours
                )
                return TradeRecord(
                    model="paired",
                    group=ev.group,
                    symbol=ev.symbol,
                    t=ev.t,
                    entry_time=entry_t,
                    entry_price=entry,
                    exit_time=bar_t,
                    exit_price=exit_px,
                    exit_reason="r2_exit",
                    hold_minutes=k,
                    gross_ret=ret,
                    carry=carry,
                    net_ret=ret + carry - FEE_ROUND_TRIP,
                    liq_1m=ev.liq_1m,
                    dv7_usd=ev.dv7_usd,
                )

        if h_eff is not None and h_eff > peak:
            peak = h_eff

    # 3) 72h timeout
    end_c = _horizon_close(m1_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None
    ret = end_c / entry - 1.0
    carry, _ = compute_settlement_carry(
        m1_by_ts, entry_t, timeout_t, side=1, interval_hours=interval_hours
    )
    return TradeRecord(
        model="paired",
        group=ev.group,
        symbol=ev.symbol,
        t=ev.t,
        entry_time=entry_t,
        entry_price=entry,
        exit_time=timeout_t,
        exit_price=end_c,
        exit_reason="timeout_72h",
        hold_minutes=horizon_mins,
        gross_ret=ret,
        carry=carry,
        net_ret=ret + carry - FEE_ROUND_TRIP,
        liq_1m=ev.liq_1m,
        dv7_usd=ev.dv7_usd,
    )


def simulate_r1_bracket_trade(
    ev: SignalEvent,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    interval_hours: int = 8,
    tp_pct: float = BRACKET_TP_PCT,
    sl_pct: float = BRACKET_SL_PCT,
    horizon_mins: int = BRACKET_HORIZON_MINS,
) -> TradeRecord | None:
    """Doc-75 bracket (+10% / -5% / 24h) on open(t+2m) with actual-hold carry."""
    entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
    entry = _entry_price_at(m1_by_ts, entry_t)
    if entry is None:
        return None

    hh: list[float | None] = []
    ll: list[float | None] = []
    last_c: float | None = entry
    miss = 0
    for k in range(horizon_mins):
        r = m1_by_ts.get(entry_t + k * MINUTE)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c
        hh.append((h_eff / entry - 1.0) if h_eff is not None else None)
        ll.append((l_eff / entry - 1.0) if l_eff is not None else None)

    a_tp = _first_hit(hh, tp_pct, above=True)
    z_sl = _first_hit(ll, -sl_pct, above=False)
    hit_tp = a_tp < z_sl

    if hit_tp:
        ret = tp_pct
        exit_m = a_tp
        exit_px = entry * (1.0 + tp_pct)
        reason = "tp10"
    elif z_sl < 999_999:
        ret = -sl_pct
        exit_m = z_sl
        exit_px = entry * (1.0 - sl_pct)
        reason = "sl5"
    else:
        c24 = _horizon_close(m1_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
        if c24 is None:
            return None
        ret = c24 / entry - 1.0
        exit_m = horizon_mins
        exit_px = c24
        reason = "timeout_24h"

    exit_t = entry_t + exit_m * MINUTE
    carry, _ = compute_settlement_carry(
        m1_by_ts, entry_t, exit_t, side=1, interval_hours=interval_hours
    )
    return TradeRecord(
        model="bracket",
        group=ev.group,
        symbol=ev.symbol,
        t=ev.t,
        entry_time=entry_t,
        entry_price=entry,
        exit_time=exit_t,
        exit_price=exit_px,
        exit_reason=reason,
        hold_minutes=int(exit_m),
        gross_ret=ret,
        carry=carry,
        net_ret=ret + carry - FEE_ROUND_TRIP,
        liq_1m=ev.liq_1m,
        dv7_usd=ev.dv7_usd,
    )


def _simulate_trail_tot(
    entry: float,
    entry_t: datetime,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    trail_pct: float,
    horizon_mins: int = HORIZON_72H_MINS,
    interval_hours: int = 8,
) -> float | None:
    peak = entry
    last_c: float | None = entry
    miss = 0
    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        r = m1_by_ts.get(bar_t)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c
        stop_level = peak * (1.0 - trail_pct)
        if l_eff is not None and l_eff <= stop_level:
            ret = stop_level / entry - 1.0
            carry, _ = compute_settlement_carry(
                m1_by_ts, entry_t, bar_t, side=1, interval_hours=interval_hours
            )
            return ret + carry
        if h_eff is not None and h_eff > peak:
            peak = h_eff

    end_c = _horizon_close(m1_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None
    ret = end_c / entry - 1.0
    carry, _ = compute_settlement_carry(
        m1_by_ts,
        entry_t,
        entry_t + horizon_mins * MINUTE,
        side=1,
        interval_hours=interval_hours,
    )
    return ret + carry


def fill_r2_outcome(
    ev: SignalEvent,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    interval_hours: int = 8,
) -> bool:
    """Populate R2 48h total return, dn10, missed_up10, and shadow exit totals."""
    entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
    entry = _entry_price_at(m1_by_ts, entry_t)
    if entry is None:
        return False
    c48 = _horizon_close(m1_by_ts, entry_t + (HORIZON_48H_MINS - 1) * MINUTE)
    if c48 is None:
        return False

    p48 = c48 / entry - 1.0
    carry48, _ = compute_settlement_carry(
        m1_by_ts,
        entry_t,
        entry_t + HORIZON_48H_MINS * MINUTE,
        side=1,
        interval_hours=interval_hours,
    )
    hh48: list[float | None] = []
    ll48: list[float | None] = []
    last_c: float | None = entry
    miss = 0
    for k in range(HORIZON_48H_MINS):
        r = m1_by_ts.get(entry_t + k * MINUTE)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c
        hh48.append((h_eff / entry - 1.0) if h_eff is not None else None)
        ll48.append((l_eff / entry - 1.0) if l_eff is not None else None)

    up10_k = _first_hit(hh48, 0.10, above=True)
    dn10_k = _first_hit(ll48, -0.10, above=False)
    ev.entry_price = entry
    ev.p48h = p48
    ev.carry48h = carry48
    ev.tot48h = p48 + carry48
    ev.dn10_48h = dn10_k < 999_999
    ev.missed_up10_48h = up10_k < dn10_k
    ev.exit_now_tot = 0.0
    ev.exit_trail8_tot = _simulate_trail_tot(
        entry, entry_t, m1_by_ts, trail_pct=0.08, interval_hours=interval_hours
    )
    ev.exit_trail15_tot = _simulate_trail_tot(
        entry, entry_t, m1_by_ts, trail_pct=0.15, interval_hours=interval_hours
    )
    return True


# ---------------------------------------------------------------------------
# Per-symbol event detection & full study engine
# ---------------------------------------------------------------------------


def detect_events_for_symbol(
    symbol: str,
    bars15: Sequence[Bar15],
    m1_rows: Sequence[MinuteRow],
    *,
    funding_interval_hours: int = 8,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
    min_acc_samples: int = MIN_ACC_SAMPLES_7D,
    min_p30_bars: int = MIN_P30_BARS_20D,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_dv7_windows: int = MIN_DV7_WINDOWS,
) -> tuple[list[SignalEvent], list[SignalEvent], dict[str, int]]:
    """Detect causal R1 (short_keg/normal/long_keg) and R2 (crowded/control) events."""
    counts: dict[str, int] = defaultdict(int)
    if not bars15 or not m1_rows:
        return [], [], dict(counts)

    idx15 = Bars15Index(bars15)
    m1_by_ts: dict[datetime, MinuteRow] = {r.time: r for r in m1_rows}
    ordered_ts = sorted(m1_by_ts)

    # Scan available 1m minutes overlapping [event_start, event_end]
    state_cache: dict[datetime, dict[str, Any]] = {}

    def _get_state(mark_tb: datetime) -> dict[str, Any]:
        st = state_cache.get(mark_tb)
        if st is None:
            st = idx15.state_at_mark(
                mark_tb,
                funding_interval_hours=funding_interval_hours,
                min_acc_samples=min_acc_samples,
                min_p30_bars=min_p30_bars,
                min_dv24_mins=min_dv24_mins,
                min_dv7_windows=min_dv7_windows,
            )
            state_cache[mark_tb] = st
        return st

    def _m1_ffill_val(ts: datetime, attr: str, limit: int) -> float | None:
        for back in range(limit + 1):
            row = m1_by_ts.get(ts - back * MINUTE)
            if row is None:
                continue
            if attr == "price_close":
                if row.price_close is not None:
                    return row.price_close
            elif attr == "oic":
                if (
                    row.oi_status == "VALID"
                    and row.oi_usd is not None
                    and row.price_close is not None
                ):
                    return row.oi_usd / row.price_close
            elif attr == "acc":
                if (
                    row.account_ls_status == "VALID"
                    and row.account_ls_ratio is not None
                ):
                    return row.account_ls_ratio
            elif attr == "fr":
                if row.funding_status == "VALID" and row.funding_rate is not None:
                    return row.funding_rate
        return None

    r1_events: list[SignalEvent] = []
    r2_events: list[SignalEvent] = []
    last_r1: datetime | None = None
    last_r2: dict[str, datetime] = {}

    for cur_t in ordered_ts:
        if cur_t < event_start or cur_t > event_end:
            continue
        if minute_in_downtime(cur_t):
            counts["downtime_minutes_excluded"] += 1
            continue

        c_cur = _m1_ffill_val(cur_t, "price_close", FFILL_PRICE_MINS)
        if c_cur is None:
            continue

        # --- R1 (Signal A up push): first crossing of r15 >= +3% ---
        c_s = _m1_ffill_val(cur_t - BAR15, "price_close", FFILL_PRICE_MINS)
        c_prev = _m1_ffill_val(cur_t - MINUTE, "price_close", FFILL_PRICE_MINS)
        c_prev_s = _m1_ffill_val(
            cur_t - BAR15 - MINUTE, "price_close", FFILL_PRICE_MINS
        )
        r15_cur = (c_cur / c_s - 1.0) if (c_s is not None and c_s > 0) else None
        r15_prev = (
            (c_prev / c_prev_s - 1.0)
            if (c_prev is not None and c_prev_s is not None and c_prev_s > 0)
            else None
        )
        if is_r1_first_crossing(r15_prev, r15_cur):
            if last_r1 is None or cur_t - last_r1 >= DEDUPE_WINDOW:
                s_t = cur_t - BAR15
                tb_s = floor_15m(s_t) - BAR15
                st_s = _get_state(tb_s)

                # Lookback coverage gate (< 80% valid minutes excluded)
                if (
                    st_s["px_cov_24h"] < MIN_LOOKBACK_COVERAGE
                    or st_s["oi_cov_24h"] < MIN_LOOKBACK_COVERAGE
                    or st_s["acc_cov_7d"] < MIN_LOOKBACK_COVERAGE
                ):
                    counts["r1_lookback_low_cov_skipped"] += 1
                else:
                    # Measure live state at s = t - 15m (fallback 15m bar at tb_s)
                    fr_s_raw = _m1_ffill_val(s_t, "fr", min(FFILL_FRH_MINS, 30))
                    frh_s = (
                        funding_to_bps_per_hour(
                            fr_s_raw, interval_hours=funding_interval_hours
                        )
                        if fr_s_raw is not None
                        else st_s["frh_cur"]
                    )
                    oic_s = _m1_ffill_val(s_t, "oic", FFILL_OIC_MINS)
                    if oic_s is None:
                        oic_s = st_s["oic_cur"]
                    oic_24h = st_s["oic_24h"]
                    oi24_s = (
                        (oic_s / oic_24h - 1.0)
                        if (oic_s is not None and oic_24h is not None and oic_24h > 0)
                        else st_s["oi24"]
                    )
                    acc_s = _m1_ffill_val(s_t, "acc", FFILL_ACC_MINS)
                    if acc_s is None:
                        acc_s = st_s["acc_cur"]
                    acc_q_s = st_s["acc_q"]
                    if acc_s is not None and acc_s != st_s["acc_cur"]:
                        w7 = idx15.slice_window(tb_s - 7 * DAY, tb_s)
                        acc_q_s = compute_acc_rank_pct(
                            [b.acc for b in w7],
                            acc_s,
                            min_periods=min_acc_samples,
                        )
                    grp_a = classify_r1_group(frh_s, acc_q_s, oi24_s)
                    last_r1 = cur_t
                    r1_events.append(
                        SignalEvent(
                            signal="R1",
                            group=grp_a,
                            symbol=symbol,
                            t=cur_t,
                            price_c=c_cur,
                            dv7_usd=st_s["dv7_usd"],
                            liq_1m=st_s["liq_1m"],
                            frh=frh_s,
                            acc=acc_s,
                            acc_q=acc_q_s,
                            oi24=oi24_s,
                            r15=r15_cur,
                            p30=None,
                            r7d=None,
                        )
                    )

        # --- R2 (Signal B crowded + control) ---
        tb_t = floor_15m(cur_t) - BAR15
        st_t = _get_state(tb_t)
        c_7d = st_t["c_7d"]
        r7d_cur = (c_cur / c_7d - 1.0) if (c_7d is not None and c_7d > 0) else None
        if r7d_cur is not None and r7d_cur > R2_R7D_MIN:
            lo30 = min(st_t["min30"], c_cur) if st_t["min30"] is not None else None
            hi30 = max(st_t["max30"], c_cur) if st_t["max30"] is not None else None
            p30_cur = compute_p30(
                c_cur, lo30, hi30, st_t["cnt30"], min_periods=min_p30_bars
            )
            if p30_cur is not None and p30_cur >= R2_P30_MIN:
                fr_t_raw = _m1_ffill_val(cur_t, "fr", min(FFILL_FRH_MINS, 30))
                frh_t = (
                    funding_to_bps_per_hour(
                        fr_t_raw, interval_hours=funding_interval_hours
                    )
                    if fr_t_raw is not None
                    else st_t["frh_cur"]
                )
                acc_t = _m1_ffill_val(cur_t, "acc", FFILL_ACC_MINS)
                if acc_t is None:
                    acc_t = st_t["acc_cur"]
                acc_q_t = st_t["acc_q"]
                grp_b = classify_r2_group(p30_cur, r7d_cur, acc_q_t, frh_t)
                if grp_b is not None:
                    prev_b = last_r2.get(grp_b)
                    if prev_b is None or cur_t - prev_b >= DEDUPE_WINDOW:
                        if (
                            st_t["px_cov_7d"] < MIN_LOOKBACK_COVERAGE
                            or st_t["acc_cov_7d"] < MIN_LOOKBACK_COVERAGE
                            or st_t["px_cov_30d_obs"] < MIN_LOOKBACK_COVERAGE
                        ):
                            counts["r2_lookback_low_cov_skipped"] += 1
                        else:
                            last_r2[grp_b] = cur_t
                            r2_events.append(
                                SignalEvent(
                                    signal="R2",
                                    group=grp_b,
                                    symbol=symbol,
                                    t=cur_t,
                                    price_c=c_cur,
                                    dv7_usd=st_t["dv7_usd"],
                                    liq_1m=st_t["liq_1m"],
                                    frh=frh_t,
                                    acc=acc_t,
                                    acc_q=acc_q_t,
                                    oi24=st_t["oi24"],
                                    r15=None,
                                    p30=p30_cur,
                                    r7d=r7d_cur,
                                )
                            )

    return r1_events, r2_events, dict(counts)


def _same_day_matched_bootstrap(
    treat_by_day: Mapping[str, Sequence[float]],
    ctrl_by_day: Mapping[str, Sequence[float]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """Compute same-day matched excess mean and 95% day-clustered bootstrap CI."""
    matched_days = sorted(set(treat_by_day) & set(ctrl_by_day))
    if not matched_days:
        return {
            "matched_n": 0,
            "matched_days": 0,
            "diff_mean": None,
            "ci95": [None, None],
        }
    excess_by_day: dict[str, list[float]] = {}
    all_excess: list[float] = []
    for d in matched_days:
        c_mean = sum(ctrl_by_day[d]) / len(ctrl_by_day[d])
        ex = [v - c_mean for v in treat_by_day[d]]
        excess_by_day[d] = ex
        all_excess.extend(ex)
    ci95, _ = day_clustered_bootstrap_ci(
        excess_by_day, n_bootstrap=n_bootstrap, seed=seed
    )
    return {
        "matched_n": len(all_excess),
        "matched_days": len(matched_days),
        "diff_mean": round(sum(all_excess) / len(all_excess), 6),
        "ci95": ci95,
    }


def _paired_diff_bootstrap(
    diffs_by_day: Mapping[str, Sequence[float]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    all_vals = [v for vals in diffs_by_day.values() for v in vals]
    if not all_vals:
        return {"n": 0, "days": 0, "mean": None, "ci95": [None, None]}
    ci95, _ = day_clustered_bootstrap_ci(
        diffs_by_day, n_bootstrap=n_bootstrap, seed=seed
    )
    return {
        "n": len(all_vals),
        "days": len(diffs_by_day),
        "mean": round(sum(all_vals) / len(all_vals), 6),
        "ci95": ci95,
    }


def _filter_slice(ts: datetime, liq_1m: bool, slice_name: str) -> bool:
    if slice_name == "all":
        return True
    if slice_name == "half1":
        return ts < SPLIT_MID
    if slice_name == "half2":
        return ts >= SPLIT_MID
    if slice_name == "ex_1205_06":
        return ts.astimezone(UTC).strftime("%Y-%m-%d") not in EXCLUDED_DATES_1205_06
    if slice_name == "dv7_1m":
        return liq_1m
    return False


SLICE_NAMES: tuple[str, ...] = ("all", "half1", "half2", "ex_1205_06", "dv7_1m")


def _summarize_r1_model(
    trades: Sequence[TradeRecord],
    *,
    slice_name: str,
    n_bootstrap: int,
    seed: int,
) -> dict[str, Any]:
    r1_tr = [
        t
        for t in trades
        if t.group == "short_keg" and _filter_slice(t.t, t.liq_1m, slice_name)
    ]
    norm_tr = [
        t
        for t in trades
        if t.group == "normal" and _filter_slice(t.t, t.liq_1m, slice_name)
    ]

    def _stats(items: Sequence[TradeRecord], boot_seed: int) -> dict[str, Any]:
        n = len(items)
        if n == 0:
            return {
                "n": 0,
                "coins": 0,
                "days": 0,
                "gross_mean": None,
                "carry_mean": None,
                "net_mean": None,
                "net_median": None,
                "net_ci95": [None, None],
                "hit_rate": None,
                "exit_reasons": {},
            }
        by_day: dict[str, list[float]] = defaultdict(list)
        coins: set[str] = set()
        reasons: dict[str, int] = defaultdict(int)
        for tr in items:
            d = tr.t.astimezone(UTC).strftime("%Y-%m-%d")
            by_day[d].append(tr.net_ret)
            coins.add(tr.symbol)
            reasons[tr.exit_reason] += 1
        ci95, _ = day_clustered_bootstrap_ci(
            by_day, n_bootstrap=n_bootstrap, seed=boot_seed
        )
        nets = [tr.net_ret for tr in items]
        return {
            "n": n,
            "coins": len(coins),
            "days": len(by_day),
            "gross_mean": round(sum(tr.gross_ret for tr in items) / n, 6),
            "carry_mean": round(sum(tr.carry for tr in items) / n, 6),
            "net_mean": round(sum(nets) / n, 6),
            "net_median": round(median(nets), 6),
            "net_ci95": ci95,
            "hit_rate": round(sum(1 for x in nets if x > 0.0) / n, 4),
            "exit_reasons": dict(sorted(reasons.items())),
        }

    s_r1 = _stats(r1_tr, seed + 1)
    s_norm = _stats(norm_tr, seed + 2)

    r1_by_day: dict[str, list[float]] = defaultdict(list)
    norm_by_day: dict[str, list[float]] = defaultdict(list)
    for tr in r1_tr:
        r1_by_day[tr.t.astimezone(UTC).strftime("%Y-%m-%d")].append(tr.net_ret)
    for tr in norm_tr:
        norm_by_day[tr.t.astimezone(UTC).strftime("%Y-%m-%d")].append(tr.net_ret)
    vs_norm = _same_day_matched_bootstrap(
        r1_by_day, norm_by_day, n_bootstrap=n_bootstrap, seed=seed + 3
    )

    # Tokyo pre-registered R1 pass rule
    checks = {
        "n>=30": s_r1["n"] >= 30,
        "coins>=15": s_r1["coins"] >= 15,
        "days>=10": s_r1["days"] >= 10,
        "gross>0": s_r1["gross_mean"] is not None and s_r1["gross_mean"] > 0.0,
        "beats_normal_ci95>0": (
            vs_norm["ci95"][0] is not None and vs_norm["ci95"][0] > 0.0
        ),
    }
    failed = [k for k, ok in checks.items() if not ok]
    return {
        "r1": s_r1,
        "normal_control": s_norm,
        "vs_same_day_normal": vs_norm,
        "passed": len(failed) == 0,
        "checks": checks,
        "failed": failed,
    }


def _summarize_r2(
    r2_events: Sequence[SignalEvent],
    *,
    slice_name: str,
    n_bootstrap: int,
    seed: int,
) -> dict[str, Any]:
    crowded = [
        e
        for e in r2_events
        if e.group == "crowded"
        and e.tot48h is not None
        and _filter_slice(e.t, e.liq_1m, slice_name)
    ]
    control = [
        e
        for e in r2_events
        if e.group == "control"
        and e.tot48h is not None
        and _filter_slice(e.t, e.liq_1m, slice_name)
    ]

    def _stats(items: Sequence[SignalEvent], boot_seed: int) -> dict[str, Any]:
        n = len(items)
        if n == 0:
            return {
                "n": 0,
                "coins": 0,
                "days": 0,
                "p48_mean": None,
                "carry48_mean": None,
                "tot48_mean": None,
                "tot48_median": None,
                "tot48_ci95": [None, None],
                "dn10_rate": None,
                "missed_up10_rate": None,
            }
        by_day: dict[str, list[float]] = defaultdict(list)
        coins: set[str] = set()
        tots: list[float] = []
        for e in items:
            assert e.tot48h is not None
            d = e.t.astimezone(UTC).strftime("%Y-%m-%d")
            by_day[d].append(e.tot48h)
            coins.add(e.symbol)
            tots.append(e.tot48h)
        ci95, _ = day_clustered_bootstrap_ci(
            by_day, n_bootstrap=n_bootstrap, seed=boot_seed
        )
        return {
            "n": n,
            "coins": len(coins),
            "days": len(by_day),
            "p48_mean": round(sum(e.p48h or 0.0 for e in items) / n, 6),
            "carry48_mean": round(sum(e.carry48h or 0.0 for e in items) / n, 6),
            "tot48_mean": round(sum(tots) / n, 6),
            "tot48_median": round(median(tots), 6),
            "tot48_ci95": ci95,
            "dn10_rate": round(sum(1 for e in items if e.dn10_48h) / n, 4),
            "missed_up10_rate": round(
                sum(1 for e in items if e.missed_up10_48h) / n, 4
            ),
        }

    s_cr = _stats(crowded, seed + 1)
    s_ct = _stats(control, seed + 2)

    cr_by_day: dict[str, list[float]] = defaultdict(list)
    ct_by_day: dict[str, list[float]] = defaultdict(list)
    for e in crowded:
        assert e.tot48h is not None
        cr_by_day[e.t.astimezone(UTC).strftime("%Y-%m-%d")].append(e.tot48h)
    for e in control:
        assert e.tot48h is not None
        ct_by_day[e.t.astimezone(UTC).strftime("%Y-%m-%d")].append(e.tot48h)
    vs_ctrl = _same_day_matched_bootstrap(
        cr_by_day, ct_by_day, n_bootstrap=n_bootstrap, seed=seed + 3
    )

    # Active exit shadow comparison on crowded episodes
    now_vs_15: dict[str, list[float]] = defaultdict(list)
    t8_vs_15: dict[str, list[float]] = defaultdict(list)
    for e in crowded:
        d = e.t.astimezone(UTC).strftime("%Y-%m-%d")
        if e.exit_trail15_tot is not None:
            now_vs_15[d].append(0.0 - e.exit_trail15_tot)
            if e.exit_trail8_tot is not None:
                t8_vs_15[d].append(e.exit_trail8_tot - e.exit_trail15_tot)

    # Tokyo pre-registered R2 pass rule
    checks = {
        "n>=25": s_cr["n"] >= 25,
        "coins>=15": s_cr["coins"] >= 15,
        "days>=10": s_cr["days"] >= 10,
        "vs_ctrl<=-5pp": (
            vs_ctrl["diff_mean"] is not None and vs_ctrl["diff_mean"] <= -0.05
        ),
        "vs_ctrl_ci95_hi<0": (
            vs_ctrl["ci95"][1] is not None and vs_ctrl["ci95"][1] < 0.0
        ),
        "raw_48h<-3%": s_cr["tot48_mean"] is not None and s_cr["tot48_mean"] < -0.03,
        "dn10>=65%": s_cr["dn10_rate"] is not None and s_cr["dn10_rate"] >= 0.65,
    }
    failed = [k for k, ok in checks.items() if not ok]
    return {
        "r2": s_cr,
        "control": s_ct,
        "vs_same_day_control": vs_ctrl,
        "active_exit": {
            "exit_now_minus_trail15": _paired_diff_bootstrap(
                now_vs_15, n_bootstrap=n_bootstrap, seed=seed + 4
            ),
            "trail8_minus_trail15": _paired_diff_bootstrap(
                t8_vs_15, n_bootstrap=n_bootstrap, seed=seed + 5
            ),
        },
        "passed": len(failed) == 0,
        "checks": checks,
        "failed": failed,
    }


def run_variant_on_data(
    bars15_by_symbol: Mapping[str, Sequence[Bar15]],
    m1_by_symbol: Mapping[str, Sequence[MinuteRow]],
    *,
    funding_interval_hours: int = 8,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    min_acc_samples: int = MIN_ACC_SAMPLES_7D,
    min_p30_bars: int = MIN_P30_BARS_20D,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_dv7_windows: int = MIN_DV7_WINDOWS,
) -> tuple[dict[str, Any], list[SignalEvent], list[TradeRecord]]:
    """Run full R1 + R2 replication for one funding-interval assumption (8h or 4h)."""
    all_events: list[SignalEvent] = []
    paired_trades: list[TradeRecord] = []
    bracket_trades: list[TradeRecord] = []
    r2_all: list[SignalEvent] = []
    counts: dict[str, int] = defaultdict(int)
    symbols_used: list[str] = []

    for sym in sorted(bars15_by_symbol):
        if sym in EXCLUDED_SYMBOLS:
            counts["excluded_symbols"] += 1
            continue
        b15 = bars15_by_symbol[sym]
        m1 = m1_by_symbol.get(sym, ())
        if not b15 or not m1:
            continue
        symbols_used.append(sym)
        r1_evs, r2_evs, sym_counts = detect_events_for_symbol(
            sym,
            b15,
            m1,
            funding_interval_hours=funding_interval_hours,
            event_start=event_start,
            event_end=event_end,
            min_acc_samples=min_acc_samples,
            min_p30_bars=min_p30_bars,
            min_dv24_mins=min_dv24_mins,
            min_dv7_windows=min_dv7_windows,
        )
        for k, v in sym_counts.items():
            counts[k] += v

        m1_by_ts = {r.time: r for r in m1}
        r2_crowded_times = [e.t for e in r2_evs if e.group == "crowded"]

        # Evaluate R2 outcomes (censor if 48h/72h outcome crosses downtime)
        for ev in r2_evs:
            entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
            if interval_crosses_downtime(entry_t, entry_t + HORIZON_48H_MINS * MINUTE):
                counts["r2_censored_downtime"] += 1
                continue
            if fill_r2_outcome(ev, m1_by_ts, interval_hours=funding_interval_hours):
                r2_all.append(ev)
                all_events.append(ev)
            else:
                counts["r2_missing_outcome"] += 1

        # Evaluate R1 paired (72h) & bracket (24h) trades (censor downtime crossings)
        for ev in r1_evs:
            entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
            if interval_crosses_downtime(entry_t, entry_t + HORIZON_72H_MINS * MINUTE):
                counts["r1_censored_downtime"] += 1
                continue
            tr_p = simulate_r1_paired_trade(
                ev,
                m1_by_ts,
                r2_times=r2_crowded_times,
                interval_hours=funding_interval_hours,
            )
            tr_b = simulate_r1_bracket_trade(
                ev,
                m1_by_ts,
                interval_hours=funding_interval_hours,
            )
            if tr_p is not None:
                paired_trades.append(tr_p)
            if tr_b is not None:
                bracket_trades.append(tr_b)
            if tr_p is not None or tr_b is not None:
                all_events.append(ev)
            else:
                counts["r1_missing_outcome"] += 1

    slices_out: dict[str, Any] = {}
    for s_idx, s_name in enumerate(SLICE_NAMES):
        base_seed = seed + funding_interval_hours * 10_000 + s_idx * 100
        slices_out[s_name] = {
            "r1_paired": _summarize_r1_model(
                paired_trades,
                slice_name=s_name,
                n_bootstrap=n_bootstrap,
                seed=base_seed,
            ),
            "r1_bracket": _summarize_r1_model(
                bracket_trades,
                slice_name=s_name,
                n_bootstrap=n_bootstrap,
                seed=base_seed + 20,
            ),
            "r2": _summarize_r2(
                r2_all, slice_name=s_name, n_bootstrap=n_bootstrap, seed=base_seed + 40
            ),
        }

    variant_summary = {
        "funding_interval_hours": funding_interval_hours,
        "symbols_count": len(symbols_used),
        "counts": dict(counts),
        "slices": slices_out,
    }
    return variant_summary, all_events, [*paired_trades, *bracket_trades]


# ---------------------------------------------------------------------------
# Decision 54 v2 — FROZEN 5-minute dynamic position state machine
# ---------------------------------------------------------------------------


def _valid_oic(row: MinuteRow | None) -> float | None:
    if (
        row is None
        or row.oi_status != "VALID"
        or row.oi_usd is None
        or row.price_close is None
        or row.price_close <= 0.0
    ):
        return None
    return row.oi_usd / row.price_close


def _valid_acc(row: MinuteRow | None) -> float | None:
    if (
        row is None
        or row.account_ls_status != "VALID"
        or row.account_ls_ratio is None
        or row.account_ls_ratio <= 0.0
    ):
        return None
    return row.account_ls_ratio


def _valid_funding(row: MinuteRow | None) -> float | None:
    if (
        row is None
        or row.funding_status != "VALID"
        or row.funding_rate is None
        or not math.isfinite(row.funding_rate)
    ):
        return None
    return row.funding_rate


def _window_price_ret(
    m1_by_ts: Mapping[datetime, MinuteRow],
    mark_t: datetime,
    window_mins: int,
) -> float | None:
    r_now = m1_by_ts.get(mark_t)
    r_old = m1_by_ts.get(mark_t - window_mins * MINUTE)
    if (
        r_now is None
        or r_old is None
        or r_now.price_close is None
        or r_old.price_close is None
        or r_old.price_close <= 0.0
    ):
        return None
    valid_px = sum(
        1
        for k in range(window_mins)
        if (row := m1_by_ts.get(mark_t - k * MINUTE)) is not None
        and row.price_close is not None
    )
    if valid_px < MIN_LOOKBACK_COVERAGE * window_mins:
        return None
    return r_now.price_close / r_old.price_close - 1.0


def _window_delta_vol_ratio(
    m1_by_ts: Mapping[datetime, MinuteRow],
    mark_t: datetime,
    window_mins: int,
) -> float | None:
    valid_mins = 0
    d_sum = 0.0
    v_sum = 0.0
    for k in range(window_mins):
        row = m1_by_ts.get(mark_t - k * MINUTE)
        if (
            row is not None
            and row.trade_status in STATE_TRADE_VALID_STATUSES
            and row.volume_usd is not None
        ):
            valid_mins += 1
            if row.delta_usd is not None:
                d_sum += row.delta_usd
                v_sum += row.volume_usd
    if valid_mins < MIN_LOOKBACK_COVERAGE * window_mins or v_sum <= 0.0:
        return None
    return d_sum / v_sum


def _window_short_liq_flag(
    m1_by_ts: Mapping[datetime, MinuteRow],
    mark_t: datetime,
    window_mins: int = 30,
) -> bool:
    for k in range(window_mins):
        row = m1_by_ts.get(mark_t - k * MINUTE)
        if (
            row is not None
            and row.liq_status in STATE_LIQ_VALID_STATUSES
            and row.short_liq_usd is not None
            and row.short_liq_usd > 0.0
        ):
            return True
    return False


def classify_position_state(
    m1_by_ts: Mapping[datetime, MinuteRow],
    mark_t: datetime,
    *,
    entry_price: float,
    oi_entry: float | None,
    ls_post_low: float | None,
    s2_seen: bool,
    price_only: bool = False,
) -> tuple[str, bool]:
    """Classify closed 1m state at 5m mark ``mark_t`` with strict priority.

    Priority (after 1m safety stop): ``S3 > S4 > S2 > S1 > neutral``.
    Returns ``(state, short_liq_30m_flag)``.
    """
    r_now = m1_by_ts.get(mark_t)
    c_now = r_now.price_close if r_now is not None else None
    px_30m = _window_price_ret(m1_by_ts, mark_t, 30)
    px_60m = _window_price_ret(m1_by_ts, mark_t, 60)

    if price_only:
        if s2_seen and px_30m is not None and px_30m <= STATE_S3_PX30_MAX:
            return "S3", False
        if px_60m is not None and px_60m <= STATE_S4_PX60_MAX:
            return "S4", False
        if px_30m is not None and px_30m >= STATE_S2_PX30_MIN:
            return "S2", False
        return "neutral", False

    oic_now = _valid_oic(r_now)
    oic_30 = _valid_oic(m1_by_ts.get(mark_t - 30 * MINUTE))
    oic_60 = _valid_oic(m1_by_ts.get(mark_t - 60 * MINUTE))
    oi_30m = (
        (oic_now / oic_30 - 1.0)
        if (oic_now is not None and oic_30 is not None and oic_30 > 0.0)
        else None
    )
    oi_60m = (
        (oic_now / oic_60 - 1.0)
        if (oic_now is not None and oic_60 is not None and oic_60 > 0.0)
        else None
    )

    acc_now = _valid_acc(r_now)
    acc_60 = _valid_acc(m1_by_ts.get(mark_t - 60 * MINUTE))
    ls_60m = (
        (acc_now / acc_60 - 1.0)
        if (acc_now is not None and acc_60 is not None and acc_60 > 0.0)
        else None
    )
    ls_up = (
        (acc_now / ls_post_low - 1.0)
        if (acc_now is not None and ls_post_low is not None and ls_post_low > 0.0)
        else None
    )

    dv_30m = _window_delta_vol_ratio(m1_by_ts, mark_t, 30)
    dv_60m = _window_delta_vol_ratio(m1_by_ts, mark_t, 60)
    fr_now = _valid_funding(r_now)

    # 1) S3 燃料耗尽 (only after S2 latched)
    if s2_seen:
        s3_oi_ls = (
            oic_now is not None
            and oi_entry is not None
            and oic_now <= oi_entry
            and ls_up is not None
            and ls_up >= STATE_S3_LS_UP_MIN
        )
        s3_fr = fr_now is not None and fr_now > STATE_FUNDING_EXIT_RATE
        s3_absorb = (
            px_30m is not None
            and px_30m <= STATE_S3_PX30_MAX
            and dv_30m is not None
            and dv_30m > 0.0
        )
        if s3_oi_ls or s3_fr or s3_absorb:
            return "S3", False

    # 2) S4 判断错了
    if (
        px_60m is not None
        and px_60m <= STATE_S4_PX60_MAX
        and oi_60m is not None
        and oi_60m < 0.0
        and ls_60m is not None
        and ls_60m > 0.0
    ):
        return "S4", False

    # 3) S2 逼空中 (hold, let it run; short_liq_30m > 0 as diagnostic flag only)
    if (
        px_30m is not None
        and px_30m >= STATE_S2_PX30_MIN
        and oi_30m is not None
        and oi_30m <= STATE_S2_OI30_MAX
        and dv_30m is not None
        and dv_30m > 0.0
    ):
        return "S2", _window_short_liq_flag(m1_by_ts, mark_t, 30)

    # 4) S1 燃料积累 (hold)
    if (
        c_now is not None
        and c_now >= entry_price * (1.0 + STATE_S1_PRICE_FLOOR_PCT)
        and oi_60m is not None
        and oi_60m > 0.0
        and ls_60m is not None
        and ls_60m <= 0.0
        and dv_60m is not None
        and dv_60m <= 0.0
    ):
        return "S1", False

    return "neutral", False


def _last_valid_oic_at_or_before(
    m1_by_ts: Mapping[datetime, MinuteRow],
    anchor_t: datetime,
    *,
    max_back_mins: int = 60,
) -> float | None:
    for back in range(max_back_mins + 1):
        val = _valid_oic(m1_by_ts.get(anchor_t - back * MINUTE))
        if val is not None:
            return val
    return None


def simulate_dynamic_state_trade(
    ev: SignalEvent,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    pool: str,
    mode: str = "state",  # "state" | "safety_only" | "price_only" | "random_at"
    exit_delay_mins: int = STATE_EXIT_DELAY_PRIMARY_MINS,
    scheduled_exit_min: int | None = None,
    interval_hours: int = 8,
    horizon_mins: int = STATE_SAFETY_HORIZON_MINS,
) -> StateTradeRecord | None:
    """Simulate 1m safety stop + 5m dynamic position state machine (or control)."""
    entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
    entry = _entry_price_at(m1_by_ts, entry_t)
    if entry is None:
        return None
    timeout_t = entry_t + horizon_mins * MINUTE
    oi_entry = _last_valid_oic_at_or_before(m1_by_ts, ev.t)

    # Initialize ls_post_low from VALID L/S in [t_entry, entry_t]
    ls_post_low: float | None = None
    for off in range(ENTRY_DELAY_MINS + 1):
        acc_v = _valid_acc(m1_by_ts.get(ev.t + off * MINUTE))
        if acc_v is not None and (ls_post_low is None or acc_v < ls_post_low):
            ls_post_low = acc_v

    sl5_px = entry * (1.0 - STATE_SAFETY_SL_PCT)
    peak = entry
    last_c: float | None = entry
    miss = 0
    s2_seen = False
    s2_first_min: int | None = None
    s2_short_liq_flag = False
    trigger_min: int | None = None
    pending_fill_t: datetime | None = None
    pending_reason: str | None = None
    marks = {"S1": 0, "S2": 0, "S3": 0, "S4": 0, "neutral": 0}

    def _finish(
        exit_t: datetime,
        exit_px: float,
        reason: str,
        hold_m: int,
    ) -> StateTradeRecord:
        gross = exit_px / entry - 1.0
        carry, _ = compute_settlement_carry(
            m1_by_ts, entry_t, exit_t, side=1, interval_hours=interval_hours
        )
        return StateTradeRecord(
            pool=pool,
            symbol=ev.symbol,
            t=ev.t,
            entry_time=entry_t,
            entry_price=entry,
            exit_time=exit_t,
            exit_price=exit_px,
            exit_reason=reason,
            hold_minutes=hold_m,
            gross_ret=gross,
            carry_8h=carry,
            net_8h=gross + carry - FEE_ROUND_TRIP,
            net_price_only=gross - FEE_ROUND_TRIP,
            s2_seen=s2_seen,
            s2_first_min=s2_first_min,
            s2_short_liq_flag=s2_short_liq_flag,
            trigger_min=trigger_min,
            marks_s1=marks["S1"],
            marks_s2=marks["S2"],
            marks_s3=marks["S3"],
            marks_s4=marks["S4"],
            marks_neutral=marks["neutral"],
            liq_1m=ev.liq_1m,
            dv7_usd=ev.dv7_usd,
        )

    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        r = m1_by_ts.get(bar_t)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c

        # 1) Safety stop ALWAYS checked first on every 1m bar (incl. pre-fill bars!)
        trail20_px = peak * (1.0 - STATE_SAFETY_TRAIL_PCT)
        stop_px = max(sl5_px, trail20_px)
        stop_reason = "safety_trail20" if trail20_px > sl5_px else "safety_sl5"

        if pending_fill_t is not None and bar_t >= pending_fill_t:
            op = _entry_price_at(m1_by_ts, bar_t)
            fill_px = op if op is not None else last_c
            if fill_px is not None:
                if fill_px <= stop_px:
                    return _finish(bar_t, fill_px, stop_reason, k)
                assert pending_reason is not None
                return _finish(bar_t, fill_px, pending_reason, k)

        if l_eff is not None and l_eff <= stop_px:
            return _finish(bar_t, stop_px, stop_reason, k)

        if h_eff is not None and h_eff > peak:
            peak = h_eff

        acc_v = _valid_acc(r)
        if acc_v is not None and (ls_post_low is None or acc_v < ls_post_low):
            ls_post_low = acc_v

        # 2) Scheduled random exit (control d)
        if (
            mode == "random_at"
            and scheduled_exit_min is not None
            and k == scheduled_exit_min
            and pending_fill_t is None
        ):
            trigger_min = k
            pending_fill_t = bar_t + exit_delay_mins * MINUTE
            pending_reason = "random_exit"
            continue

        # 3) 5-minute closed state evaluation (strictly after entry)
        if (
            mode in ("state", "price_only")
            and k > 0
            and k % STATE_CHECK_STEP_MINS == 0
            and pending_fill_t is None
        ):
            st, liq_flag = classify_position_state(
                m1_by_ts,
                bar_t,
                entry_price=entry,
                oi_entry=oi_entry,
                ls_post_low=ls_post_low,
                s2_seen=s2_seen,
                price_only=(mode == "price_only"),
            )
            marks[st] += 1
            if st == "S2":
                if not s2_seen:
                    s2_seen = True
                    s2_first_min = k
                if liq_flag:
                    s2_short_liq_flag = True
            elif st in ("S3", "S4"):
                trigger_min = k
                pending_fill_t = bar_t + exit_delay_mins * MINUTE
                pending_reason = "s3_exit" if st == "S3" else "s4_exit"

    end_c = _horizon_close(m1_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None
    return _finish(timeout_t, end_c, "safety_72h", horizon_mins)


def _state_filter_slice(tr: StateTradeRecord, slice_name: str) -> bool:
    if slice_name == "all":
        return True
    if slice_name == "half1":
        return tr.t < SPLIT_MID
    if slice_name == "half2":
        return tr.t >= SPLIT_MID
    if slice_name == "ex_1205_06_path":
        end_72 = tr.entry_time + STATE_SAFETY_HORIZON_MINS * MINUTE
        return not (tr.entry_time < DEC54_EX1205_END and end_72 > DEC54_EX1205_START)
    if slice_name == "dv7_1m":
        return tr.liq_1m
    return False


def _drop_best_2_mean(vals: Sequence[float]) -> float | None:
    if len(vals) <= 2:
        return None
    desc = sorted(vals, reverse=True)
    return round(sum(desc[2:]) / (len(desc) - 2), 6)


def _summarize_state_pool(
    trades: Sequence[StateTradeRecord],
    *,
    n_bootstrap: int,
    seed: int,
) -> dict[str, Any]:
    """Summarize one pool (r1 or normal) across slices, controls, shares & savings."""

    def _s3_s4_count(items: Sequence[StateTradeRecord]) -> int:
        return sum(1 for tr in items if tr.exit_reason in ("s3_exit", "s4_exit"))

    s3_s4_all = _s3_s4_count(trades)
    s3_s4_h1 = _s3_s4_count([tr for tr in trades if _state_filter_slice(tr, "half1")])
    s3_s4_h2 = _s3_s4_count([tr for tr in trades if _state_filter_slice(tr, "half2")])
    powered = (
        s3_s4_all >= STATE_MIN_EXITS_TOTAL
        and s3_s4_h1 >= STATE_MIN_EXITS_PER_HALF
        and s3_s4_h2 >= STATE_MIN_EXITS_PER_HALF
    )

    slices_out: dict[str, Any] = {}
    for s_idx, s_name in enumerate(STATE_SLICE_NAMES):
        sub = [tr for tr in trades if _state_filter_slice(tr, s_name)]
        n = len(sub)
        if n == 0:
            slices_out[s_name] = {
                "n": 0,
                "coins": 0,
                "days": 0,
                "s3_exits": 0,
                "s4_exits": 0,
                "state_net_8h_mean": None,
                "state_net_price_mean": None,
                "state_drop_best2_net_8h": None,
                "t6m_net_8h_mean": None,
                "t6m_net_price_mean": None,
                "state_time_shares": {},
                "s2_reached_rate": None,
                "s2_short_liq_flag_rate": None,
                "exit_reasons": {},
                "controls": {
                    ck: {
                        "ctrl_net_8h_mean": None,
                        "ctrl_net_price_mean": None,
                        "diff_net_8h_mean": None,
                        "diff_net_8h_ci95": [None, None],
                        "diff_drop_best2": None,
                        "diff_net_price_mean": None,
                        "diff_net_price_ci95": [None, None],
                        "beats_ci95": False,
                        "beats_drop2": False,
                    }
                    for ck in STATE_CONTROL_KEYS
                },
                "post_exit_savings_vs_c": {
                    "all_s3_s4": {"n": 0, "mean_net_8h": None, "ci95": [None, None]},
                    "s3_only": {"n": 0, "mean_net_8h": None, "ci95": [None, None]},
                    "s4_only": {"n": 0, "mean_net_8h": None, "ci95": [None, None]},
                },
            }
            continue

        coins = {tr.symbol for tr in sub}
        days = {tr.t.astimezone(UTC).strftime("%Y-%m-%d") for tr in sub}
        net8_vals = [tr.net_8h for tr in sub]
        netp_vals = [tr.net_price_only for tr in sub]
        t6_8 = [tr.t6m_net_8h for tr in sub if tr.t6m_net_8h is not None]
        t6_p = [
            tr.t6m_net_price_only for tr in sub if tr.t6m_net_price_only is not None
        ]

        # State time shares across all 5m marks
        tot_s1 = sum(tr.marks_s1 for tr in sub)
        tot_s2 = sum(tr.marks_s2 for tr in sub)
        tot_s3 = sum(tr.marks_s3 for tr in sub)
        tot_s4 = sum(tr.marks_s4 for tr in sub)
        tot_neu = sum(tr.marks_neutral for tr in sub)
        tot_marks = tot_s1 + tot_s2 + tot_s3 + tot_s4 + tot_neu
        shares = (
            {
                "S1": round(tot_s1 / tot_marks, 4),
                "S2": round(tot_s2 / tot_marks, 4),
                "S3": round(tot_s3 / tot_marks, 4),
                "S4": round(tot_s4 / tot_marks, 4),
                "neutral": round(tot_neu / tot_marks, 4),
                "total_5m_marks": tot_marks,
            }
            if tot_marks > 0
            else {"total_5m_marks": 0}
        )
        s2_trades = [tr for tr in sub if tr.s2_seen]
        s2_liq_cnt = sum(1 for tr in s2_trades if tr.s2_short_liq_flag)
        s2_liq_rate = round(s2_liq_cnt / len(s2_trades), 4) if s2_trades else None
        reasons: dict[str, int] = defaultdict(int)
        for tr in sub:
            reasons[tr.exit_reason] += 1

        # Paired differences vs each of controls a, b, c, d, d2
        ctrl_out: dict[str, Any] = {}
        attr_map = {
            "a": ("ctrl_a_net_8h", "ctrl_a_net_price"),
            "b": ("ctrl_b_net_8h", "ctrl_b_net_price"),
            "c": ("ctrl_c_net_8h", "ctrl_c_net_price"),
            "d": ("ctrl_d_net_8h", "ctrl_d_net_price"),
            "d2": ("ctrl_d2_net_8h", "ctrl_d2_net_price"),
        }
        for c_idx, ck in enumerate(STATE_CONTROL_KEYS):
            a8, ap = attr_map[ck]
            diff8_by_day: dict[str, list[float]] = defaultdict(list)
            diffp_by_day: dict[str, list[float]] = defaultdict(list)
            c8_vals: list[float] = []
            cp_vals: list[float] = []
            d8_all: list[float] = []
            dp_all: list[float] = []
            for tr in sub:
                c8 = getattr(tr, a8)
                cp = getattr(tr, ap)
                d_key = tr.t.astimezone(UTC).strftime("%Y-%m-%d")
                if c8 is not None:
                    c8_vals.append(c8)
                    d8 = tr.net_8h - c8
                    diff8_by_day[d_key].append(d8)
                    d8_all.append(d8)
                if cp is not None:
                    cp_vals.append(cp)
                    dp = tr.net_price_only - cp
                    diffp_by_day[d_key].append(dp)
                    dp_all.append(dp)
            bseed = seed + s_idx * 100 + c_idx * 10
            ci8 = _paired_diff_bootstrap(
                diff8_by_day, n_bootstrap=n_bootstrap, seed=bseed
            )
            cip = _paired_diff_bootstrap(
                diffp_by_day, n_bootstrap=n_bootstrap, seed=bseed + 1
            )
            drop2 = _drop_best_2_mean(d8_all)
            ctrl_out[ck] = {
                "ctrl_net_8h_mean": (
                    round(sum(c8_vals) / len(c8_vals), 6) if c8_vals else None
                ),
                "ctrl_net_price_mean": (
                    round(sum(cp_vals) / len(cp_vals), 6) if cp_vals else None
                ),
                "diff_net_8h_mean": ci8["mean"],
                "diff_net_8h_ci95": ci8["ci95"],
                "diff_drop_best2": drop2,
                "diff_net_price_mean": cip["mean"],
                "diff_net_price_ci95": cip["ci95"],
                "beats_ci95": bool(ci8["ci95"][0] is not None and ci8["ci95"][0] > 0.0),
                "beats_drop2": bool(drop2 is not None and drop2 > 0.0),
            }

        # Post-exit counterfactual savings vs (c) on trades where S3/S4 actually fired
        def _savings_block(
            items: Sequence[StateTradeRecord], b_seed: int
        ) -> dict[str, Any]:
            sv8_by_day: dict[str, list[float]] = defaultdict(list)
            svp_all: list[float] = []
            sv8_all: list[float] = []
            post_drops: list[float] = []
            for tr in items:
                if tr.ctrl_c_net_8h is None:
                    continue
                d_key = tr.t.astimezone(UTC).strftime("%Y-%m-%d")
                sv8 = tr.net_8h - tr.ctrl_c_net_8h
                sv8_by_day[d_key].append(sv8)
                sv8_all.append(sv8)
                if tr.ctrl_c_net_price is not None:
                    svp_all.append(tr.net_price_only - tr.ctrl_c_net_price)
                if tr.ctrl_c_exit_price is not None and tr.exit_price > 0.0:
                    post_drops.append(tr.ctrl_c_exit_price / tr.exit_price - 1.0)
            if not sv8_all:
                return {
                    "n": 0,
                    "mean_net_8h": None,
                    "median_net_8h": None,
                    "mean_net_price": None,
                    "ci95": [None, None],
                    "win_frac": None,
                    "post_exit_to_c_ret_mean": None,
                }
            bs = _paired_diff_bootstrap(
                sv8_by_day, n_bootstrap=n_bootstrap, seed=b_seed
            )
            return {
                "n": len(sv8_all),
                "mean_net_8h": bs["mean"],
                "median_net_8h": round(median(sv8_all), 6),
                "mean_net_price": (
                    round(sum(svp_all) / len(svp_all), 6) if svp_all else None
                ),
                "ci95": bs["ci95"],
                "win_frac": round(sum(1 for x in sv8_all if x > 0.0) / len(sv8_all), 4),
                "post_exit_to_c_ret_mean": (
                    round(sum(post_drops) / len(post_drops), 6) if post_drops else None
                ),
            }

        s3_tr = [tr for tr in sub if tr.exit_reason == "s3_exit"]
        s4_tr = [tr for tr in sub if tr.exit_reason == "s4_exit"]
        slices_out[s_name] = {
            "n": n,
            "coins": len(coins),
            "days": len(days),
            "s3_exits": len(s3_tr),
            "s4_exits": len(s4_tr),
            "state_net_8h_mean": round(sum(net8_vals) / n, 6),
            "state_net_price_mean": round(sum(netp_vals) / n, 6),
            "state_drop_best2_net_8h": _drop_best_2_mean(net8_vals),
            "t6m_net_8h_mean": round(sum(t6_8) / len(t6_8), 6) if t6_8 else None,
            "t6m_net_price_mean": round(sum(t6_p) / len(t6_p), 6) if t6_p else None,
            "state_time_shares": shares,
            "s2_reached_rate": round(len(s2_trades) / n, 4),
            "s2_short_liq_flag_rate": s2_liq_rate,
            "exit_reasons": dict(sorted(reasons.items())),
            "controls": ctrl_out,
            "post_exit_savings_vs_c": {
                "all_s3_s4": _savings_block([*s3_tr, *s4_tr], seed + s_idx * 100 + 80),
                "s3_only": _savings_block(s3_tr, seed + s_idx * 100 + 85),
                "s4_only": _savings_block(s4_tr, seed + s_idx * 100 + 90),
            },
        }

    # Pre-registered v2 pass bar: paired 95% CI > 0 & drop-best-2 > 0 vs EVERY control
    # (a, b, c, d, d2) in half1, half2, and ex_1205_06_path
    checks: dict[str, bool] = {}
    for req_slice in ("half1", "half2", "ex_1205_06_path"):
        for ck in STATE_CONTROL_KEYS:
            cblk = slices_out[req_slice]["controls"][ck]
            checks[f"{req_slice}_vs_{ck}_ci95>0"] = bool(cblk["beats_ci95"])
            checks[f"{req_slice}_vs_{ck}_drop2>0"] = bool(cblk["beats_drop2"])
    failed = [k for k, ok in checks.items() if not ok]

    return {
        "n_total": len(trades),
        "s3_s4_exits_total": s3_s4_all,
        "s3_s4_exits_half1": s3_s4_h1,
        "s3_s4_exits_half2": s3_s4_h2,
        "powered": powered,
        "passed": len(failed) == 0,
        "checks": checks,
        "failed": failed,
        "slices": slices_out,
    }


def run_dynamic_state_study(
    r1_events: Sequence[SignalEvent],
    paired_trades: Sequence[TradeRecord],
    bracket_trades: Sequence[TradeRecord],
    m1_by_symbol: Mapping[str, Sequence[MinuteRow]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    random_draws: int = STATE_RANDOM_DRAWS,
) -> tuple[dict[str, Any], list[StateTradeRecord]]:
    """Run Decision 54 v2 dynamic state machine on doc-53 R1 and normal entries."""
    m1_lookup: dict[str, dict[datetime, MinuteRow]] = {
        sym: {r.time: r for r in rows} for sym, rows in m1_by_symbol.items()
    }
    paired_idx = {(tr.symbol, tr.t): tr for tr in paired_trades}
    bracket_idx = {(tr.symbol, tr.t): tr for tr in bracket_trades}

    pool_records: dict[str, list[StateTradeRecord]] = {"r1": [], "normal": []}
    pool_events: dict[str, list[SignalEvent]] = {"r1": [], "normal": []}

    for ev in r1_events:
        if ev.signal != "R1" or ev.group not in ("short_keg", "normal"):
            continue
        pool = "r1" if ev.group == "short_keg" else "normal"
        m1_by_ts = m1_lookup.get(ev.symbol)
        if not m1_by_ts:
            continue
        tr_s = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="state",
            exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
        )
        if tr_s is None:
            continue

        # +6m fill latency sensitivity
        tr_6m = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="state",
            exit_delay_mins=STATE_EXIT_DELAY_SENS_MINS,
        )
        if tr_6m is not None:
            tr_s.t6m_exit_reason = tr_6m.exit_reason
            tr_s.t6m_net_8h = tr_6m.net_8h
            tr_s.t6m_net_price_only = tr_6m.net_price_only

        # Control (a): Tokyo paired trail15 / R2 / 72h
        tr_a = paired_idx.get((ev.symbol, ev.t))
        if tr_a is not None:
            tr_s.ctrl_a_net_8h = tr_a.net_ret
            tr_s.ctrl_a_net_price = tr_a.gross_ret - FEE_ROUND_TRIP

        # Control (b): doc-75 bracket +10 / -5 / 24h
        tr_b = bracket_idx.get((ev.symbol, ev.t))
        if tr_b is not None:
            tr_s.ctrl_b_net_8h = tr_b.net_ret
            tr_s.ctrl_b_net_price = tr_b.gross_ret - FEE_ROUND_TRIP

        # Control (c): safety stop alone (SL -5% + trail -20% + 72h)
        tr_c = simulate_dynamic_state_trade(ev, m1_by_ts, pool=pool, mode="safety_only")
        if tr_c is not None:
            tr_s.ctrl_c_exit_reason = tr_c.exit_reason
            tr_s.ctrl_c_exit_price = tr_c.exit_price
            tr_s.ctrl_c_net_8h = tr_c.net_8h
            tr_s.ctrl_c_net_price = tr_c.net_price_only

        # Control (d2): PRICE-ONLY state machine (price triggers only, no OI/LS/delta)
        tr_d2 = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="price_only",
            exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
        )
        if tr_d2 is not None:
            tr_s.ctrl_d2_exit_reason = tr_d2.exit_reason
            tr_s.ctrl_d2_net_8h = tr_d2.net_8h
            tr_s.ctrl_d2_net_price = tr_d2.net_price_only

        pool_records[pool].append(tr_s)
        pool_events[pool].append(ev)

    # Control (d): S2-stratified empirical exit-time random control (deterministic)
    for p_idx, pool in enumerate(("r1", "normal")):
        recs = pool_records[pool]
        evs = pool_events[pool]
        s2_yes = [r for r in recs if r.s2_seen]
        s2_no = [r for r in recs if not r.s2_seen]
        delays_s2 = [
            r.trigger_min - r.s2_first_min
            for r in s2_yes
            if r.exit_reason in ("s3_exit", "s4_exit")
            and r.trigger_min is not None
            and r.s2_first_min is not None
            and r.trigger_min >= r.s2_first_min
        ]
        mins_no_s2 = [
            r.trigger_min
            for r in s2_no
            if r.exit_reason in ("s3_exit", "s4_exit") and r.trigger_min is not None
        ]
        p_exit_s2 = len(delays_s2) / len(s2_yes) if s2_yes else 0.0
        p_exit_no = len(mins_no_s2) / len(s2_no) if s2_no else 0.0

        rng = Random(seed + 54_000 + p_idx * 1000)
        for tr_s, ev in zip(recs, evs, strict=True):
            m1_by_ts = m1_lookup[ev.symbol]
            draws_8h: list[float] = []
            draws_px: list[float] = []
            for _ in range(max(1, random_draws)):
                if tr_s.s2_seen and tr_s.s2_first_min is not None:
                    fire = bool(delays_s2) and (rng.random() < p_exit_s2)
                    sched = (
                        (tr_s.s2_first_min + rng.choice(delays_s2)) if fire else None
                    )
                else:
                    fire = bool(mins_no_s2) and (rng.random() < p_exit_no)
                    sched = rng.choice(mins_no_s2) if fire else None

                if sched is None:
                    if tr_s.ctrl_c_net_8h is not None:
                        draws_8h.append(tr_s.ctrl_c_net_8h)
                    if tr_s.ctrl_c_net_price is not None:
                        draws_px.append(tr_s.ctrl_c_net_price)
                else:
                    tr_r = simulate_dynamic_state_trade(
                        ev,
                        m1_by_ts,
                        pool=pool,
                        mode="random_at",
                        exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
                        scheduled_exit_min=sched,
                    )
                    if tr_r is not None:
                        draws_8h.append(tr_r.net_8h)
                        draws_px.append(tr_r.net_price_only)
            if draws_8h:
                tr_s.ctrl_d_net_8h = round(sum(draws_8h) / len(draws_8h), 6)
            if draws_px:
                tr_s.ctrl_d_net_price = round(sum(draws_px) / len(draws_px), 6)

    sum_r1 = _summarize_state_pool(
        pool_records["r1"], n_bootstrap=n_bootstrap, seed=seed + 54_100
    )
    sum_norm = _summarize_state_pool(
        pool_records["normal"], n_bootstrap=n_bootstrap, seed=seed + 54_500
    )
    r1_underpowered = not sum_r1["powered"]
    primary_pool = "normal" if r1_underpowered else "r1"
    primary_summary = sum_norm if r1_underpowered else sum_r1

    state_summary = {
        "study": "decision_54_v2_frozen_dynamic_position_state",
        "primary_pool": primary_pool,
        "r1_underpowered": r1_underpowered,
        "passed_overall": bool(primary_summary["passed"]),
        "primary_failed": list(primary_summary["failed"]),
        "parameters": {
            "state_check_step_mins": STATE_CHECK_STEP_MINS,
            "exit_delay_primary_mins": STATE_EXIT_DELAY_PRIMARY_MINS,
            "exit_delay_sens_mins": STATE_EXIT_DELAY_SENS_MINS,
            "safety_sl_pct": STATE_SAFETY_SL_PCT,
            "safety_trail_pct": STATE_SAFETY_TRAIL_PCT,
            "safety_horizon_mins": STATE_SAFETY_HORIZON_MINS,
            "funding_exit_rate": STATE_FUNDING_EXIT_RATE,
            "random_draws_per_trade": random_draws,
            "min_r1_exits_total": STATE_MIN_EXITS_TOTAL,
            "min_r1_exits_per_half": STATE_MIN_EXITS_PER_HALF,
        },
        "pools": {
            "r1": sum_r1,
            "normal": sum_norm,
        },
    }
    return state_summary, [*pool_records["r1"], *pool_records["normal"]]


@dataclass(slots=True)
class _RandomExitTable:
    """Compact 5-minute random-exit outcome lookup for control (d)."""

    c_net_8h: float | None
    c_net_price: float | None
    net_8h: array
    net_price: array

    def lookup(self, sched_min: int | None) -> tuple[float | None, float | None]:
        if sched_min is None:
            return self.c_net_8h, self.c_net_price
        if sched_min > 0 and sched_min % STATE_CHECK_STEP_MINS == 0:
            idx = sched_min // STATE_CHECK_STEP_MINS - 1
            if 0 <= idx < len(self.net_8h):
                v8 = self.net_8h[idx]
                if math.isnan(v8):
                    return None, None
                return v8, self.net_price[idx]
        return self.c_net_8h, self.c_net_price


def _precompute_random_exit_table(
    ev: SignalEvent,
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    exit_delay_mins: int = STATE_EXIT_DELAY_PRIMARY_MINS,
    interval_hours: int = 8,
    horizon_mins: int = STATE_SAFETY_HORIZON_MINS,
) -> _RandomExitTable | None:
    """Precompute exact 5m control-(d) outcomes in one scan so 1m rows can be freed."""
    entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
    entry = _entry_price_at(m1_by_ts, entry_t)
    if entry is None:
        return None

    sl5_px = entry * (1.0 - STATE_SAFETY_SL_PCT)
    peak = entry
    last_c: float | None = entry
    miss = 0
    cum_carry = 0.0
    next_settle = entry_t.replace(minute=0, second=0, microsecond=0)
    if next_settle <= entry_t:
        next_settle += HOUR
    while interval_hours > 0 and next_settle.hour % interval_hours != 0:
        next_settle += HOUR

    fill_px_arr: list[float] = []
    carry_arr: list[float] = []
    c_stop_k = horizon_mins
    c_net_8h: float | None = None
    c_net_price: float | None = None

    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        while interval_hours > 0 and next_settle <= bar_t:
            fr_s: float | None = None
            for back in range(6):
                probe = m1_by_ts.get(next_settle - back * MINUTE)
                if (
                    probe is not None
                    and probe.funding_status == "VALID"
                    and probe.funding_rate is not None
                ):
                    fr_s = probe.funding_rate
                    break
            if fr_s is not None:
                cum_carry += -fr_s
            next_settle += interval_hours * HOUR

        r = m1_by_ts.get(bar_t)
        c = r.price_close if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = r.price_high if (r is not None and r.price_high is not None) else last_c
        l_eff = r.price_low if (r is not None and r.price_low is not None) else last_c

        op = _entry_price_at(m1_by_ts, bar_t)
        fill_px = op if op is not None else last_c
        fill_px_arr.append(math.nan if fill_px is None else fill_px)
        carry_arr.append(cum_carry)

        trail20_px = peak * (1.0 - STATE_SAFETY_TRAIL_PCT)
        stop_px = max(sl5_px, trail20_px)
        if l_eff is not None and l_eff <= stop_px:
            c_stop_k = k
            gross_c = stop_px / entry - 1.0
            c_net_8h = gross_c + cum_carry - FEE_ROUND_TRIP
            c_net_price = gross_c - FEE_ROUND_TRIP
            break

        if h_eff is not None and h_eff > peak:
            peak = h_eff

    if c_stop_k == horizon_mins:
        end_c = _horizon_close(m1_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
        if end_c is not None:
            gross_c = end_c / entry - 1.0
            carry_end, _ = compute_settlement_carry(
                m1_by_ts,
                entry_t,
                entry_t + horizon_mins * MINUTE,
                side=1,
                interval_hours=interval_hours,
            )
            c_net_8h = gross_c + carry_end - FEE_ROUND_TRIP
            c_net_price = gross_c - FEE_ROUND_TRIP

    n_bars = len(fill_px_arr)
    max_sched = min(c_stop_k - 1, n_bars - 1 - exit_delay_mins)
    net_8h_out = array("d")
    net_px_out = array("d")
    c8_fallback = math.nan if c_net_8h is None else c_net_8h
    cp_fallback = math.nan if c_net_price is None else c_net_price

    for sched in range(STATE_CHECK_STEP_MINS, max_sched + 1, STATE_CHECK_STEP_MINS):
        v8 = c8_fallback
        vp = cp_fallback
        for j in range(sched + exit_delay_mins, n_bars):
            px = fill_px_arr[j]
            if not math.isnan(px):
                g = px / entry - 1.0
                v8 = g + carry_arr[j] - FEE_ROUND_TRIP
                vp = g - FEE_ROUND_TRIP
                break
        net_8h_out.append(v8)
        net_px_out.append(vp)

    return _RandomExitTable(
        c_net_8h=c_net_8h,
        c_net_price=c_net_price,
        net_8h=net_8h_out,
        net_price=net_px_out,
    )


def _evaluate_symbol_variant(
    sym: str,
    bars15: Sequence[Bar15],
    m1: Sequence[MinuteRow],
    m1_by_ts: Mapping[datetime, MinuteRow],
    *,
    funding_interval_hours: int,
    event_start: datetime,
    event_end: datetime,
    min_acc_samples: int,
    min_p30_bars: int,
    min_dv24_mins: int,
    min_dv7_windows: int,
) -> tuple[
    list[SignalEvent],
    list[SignalEvent],
    list[TradeRecord],
    list[TradeRecord],
    list[SignalEvent],
    dict[str, int],
]:
    """Detect and simulate one symbol for one funding interval (8h or 4h)."""
    r1_evs, r2_evs, sym_counts = detect_events_for_symbol(
        sym,
        bars15,
        m1,
        funding_interval_hours=funding_interval_hours,
        event_start=event_start,
        event_end=event_end,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
    )
    counts: dict[str, int] = defaultdict(int, sym_counts)
    r2_crowded_times = [e.t for e in r2_evs if e.group == "crowded"]

    all_events: list[SignalEvent] = []
    r2_kept: list[SignalEvent] = []
    r1_kept: list[SignalEvent] = []
    paired_trades: list[TradeRecord] = []
    bracket_trades: list[TradeRecord] = []

    for ev in r2_evs:
        entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
        if interval_crosses_downtime(entry_t, entry_t + HORIZON_48H_MINS * MINUTE):
            counts["r2_censored_downtime"] += 1
            continue
        if fill_r2_outcome(ev, m1_by_ts, interval_hours=funding_interval_hours):
            r2_kept.append(ev)
            all_events.append(ev)
        else:
            counts["r2_missing_outcome"] += 1

    for ev in r1_evs:
        entry_t = ev.t + ENTRY_DELAY_MINS * MINUTE
        if interval_crosses_downtime(entry_t, entry_t + HORIZON_72H_MINS * MINUTE):
            counts["r1_censored_downtime"] += 1
            continue
        tr_p = simulate_r1_paired_trade(
            ev,
            m1_by_ts,
            r2_times=r2_crowded_times,
            interval_hours=funding_interval_hours,
        )
        tr_b = simulate_r1_bracket_trade(
            ev,
            m1_by_ts,
            interval_hours=funding_interval_hours,
        )
        if tr_p is not None:
            paired_trades.append(tr_p)
        if tr_b is not None:
            bracket_trades.append(tr_b)
        if tr_p is not None or tr_b is not None:
            all_events.append(ev)
            r1_kept.append(ev)
        else:
            counts["r1_missing_outcome"] += 1

    return all_events, r2_kept, paired_trades, bracket_trades, r1_kept, dict(counts)


def _summarize_variant_compact(
    *,
    funding_interval_hours: int,
    symbols_count: int,
    counts: Mapping[str, int],
    paired_trades: Sequence[TradeRecord],
    bracket_trades: Sequence[TradeRecord],
    r2_all: Sequence[SignalEvent],
    n_bootstrap: int,
    seed: int,
) -> dict[str, Any]:
    slices_out: dict[str, Any] = {}
    for s_idx, s_name in enumerate(SLICE_NAMES):
        base_seed = seed + funding_interval_hours * 10_000 + s_idx * 100
        slices_out[s_name] = {
            "r1_paired": _summarize_r1_model(
                paired_trades,
                slice_name=s_name,
                n_bootstrap=n_bootstrap,
                seed=base_seed,
            ),
            "r1_bracket": _summarize_r1_model(
                bracket_trades,
                slice_name=s_name,
                n_bootstrap=n_bootstrap,
                seed=base_seed + 20,
            ),
            "r2": _summarize_r2(
                r2_all, slice_name=s_name, n_bootstrap=n_bootstrap, seed=base_seed + 40
            ),
        }
    return {
        "funding_interval_hours": funding_interval_hours,
        "symbols_count": symbols_count,
        "counts": dict(counts),
        "slices": slices_out,
    }


def _evaluate_symbol_state_records(
    r1_events: Sequence[SignalEvent],
    paired_trades: Sequence[TradeRecord],
    bracket_trades: Sequence[TradeRecord],
    m1_by_ts: Mapping[datetime, MinuteRow],
) -> tuple[dict[str, list[StateTradeRecord]], dict[str, list[_RandomExitTable]]]:
    """Run Decision 54 v2 per-symbol simulation + precompute compact (d) lookup."""
    paired_idx = {(tr.symbol, tr.t): tr for tr in paired_trades}
    bracket_idx = {(tr.symbol, tr.t): tr for tr in bracket_trades}
    recs: dict[str, list[StateTradeRecord]] = {"r1": [], "normal": []}
    tables: dict[str, list[_RandomExitTable]] = {"r1": [], "normal": []}

    for ev in r1_events:
        if ev.signal != "R1" or ev.group not in ("short_keg", "normal"):
            continue
        pool = "r1" if ev.group == "short_keg" else "normal"
        tr_s = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="state",
            exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
        )
        if tr_s is None:
            continue

        tr_6m = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="state",
            exit_delay_mins=STATE_EXIT_DELAY_SENS_MINS,
        )
        if tr_6m is not None:
            tr_s.t6m_exit_reason = tr_6m.exit_reason
            tr_s.t6m_net_8h = tr_6m.net_8h
            tr_s.t6m_net_price_only = tr_6m.net_price_only

        tr_a = paired_idx.get((ev.symbol, ev.t))
        if tr_a is not None:
            tr_s.ctrl_a_net_8h = tr_a.net_ret
            tr_s.ctrl_a_net_price = tr_a.gross_ret - FEE_ROUND_TRIP

        tr_b = bracket_idx.get((ev.symbol, ev.t))
        if tr_b is not None:
            tr_s.ctrl_b_net_8h = tr_b.net_ret
            tr_s.ctrl_b_net_price = tr_b.gross_ret - FEE_ROUND_TRIP

        tr_c = simulate_dynamic_state_trade(ev, m1_by_ts, pool=pool, mode="safety_only")
        if tr_c is not None:
            tr_s.ctrl_c_exit_reason = tr_c.exit_reason
            tr_s.ctrl_c_exit_price = tr_c.exit_price
            tr_s.ctrl_c_net_8h = tr_c.net_8h
            tr_s.ctrl_c_net_price = tr_c.net_price_only

        tr_d2 = simulate_dynamic_state_trade(
            ev,
            m1_by_ts,
            pool=pool,
            mode="price_only",
            exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
        )
        if tr_d2 is not None:
            tr_s.ctrl_d2_exit_reason = tr_d2.exit_reason
            tr_s.ctrl_d2_net_8h = tr_d2.net_8h
            tr_s.ctrl_d2_net_price = tr_d2.net_price_only

        tbl = _precompute_random_exit_table(
            ev,
            m1_by_ts,
            exit_delay_mins=STATE_EXIT_DELAY_PRIMARY_MINS,
        )
        assert tbl is not None
        recs[pool].append(tr_s)
        tables[pool].append(tbl)

    return recs, tables


def _finalize_dynamic_state_compact(
    pool_records: Mapping[str, list[StateTradeRecord]],
    pool_tables: Mapping[str, list[_RandomExitTable]],
    *,
    n_bootstrap: int,
    seed: int,
    random_draws: int,
) -> tuple[dict[str, Any], list[StateTradeRecord]]:
    """Populate control (d) from compact lookup tables and summarize both pools."""
    for p_idx, pool in enumerate(("r1", "normal")):
        recs = pool_records[pool]
        tbls = pool_tables[pool]
        s2_yes = [r for r in recs if r.s2_seen]
        s2_no = [r for r in recs if not r.s2_seen]
        delays_s2 = [
            r.trigger_min - r.s2_first_min
            for r in s2_yes
            if r.exit_reason in ("s3_exit", "s4_exit")
            and r.trigger_min is not None
            and r.s2_first_min is not None
            and r.trigger_min >= r.s2_first_min
        ]
        mins_no_s2 = [
            r.trigger_min
            for r in s2_no
            if r.exit_reason in ("s3_exit", "s4_exit") and r.trigger_min is not None
        ]
        p_exit_s2 = len(delays_s2) / len(s2_yes) if s2_yes else 0.0
        p_exit_no = len(mins_no_s2) / len(s2_no) if s2_no else 0.0

        rng = Random(seed + 54_000 + p_idx * 1000)
        for tr_s, tbl in zip(recs, tbls, strict=True):
            draws_8h: list[float] = []
            draws_px: list[float] = []
            for _ in range(max(1, random_draws)):
                if tr_s.s2_seen and tr_s.s2_first_min is not None:
                    fire = bool(delays_s2) and (rng.random() < p_exit_s2)
                    sched = (
                        (tr_s.s2_first_min + rng.choice(delays_s2)) if fire else None
                    )
                else:
                    fire = bool(mins_no_s2) and (rng.random() < p_exit_no)
                    sched = rng.choice(mins_no_s2) if fire else None

                v8, vp = tbl.lookup(sched)
                if v8 is not None:
                    draws_8h.append(v8)
                if vp is not None:
                    draws_px.append(vp)
            if draws_8h:
                tr_s.ctrl_d_net_8h = round(sum(draws_8h) / len(draws_8h), 6)
            if draws_px:
                tr_s.ctrl_d_net_price = round(sum(draws_px) / len(draws_px), 6)

    sum_r1 = _summarize_state_pool(
        pool_records["r1"], n_bootstrap=n_bootstrap, seed=seed + 54_100
    )
    sum_norm = _summarize_state_pool(
        pool_records["normal"], n_bootstrap=n_bootstrap, seed=seed + 54_500
    )
    r1_underpowered = not sum_r1["powered"]
    primary_pool = "normal" if r1_underpowered else "r1"
    primary_summary = sum_norm if r1_underpowered else sum_r1

    state_summary = {
        "study": "decision_54_v2_frozen_dynamic_position_state",
        "primary_pool": primary_pool,
        "r1_underpowered": r1_underpowered,
        "passed_overall": bool(primary_summary["passed"]),
        "primary_failed": list(primary_summary["failed"]),
        "parameters": {
            "state_check_step_mins": STATE_CHECK_STEP_MINS,
            "exit_delay_primary_mins": STATE_EXIT_DELAY_PRIMARY_MINS,
            "exit_delay_sens_mins": STATE_EXIT_DELAY_SENS_MINS,
            "safety_sl_pct": STATE_SAFETY_SL_PCT,
            "safety_trail_pct": STATE_SAFETY_TRAIL_PCT,
            "safety_horizon_mins": STATE_SAFETY_HORIZON_MINS,
            "funding_exit_rate": STATE_FUNDING_EXIT_RATE,
            "random_draws_per_trade": random_draws,
            "min_r1_exits_total": STATE_MIN_EXITS_TOTAL,
            "min_r1_exits_per_half": STATE_MIN_EXITS_PER_HALF,
        },
        "pools": {
            "r1": sum_r1,
            "normal": sum_norm,
        },
    }
    return state_summary, [*pool_records["r1"], *pool_records["normal"]]


class StudyAccumulator:
    """Streaming per-symbol accumulator that retains only compact event/trade rows."""

    def __init__(
        self,
        *,
        event_start: datetime = EVENT_START,
        event_end: datetime = EVENT_END,
        n_bootstrap: int = DEFAULT_BOOTSTRAP,
        seed: int = DEFAULT_SEED,
        min_acc_samples: int = MIN_ACC_SAMPLES_7D,
        min_p30_bars: int = MIN_P30_BARS_20D,
        min_dv24_mins: int = MIN_DV24_MINS,
        min_dv7_windows: int = MIN_DV7_WINDOWS,
        state_random_draws: int = STATE_RANDOM_DRAWS,
    ) -> None:
        self.event_start = event_start
        self.event_end = event_end
        self.n_bootstrap = n_bootstrap
        self.seed = seed
        self.min_acc_samples = min_acc_samples
        self.min_p30_bars = min_p30_bars
        self.min_dv24_mins = min_dv24_mins
        self.min_dv7_windows = min_dv7_windows
        self.state_random_draws = state_random_draws

        self._v8_events: list[SignalEvent] = []
        self._v8_paired: list[TradeRecord] = []
        self._v8_bracket: list[TradeRecord] = []
        self._v8_r2: list[SignalEvent] = []
        self._v8_counts: dict[str, int] = defaultdict(int)
        self._v8_symbols = 0

        self._v4_paired: list[TradeRecord] = []
        self._v4_bracket: list[TradeRecord] = []
        self._v4_r2: list[SignalEvent] = []
        self._v4_counts: dict[str, int] = defaultdict(int)
        self._v4_symbols = 0

        self._state_records: dict[str, list[StateTradeRecord]] = {
            "r1": [],
            "normal": [],
        }
        self._state_tables: dict[str, list[_RandomExitTable]] = {
            "r1": [],
            "normal": [],
        }

    def record_excluded_symbol(self) -> None:
        self._v8_counts["excluded_symbols"] += 1
        self._v4_counts["excluded_symbols"] += 1

    def add_symbol(
        self,
        sym: str,
        bars15: Sequence[Bar15],
        m1: Sequence[MinuteRow],
    ) -> None:
        """Process one symbol end-to-end and drop its 15m/1m frames upon return."""
        if sym in EXCLUDED_SYMBOLS:
            self.record_excluded_symbol()
            return
        if not bars15 or not m1:
            return

        m1_by_ts = {r.time: r for r in m1}

        # 8h primary variant
        self._v8_symbols += 1
        evs8, r2_8, p8, b8, r1_8, cnt8 = _evaluate_symbol_variant(
            sym,
            bars15,
            m1,
            m1_by_ts,
            funding_interval_hours=8,
            event_start=self.event_start,
            event_end=self.event_end,
            min_acc_samples=self.min_acc_samples,
            min_p30_bars=self.min_p30_bars,
            min_dv24_mins=self.min_dv24_mins,
            min_dv7_windows=self.min_dv7_windows,
        )
        self._v8_events.extend(evs8)
        self._v8_r2.extend(r2_8)
        self._v8_paired.extend(p8)
        self._v8_bracket.extend(b8)
        for k, v in cnt8.items():
            self._v8_counts[k] += v

        # 4h sensitivity variant
        self._v4_symbols += 1
        _, r2_4, p4, b4, _, cnt4 = _evaluate_symbol_variant(
            sym,
            bars15,
            m1,
            m1_by_ts,
            funding_interval_hours=4,
            event_start=self.event_start,
            event_end=self.event_end,
            min_acc_samples=self.min_acc_samples,
            min_p30_bars=self.min_p30_bars,
            min_dv24_mins=self.min_dv24_mins,
            min_dv7_windows=self.min_dv7_windows,
        )
        self._v4_r2.extend(r2_4)
        self._v4_paired.extend(p4)
        self._v4_bracket.extend(b4)
        for k, v in cnt4.items():
            self._v4_counts[k] += v

        # Decision 54 v2 dynamic state machine on this symbol's 8h R1 + normal entries
        st_recs, st_tbls = _evaluate_symbol_state_records(r1_8, p8, b8, m1_by_ts)
        for pool in ("r1", "normal"):
            self._state_records[pool].extend(st_recs[pool])
            self._state_tables[pool].extend(st_tbls[pool])

    def finalize(
        self,
    ) -> tuple[
        dict[str, Any], list[SignalEvent], list[TradeRecord], list[StateTradeRecord]
    ]:
        """Aggregate compact rows, populate control (d), and run all bootstraps."""
        primary = _summarize_variant_compact(
            funding_interval_hours=8,
            symbols_count=self._v8_symbols,
            counts=self._v8_counts,
            paired_trades=self._v8_paired,
            bracket_trades=self._v8_bracket,
            r2_all=self._v8_r2,
            n_bootstrap=self.n_bootstrap,
            seed=self.seed,
        )
        sens_4h = _summarize_variant_compact(
            funding_interval_hours=4,
            symbols_count=self._v4_symbols,
            counts=self._v4_counts,
            paired_trades=self._v4_paired,
            bracket_trades=self._v4_bracket,
            r2_all=self._v4_r2,
            n_bootstrap=self.n_bootstrap,
            seed=self.seed,
        )
        state_summary, state_trades = _finalize_dynamic_state_compact(
            self._state_records,
            self._state_tables,
            n_bootstrap=self.n_bootstrap,
            seed=self.seed,
            random_draws=self.state_random_draws,
        )
        # Release temporary random-exit tables once control (d) is populated
        self._state_tables["r1"].clear()
        self._state_tables["normal"].clear()

        summary = {
            "study": "decision_53_okx_r1_r2_replication",
            "window_utc": {
                "event_start": self.event_start.isoformat(),
                "event_end": self.event_end.isoformat(),
                "split_mid": SPLIT_MID.isoformat(),
                "downtime_start": DOWNTIME_START.isoformat(),
                "downtime_end": DOWNTIME_END.isoformat(),
            },
            "parameters": {
                "fee_round_trip": FEE_ROUND_TRIP,
                "entry_delay_minutes": ENTRY_DELAY_MINS,
                "dedupe_hours": 24,
                "min_lookback_coverage": MIN_LOOKBACK_COVERAGE,
                "bootstrap_samples": self.n_bootstrap,
                "seed": self.seed,
                "primary_funding_interval_hours": 8,
                "sensitivity_funding_interval_hours": 4,
            },
            "funding_8h": primary,
            "funding_4h": sens_4h,
            "dynamic_state_54": state_summary,
        }
        trades_8h = [*self._v8_paired, *self._v8_bracket]
        return summary, list(self._v8_events), trades_8h, state_trades


def run_study_streaming(
    symbols: Sequence[str],
    load_symbol: Callable[[str], tuple[Sequence[Bar15], Sequence[MinuteRow]]],
    *,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    min_acc_samples: int = MIN_ACC_SAMPLES_7D,
    min_p30_bars: int = MIN_P30_BARS_20D,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_dv7_windows: int = MIN_DV7_WINDOWS,
    state_random_draws: int = STATE_RANDOM_DRAWS,
) -> tuple[
    dict[str, Any], list[SignalEvent], list[TradeRecord], list[StateTradeRecord]
]:
    """Stream symbols one at a time, releasing each symbol's frames immediately."""
    acc = StudyAccumulator(
        event_start=event_start,
        event_end=event_end,
        n_bootstrap=n_bootstrap,
        seed=seed,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
        state_random_draws=state_random_draws,
    )
    for sym in sorted(symbols):
        if sym in EXCLUDED_SYMBOLS:
            acc.record_excluded_symbol()
            continue
        bars15, m1 = load_symbol(sym)
        acc.add_symbol(sym, bars15, m1)
        del bars15, m1
    return acc.finalize()


def run_study_full(
    bars15_by_symbol: Mapping[str, Sequence[Bar15]],
    m1_by_symbol: Mapping[str, Sequence[MinuteRow]],
    *,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    min_acc_samples: int = MIN_ACC_SAMPLES_7D,
    min_p30_bars: int = MIN_P30_BARS_20D,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_dv7_windows: int = MIN_DV7_WINDOWS,
    state_random_draws: int = STATE_RANDOM_DRAWS,
) -> tuple[
    dict[str, Any], list[SignalEvent], list[TradeRecord], list[StateTradeRecord]
]:
    """Run Decision 53 (8h primary + 4h sens.) AND Decision 54 v2 state machine."""
    return run_study_streaming(
        list(bars15_by_symbol),
        lambda s: (bars15_by_symbol[s], m1_by_symbol.get(s, ())),
        event_start=event_start,
        event_end=event_end,
        n_bootstrap=n_bootstrap,
        seed=seed,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
        state_random_draws=state_random_draws,
    )


def run_study_on_data(
    bars15_by_symbol: Mapping[str, Sequence[Bar15]],
    m1_by_symbol: Mapping[str, Sequence[MinuteRow]],
    *,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    min_acc_samples: int = MIN_ACC_SAMPLES_7D,
    min_p30_bars: int = MIN_P30_BARS_20D,
    min_dv24_mins: int = MIN_DV24_MINS,
    min_dv7_windows: int = MIN_DV7_WINDOWS,
) -> tuple[dict[str, Any], list[SignalEvent], list[TradeRecord]]:
    """Run Decision 53 + Decision 54 v2 (3-tuple return for backwards compatibility)."""
    summary, events_8h, trades_8h, _ = run_study_full(
        bars15_by_symbol,
        m1_by_symbol,
        event_start=event_start,
        event_end=event_end,
        n_bootstrap=n_bootstrap,
        seed=seed,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
    )
    return summary, events_8h, trades_8h


# ---------------------------------------------------------------------------
# Report rendering (Chinese markdown) & CSV writers
# ---------------------------------------------------------------------------


def _fmt_pct(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "—"
    return f"{val * 100.0:+.{digits}f}%"


def _fmt_rate(val: float | None) -> str:
    if val is None:
        return "—"
    return f"{val * 100.0:.1f}%"


def _fmt_ci(ci: Sequence[float | None]) -> str:
    if len(ci) != 2 or ci[0] is None or ci[1] is None:
        return "—"
    return f"[{ci[0] * 100.0:+.2f}%, {ci[1] * 100.0:+.2f}%]"


SLICE_LABELS_ZH: dict[str, str] = {
    "all": "全样本 (11-09..12-21)",
    "half1": "上半段 (<12-05)",
    "half2": "下半段 (≥12-05)",
    "ex_1205_06": "剔除 12-05/06",
    "dv7_1m": "dv7 ≥ $1M 子集",
}


def render_report_md(summary: Mapping[str, Any]) -> str:
    """Render Decision 53 OKX R1/R2 replication report in candid Chinese."""
    lines: list[str] = []
    f8 = summary["funding_8h"]
    f4 = summary["funding_4h"]
    s_all = f8["slices"]["all"]
    win = summary["window_utc"]
    cnt = f8["counts"]

    p_r1p = s_all["r1_paired"]["passed"]
    p_r1b = s_all["r1_bracket"]["passed"]
    p_r2 = s_all["r2"]["passed"]

    lines.append("# 决策 53：东京 R1 / R2 规则在 OKX 历史数据上的复现报告")
    lines.append("")
    lines.append(
        "## 1. 结论总览（主口径：8h 资金费周期，"
        "双边成本 0.30%，t+2m 开盘入场）"
    )
    lines.append(
        "- **重要前提**：OKX 与币安覆盖相同数周（2026-11-09 → 12-21 UTC）"
        "及相同市场行情，属于**部分复现（非独立样本）**。"
    )
    r1p_fail = f"（失败项：{', '.join(s_all['r1_paired']['failed'])}）"
    r1b_fail = f"（失败项：{', '.join(s_all['r1_bracket']['failed'])}）"
    r2_fail = f"（失败项：{', '.join(s_all['r2']['failed'])}）"
    lines.append(
        f"- **R1 配对多单（trail15 / R2 / 72h）**：{'**通过**' if p_r1p else '未通过'}"
        + ("" if p_r1p else r1p_fail)
    )
    lines.append(
        f"- **R1 括号单（+10% / -5% / 24h）**：{'**通过**' if p_r1b else '未通过'}"
        + ("" if p_r1b else r1b_fail)
    )
    lines.append(
        f"- **R2 高位杀空结束（48h 禁追/离场）**：{'**通过**' if p_r2 else '未通过'}"
        + ("" if p_r2 else r2_fail)
    )
    lines.append(
        f"- 覆盖币种：**{f8['symbols_count']}** 个 OKX USDT 永续（剔除 BTC/ETH，"
        "无流动性前置门槛）；"
        f"事件窗口 `{win['event_start'][:16]}` → `{win['event_end'][:16]}` UTC。"
    )
    lines.append(
        f"- 数据清洗：停机分钟剔除 {cnt.get('downtime_minutes_excluded', 0)}，"
        f"回看覆盖<80%跳过 R1={cnt.get('r1_lookback_low_cov_skipped', 0)}/"
        f"R2={cnt.get('r2_lookback_low_cov_skipped', 0)}，"
        f"跨停机删失 R1={cnt.get('r1_censored_downtime', 0)}/"
        f"R2={cnt.get('r2_censored_downtime', 0)}。"
    )
    lines.append("")

    for label_iv, variant in (
        ("主口径：8h 结算周期（funding_rate×1e4/8）", f8),
        ("敏感性：4h 结算周期（funding_rate×1e4/4）", f4),
    ):
        lines.append(f"## 2. {label_iv}")
        for model_key, model_zh in (
            ("r1_paired", "R1 空头拥挤点火 · 配对多单（trail15 / R2 / 72h）"),
            ("r1_bracket", "R1 空头拥挤点火 · Doc-75 括号单（+10% / -5% / 24h）"),
        ):
            lines.append("")
            lines.append(f"### {model_zh}")
            lines.append("")
            lines.append(
                "| 切片 | n (币/日) | 毛均值 | 费率收益 | 净均值 | 净中位数 "
                "| 对照 normal 净均值 (n) | 同日超额 (95% CI) | 胜率 | 判定 / 失败项 |"
            )
            lines.append("|---|---:|---:|---:|---:|---:|---:|---|---:|---|")
            for sn in SLICE_NAMES:
                blk = variant["slices"][sn][model_key]
                r1 = blk["r1"]
                nm = blk["normal_control"]
                vs = blk["vs_same_day_normal"]
                fail_s = ", ".join(blk["failed"])
                verd = "通过" if blk["passed"] else f"未通过({fail_s})"
                lines.append(
                    f"| {SLICE_LABELS_ZH[sn]} | {r1['n']} ({r1['coins']}/{r1['days']}) "
                    f"| {_fmt_pct(r1['gross_mean'])} | {_fmt_pct(r1['carry_mean'])} "
                    f"| {_fmt_pct(r1['net_mean'])} | {_fmt_pct(r1['net_median'])} "
                    f"| {_fmt_pct(nm['net_mean'])} ({nm['n']}) "
                    f"| {_fmt_pct(vs['diff_mean'])} {_fmt_ci(vs['ci95'])} "
                    f"| {_fmt_rate(r1['hit_rate'])} | {verd} |"
                )

        lines.append("")
        lines.append("### R2 高位杀空结束（48h 含费率收益 vs 对照组）")
        lines.append("")
        lines.append(
            "| 切片 | n (币/日) | 48h价格 | 48h费率 | 48h总收益 | 对照48h (n) "
            "| 同日差值 (95% CI) | dn10 占比 | 错失+10% | 判定 / 失败项 |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---|")
        for sn in SLICE_NAMES:
            blk = variant["slices"][sn]["r2"]
            r2 = blk["r2"]
            ct = blk["control"]
            vs = blk["vs_same_day_control"]
            verd = "通过" if blk["passed"] else f"未通过({', '.join(blk['failed'])})"
            lines.append(
                f"| {SLICE_LABELS_ZH[sn]} | {r2['n']} ({r2['coins']}/{r2['days']}) "
                f"| {_fmt_pct(r2['p48_mean'])} | {_fmt_pct(r2['carry48_mean'])} "
                f"| {_fmt_pct(r2['tot48_mean'])} | {_fmt_pct(ct['tot48_mean'])} "
                f"({ct['n']}) | {_fmt_pct(vs['diff_mean'])} {_fmt_ci(vs['ci95'])} "
                f"| {_fmt_rate(r2['dn10_rate'])} "
                f"| {_fmt_rate(r2['missed_up10_rate'])} | {verd} |"
            )

        ae = variant["slices"]["all"]["r2"]["active_exit"]
        en = ae["exit_now_minus_trail15"]
        t8 = ae["trail8_minus_trail15"]
        lines.append("")
        lines.append(
            "- 主动离场对比（R2 全样本）：立刻平仓 - trail15 = "
            f"{_fmt_pct(en['mean'])} {_fmt_ci(en['ci95'])} (n={en['n']})；"
            "收紧至 trail8 - trail15 = "
            f"{_fmt_pct(t8['mean'])} {_fmt_ci(t8['ci95'])} (n={t8['n']})。"
        )
        lines.append("")

    ds = summary.get("dynamic_state_54")
    if ds:
        lines.extend(_render_dynamic_state_section_md(ds))
    return "\n".join(lines)


STATE_SLICE_LABELS_ZH: dict[str, str] = {
    "all": "全样本",
    "half1": "上半段 (<12-05)",
    "half2": "下半段 (≥12-05)",
    "ex_1205_06_path": "剔除72h路径触及12-05/06",
    "dv7_1m": "dv7 ≥ $1M 子集",
}

STATE_CTRL_LABELS_ZH: dict[str, str] = {
    "a": "(a) trail15/R2/72h",
    "b": "(b) +10/-5/24h",
    "c": "(c) 仅安全止损",
    "d": "(d) S2分层随机离场",
    "d2": "(d2) 纯价格状态机",
}


def _render_dynamic_state_section_md(ds: Mapping[str, Any]) -> list[str]:
    lines: list[str] = []
    prim = ds["primary_pool"]
    under = ds["r1_underpowered"]
    r1_p = ds["pools"]["r1"]
    lines.append("## 3. 决策 54（v2 冻结版）：5 分钟动态持仓状态机 S1–S4")
    lines.append("")
    lines.append(
        "- 优先级：`1m 安全止损(-5%/trail-20%/72h) > S3(燃料耗尽) > S4(判断错了) "
        "> S2(逼空中,锁存) > S1(燃料积累) > 中性`；S3/S4 成交于 `open(t+2m)`"
        "（敏感性 `open(t+6m)`），成交前每 1m 检查安全止损。"
    )
    if under:
        lines.append(
            f"- **样本功效说明**：R1 池 S3/S4 主动离场仅 {r1_p['s3_s4_exits_total']} 次"
            f"（上半段 {r1_p['s3_s4_exits_half1']} / 下半段 "
            f"{r1_p['s3_s4_exits_half2']}，低于 ≥15 且每半 ≥5 门槛），"
            "**R1 样本不足（underpowered），"
            "自动切换以 normal (+3%/15m) 池作为主检验池**。"
        )
    else:
        lines.append(
            f"- **主检验池**：R1（S3/S4 主动离场 {r1_p['s3_s4_exits_total']} 次，"
            f"上半段 {r1_p['s3_s4_exits_half1']} / "
            f"下半段 {r1_p['s3_s4_exits_half2']}）。"
        )
    v_str = "**通过**" if ds["passed_overall"] else "未通过"
    fail_str = (
        f"（失败项：{', '.join(ds['primary_failed'][:8])}"
        + (" 等" if len(ds["primary_failed"]) > 8 else "")
        + "）"
        if ds["primary_failed"]
        else ""
    )
    lines.append(f"- **总结判定（主池={prim}）**：{v_str}{fail_str}")
    lines.append("")

    for pool_key, pool_zh in (
        ("r1", "R1 空头拥挤池"),
        ("normal", "normal (+3%/15m) 对照池"),
    ):
        pb = ds["pools"][pool_key]
        tag = "（主检验池）" if pool_key == prim else "（辅助观察）"
        lines.append(
            f"### 3.{1 if pool_key == 'r1' else 2} {pool_zh}{tag}："
            f"n={pb['n_total']}，S3/S4={pb['s3_s4_exits_total']}"
            f"（上 {pb['s3_s4_exits_half1']} / 下 {pb['s3_s4_exits_half2']}）"
        )
        lines.append("")
        lines.append(
            "| 切片 | n (币/日) | S3/S4 | 8h含息净均值 | 纯价格净均值 "
            "| +6m含息净均值 | 去头2均值 | S1/S2/S3/S4/中性占比 | S2触达(空爆标) |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---|---:|")
        for sn in STATE_SLICE_NAMES:
            sb = pb["slices"][sn]
            sh = sb["state_time_shares"]
            sh_s = (
                f"{_fmt_rate(sh.get('S1'))}/{_fmt_rate(sh.get('S2'))}/"
                f"{_fmt_rate(sh.get('S3'))}/{_fmt_rate(sh.get('S4'))}/"
                f"{_fmt_rate(sh.get('neutral'))}"
                if sh.get("total_5m_marks", 0) > 0
                else "—"
            )
            s2_s = (
                f"{_fmt_rate(sb['s2_reached_rate'])}"
                f"({_fmt_rate(sb['s2_short_liq_flag_rate'])})"
            )
            lines.append(
                f"| {STATE_SLICE_LABELS_ZH[sn]} "
                f"| {sb['n']} ({sb['coins']}/{sb['days']}) "
                f"| {sb['s3_exits']}/{sb['s4_exits']} "
                f"| {_fmt_pct(sb['state_net_8h_mean'])} "
                f"| {_fmt_pct(sb['state_net_price_mean'])} "
                f"| {_fmt_pct(sb['t6m_net_8h_mean'])} "
                f"| {_fmt_pct(sb['state_drop_best2_net_8h'])} "
                f"| {sh_s} | {s2_s} |"
            )

        lines.append("")
        lines.append(
            "配对差值 Δr = r_state − r_control"
            "（8h 含息 / 纯价格，95% 日聚类 CI）："
        )
        lines.append("")
        lines.append(
            "| 切片 | 对照 | 对照8h均值 | Δr(8h) | 95% CI (8h) "
            "| Δr去头2 | Δr(纯价格) | 95% CI (纯价格) | 判定 |"
        )
        lines.append("|---|---|---:|---:|---|---:|---:|---|---|")
        for sn in STATE_SLICE_NAMES:
            sb = pb["slices"][sn]
            for ck in STATE_CONTROL_KEYS:
                cb = sb["controls"][ck]
                ok = cb["beats_ci95"] and cb["beats_drop2"]
                lines.append(
                    f"| {STATE_SLICE_LABELS_ZH[sn]} | {STATE_CTRL_LABELS_ZH[ck]} "
                    f"| {_fmt_pct(cb['ctrl_net_8h_mean'])} "
                    f"| {_fmt_pct(cb['diff_net_8h_mean'])} "
                    f"| {_fmt_ci(cb['diff_net_8h_ci95'])} "
                    f"| {_fmt_pct(cb['diff_drop_best2'])} "
                    f"| {_fmt_pct(cb['diff_net_price_mean'])} "
                    f"| {_fmt_ci(cb['diff_net_price_ci95'])} "
                    f"| {'通过' if ok else '未通过'} |"
                )

        # Post-exit counterfactual savings vs (c)
        sv = pb["slices"]["all"]["post_exit_savings_vs_c"]
        sv_all = sv["all_s3_s4"]
        sv_s3 = sv["s3_only"]
        sv_s4 = sv["s4_only"]
        lines.append("")
        lines.append(
            f"- **离场后反事实节省（vs 安全止损 c，全样本）**："
            f"全部 S3/S4 n={sv_all['n']}，均值 {_fmt_pct(sv_all['mean_net_8h'])} "
            f"{_fmt_ci(sv_all['ci95'])}（纯价格 "
            f"{_fmt_pct(sv_all.get('mean_net_price'))}，"
            f"省钱占比 {_fmt_rate(sv_all.get('win_frac'))}，"
            "离场后至 c 退出价变化 "
            f"{_fmt_pct(sv_all.get('post_exit_to_c_ret_mean'))}）；"
            f"S3 n={sv_s3['n']} ({_fmt_pct(sv_s3['mean_net_8h'])})；"
            f"S4 n={sv_s4['n']} ({_fmt_pct(sv_s4['mean_net_8h'])})。"
        )
        lines.append("")
    return lines


def write_state_trades_csv(path: Path, trades: Sequence[StateTradeRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "pool",
        "symbol",
        "t",
        "entry_time",
        "entry_price",
        "exit_time",
        "exit_price",
        "exit_reason",
        "hold_minutes",
        "gross_ret",
        "carry_8h",
        "net_8h",
        "net_price_only",
        "s2_seen",
        "s2_first_min",
        "s2_short_liq_flag",
        "trigger_min",
        "marks_s1",
        "marks_s2",
        "marks_s3",
        "marks_s4",
        "marks_neutral",
        "t6m_exit_reason",
        "t6m_net_8h",
        "t6m_net_price_only",
        "ctrl_a_net_8h",
        "ctrl_b_net_8h",
        "ctrl_c_exit_reason",
        "ctrl_c_net_8h",
        "ctrl_d_net_8h",
        "ctrl_d2_exit_reason",
        "ctrl_d2_net_8h",
        "savings_vs_c_net_8h",
        "liq_1m",
        "dv7_usd",
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for tr in trades:
            sv_c = (
                tr.net_8h - tr.ctrl_c_net_8h if tr.ctrl_c_net_8h is not None else None
            )
            w.writerow(
                {
                    "pool": tr.pool,
                    "symbol": tr.symbol,
                    "t": tr.t.isoformat(),
                    "entry_time": tr.entry_time.isoformat(),
                    "entry_price": f"{tr.entry_price:.8g}",
                    "exit_time": tr.exit_time.isoformat(),
                    "exit_price": f"{tr.exit_price:.8g}",
                    "exit_reason": tr.exit_reason,
                    "hold_minutes": tr.hold_minutes,
                    "gross_ret": f"{tr.gross_ret:.6f}",
                    "carry_8h": f"{tr.carry_8h:.6f}",
                    "net_8h": f"{tr.net_8h:.6f}",
                    "net_price_only": f"{tr.net_price_only:.6f}",
                    "s2_seen": int(tr.s2_seen),
                    "s2_first_min": (
                        "" if tr.s2_first_min is None else tr.s2_first_min
                    ),
                    "s2_short_liq_flag": int(tr.s2_short_liq_flag),
                    "trigger_min": "" if tr.trigger_min is None else tr.trigger_min,
                    "marks_s1": tr.marks_s1,
                    "marks_s2": tr.marks_s2,
                    "marks_s3": tr.marks_s3,
                    "marks_s4": tr.marks_s4,
                    "marks_neutral": tr.marks_neutral,
                    "t6m_exit_reason": tr.t6m_exit_reason or "",
                    "t6m_net_8h": (
                        "" if tr.t6m_net_8h is None else f"{tr.t6m_net_8h:.6f}"
                    ),
                    "t6m_net_price_only": (
                        ""
                        if tr.t6m_net_price_only is None
                        else f"{tr.t6m_net_price_only:.6f}"
                    ),
                    "ctrl_a_net_8h": (
                        "" if tr.ctrl_a_net_8h is None else f"{tr.ctrl_a_net_8h:.6f}"
                    ),
                    "ctrl_b_net_8h": (
                        "" if tr.ctrl_b_net_8h is None else f"{tr.ctrl_b_net_8h:.6f}"
                    ),
                    "ctrl_c_exit_reason": tr.ctrl_c_exit_reason or "",
                    "ctrl_c_net_8h": (
                        "" if tr.ctrl_c_net_8h is None else f"{tr.ctrl_c_net_8h:.6f}"
                    ),
                    "ctrl_d_net_8h": (
                        "" if tr.ctrl_d_net_8h is None else f"{tr.ctrl_d_net_8h:.6f}"
                    ),
                    "ctrl_d2_exit_reason": tr.ctrl_d2_exit_reason or "",
                    "ctrl_d2_net_8h": (
                        "" if tr.ctrl_d2_net_8h is None else f"{tr.ctrl_d2_net_8h:.6f}"
                    ),
                    "savings_vs_c_net_8h": "" if sv_c is None else f"{sv_c:.6f}",
                    "liq_1m": int(tr.liq_1m),
                    "dv7_usd": "" if tr.dv7_usd is None else f"{tr.dv7_usd:.2f}",
                }
            )


def write_events_csv(path: Path, events: Sequence[SignalEvent]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "signal",
        "group",
        "symbol",
        "t",
        "price_c",
        "dv7_usd",
        "liq_1m",
        "frh",
        "acc",
        "acc_q",
        "oi24",
        "r15",
        "p30",
        "r7d",
        "entry_price",
        "p48h",
        "carry48h",
        "tot48h",
        "dn10_48h",
        "missed_up10_48h",
        "exit_trail8_tot",
        "exit_trail15_tot",
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for e in events:
            w.writerow(
                {
                    "signal": e.signal,
                    "group": e.group,
                    "symbol": e.symbol,
                    "t": e.t.isoformat(),
                    "price_c": f"{e.price_c:.8g}",
                    "dv7_usd": "" if e.dv7_usd is None else f"{e.dv7_usd:.2f}",
                    "liq_1m": int(e.liq_1m),
                    "frh": "" if e.frh is None else f"{e.frh:.4f}",
                    "acc": "" if e.acc is None else f"{e.acc:.4f}",
                    "acc_q": "" if e.acc_q is None else f"{e.acc_q:.4f}",
                    "oi24": "" if e.oi24 is None else f"{e.oi24:.6f}",
                    "r15": "" if e.r15 is None else f"{e.r15:.6f}",
                    "p30": "" if e.p30 is None else f"{e.p30:.4f}",
                    "r7d": "" if e.r7d is None else f"{e.r7d:.6f}",
                    "entry_price": (
                        "" if e.entry_price is None else f"{e.entry_price:.8g}"
                    ),
                    "p48h": "" if e.p48h is None else f"{e.p48h:.6f}",
                    "carry48h": "" if e.carry48h is None else f"{e.carry48h:.6f}",
                    "tot48h": "" if e.tot48h is None else f"{e.tot48h:.6f}",
                    "dn10_48h": "" if e.dn10_48h is None else int(e.dn10_48h),
                    "missed_up10_48h": (
                        "" if e.missed_up10_48h is None else int(e.missed_up10_48h)
                    ),
                    "exit_trail8_tot": (
                        "" if e.exit_trail8_tot is None else f"{e.exit_trail8_tot:.6f}"
                    ),
                    "exit_trail15_tot": (
                        ""
                        if e.exit_trail15_tot is None
                        else f"{e.exit_trail15_tot:.6f}"
                    ),
                }
            )


def write_trades_csv(path: Path, trades: Sequence[TradeRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "model",
        "group",
        "symbol",
        "t",
        "entry_time",
        "entry_price",
        "exit_time",
        "exit_price",
        "exit_reason",
        "hold_minutes",
        "gross_ret",
        "carry",
        "net_ret",
        "liq_1m",
        "dv7_usd",
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for tr in trades:
            w.writerow(
                {
                    "model": tr.model,
                    "group": tr.group,
                    "symbol": tr.symbol,
                    "t": tr.t.isoformat(),
                    "entry_time": tr.entry_time.isoformat(),
                    "entry_price": f"{tr.entry_price:.8g}",
                    "exit_time": tr.exit_time.isoformat(),
                    "exit_price": f"{tr.exit_price:.8g}",
                    "exit_reason": tr.exit_reason,
                    "hold_minutes": tr.hold_minutes,
                    "gross_ret": f"{tr.gross_ret:.6f}",
                    "carry": f"{tr.carry:.6f}",
                    "net_ret": f"{tr.net_ret:.6f}",
                    "liq_1m": int(tr.liq_1m),
                    "dv7_usd": "" if tr.dv7_usd is None else f"{tr.dv7_usd:.2f}",
                }
            )


# ---------------------------------------------------------------------------
# Cache I/O (csv.gz) & Read-only per-symbol per-day DB extraction
# ---------------------------------------------------------------------------


def bar15_from_mapping(raw: Mapping[str, Any]) -> Bar15:
    return Bar15(
        tb=_as_utc(raw["tb"]),
        o=_finite_pos(raw.get("o")),
        h=_finite_pos(raw.get("h")),
        low=_finite_pos(raw.get("l")),
        c=_finite_pos(raw.get("c")),
        vol_usd=_finite_nonneg(raw.get("vol_usd")) or 0.0,
        acc=_finite_pos(raw.get("acc")),
        fr=_finite(raw.get("fr")),
        oic=_finite_pos(raw.get("oic")),
        valid_mins=_int_nonneg(raw.get("valid_mins")),
        price_mins=_int_nonneg(raw.get("price_mins")),
        trade_mins=_int_nonneg(raw.get("trade_mins")),
        oi_mins=_int_nonneg(raw.get("oi_mins")),
        acc_mins=_int_nonneg(raw.get("acc_mins")),
        funding_mins=_int_nonneg(raw.get("funding_mins")),
    )


def bar15_to_dict(b: Bar15) -> dict[str, Any]:
    return {
        "tb": b.tb.isoformat(),
        "o": b.o,
        "h": b.h,
        "l": b.low,
        "c": b.c,
        "vol_usd": b.vol_usd,
        "acc": b.acc,
        "fr": b.fr,
        "oic": b.oic,
        "valid_mins": b.valid_mins,
        "price_mins": b.price_mins,
        "trade_mins": b.trade_mins,
        "oi_mins": b.oi_mins,
        "acc_mins": b.acc_mins,
        "funding_mins": b.funding_mins,
    }


def m1_from_mapping(raw: Mapping[str, Any]) -> MinuteRow:
    return MinuteRow(
        time=_as_utc(raw["time"]),
        price_open=_finite_pos(raw.get("price_open")),
        price_high=_finite_pos(raw.get("price_high")),
        price_low=_finite_pos(raw.get("price_low")),
        price_close=_finite_pos(raw.get("price_close")),
        oi_usd=_finite_pos(raw.get("oi_usd")),
        oi_status=str(raw["oi_status"]) if raw.get("oi_status") else None,
        account_ls_ratio=_finite_pos(raw.get("account_ls_ratio")),
        account_ls_status=(
            str(raw["account_ls_status"]) if raw.get("account_ls_status") else None
        ),
        funding_rate=_finite(raw.get("funding_rate")),
        funding_status=(
            str(raw["funding_status"]) if raw.get("funding_status") else None
        ),
        trade_status=str(raw["trade_status"]) if raw.get("trade_status") else None,
        volume_usd=_finite_nonneg(raw.get("volume_usd")),
        delta_usd=_finite(raw.get("delta_usd")),
        short_liq_usd=_finite_nonneg(raw.get("short_liq_usd")),
        liq_status=str(raw["liq_status"]) if raw.get("liq_status") else None,
    )


def m1_to_dict(r: MinuteRow) -> dict[str, Any]:
    return {
        "time": r.time.isoformat(),
        "price_open": r.price_open,
        "price_high": r.price_high,
        "price_low": r.price_low,
        "price_close": r.price_close,
        "oi_usd": r.oi_usd,
        "oi_status": r.oi_status or "",
        "account_ls_ratio": r.account_ls_ratio,
        "account_ls_status": r.account_ls_status or "",
        "funding_rate": r.funding_rate,
        "funding_status": r.funding_status or "",
        "trade_status": r.trade_status or "",
        "volume_usd": r.volume_usd,
        "delta_usd": r.delta_usd,
        "short_liq_usd": r.short_liq_usd,
        "liq_status": r.liq_status or "",
    }


def _bars15_cache_path(cache_dir: Path, symbol: str) -> Path:
    return cache_dir / "bars15" / f"{symbol.replace('/', '_')}.csv.gz"


def _m1_day_cache_path(cache_dir: Path, symbol: str, day_str: str) -> Path:
    return cache_dir / "m1" / f"{symbol.replace('/', '_')}_{day_str}.csv.gz"


def save_bars15_cache(cache_dir: Path, symbol: str, bars: Sequence[Bar15]) -> Path:
    path = _bars15_cache_path(cache_dir, symbol)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(BAR15_COLUMNS))
        w.writeheader()
        for b in sorted(bars, key=lambda x: x.tb):
            w.writerow(bar15_to_dict(b))
    return path


def load_bars15_cache(cache_dir: Path, symbol: str) -> list[Bar15]:
    path = _bars15_cache_path(cache_dir, symbol)
    with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
        return [bar15_from_mapping(row) for row in csv.DictReader(fh)]


def save_m1_day_cache(
    cache_dir: Path, symbol: str, day_str: str, rows: Sequence[MinuteRow]
) -> Path:
    path = _m1_day_cache_path(cache_dir, symbol, day_str)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(M1_COLUMNS))
        w.writeheader()
        for r in sorted(rows, key=lambda x: x.time):
            w.writerow(m1_to_dict(r))
    return path


def load_m1_day_cache(cache_dir: Path, symbol: str, day_str: str) -> list[MinuteRow]:
    path = _m1_day_cache_path(cache_dir, symbol, day_str)
    with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
        return [m1_from_mapping(row) for row in csv.DictReader(fh)]


def find_needed_m1_days(
    bars15: Sequence[Bar15],
    *,
    event_start: datetime = EVENT_START,
    event_end: datetime = EVENT_END,
) -> list[date]:
    """Identify minimal UTC dates needing 1m rows for R1/R2 detection + 72h outcomes."""
    idx15 = Bars15Index(bars15)
    cand_days: set[date] = set()
    for b in idx15.bars:
        if b.tb + BAR15 <= event_start or b.tb > event_end:
            continue
        if b.h is None:
            continue
        # Lossless R1 necessary check: h(tb) / min(l(tb-15m), l(tb-30m)) - 1 >= 3%
        b_m1 = idx15.by_tb.get(b.tb - BAR15)
        b_m2 = idx15.by_tb.get(b.tb - 2 * BAR15)
        lows = [x.low for x in (b_m1, b_m2) if x is not None and x.low is not None]
        r1_possible = bool(lows and (b.h / min(lows) - 1.0) >= PUSH_THRESHOLD)

        # Lossless R2 necessary check: h(tb) / c(tb-7d) - 1 > 30%
        b_7d = idx15.by_tb.get(b.tb - 7 * DAY) or idx15.by_tb.get(
            b.tb - 7 * DAY - BAR15
        )
        r2_possible = bool(
            b_7d is not None
            and b_7d.c is not None
            and (b.h / b_7d.c - 1.0) > R2_R7D_MIN
        )

        if r1_possible or r2_possible:
            d0 = b.tb.date()
            # Include prior day if candidate is within 60m of UTC midnight (S1/S4 60m)
            if b.tb.hour == 0:
                cand_days.add(d0 - timedelta(days=1))
            # Include candidate day + 3 following days for 72h outcome maturity
            for off in range(4):
                d_add = d0 + timedelta(days=off)
                d_utc = datetime(d_add.year, d_add.month, d_add.day, tzinfo=UTC)
                if d_utc < OUTCOME_END_UTC:
                    cand_days.add(d_add)
    return sorted(cand_days)


def _load_symbol_from_cache(
    cache_dir: Path,
    symbol: str,
    day_strs: Sequence[str],
) -> tuple[list[Bar15], list[MinuteRow]] | None:
    if not _bars15_cache_path(cache_dir, symbol).exists():
        return None
    sym_b15 = load_bars15_cache(cache_dir, symbol)
    sym_m1: list[MinuteRow] = []
    for d_str in day_strs:
        if _m1_day_cache_path(cache_dir, symbol, d_str).exists():
            sym_m1.extend(load_m1_day_cache(cache_dir, symbol, d_str))
    sym_m1.sort(key=lambda r: r.time)
    return sym_b15, sym_m1


async def iter_symbol_data(
    out_dir: Path,
    *,
    offline: bool = False,
    chunk_sleep: float = DEFAULT_SLEEP,
    symbols_filter: Sequence[str] | None = None,
) -> AsyncIterator[tuple[str, list[Bar15], list[MinuteRow]]]:
    """Yield one symbol's (bars15, m1) at a time from cache or read-only DB.

    Reuses existing cache files seamlessly (resuming partial runs) and avoids
    retaining more than one symbol's 1m frame in memory.
    """
    cache_dir = out_dir / "cache"
    sym_manifest = cache_dir / "symbols.json"
    m1_manifest = cache_dir / "m1_manifest.json"
    sym_filter_set = set(symbols_filter) if symbols_filter else None

    if sym_manifest.exists() and m1_manifest.exists():
        cached_syms: list[str] = json.loads(sym_manifest.read_text(encoding="utf-8"))
        m1_map: dict[str, list[str]] = json.loads(
            m1_manifest.read_text(encoding="utf-8")
        )
        target = sorted(
            s for s in cached_syms if not sym_filter_set or s in sym_filter_set
        )
        if target and all(
            s in m1_map
            and _bars15_cache_path(cache_dir, s).exists()
            and all(_m1_day_cache_path(cache_dir, s, d).exists() for d in m1_map[s])
            for s in target
        ):
            for s in target:
                loaded = _load_symbol_from_cache(cache_dir, s, m1_map[s])
                if loaded is not None:
                    yield s, loaded[0], loaded[1]
                del loaded
            return

    if offline:
        if not sym_manifest.exists():
            raise FileNotFoundError(
                f"Offline mode requested but cache missing: {sym_manifest}"
            )
        cached_syms = json.loads(sym_manifest.read_text(encoding="utf-8"))
        m1_map = (
            json.loads(m1_manifest.read_text(encoding="utf-8"))
            if m1_manifest.exists()
            else {}
        )
        target = sorted(
            s for s in cached_syms if not sym_filter_set or s in sym_filter_set
        )
        for s in target:
            loaded = _load_symbol_from_cache(cache_dir, s, m1_map.get(s, ()))
            if loaded is not None:
                yield s, loaded[0], loaded[1]
            del loaded
        return

    cache_dir.mkdir(parents=True, exist_ok=True)
    conn = await asyncpg.connect(_resolve_dsn())
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")

        bound_rows = await conn.fetch(
            DISCOVER_SYMBOL_BOUNDS_SQL, BARS15_EARLIEST_UTC, OUTCOME_END_UTC
        )
        bounds_by_sym: dict[str, tuple[datetime, datetime]] = {}
        symbols: list[str] = []
        for r in bound_rows:
            sym = str(r["symbol"])
            if sym in EXCLUDED_SYMBOLS:
                continue
            if sym_filter_set and sym not in sym_filter_set:
                continue
            symbols.append(sym)
            lo = max(BARS15_EARLIEST_UTC, _as_utc(r["first_hour"]).replace(hour=0))
            hi = min(OUTCOME_END_UTC, _as_utc(r["last_hour"]) + DAY)
            bounds_by_sym[sym] = (lo, hi)

        symbols.sort()
        if not symbols_filter:
            sym_manifest.write_text(json.dumps(symbols, indent=2), encoding="utf-8")

        m1_days_map: dict[str, list[str]] = (
            json.loads(m1_manifest.read_text(encoding="utf-8"))
            if m1_manifest.exists()
            else {}
        )

        # Process ONE symbol end-to-end: extract/resume cache -> yield -> release
        for sym in symbols:
            if _bars15_cache_path(cache_dir, sym).exists():
                sym_b15 = load_bars15_cache(cache_dir, sym)
            else:
                lo, hi = bounds_by_sym[sym]
                sym_b15 = []
                for c_start, c_end in _day_chunks(lo, hi):
                    rows = await conn.fetch(
                        EXTRACT_BARS15_CHUNK_SQL, sym, c_start, c_end
                    )
                    for row in rows:
                        sym_b15.append(bar15_from_mapping(dict(row)))
                    if chunk_sleep > 0:
                        await asyncio.sleep(chunk_sleep)
                save_bars15_cache(cache_dir, sym, sym_b15)

            needed_days = find_needed_m1_days(sym_b15)
            day_strs = [d.strftime("%Y%m%d") for d in needed_days]
            sym_m1: list[MinuteRow] = []
            for d, d_str in zip(needed_days, day_strs, strict=True):
                if _m1_day_cache_path(cache_dir, sym, d_str).exists():
                    sym_m1.extend(load_m1_day_cache(cache_dir, sym, d_str))
                else:
                    d_start = datetime(d.year, d.month, d.day, tzinfo=UTC)
                    d_end = d_start + DAY
                    rows_m = await conn.fetch(EXTRACT_1M_CHUNK_SQL, sym, d_start, d_end)
                    day_rows = [m1_from_mapping(dict(r)) for r in rows_m]
                    save_m1_day_cache(cache_dir, sym, d_str, day_rows)
                    sym_m1.extend(day_rows)
                    if chunk_sleep > 0:
                        await asyncio.sleep(chunk_sleep)
            sym_m1.sort(key=lambda r: r.time)
            m1_days_map[sym] = day_strs
            m1_manifest.write_text(json.dumps(m1_days_map, indent=2), encoding="utf-8")

            yield sym, sym_b15, sym_m1
            del sym_b15, sym_m1
    finally:
        await conn.close()


async def extract_or_load_data(
    out_dir: Path,
    *,
    offline: bool = False,
    chunk_sleep: float = DEFAULT_SLEEP,
    symbols_filter: Sequence[str] | None = None,
) -> tuple[dict[str, list[Bar15]], dict[str, list[MinuteRow]]]:
    """Load cached 15m + needed 1m frames into memory (small subsets / tests)."""
    bars15_out: dict[str, list[Bar15]] = {}
    m1_out: dict[str, list[MinuteRow]] = {}
    async for sym, sym_b15, sym_m1 in iter_symbol_data(
        out_dir,
        offline=offline,
        chunk_sleep=chunk_sleep,
        symbols_filter=symbols_filter,
    ):
        bars15_out[sym] = sym_b15
        m1_out[sym] = sym_m1
    return bars15_out, m1_out


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Decision 53 OKX R1/R2 replication (read-only + cached)."
    )
    parser.add_argument(
        "--out",
        required=True,
        help="Output dir for cache/, report.md, summary.json, events.csv, trades.csv",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Run strictly from cached csv.gz files in --out/cache without DB",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=DEFAULT_SLEEP,
        help="Sleep seconds between per-symbol per-day DB chunks (default 0.1)",
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="Optional comma-separated symbol subset",
    )
    parser.add_argument(
        "--bootstrap",
        type=int,
        default=DEFAULT_BOOTSTRAP,
        help="Day-clustered bootstrap sample count (default 2000)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help="Deterministic random seed (default 53)",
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
    acc = StudyAccumulator(
        n_bootstrap=int(args.bootstrap),
        seed=int(args.seed),
    )
    async for sym, sym_b15, sym_m1 in iter_symbol_data(
        out_dir,
        offline=bool(args.offline),
        chunk_sleep=float(args.sleep),
        symbols_filter=sym_filter,
    ):
        acc.add_symbol(sym, sym_b15, sym_m1)
        del sym_b15, sym_m1
        gc.collect()
    summary, events, trades, state_trades = acc.finalize()
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out_dir / "report.md").write_text(render_report_md(summary), encoding="utf-8")
    write_events_csv(out_dir / "events.csv", events)
    write_trades_csv(out_dir / "trades.csv", trades)
    write_state_trades_csv(out_dir / "trades_state.csv", state_trades)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run_cli(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
