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
import gzip
import json
import math
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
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
    trade_status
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
    l: float | None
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
    """Run primary 8h funding replication AND 4h funding sensitivity."""
    primary, events_8h, trades_8h = run_variant_on_data(
        bars15_by_symbol,
        m1_by_symbol,
        funding_interval_hours=8,
        event_start=event_start,
        event_end=event_end,
        n_bootstrap=n_bootstrap,
        seed=seed,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
    )
    sens_4h, _, _ = run_variant_on_data(
        bars15_by_symbol,
        m1_by_symbol,
        funding_interval_hours=4,
        event_start=event_start,
        event_end=event_end,
        n_bootstrap=n_bootstrap,
        seed=seed,
        min_acc_samples=min_acc_samples,
        min_p30_bars=min_p30_bars,
        min_dv24_mins=min_dv24_mins,
        min_dv7_windows=min_dv7_windows,
    )
    summary = {
        "study": "decision_53_okx_r1_r2_replication",
        "window_utc": {
            "event_start": event_start.isoformat(),
            "event_end": event_end.isoformat(),
            "split_mid": SPLIT_MID.isoformat(),
            "downtime_start": DOWNTIME_START.isoformat(),
            "downtime_end": DOWNTIME_END.isoformat(),
        },
        "parameters": {
            "fee_round_trip": FEE_ROUND_TRIP,
            "entry_delay_minutes": ENTRY_DELAY_MINS,
            "dedupe_hours": 24,
            "min_lookback_coverage": MIN_LOOKBACK_COVERAGE,
            "bootstrap_samples": n_bootstrap,
            "seed": seed,
            "primary_funding_interval_hours": 8,
            "sensitivity_funding_interval_hours": 4,
        },
        "funding_8h": primary,
        "funding_4h": sens_4h,
    }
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
    lines.append("## 1. 结论总览（主口径：8h 资金费周期，双边成本 0.30%，t+2m 开盘入场）")
    lines.append(
        "- **重要前提**：OKX 与币安覆盖相同数周（2026-11-09 → 12-21 UTC）及相同市场行情，属于**部分复现（非独立样本）**。"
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
                verd = "通过" if blk["passed"] else f"未通过({', '.join(blk['failed'])})"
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
    return "\n".join(lines)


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
        l=_finite_pos(raw.get("l")),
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
        "l": b.l,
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
        lows = [x.l for x in (b_m1, b_m2) if x is not None and x.l is not None]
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
            # Include prior day if candidate is within 30m of UTC midnight (for t-15m)
            if b.tb.hour == 0 and b.tb.minute < 30:
                cand_days.add(d0 - timedelta(days=1))
            # Include candidate day + 3 following days for 72h outcome maturity
            for off in range(4):
                d_add = d0 + timedelta(days=off)
                d_utc = datetime(d_add.year, d_add.month, d_add.day, tzinfo=UTC)
                if d_utc < OUTCOME_END_UTC:
                    cand_days.add(d_add)
    return sorted(cand_days)


async def extract_or_load_data(
    out_dir: Path,
    *,
    offline: bool = False,
    chunk_sleep: float = DEFAULT_SLEEP,
    symbols_filter: Sequence[str] | None = None,
) -> tuple[dict[str, list[Bar15]], dict[str, list[MinuteRow]]]:
    """Load cached 15m + needed 1m frames or extract read-only per symbol/day."""
    cache_dir = out_dir / "cache"
    sym_manifest = cache_dir / "symbols.json"
    m1_manifest = cache_dir / "m1_manifest.json"

    def _load_all_from_cache(syms: Sequence[str], m1_days_map: Mapping[str, list[str]]):
        b15_out: dict[str, list[Bar15]] = {}
        m1_out: dict[str, list[MinuteRow]] = {}
        for s in syms:
            if not _bars15_cache_path(cache_dir, s).exists():
                continue
            b15_out[s] = load_bars15_cache(cache_dir, s)
            sym_m1: list[MinuteRow] = []
            for d_str in m1_days_map.get(s, ()):
                if _m1_day_cache_path(cache_dir, s, d_str).exists():
                    sym_m1.extend(load_m1_day_cache(cache_dir, s, d_str))
            sym_m1.sort(key=lambda r: r.time)
            m1_out[s] = sym_m1
        return b15_out, m1_out

    if sym_manifest.exists() and m1_manifest.exists():
        cached_syms: list[str] = json.loads(sym_manifest.read_text(encoding="utf-8"))
        m1_map: dict[str, list[str]] = json.loads(
            m1_manifest.read_text(encoding="utf-8")
        )
        target = (
            [s for s in cached_syms if s in set(symbols_filter)]
            if symbols_filter
            else cached_syms
        )
        if target and all(
            _bars15_cache_path(cache_dir, s).exists()
            and all(
                _m1_day_cache_path(cache_dir, s, d).exists() for d in m1_map.get(s, ())
            )
            for s in target
        ):
            return _load_all_from_cache(target, m1_map)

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
        target = (
            [s for s in cached_syms if s in set(symbols_filter)]
            if symbols_filter
            else cached_syms
        )
        return _load_all_from_cache(target, m1_map)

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
            if symbols_filter and sym not in set(symbols_filter):
                continue
            symbols.append(sym)
            lo = max(BARS15_EARLIEST_UTC, _as_utc(r["first_hour"]).replace(hour=0))
            hi = min(OUTCOME_END_UTC, _as_utc(r["last_hour"]) + DAY)
            bounds_by_sym[sym] = (lo, hi)

        if not symbols_filter:
            sym_manifest.write_text(json.dumps(symbols, indent=2), encoding="utf-8")

        bars15_out: dict[str, list[Bar15]] = {}
        m1_days_map: dict[str, list[str]] = (
            json.loads(m1_manifest.read_text(encoding="utf-8"))
            if m1_manifest.exists()
            else {}
        )
        m1_out: dict[str, list[MinuteRow]] = {}

        # Stage 1: per-symbol per-day 15m bar extraction
        for sym in symbols:
            if _bars15_cache_path(cache_dir, sym).exists():
                bars15_out[sym] = load_bars15_cache(cache_dir, sym)
            else:
                lo, hi = bounds_by_sym[sym]
                sym_b15: list[Bar15] = []
                for c_start, c_end in _day_chunks(lo, hi):
                    rows = await conn.fetch(
                        EXTRACT_BARS15_CHUNK_SQL, sym, c_start, c_end
                    )
                    for row in rows:
                        sym_b15.append(bar15_from_mapping(dict(row)))
                    if chunk_sleep > 0:
                        await asyncio.sleep(chunk_sleep)
                save_bars15_cache(cache_dir, sym, sym_b15)
                bars15_out[sym] = sym_b15

            # Stage 2: per-symbol per-day 1m extraction ONLY for needed candidate days
            needed_days = find_needed_m1_days(bars15_out[sym])
            day_strs = [d.strftime("%Y%m%d") for d in needed_days]
            m1_days_map[sym] = day_strs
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
            m1_out[sym] = sym_m1

        m1_manifest.write_text(json.dumps(m1_days_map, indent=2), encoding="utf-8")
    finally:
        await conn.close()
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
    bars15_map, m1_map = await extract_or_load_data(
        out_dir,
        offline=bool(args.offline),
        chunk_sleep=float(args.sleep),
        symbols_filter=sym_filter,
    )
    summary, events, trades = run_study_on_data(
        bars15_map,
        m1_map,
        n_bootstrap=int(args.bootstrap),
        seed=int(args.seed),
    )
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out_dir / "report.md").write_text(render_report_md(summary), encoding="utf-8")
    write_events_csv(out_dir / "events.csv", events)
    write_trades_csv(out_dir / "trades.csv", trades)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run_cli(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
