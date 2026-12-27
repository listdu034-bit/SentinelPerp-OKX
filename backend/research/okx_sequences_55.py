"""Decision 55 (v2 FROZEN) Part C: All-coin 1-minute OKX atom sequence study.

OKX-only, read-only DB extraction into a dedicated cache directory
(``DIR/cache_55``) storing all ``MINUTE_COLUMNS`` per coin-day so older caches
stay valid. Processes ONE coin at a time end-to-end (memory < 600 MB):
1. Load/extract coin 1m rows -> compute causal atoms via ``okx_atoms.py`` ->
   optionally write ``DIR/atoms/{symbol}.csv.gz``.
2. Accumulate same-day 24h-return-bucket base rates and deduped (1/coin/24h)
   sequence completion outcomes (4h primary net vs base after 0.30% cost,
   ``open(t+2m)`` primary + ``open(t+6m)`` sensitivity, 1h/24h diagnostics).
3. Simulate post-entry 1m tracking for 2 pre-registered exhaustion sequences
   against Doc-54 controls (trail15, bracket +10/-5/24h, safety stop, and
   price-only state machine).
4. Drop the coin's 1m frame and atoms immediately before the next coin.

Statistical protocol (v2 FROZEN):
- Candidate universe (Part-C atoms only — NO liquidations, NO top_position_ls):
  * 18 singles + 306 ordered pairs (W in {15, 60} min)
  * 10 pre-registered domain triples (W in {15, 60} min)
  * Long and short directions evaluated
- Train (2026-11-09..12-04): min n>=30, coins>=15, days>=10; day-block
  bootstrap p-value + BH FDR q <= 0.10; carry <= 5 top sequences to holdout.
- Holdout (2026-12-08..12-21, after 72h embargo): Holm-Bonferroni p < 0.05,
  n>=15 on >=5 days, dv7 >= $1M subset > 0, drop-best-day > 0,
  drop-best-coin > 0.

Usage:
    python -m backend.research.okx_sequences_55 --out /tmp/seq55 [--offline]
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import gc
import gzip
import json
import math
import os
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from random import Random
from typing import Any

import asyncpg

from backend.library.okx_atoms import (
    DOWNTIME_END,
    DOWNTIME_START,
    EXCLUDED_SYMBOLS,
    MINUTE,
    MINUTE_COLUMNS,
    PART_C_ATOM_NAMES,
    UTC,
    Atom,
    compute_atoms,
)
from backend.research.okx_rules_52 import (
    DAY,
    STATEMENT_TIMEOUT_MS,
    _as_utc,
    _finite_nonneg,
    _finite_pos,
    _resolve_dsn,
    day_clustered_bootstrap_ci,
)

# ---------------------------------------------------------------------------
# Frozen Decision 55 v2 Part C constants
# ---------------------------------------------------------------------------

EXTRACT_START_UTC = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
EXTRACT_END_UTC = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)

TRAIN_START = datetime(2026, 11, 9, 0, 0, tzinfo=UTC)
TRAIN_END = datetime(2026, 12, 5, 0, 0, tzinfo=UTC)
HOLDOUT_START = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
HOLDOUT_END = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)

CACHE_DIR_NAME = "cache_55"
FEE_ROUND_TRIP = 0.003
ENTRY_DELAY_PRIMARY = 2
ENTRY_DELAY_SENS = 6
HORIZON_1H_MINS = 60
HORIZON_4H_MINS = 240
HORIZON_24H_MINS = 1440
HORIZON_72H_MINS = 4320
DEDUPE_MINS = 1440
LIQ_1M_USD = 1_000_000.0
FFILL_PRICE_MINS = 5

SEQ_WINDOWS: tuple[int, ...] = (15, 60)
DIRECTIONS: tuple[str, ...] = ("long", "short")

# Train & holdout statistical gates (v2 FROZEN)
TRAIN_MIN_N = 30
TRAIN_MIN_COINS = 15
TRAIN_MIN_DAYS = 10
TRAIN_BH_Q_MAX = 0.10
MAX_CARRY_TO_HOLDOUT = 5

HOLDOUT_HOLM_P_MAX = 0.05
HOLDOUT_MIN_N = 15
HOLDOUT_MIN_DAYS = 5

DEFAULT_BOOTSTRAP = 2000
TRAIN_BOOT_STAGE2 = 50_000
TRAIN_BOOT_REFINE_LE_ZERO = 10
DEFAULT_SEED = 55
DEFAULT_SLEEP = 0.1

# Safety stop & control parameters (aligned with Doc 54)
SAFETY_SL_PCT = 0.05
SAFETY_TRAIL_PCT = 0.20
FIXED_TRAIL_PCT = 0.15
BRACKET_TP_PCT = 0.10
BRACKET_SL_PCT = 0.05
EXH_WINDOW_MINS = 30

# <= 10 pre-registered domain triples (Part-C atoms ONLY, strict A -> B -> C order)
PRE_REGISTERED_TRIPLES: tuple[tuple[str, tuple[str, str, str], str], ...] = (
    # T1: Volume surge -> fresh OI build -> price breakout (accumulation ignition)
    (
        "T01_VOL_OI_PXUP",
        ("VOL_SURGE_15M", "OI_BUILD_15M", "PX_UP_15M"),
        "放量启动 -> 持仓增加 -> 价格突破",
    ),
    # T2: Short OI unwind -> aggressive taker buy -> price surge (squeeze ignition)
    (
        "T02_UNWIND_BUY_PXUP",
        ("OI_UNWIND_15M", "TAKER_BUY_15M", "PX_UP_15M"),
        "空头减仓 -> 主动买盘 -> 逼空拉升",
    ),
    # T3: Extreme neg funding -> retail piling short -> upward ignition
    (
        "T03_NEGFR_LSDROP_PXUP",
        ("FUND_NEG_EXTREME", "ACC_LS_DROP_60M", "PX_UP_15M"),
        "极端负资金费 -> 散户偏空 -> 向上点火",
    ),
    # T4: Retail shorting -> leveraged OI build -> taker buy confirmation
    (
        "T04_LSDROP_OI_BUY",
        ("ACC_LS_DROP_60M", "OI_BUILD_15M", "TAKER_BUY_15M"),
        "散户偏空 -> 杠杆蓄力 -> 主动买盘确认",
    ),
    # T5: Perp discount -> resting bid imbalance -> upward rebound
    (
        "T05_DISC_BID_PXUP",
        ("BASIS_DISC_15M", "OBI_BID_15M", "PX_UP_15M"),
        "合约贴水 -> 买盘挂单托底 -> 价格反弹",
    ),
    # T6: 24h high -> retail chasing long -> aggressive taker sell (blow-off top)
    (
        "T06_HIGH24_LSRISE_SELL",
        ("PX_HIGH_24H", "ACC_LS_RISE_60M", "TAKER_SELL_15M"),
        "24h新高 -> 散户追多 -> 主动抛压见顶",
    ),
    # T7: Rapid push -> extreme positive funding -> leverage unwind reversal
    (
        "T07_PXUP_POSFR_UNWIND",
        ("PX_UP_15M", "FUND_POS_EXTREME", "OI_UNWIND_15M"),
        "急涨拉升 -> 极端正资金费 -> 杠杆撤离",
    ),
    # T8: 24h high -> book liquidity stress -> downside breakdown failure
    (
        "T08_HIGH24_STRESS_PXDN",
        ("PX_HIGH_24H", "BOOK_STRESS_15M", "PX_DN_15M"),
        "24h新高 -> 盘口承压变薄 -> 跌破回落",
    ),
    # T9: Volume spike -> aggressive taker sell -> downside cascade
    (
        "T09_VOL_SELL_PXDN",
        ("VOL_SURGE_15M", "TAKER_SELL_15M", "PX_DN_15M"),
        "放量异常 -> 主动砸盘 -> 急速下跌",
    ),
    # T10: OI build -> ask-heavy orderbook -> downside flush
    (
        "T10_OI_ASK_PXDN",
        ("OI_BUILD_15M", "OBI_ASK_15M", "PX_DN_15M"),
        "杠杆堆积 -> 卖盘压顶 -> 向下洗盘",
    ),
)

# <= 2 pre-registered 1m post-entry exhaustion sequences (Part-C atoms only)
PRE_REGISTERED_EXHAUSTION: tuple[tuple[str, tuple[str, str], str], ...] = (
    (
        "EXH_1_HIGH_SELL",
        ("PX_HIGH_24H", "TAKER_SELL_15M"),
        "24h新高后 30m 内出现主动砸盘",
    ),
    (
        "EXH_2_UNWIND_DN",
        ("OI_UNWIND_15M", "PX_DN_15M"),
        "持仓骤降后 30m 内出现 15m 下破",
    ),
)

for _tid, _tri, _ in PRE_REGISTERED_TRIPLES:
    assert all(a in PART_C_ATOM_NAMES for a in _tri), f"Non-Part-C atom in {_tid}"
for _eid, _exh, _ in PRE_REGISTERED_EXHAUSTION:
    assert all(a in PART_C_ATOM_NAMES for a in _exh), f"Non-Part-C atom in {_eid}"

# Read-only DB SQL (explicit symbol + UTC bounds, is_final = true; NO full GROUP BY)
DISCOVER_SYMBOLS_LAST_DAY_SQL = """
SELECT DISTINCT symbol
FROM public.market_features_1m
WHERE is_final = true
  AND time >= $1::timestamptz
  AND time < $2::timestamptz
ORDER BY symbol
"""

SYMBOL_BOUNDS_SQL = """
SELECT
    min(time) AS first_time,
    max(time) AS last_time
FROM public.market_features_1m
WHERE symbol = $1
  AND is_final = true
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
"""

_COL_LIST_SQL = ",\n    ".join(MINUTE_COLUMNS)
EXTRACT_M1_FULL_CHUNK_SQL = f"""
SELECT
    {_COL_LIST_SQL}
FROM public.market_features_1m
WHERE symbol = $1
  AND is_final = true
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
ORDER BY time
"""


# ---------------------------------------------------------------------------
# Compact per-event / per-trade records
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class SeqEvent:
    """Compact outcome record for one deduped sequence completion."""

    seq_id: str
    symbol: str
    t: datetime
    day_utc: str
    split: str  # "train" | "holdout"
    bucket: str
    ret_4h_raw: float  # open(t+2m) -> close(t+2m+4h) raw price return
    ret_4h_6m_raw: float | None  # open(t+6m) -> close(t+6m+4h) raw price return
    ret_1h_raw: float | None
    ret_24h_raw: float | None
    max_up_4h: float | None
    max_dn_4h: float | None
    liq_1m: bool
    dv7_usd: float | None


@dataclass(slots=True)
class ExhaustionTrade:
    """Compact post-entry 1m exit tracking record (vs Doc-54 controls)."""

    exh_id: str
    symbol: str
    t: datetime
    day_utc: str
    split: str
    exit_reason: str
    hold_minutes: int
    exh_net_2m: float
    exh_net_6m: float | None
    ctrl_a_trail15: float
    ctrl_b_bracket: float
    ctrl_c_safety: float
    ctrl_d2_price_only: float
    ctrl_a_trail15_6m: float | None
    ctrl_b_bracket_6m: float | None
    ctrl_c_safety_6m: float | None
    ctrl_d2_price_only_6m: float | None
    liq_1m: bool


def interval_crosses_downtime(start_t: datetime, end_t: datetime) -> bool:
    return start_t < DOWNTIME_END and end_t > DOWNTIME_START


def classify_ret_bucket(ret24: float | None) -> str:
    if ret24 is None or not math.isfinite(ret24):
        return "unknown"
    if ret24 <= -0.05:
        return "dn_big"
    if ret24 <= -0.01:
        return "dn_mild"
    if ret24 < 0.01:
        return "flat"
    if ret24 < 0.05:
        return "up_mild"
    return "up_big"


def classify_split(t: datetime) -> str | None:
    if TRAIN_START <= t < TRAIN_END:
        return "train"
    if HOLDOUT_START <= t < HOLDOUT_END:
        return "holdout"
    return None


# ---------------------------------------------------------------------------
# Candidate specification & fast per-coin sequence matcher
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SeqSpec:
    seq_id: str
    atoms: tuple[str, ...]
    window_mins: int
    kind: str  # "single" | "pair" | "triple"
    note_zh: str


def build_candidate_specs() -> list[SeqSpec]:
    """Build exact v2 FROZEN Part-C sequence universe (18 + 306*2 + 10*2 = 650)."""
    specs: list[SeqSpec] = []
    for a in PART_C_ATOM_NAMES:
        specs.append(
            SeqSpec(
                seq_id=f"S:{a}",
                atoms=(a,),
                window_mins=0,
                kind="single",
                note_zh=a,
            )
        )
    for w in SEQ_WINDOWS:
        for a in PART_C_ATOM_NAMES:
            for b in PART_C_ATOM_NAMES:
                if a == b:
                    continue
                specs.append(
                    SeqSpec(
                        seq_id=f"P{w}:{a}->{b}",
                        atoms=(a, b),
                        window_mins=w,
                        kind="pair",
                        note_zh=f"{a} -> {b} ({w}m)",
                    )
                )
    for w in SEQ_WINDOWS:
        for tid, tri, desc in PRE_REGISTERED_TRIPLES:
            specs.append(
                SeqSpec(
                    seq_id=f"{tid}_W{w}",
                    atoms=tri,
                    window_mins=w,
                    kind="triple",
                    note_zh=f"{desc} ({w}m)",
                )
            )
    return specs


def match_sequences_for_symbol(
    atoms: Sequence[Atom],
    *,
    dedupe_mins: int = DEDUPE_MINS,
) -> list[tuple[str, datetime]]:
    """Find deduped (1/coin/24h per sequence) Part-C sequence completions in one pass.

    Strictly causal & strictly ordered in time:
    - Single ``(A,)``: fires at ``t_A``.
    - Pair ``(A, B)`` within ``W``: fires at ``t_B`` iff ``0 < t_B - t_A <= W``.
    - Triple ``(A, B, C)`` within ``W``: fires at ``t_C`` iff there exist
      ``t_A < t_B < t_C`` with ``t_C - t_A <= W``.
    """
    part_c_atoms = [a for a in atoms if a.part_c]
    if not part_c_atoms:
        return []

    dedupe_span = timedelta(minutes=dedupe_mins)
    max_w = timedelta(minutes=max(SEQ_WINDOWS))
    last_emit: dict[str, datetime] = {}
    out: list[tuple[str, datetime]] = []

    # Pre-index triples by last atom C: C -> list[(tid, A, B)]
    triples_by_c: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for tid, (a_n, b_n, c_n), _ in PRE_REGISTERED_TRIPLES:
        triples_by_c[c_n].append((tid, a_n, b_n))

    # Recent timestamps per atom name (within max_w = 60m)
    recent: dict[str, deque[datetime]] = defaultdict(deque)
    # Pair completion timestamps for triple intermediates: (A, B) -> deque[(t_A, t_B)]
    needed_ab: set[tuple[str, str]] = {
        (a_n, b_n) for _, (a_n, b_n, _), _ in PRE_REGISTERED_TRIPLES
    }
    ab_by_b: dict[str, list[str]] = defaultdict(list)
    for a_n, b_n in needed_ab:
        ab_by_b[b_n].append(a_n)
    recent_ab: dict[tuple[str, str], deque[tuple[datetime, datetime]]] = defaultdict(
        deque
    )

    def _record(seq_id: str, ts: datetime) -> None:
        if dedupe_mins > 0:
            prev = last_emit.get(seq_id)
            if prev is not None and (ts - prev) < dedupe_span:
                return
            last_emit[seq_id] = ts
        out.append((seq_id, ts))

    # Group atoms by minute so same-minute atoms do NOT trigger strictly-ordered pairs
    idx = 0
    n_tot = len(part_c_atoms)
    while idx < n_tot:
        t = part_c_atoms[idx].t
        batch: list[str] = []
        while idx < n_tot and part_c_atoms[idx].t == t:
            batch.append(part_c_atoms[idx].name)
            idx += 1

        cutoff = t - max_w
        # Prune old timestamps before evaluating completions at minute t
        for dq in recent.values():
            while dq and dq[0] < cutoff:
                dq.popleft()
        for dq_ab in recent_ab.values():
            while dq_ab and dq_ab[0][0] < cutoff:
                dq_ab.popleft()

        # 1) Singles, pairs & triples completing at minute t (strictly t_prev < t)
        for name in batch:
            _record(f"S:{name}", t)

            for prev_name, dq in recent.items():
                if prev_name == name or not dq:
                    continue
                dt_mins = (t - dq[-1]).total_seconds() / 60.0
                if dt_mins <= 0.0:
                    continue
                for w in SEQ_WINDOWS:
                    if dt_mins <= w:
                        _record(f"P{w}:{prev_name}->{name}", t)

            for tid, a_n, b_n in triples_by_c.get(name, ()):
                dq_ab = recent_ab.get((a_n, b_n))
                if not dq_ab:
                    continue
                # Find latest t_A among recorded (t_A, t_B) with t_B < t
                best_ta: datetime | None = None
                for t_a, t_b in dq_ab:
                    if t_b < t and (best_ta is None or t_a > best_ta):
                        best_ta = t_a
                if best_ta is not None:
                    span_m = (t - best_ta).total_seconds() / 60.0
                    for w in SEQ_WINDOWS:
                        if 0.0 < span_m <= w:
                            _record(f"{tid}_W{w}", t)

        # 2) Update recent buffers AFTER minute t (strictly causal t_prev < t)
        for name in batch:
            for a_n in ab_by_b.get(name, ()):
                dq_a = recent.get(a_n)
                if dq_a:
                    # Latest t_A < t is optimal for satisfying t_C - t_A <= W
                    t_a_latest = dq_a[-1]
                    if t_a_latest < t:
                        recent_ab[(a_n, name)].append((t_a_latest, t))
        for name in batch:
            recent[name].append(t)

    return out


# ---------------------------------------------------------------------------
# Price helpers, 4h forward evaluation & post-entry 1m exhaustion simulation
# ---------------------------------------------------------------------------


def _row_open(row: Mapping[str, Any] | None) -> float | None:
    if row is None:
        return None
    op = _finite_pos(row.get("price_open"))
    return op if op is not None else _finite_pos(row.get("price_close"))


def _horizon_close(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    target_t: datetime,
) -> float | None:
    for back in range(FFILL_PRICE_MINS + 1):
        row = row_by_ts.get(target_t - back * MINUTE)
        if row is not None:
            c = _finite_pos(row.get("price_close"))
            if c is not None:
                return c
    return None


def _forward_ret(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
    horizon_mins: int,
) -> float | None:
    if interval_crosses_downtime(entry_t, entry_t + horizon_mins * MINUTE):
        return None
    entry = _row_open(row_by_ts.get(entry_t))
    if entry is None:
        return None
    end_c = _horizon_close(row_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None
    return end_c / entry - 1.0


def _forward_4h_extremes(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
) -> tuple[float | None, float | None]:
    entry = _row_open(row_by_ts.get(entry_t))
    if entry is None:
        return None, None
    hi_max: float | None = None
    lo_min: float | None = None
    for k in range(HORIZON_4H_MINS):
        r = row_by_ts.get(entry_t + k * MINUTE)
        if r is None:
            continue
        h = _finite_pos(r.get("price_high")) or _finite_pos(r.get("price_close"))
        low = _finite_pos(r.get("price_low")) or _finite_pos(r.get("price_close"))
        if h is not None and (hi_max is None or h > hi_max):
            hi_max = h
        if low is not None and (lo_min is None or low < lo_min):
            lo_min = low
    up = (hi_max / entry - 1.0) if hi_max is not None else None
    dn = (lo_min / entry - 1.0) if lo_min is not None else None
    return up, dn


def _build_dv7_by_day(rows: Sequence[Mapping[str, Any]]) -> dict[str, float | None]:
    """Causal trailing 7-day average daily USD volume per UTC date."""
    daily_vol: dict[str, float] = defaultdict(float)
    daily_valid: dict[str, int] = defaultdict(int)
    for r in rows:
        t = _as_utc(r["time"])
        if DOWNTIME_START <= t < DOWNTIME_END:
            continue
        ts_st = r.get("trade_status")
        if ts_st in ("VALID", "ZERO"):
            d = t.strftime("%Y-%m-%d")
            v = _finite_nonneg(r.get("volume_usd")) or 0.0
            daily_vol[d] += v
            daily_valid[d] += 1
    all_days = sorted(daily_vol)
    out: dict[str, float | None] = {}
    for d_str in all_days:
        d_dt = datetime.strptime(d_str, "%Y-%m-%d").replace(tzinfo=UTC)
        vols: list[float] = []
        for back in range(1, 8):
            prev_d = (d_dt - back * DAY).strftime("%Y-%m-%d")
            if daily_valid.get(prev_d, 0) >= int(0.8 * 1440):
                vols.append(daily_vol[prev_d])
        out[d_str] = (sum(vols) / len(vols)) if len(vols) >= 3 else None
    return out


def _sim_fixed_trail(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
    *,
    trail_pct: float,
    horizon_mins: int = HORIZON_72H_MINS,
) -> float | None:
    entry = _row_open(row_by_ts.get(entry_t))
    if entry is None:
        return None
    peak = entry
    last_c: float | None = entry
    miss = 0
    for k in range(horizon_mins):
        r = row_by_ts.get(entry_t + k * MINUTE)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = (_finite_pos(r.get("price_high")) if r is not None else None) or last_c
        l_eff = (_finite_pos(r.get("price_low")) if r is not None else None) or last_c
        stop_px = peak * (1.0 - trail_pct)
        if l_eff is not None and l_eff <= stop_px:
            op = _row_open(r)
            exec_px = min(stop_px, op) if op is not None else stop_px
            return exec_px / entry - 1.0 - FEE_ROUND_TRIP
        if h_eff is not None and h_eff > peak:
            peak = h_eff
    end_c = _horizon_close(row_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    return None if end_c is None else (end_c / entry - 1.0 - FEE_ROUND_TRIP)


def _sim_bracket(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
) -> float | None:
    entry = _row_open(row_by_ts.get(entry_t))
    if entry is None:
        return None
    tp_px = entry * (1.0 + BRACKET_TP_PCT)
    sl_px = entry * (1.0 - BRACKET_SL_PCT)
    for k in range(HORIZON_24H_MINS):
        r = row_by_ts.get(entry_t + k * MINUTE)
        if r is None:
            continue
        h = _finite_pos(r.get("price_high")) or _finite_pos(r.get("price_close"))
        low = _finite_pos(r.get("price_low")) or _finite_pos(r.get("price_close"))
        if low is not None and low <= sl_px:
            return -BRACKET_SL_PCT - FEE_ROUND_TRIP
        if h is not None and h >= tp_px:
            return BRACKET_TP_PCT - FEE_ROUND_TRIP
    end_c = _horizon_close(row_by_ts, entry_t + (HORIZON_24H_MINS - 1) * MINUTE)
    return None if end_c is None else (end_c / entry - 1.0 - FEE_ROUND_TRIP)


def _sim_safety_or_exit(
    row_by_ts: Mapping[datetime, Mapping[str, Any]],
    entry_t: datetime,
    *,
    exit_signal_times: set[datetime] | None = None,
    price_only: bool = False,
    exit_delay_mins: int = ENTRY_DELAY_PRIMARY,
    horizon_mins: int = HORIZON_72H_MINS,
) -> tuple[float, str, int] | None:
    """1m safety stop (-5% SL, -20% trail, 72h) + optional 1m sequence or price-only."""
    entry = _row_open(row_by_ts.get(entry_t))
    if entry is None:
        return None
    sl5_px = entry * (1.0 - SAFETY_SL_PCT)
    peak = entry
    last_c: float | None = entry
    miss = 0
    s2_seen = False
    pending_fill_t: datetime | None = None
    pending_reason: str | None = None

    for k in range(horizon_mins):
        bar_t = entry_t + k * MINUTE
        r = row_by_ts.get(bar_t)
        c = _finite_pos(r.get("price_close")) if r is not None else None
        if c is not None:
            last_c = c
            miss = 0
        else:
            miss += 1
            if miss > FFILL_PRICE_MINS:
                last_c = None
        h_eff = (_finite_pos(r.get("price_high")) if r is not None else None) or last_c
        l_eff = (_finite_pos(r.get("price_low")) if r is not None else None) or last_c

        trail20_px = peak * (1.0 - SAFETY_TRAIL_PCT)
        stop_px = max(sl5_px, trail20_px)
        stop_reason = "safety_trail20" if trail20_px > sl5_px else "safety_sl5"

        # 1) Pending exit fill (safety stop on open gap checked BEFORE crediting exit!)
        if pending_fill_t is not None and bar_t >= pending_fill_t:
            op = _row_open(r)
            fill_px = op if op is not None else last_c
            if fill_px is not None:
                if fill_px <= stop_px:
                    return fill_px / entry - 1.0 - FEE_ROUND_TRIP, stop_reason, k
                assert pending_reason is not None
                return fill_px / entry - 1.0 - FEE_ROUND_TRIP, pending_reason, k

        # 2) 1m safety stop ALWAYS checked first on every 1m bar (gap fills at min)
        if l_eff is not None and l_eff <= stop_px:
            op = _row_open(r)
            exec_px = min(stop_px, op) if op is not None else stop_px
            return exec_px / entry - 1.0 - FEE_ROUND_TRIP, stop_reason, k

        if h_eff is not None and h_eff > peak:
            peak = h_eff

        # 3) 1m exhaustion sequence trigger (strictly after entry)
        if (
            exit_signal_times is not None
            and k > 0
            and pending_fill_t is None
            and bar_t in exit_signal_times
        ):
            pending_fill_t = bar_t + exit_delay_mins * MINUTE
            pending_reason = "exh_exit"
            continue

        # 4) Doc-54 price-only control (5m marks: S2 +3%/30m, S3 -3%/30m, S4 -3%/60m)
        if (
            price_only
            and k > 0
            and k % 5 == 0
            and pending_fill_t is None
            and c is not None
        ):
            r30 = row_by_ts.get(bar_t - 30 * MINUTE)
            r60 = row_by_ts.get(bar_t - 60 * MINUTE)
            c30 = _finite_pos(r30.get("price_close")) if r30 is not None else None
            c60 = _finite_pos(r60.get("price_close")) if r60 is not None else None
            px30 = (c / c30 - 1.0) if (c30 is not None and c30 > 0.0) else None
            px60 = (c / c60 - 1.0) if (c60 is not None and c60 > 0.0) else None
            if s2_seen and px30 is not None and px30 <= -0.03:
                pending_fill_t = bar_t + exit_delay_mins * MINUTE
                pending_reason = "d2_s3"
            elif px60 is not None and px60 <= -0.03:
                pending_fill_t = bar_t + exit_delay_mins * MINUTE
                pending_reason = "d2_s4"
            elif px30 is not None and px30 >= 0.03:
                s2_seen = True

    end_c = _horizon_close(row_by_ts, entry_t + (horizon_mins - 1) * MINUTE)
    if end_c is None:
        return None
    return end_c / entry - 1.0 - FEE_ROUND_TRIP, "safety_72h", horizon_mins


def _find_exhaustion_times(
    atoms: Sequence[Atom],
) -> dict[str, set[datetime]]:
    """Find 1-minute completion times for the 2 pre-registered exhaustion sequences."""
    part_c = [a for a in atoms if a.part_c]
    out: dict[str, set[datetime]] = {
        eid: set() for eid, _, _ in PRE_REGISTERED_EXHAUSTION
    }
    if not part_c:
        return out
    win = timedelta(minutes=EXH_WINDOW_MINS)
    needed_first = {a for _, (a, _), _ in PRE_REGISTERED_EXHAUSTION}
    by_second: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for eid, (a_n, b_n), _ in PRE_REGISTERED_EXHAUSTION:
        by_second[b_n].append((eid, a_n))
    last_seen: dict[str, datetime] = {}

    idx = 0
    n_tot = len(part_c)
    while idx < n_tot:
        t = part_c[idx].t
        batch: list[str] = []
        while idx < n_tot and part_c[idx].t == t:
            batch.append(part_c[idx].name)
            idx += 1
        for name in batch:
            for eid, first_name in by_second.get(name, ()):
                t_first = last_seen.get(first_name)
                if t_first is not None and MINUTE <= (t - t_first) <= win:
                    out[eid].add(t)
        for name in batch:
            if name in needed_first:
                last_seen[name] = t
    return out


# ---------------------------------------------------------------------------
# Statistical helpers: day-block bootstrap, BH FDR, Holm-Bonferroni
# ---------------------------------------------------------------------------


def _day_block_bootstrap_stats(
    by_day: Mapping[str, Sequence[float]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
) -> tuple[float, list[float | None], int]:
    """Return ``(one_sided_p, ci95, le_zero_count)`` via day-block bootstrap."""
    days = sorted(d for d, vals in by_day.items() if vals)
    if not days:
        return 1.0, [None, None], n_bootstrap
    rng = Random(seed)
    n_days = len(days)
    day_sums = [sum(by_day[d]) for d in days]
    day_cnts = [len(by_day[d]) for d in days]
    b_cnt = max(1, n_bootstrap)
    means: list[float] = []
    le_zero = 0
    for _ in range(b_cnt):
        tot = 0.0
        cnt = 0
        for _ in range(n_days):
            idx = rng.randrange(n_days)
            tot += day_sums[idx]
            cnt += day_cnts[idx]
        m = tot / cnt if cnt > 0 else 0.0
        means.append(m)
        if m <= 0.0:
            le_zero += 1
    means.sort()
    lo_i = max(0, min(b_cnt - 1, int(0.025 * (b_cnt - 1))))
    hi_i = max(0, min(b_cnt - 1, int(0.975 * (b_cnt - 1))))
    p_val = (1.0 + le_zero) / (b_cnt + 1.0)
    return round(p_val, 8), [round(means[lo_i], 6), round(means[hi_i], 6)], le_zero


def day_block_bootstrap_one_sided_p(
    by_day: Mapping[str, Sequence[float]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
) -> tuple[float, list[float | None]]:
    """Day-clustered bootstrap CI and conservative one-sided p-value for mean > 0."""
    p_val, ci95, _ = _day_block_bootstrap_stats(
        by_day, n_bootstrap=n_bootstrap, seed=seed
    )
    return p_val, ci95


def benjamini_hochberg(p_values: Sequence[float]) -> list[float]:
    """Benjamini-Hochberg step-up adjusted q-values."""
    m = len(p_values)
    if m == 0:
        return []
    order = sorted(range(m), key=lambda i: p_values[i])
    q_adj = [1.0] * m
    running = 1.0
    for rank_rev in range(m - 1, -1, -1):
        idx = order[rank_rev]
        rank = rank_rev + 1
        val = min(running, p_values[idx] * m / rank)
        running = min(1.0, val)
        q_adj[idx] = round(running, 6)
    return q_adj


def holm_bonferroni(p_values: Sequence[float]) -> list[float]:
    """Holm-Bonferroni step-down adjusted p-values."""
    m = len(p_values)
    if m == 0:
        return []
    order = sorted(range(m), key=lambda i: p_values[i])
    p_adj = [1.0] * m
    running = 0.0
    for rank, idx in enumerate(order):
        val = max(running, p_values[idx] * (m - rank))
        running = min(1.0, val)
        p_adj[idx] = round(running, 6)
    return p_adj


def _drop_best_group_mean(groups: Mapping[str, Sequence[float]]) -> float | None:
    """Worst leave-one-group-out mean across all non-empty groups (day or coin)."""
    non_empty = {k: list(v) for k, v in groups.items() if v}
    if len(non_empty) <= 1:
        return None
    total_sum = sum(sum(v) for v in non_empty.values())
    total_cnt = sum(len(v) for v in non_empty.values())
    worst: float | None = None
    for vals in non_empty.values():
        rem_cnt = total_cnt - len(vals)
        if rem_cnt <= 0:
            continue
        m = (total_sum - sum(vals)) / rem_cnt
        if worst is None or m < worst:
            worst = m
    return round(worst, 6) if worst is not None else None


# ---------------------------------------------------------------------------
# Atomic file helpers & streaming per-symbol accumulator (peak memory < 600 MB)
# ---------------------------------------------------------------------------


def _tmp_path_for(path: Path) -> Path:
    return path.with_name(f".{path.name}.{os.getpid()}.tmp")


def _atomic_write_text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path_for(path)
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)
    return path


def write_atoms_csv_gz(path: Path, atoms: Sequence[Atom]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path_for(path)
    fields = [
        "symbol",
        "t",
        "name",
        "family",
        "direction",
        "strength",
        "part_c",
        "values_json",
    ]
    with gzip.open(tmp, "wt", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for a in atoms:
            w.writerow(
                {
                    "symbol": a.symbol,
                    "t": a.t.isoformat(),
                    "name": a.name,
                    "family": a.family,
                    "direction": a.direction,
                    "strength": f"{a.strength:.6f}",
                    "part_c": int(a.part_c),
                    "values_json": json.dumps(a.values, sort_keys=True),
                }
            )
    os.replace(tmp, path)
    return path


class SequenceStudyAccumulator:
    """Per-coin streaming accumulator for Decision 55 v2 Part C."""

    def __init__(
        self,
        *,
        n_bootstrap: int = DEFAULT_BOOTSTRAP,
        train_refine_bootstrap: int = TRAIN_BOOT_STAGE2,
        seed: int = DEFAULT_SEED,
        atoms_out_dir: Path | None = None,
    ) -> None:
        self.n_bootstrap = n_bootstrap
        self.train_refine_bootstrap = max(n_bootstrap, train_refine_bootstrap)
        self.seed = seed
        self.atoms_out_dir = atoms_out_dir
        self.specs = build_candidate_specs()
        self.spec_by_id = {s.seq_id: s for s in self.specs}

        self.symbols_count = 0
        self.excluded_symbols = 0
        self.total_atoms = 0
        self.part_c_atoms = 0

        # Same-day return-bucket base rates: (day_utc, bucket) -> [sum_4h, cnt_4h]
        self._base_4h: dict[tuple[str, str], list[float]] = defaultdict(
            lambda: [0.0, 0.0]
        )
        self._base_4h_day: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0])

        # Compact per-sequence completion events
        self._seq_events: dict[str, list[SeqEvent]] = defaultdict(list)

        # Compact post-entry 1m exhaustion trade records
        self._exh_trades: dict[str, list[ExhaustionTrade]] = defaultdict(list)

    def record_excluded(self) -> None:
        self.excluded_symbols += 1

    def add_symbol(self, symbol: str, rows: Sequence[Mapping[str, Any]]) -> None:
        """Process one symbol end-to-end and drop its 1m rows upon return."""
        if symbol in EXCLUDED_SYMBOLS:
            self.record_excluded()
            return
        if not rows:
            return

        self.symbols_count += 1
        atoms = compute_atoms(symbol, rows)
        self.total_atoms += len(atoms)
        self.part_c_atoms += sum(1 for a in atoms if a.part_c)
        if self.atoms_out_dir is not None:
            write_atoms_csv_gz(
                self.atoms_out_dir / f"{symbol.replace('/', '_')}.csv.gz", atoms
            )

        row_by_ts: dict[datetime, Mapping[str, Any]] = {}
        for r in rows:
            t = _as_utc(r["time"])
            if DOWNTIME_START <= t < DOWNTIME_END:
                continue
            row_by_ts[t] = r

        dv7_by_day = _build_dv7_by_day(rows)

        # 1) Accumulate same-day return-bucket base rates at hourly :00 marks
        #    Always populate _base_4h_day even when t - 24h falls in downtime (11-14).
        for t, r in row_by_ts.items():
            if t.minute != 0:
                continue
            if classify_split(t) is None:
                continue
            ret4 = _forward_ret(
                row_by_ts, t + ENTRY_DELAY_PRIMARY * MINUTE, HORIZON_4H_MINS
            )
            if ret4 is None:
                continue
            d_str = t.strftime("%Y-%m-%d")
            self._base_4h_day[d_str][0] += ret4
            self._base_4h_day[d_str][1] += 1.0
            r_prev = row_by_ts.get(t - DAY)
            c_now = _finite_pos(r.get("price_close"))
            c_old = _finite_pos(r_prev.get("price_close")) if r_prev else None
            if c_now is not None and c_old is not None and c_old > 0.0:
                bkt = classify_ret_bucket(c_now / c_old - 1.0)
                self._base_4h[(d_str, bkt)][0] += ret4
                self._base_4h[(d_str, bkt)][1] += 1.0

        # 2) Match Part-C sequences: dedup 24h ONLY on valid events, reset per split
        raw_completions = match_sequences_for_symbol(atoms, dedupe_mins=0)
        dedupe_span = timedelta(minutes=DEDUPE_MINS)
        last_valid_seq: dict[tuple[str, str], datetime] = {}
        px_up_raw: list[datetime] = []
        for seq_id, t in raw_completions:
            if seq_id == "S:PX_UP_15M":
                px_up_raw.append(t)
            split = classify_split(t)
            if split is None:
                continue
            key = (split, seq_id)
            prev_t = last_valid_seq.get(key)
            if prev_t is not None and (t - prev_t) < dedupe_span:
                continue
            entry_2m = t + ENTRY_DELAY_PRIMARY * MINUTE
            ret_4h = _forward_ret(row_by_ts, entry_2m, HORIZON_4H_MINS)
            if ret_4h is None:
                continue
            last_valid_seq[key] = t
            ret_4h_6m = _forward_ret(
                row_by_ts, t + ENTRY_DELAY_SENS * MINUTE, HORIZON_4H_MINS
            )
            ret_1h = _forward_ret(row_by_ts, entry_2m, HORIZON_1H_MINS)
            ret_24h = _forward_ret(row_by_ts, entry_2m, HORIZON_24H_MINS)
            up4, dn4 = _forward_4h_extremes(row_by_ts, entry_2m)

            r_now = row_by_ts.get(t)
            r_old = row_by_ts.get(t - DAY)
            c_now = _finite_pos(r_now.get("price_close")) if r_now else None
            c_old = _finite_pos(r_old.get("price_close")) if r_old else None
            ret24 = (c_now / c_old - 1.0) if (c_now and c_old and c_old > 0.0) else None
            d_str = t.strftime("%Y-%m-%d")
            dv7 = dv7_by_day.get(d_str)
            self._seq_events[seq_id].append(
                SeqEvent(
                    seq_id=seq_id,
                    symbol=symbol,
                    t=t,
                    day_utc=d_str,
                    split=split,
                    bucket=classify_ret_bucket(ret24),
                    ret_4h_raw=ret_4h,
                    ret_4h_6m_raw=ret_4h_6m,
                    ret_1h_raw=ret_1h,
                    ret_24h_raw=ret_24h,
                    max_up_4h=up4,
                    max_dn_4h=dn4,
                    liq_1m=bool(dv7 is not None and dv7 >= LIQ_1M_USD),
                    dv7_usd=dv7,
                )
            )

        # 3) Post-entry 1m exhaustion tracking on valid 24h-deduped PX_UP_15M entries
        exh_times = _find_exhaustion_times(atoms)
        last_exh_entry: dict[str, datetime] = {}
        for t in px_up_raw:
            split = classify_split(t)
            if split is None:
                continue
            prev_e = last_exh_entry.get(split)
            if prev_e is not None and (t - prev_e) < dedupe_span:
                continue
            entry_2m = t + ENTRY_DELAY_PRIMARY * MINUTE
            end_72m = entry_2m + HORIZON_72H_MINS * MINUTE
            if interval_crosses_downtime(entry_2m, end_72m):
                continue
            # Censor train entries whose 72h path spills into holdout (>= HOLDOUT_START)
            if split == "train" and end_72m > HOLDOUT_START:
                continue
            c_a = _sim_fixed_trail(row_by_ts, entry_2m, trail_pct=FIXED_TRAIL_PCT)
            c_b = _sim_bracket(row_by_ts, entry_2m)
            c_c_res = _sim_safety_or_exit(row_by_ts, entry_2m)
            c_d2_res = _sim_safety_or_exit(row_by_ts, entry_2m, price_only=True)
            if c_a is None or c_b is None or c_c_res is None or c_d2_res is None:
                continue

            # Full +6m sensitivity: BOTH entry_6m = t+6m AND exit_delay_mins = 6
            entry_6m = t + ENTRY_DELAY_SENS * MINUTE
            end_72_6m = entry_6m + HORIZON_72H_MINS * MINUTE
            ok_6m = not interval_crosses_downtime(entry_6m, end_72_6m) and not (
                split == "train" and end_72_6m > HOLDOUT_START
            )
            c_a6 = (
                _sim_fixed_trail(row_by_ts, entry_6m, trail_pct=FIXED_TRAIL_PCT)
                if ok_6m
                else None
            )
            c_b6 = _sim_bracket(row_by_ts, entry_6m) if ok_6m else None
            c_c6 = _sim_safety_or_exit(row_by_ts, entry_6m) if ok_6m else None
            c_d2_6 = (
                _sim_safety_or_exit(
                    row_by_ts,
                    entry_6m,
                    price_only=True,
                    exit_delay_mins=ENTRY_DELAY_SENS,
                )
                if ok_6m
                else None
            )

            d_str = t.strftime("%Y-%m-%d")
            dv7 = dv7_by_day.get(d_str)
            liq_1m = bool(dv7 is not None and dv7 >= LIQ_1M_USD)
            added_any = False
            for eid, _, _ in PRE_REGISTERED_EXHAUSTION:
                e2 = _sim_safety_or_exit(
                    row_by_ts,
                    entry_2m,
                    exit_signal_times=exh_times[eid],
                    exit_delay_mins=ENTRY_DELAY_PRIMARY,
                )
                if e2 is None:
                    continue
                e6 = (
                    _sim_safety_or_exit(
                        row_by_ts,
                        entry_6m,
                        exit_signal_times=exh_times[eid],
                        exit_delay_mins=ENTRY_DELAY_SENS,
                    )
                    if ok_6m
                    else None
                )
                self._exh_trades[eid].append(
                    ExhaustionTrade(
                        exh_id=eid,
                        symbol=symbol,
                        t=t,
                        day_utc=d_str,
                        split=split,
                        exit_reason=e2[1],
                        hold_minutes=e2[2],
                        exh_net_2m=e2[0],
                        exh_net_6m=None if e6 is None else e6[0],
                        ctrl_a_trail15=c_a,
                        ctrl_b_bracket=c_b,
                        ctrl_c_safety=c_c_res[0],
                        ctrl_d2_price_only=c_d2_res[0],
                        ctrl_a_trail15_6m=c_a6,
                        ctrl_b_bracket_6m=c_b6,
                        ctrl_c_safety_6m=None if c_c6 is None else c_c6[0],
                        ctrl_d2_price_only_6m=None if c_d2_6 is None else c_d2_6[0],
                        liq_1m=liq_1m,
                    )
                )
                added_any = True
            if added_any:
                last_exh_entry[split] = t

    def _base_4h_for(self, day_utc: str, bucket: str) -> float:
        s_b, c_b = self._base_4h.get((day_utc, bucket), [0.0, 0.0])
        if c_b > 0.0:
            return s_b / c_b
        s_d, c_d = self._base_4h_day.get(day_utc, [0.0, 0.0])
        return (s_d / c_d) if c_d > 0.0 else 0.0

    def _eval_split(
        self,
        events: Sequence[SeqEvent],
        *,
        direction: str,
        boot_seed: int,
        adaptive_refine: bool = False,
    ) -> dict[str, Any]:
        sign = 1.0 if direction == "long" else -1.0
        n = len(events)
        if n == 0:
            return {
                "n": 0,
                "coins": 0,
                "days": 0,
                "net_4h_mean": None,
                "excess_4h_mean": None,
                "excess_4h_6m_mean": None,
                "p_boot": 1.0,
                "boot_samples": 0,
                "ci95": [None, None],
                "dv7_1m_n": 0,
                "dv7_1m_excess_mean": None,
                "drop_best_day": None,
                "drop_best_coin": None,
                "diag_1h_raw_mean": None,
                "diag_24h_raw_mean": None,
            }
        by_day: dict[str, list[float]] = defaultdict(list)
        by_coin: dict[str, list[float]] = defaultdict(list)
        nets: list[float] = []
        excesses: list[float] = []
        ex_6m: list[float] = []
        dv7_ex: list[float] = []
        d1h: list[float] = []
        d24h: list[float] = []
        for ev in events:
            base = self._base_4h_for(ev.day_utc, ev.bucket)
            net4 = sign * ev.ret_4h_raw - FEE_ROUND_TRIP
            ex4 = sign * (ev.ret_4h_raw - base) - FEE_ROUND_TRIP
            nets.append(net4)
            excesses.append(ex4)
            by_day[ev.day_utc].append(ex4)
            by_coin[ev.symbol].append(ex4)
            if ev.liq_1m:
                dv7_ex.append(ex4)
            if ev.ret_4h_6m_raw is not None:
                ex_6m.append(sign * (ev.ret_4h_6m_raw - base) - FEE_ROUND_TRIP)
            if ev.ret_1h_raw is not None:
                d1h.append(sign * ev.ret_1h_raw)
            if ev.ret_24h_raw is not None:
                d24h.append(sign * ev.ret_24h_raw)

        boot_n = self.n_bootstrap
        p_boot, ci95, le_zero = _day_block_bootstrap_stats(
            by_day, n_bootstrap=boot_n, seed=boot_seed
        )
        # P0 adaptive two-stage train bootstrap: refine near-zero-tail candidates
        if (
            adaptive_refine
            and n >= TRAIN_MIN_N
            and len(by_coin) >= TRAIN_MIN_COINS
            and len(by_day) >= TRAIN_MIN_DAYS
            and le_zero <= TRAIN_BOOT_REFINE_LE_ZERO
            and self.train_refine_bootstrap > boot_n
        ):
            boot_n = self.train_refine_bootstrap
            p_boot, ci95, _ = _day_block_bootstrap_stats(
                by_day, n_bootstrap=boot_n, seed=boot_seed + 1
            )
        return {
            "n": n,
            "coins": len(by_coin),
            "days": len(by_day),
            "net_4h_mean": round(sum(nets) / n, 6),
            "excess_4h_mean": round(sum(excesses) / n, 6),
            "excess_4h_6m_mean": round(sum(ex_6m) / len(ex_6m), 6) if ex_6m else None,
            "p_boot": p_boot,
            "boot_samples": boot_n,
            "ci95": ci95,
            "dv7_1m_n": len(dv7_ex),
            "dv7_1m_excess_mean": (
                round(sum(dv7_ex) / len(dv7_ex), 6) if dv7_ex else None
            ),
            "drop_best_day": _drop_best_group_mean(by_day),
            "drop_best_coin": _drop_best_group_mean(by_coin),
            "diag_1h_raw_mean": round(sum(d1h) / len(d1h), 6) if d1h else None,
            "diag_24h_raw_mean": round(sum(d24h) / len(d24h), 6) if d24h else None,
        }

    def _summarize_exhaustion(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        ctrl_specs = (
            ("a_trail15", "ctrl_a_trail15", "ctrl_a_trail15_6m"),
            ("b_bracket", "ctrl_b_bracket", "ctrl_b_bracket_6m"),
            ("c_safety", "ctrl_c_safety", "ctrl_c_safety_6m"),
            ("d2_price_only", "ctrl_d2_price_only", "ctrl_d2_price_only_6m"),
        )
        for idx, (eid, pair, desc) in enumerate(PRE_REGISTERED_EXHAUSTION):
            trs = self._exh_trades.get(eid, [])
            slices: dict[str, Any] = {}
            for s_idx, s_name in enumerate(("all", "train", "holdout")):
                sub = trs if s_name == "all" else [x for x in trs if x.split == s_name]
                n = len(sub)
                if n == 0:
                    slices[s_name] = {
                        "n": 0,
                        "exh_exits": 0,
                        "exh_net_2m_mean": None,
                        "exh_net_6m_mean": None,
                        "vs_controls": {},
                        "vs_controls_6m": {},
                    }
                    continue
                e6 = [x.exh_net_6m for x in sub if x.exh_net_6m is not None]
                vs_ctrl: dict[str, Any] = {}
                vs_ctrl_6m: dict[str, Any] = {}
                for c_idx, (ck, attr2, attr6) in enumerate(ctrl_specs):
                    by_d: dict[str, list[float]] = defaultdict(list)
                    diffs: list[float] = []
                    by_d6: dict[str, list[float]] = defaultdict(list)
                    diffs6: list[float] = []
                    for x in sub:
                        df = x.exh_net_2m - getattr(x, attr2)
                        by_d[x.day_utc].append(df)
                        diffs.append(df)
                        c6_v = getattr(x, attr6)
                        if x.exh_net_6m is not None and c6_v is not None:
                            df6 = x.exh_net_6m - c6_v
                            by_d6[x.day_utc].append(df6)
                            diffs6.append(df6)
                    bseed = self.seed + 90_000 + idx * 100 + s_idx * 20 + c_idx
                    ci95, _ = day_clustered_bootstrap_ci(
                        by_d, n_bootstrap=self.n_bootstrap, seed=bseed
                    )
                    vs_ctrl[ck] = {
                        "diff_mean": round(sum(diffs) / n, 6),
                        "ci95": ci95,
                        "beats_ci95": bool(ci95[0] is not None and ci95[0] > 0.0),
                    }
                    if diffs6:
                        ci95_6, _ = day_clustered_bootstrap_ci(
                            by_d6, n_bootstrap=self.n_bootstrap, seed=bseed + 500
                        )
                        vs_ctrl_6m[ck] = {
                            "n": len(diffs6),
                            "diff_mean": round(sum(diffs6) / len(diffs6), 6),
                            "ci95": ci95_6,
                            "beats_ci95": bool(
                                ci95_6[0] is not None and ci95_6[0] > 0.0
                            ),
                        }
                slices[s_name] = {
                    "n": n,
                    "exh_exits": sum(1 for x in sub if x.exit_reason == "exh_exit"),
                    "exh_net_2m_mean": round(sum(x.exh_net_2m for x in sub) / n, 6),
                    "exh_net_6m_mean": round(sum(e6) / len(e6), 6) if e6 else None,
                    "vs_controls": vs_ctrl,
                    "vs_controls_6m": vs_ctrl_6m,
                }
            out[eid] = {"atoms": list(pair), "note_zh": desc, "slices": slices}
        return out

    def finalize(self) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Run train BH-FDR ranking, carry <= 5 to holdout, apply Holm & gates."""
        tested: list[dict[str, Any]] = []
        seq_counter = 0

        for spec in self.specs:
            all_evs = self._seq_events.get(spec.seq_id, [])
            tr_evs = [e for e in all_evs if e.split == "train"]
            ho_evs = [e for e in all_evs if e.split == "holdout"]
            for direction in DIRECTIONS:
                seq_counter += 1
                tr_stat = self._eval_split(
                    tr_evs,
                    direction=direction,
                    boot_seed=self.seed + seq_counter * 10,
                    adaptive_refine=True,
                )
                qualified = (
                    tr_stat["n"] >= TRAIN_MIN_N
                    and tr_stat["coins"] >= TRAIN_MIN_COINS
                    and tr_stat["days"] >= TRAIN_MIN_DAYS
                )
                row = {
                    "seq_id": spec.seq_id,
                    "kind": spec.kind,
                    "atoms": list(spec.atoms),
                    "window_mins": spec.window_mins,
                    "direction": direction,
                    "note_zh": spec.note_zh,
                    "train_qualified": qualified,
                    "train": tr_stat,
                    "train_q_bh": None,
                    "carried_to_holdout": False,
                    "holdout": None,
                    "holdout_p_holm": None,
                    "holdout_passed": False,
                    "holdout_failed": [],
                    "_ho_evs": ho_evs,
                    "_boot_seed": self.seed + 50_000 + seq_counter * 10,
                }
                tested.append(row)

        # BH-FDR across all train-qualified hypotheses
        qual_rows = [r for r in tested if r["train_qualified"]]
        if qual_rows:
            q_vals = benjamini_hochberg([r["train"]["p_boot"] for r in qual_rows])
            for r, q in zip(qual_rows, q_vals, strict=True):
                r["train_q_bh"] = q

        # Select <= 5 train survivors (q_bh <= 0.10 and positive train excess)
        survivors = [
            r
            for r in qual_rows
            if r["train_q_bh"] is not None
            and r["train_q_bh"] <= TRAIN_BH_Q_MAX
            and r["train"]["excess_4h_mean"] is not None
            and r["train"]["excess_4h_mean"] > 0.0
        ]
        survivors.sort(
            key=lambda r: (
                r["train_q_bh"],
                r["train"]["p_boot"],
                -(r["train"]["excess_4h_mean"] or 0.0),
                r["seq_id"],
                r["direction"],
            )
        )
        carried = survivors[:MAX_CARRY_TO_HOLDOUT]

        # Evaluate ONLY carried (<= 5) sequences on untouched holdout with Holm p < 0.05
        for r in carried:
            r["carried_to_holdout"] = True
            r["holdout"] = self._eval_split(
                r["_ho_evs"], direction=r["direction"], boot_seed=r["_boot_seed"]
            )
        if carried:
            p_holms = holm_bonferroni([r["holdout"]["p_boot"] for r in carried])
            for r, ph in zip(carried, p_holms, strict=True):
                r["holdout_p_holm"] = ph
                ho = r["holdout"]
                checks = {
                    "holm_p<0.05": ph < HOLDOUT_HOLM_P_MAX,
                    "ci95_lo>0": ho["ci95"][0] is not None and ho["ci95"][0] > 0.0,
                    "n>=15": ho["n"] >= HOLDOUT_MIN_N,
                    "days>=5": ho["days"] >= HOLDOUT_MIN_DAYS,
                    "dv7_1m>0": (
                        ho["dv7_1m_n"] > 0
                        and ho["dv7_1m_excess_mean"] is not None
                        and ho["dv7_1m_excess_mean"] > 0.0
                    ),
                    "drop_best_day>0": (
                        ho["drop_best_day"] is not None and ho["drop_best_day"] > 0.0
                    ),
                    "drop_best_coin>0": (
                        ho["drop_best_coin"] is not None and ho["drop_best_coin"] > 0.0
                    ),
                }
                failed = [k for k, ok in checks.items() if not ok]
                r["holdout_failed"] = failed
                r["holdout_passed"] = len(failed) == 0

        # Strip temporary references before returning
        clean_rows: list[dict[str, Any]] = []
        for r in tested:
            clean = {k: v for k, v in r.items() if not k.startswith("_")}
            clean_rows.append(clean)

        passed_holdout = [r for r in clean_rows if r["holdout_passed"]]
        summary = {
            "study": "decision_55_v2_okx_minute_sequences",
            "window_utc": {
                "train_start": TRAIN_START.isoformat(),
                "train_end": TRAIN_END.isoformat(),
                "holdout_start": HOLDOUT_START.isoformat(),
                "holdout_end": HOLDOUT_END.isoformat(),
                "downtime_start": DOWNTIME_START.isoformat(),
                "downtime_end": DOWNTIME_END.isoformat(),
            },
            "counts": {
                "symbols_count": self.symbols_count,
                "excluded_symbols": self.excluded_symbols,
                "total_atoms": self.total_atoms,
                "part_c_atoms": self.part_c_atoms,
                "candidate_hypotheses": len(clean_rows),
                "train_qualified": len(qual_rows),
                "train_bh_survivors": len(survivors),
                "carried_to_holdout": len(carried),
                "holdout_passed": len(passed_holdout),
            },
            "parameters": {
                "fee_round_trip": FEE_ROUND_TRIP,
                "entry_delay_primary_mins": ENTRY_DELAY_PRIMARY,
                "entry_delay_sens_mins": ENTRY_DELAY_SENS,
                "target_horizon_mins": HORIZON_4H_MINS,
                "dedupe_mins": DEDUPE_MINS,
                "train_bh_q_max": TRAIN_BH_Q_MAX,
                "max_carry_to_holdout": MAX_CARRY_TO_HOLDOUT,
                "holdout_holm_p_max": HOLDOUT_HOLM_P_MAX,
                "bootstrap_samples": self.n_bootstrap,
                "train_refine_bootstrap": self.train_refine_bootstrap,
                "seed": self.seed,
            },
            "carried": [r for r in clean_rows if r["carried_to_holdout"]],
            "passed": passed_holdout,
            "post_entry_exhaustion": self._summarize_exhaustion(),
        }
        return summary, clean_rows


def run_sequence_study_streaming(
    symbols: Sequence[str],
    load_symbol: Callable[[str], Sequence[Mapping[str, Any]]],
    *,
    n_bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    atoms_out_dir: Path | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Stream one symbol at a time, freeing each coin's 1m frame immediately."""
    acc = SequenceStudyAccumulator(
        n_bootstrap=n_bootstrap,
        seed=seed,
        atoms_out_dir=atoms_out_dir,
    )
    for sym in sorted(symbols):
        if sym in EXCLUDED_SYMBOLS:
            acc.record_excluded()
            continue
        rows = load_symbol(sym)
        acc.add_symbol(sym, rows)
        del rows
    return acc.finalize()


# ---------------------------------------------------------------------------
# Report rendering (Chinese, OKX only) & CSV writer
# ---------------------------------------------------------------------------


def _fmt_pct(val: float | None) -> str:
    return "—" if val is None else f"{val * 100.0:+.2f}%"


def _fmt_ci(ci: Sequence[float | None]) -> str:
    if len(ci) != 2 or ci[0] is None or ci[1] is None:
        return "—"
    return f"[{ci[0] * 100.0:+.2f}%, {ci[1] * 100.0:+.2f}%]"


def render_report_md(summary: Mapping[str, Any]) -> str:
    """Render Decision 55 v2 Part C report in candid Chinese (OKX only)."""
    cnt = summary["counts"]
    win = summary["window_utc"]
    carried = summary["carried"]
    passed = summary["passed"]

    lines: list[str] = [
        "# 决策 55（v2 冻结版）：OKX 全币种逐分钟原子序列研究报告",
        "",
        "## 1. 核心结论总览（OKX 永续全市场，双边成本 0.30%，4h 超额目标）",
        (
            f"- 覆盖币种：**{cnt['symbols_count']}** 个 OKX USDT 永续"
            f"（剔除 BTC/ETH：{cnt['excluded_symbols']}）；"
            f"总原子数 **{cnt['total_atoms']}**"
            f"（Part C 原子 **{cnt['part_c_atoms']}**）。"
        ),
        (
            f"- 样本划分：训练集 `{win['train_start'][:10]}` → "
            f"`{win['train_end'][:10]}`，"
            "72h 隔离期，"
            f"样本外 `{win['holdout_start'][:10]}` → `{win['holdout_end'][:10]}` UTC。"
        ),
        (
            f"- 检验规模：候选假设 {cnt['candidate_hypotheses']} 条"
            "（18 单原子 + 306 有序二元组×2窗 + 10 预注册三元组×2窗，多空双向），"
            f"训练集达标 {cnt['train_qualified']} 条，"
            f"BH FDR (q≤0.10) 通过 {cnt['train_bh_survivors']} 条，"
            f"带入样本外 {cnt['carried_to_holdout']} 条（上限 5 条），"
            f"**样本外全部通过 {cnt['holdout_passed']} 条**。"
        ),
    ]
    if passed:
        p_ids = "、".join(f"{r['seq_id']}({r['direction']})" for r in passed)
        lines.append(
            f"- **最终判定（仅可进入模拟盘前瞻观察，禁止直接实盘）**：通过 {p_ids}。"
        )
    else:
        lines.append(
            "- **最终判定**：未通过（无序列同时通过训练集 BH 与样本外全部稳健门槛）。"
        )
    lines.append("")
    lines.append("## 2. 带入样本外的候选序列明细（最多 5 条，Holm p < 0.05）")
    lines.append("")
    if not carried:
        lines.append("训练集无序列通过 BH FDR (q ≤ 0.10) 门槛，样本外带入 0 条。")
    else:
        lines.append(
            "| 序列 | 方向 | 训 n(币/日) | 训 4h超额 (q_BH) | 外 n(币/日) "
            "| 外 4h超额 (95% CI) | 外 +6m | Holm p | dv7≥1M | 去最好日/币 | 判定 |"
        )
        lines.append("|---|---|---:|---|---:|---|---:|---:|---:|---|---|")
        for r in carried:
            tr = r["train"]
            ho = r["holdout"]
            fail_s = ", ".join(r["holdout_failed"])
            verd = "**通过**" if r["holdout_passed"] else f"未通过({fail_s})"
            lines.append(
                f"| {r['seq_id']} | {r['direction']} "
                f"| {tr['n']}({tr['coins']}/{tr['days']}) "
                f"| {_fmt_pct(tr['excess_4h_mean'])} (q={r['train_q_bh']:.3f}) "
                f"| {ho['n']}({ho['coins']}/{ho['days']}) "
                f"| {_fmt_pct(ho['excess_4h_mean'])} {_fmt_ci(ho['ci95'])} "
                f"| {_fmt_pct(ho['excess_4h_6m_mean'])} "
                f"| {r['holdout_p_holm']:.4f} "
                f"| {_fmt_pct(ho['dv7_1m_excess_mean'])} "
                f"| {_fmt_pct(ho['drop_best_day'])}/{_fmt_pct(ho['drop_best_coin'])} "
                f"| {verd} |"
            )
    lines.append("")
    lines.append("## 3. 入场后 1 分钟衰竭序列离场跟踪（vs 决策 54 对照组）")
    lines.append("")
    lines.append(
        "| 衰竭序列 | 切片 | n (触发) | 2m净均值 | +6m净均值 "
        "| vs trail15 | vs 括号单 | vs 安全止损 | vs 纯价格状态机 |"
    )
    lines.append("|---|---|---:|---:|---:|---|---|---|---|")
    for eid, blk in summary["post_entry_exhaustion"].items():
        for sn in ("all", "train", "holdout"):
            sb = blk["slices"][sn]
            vc = sb["vs_controls"]
            cols = []
            for ck in ("a_trail15", "b_bracket", "c_safety", "d2_price_only"):
                cb = vc.get(ck)
                if cb is None:
                    cols.append("—")
                else:
                    cols.append(f"{_fmt_pct(cb['diff_mean'])} {_fmt_ci(cb['ci95'])}")
            lines.append(
                f"| {eid} | {sn} | {sb['n']}({sb['exh_exits']}) "
                f"| {_fmt_pct(sb['exh_net_2m_mean'])} "
                f"| {_fmt_pct(sb['exh_net_6m_mean'])} "
                f"| {' | '.join(cols)} |"
            )
    lines.append("")
    return "\n".join(lines)


def write_sequences_csv(path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path_for(path)
    fields = [
        "seq_id",
        "kind",
        "window_mins",
        "direction",
        "train_qualified",
        "train_n",
        "train_coins",
        "train_days",
        "train_excess_4h",
        "train_p_boot",
        "train_q_bh",
        "carried_to_holdout",
        "holdout_n",
        "holdout_days",
        "holdout_excess_4h",
        "holdout_excess_4h_6m",
        "holdout_p_boot",
        "holdout_p_holm",
        "holdout_dv7_1m_excess",
        "holdout_drop_best_day",
        "holdout_drop_best_coin",
        "holdout_passed",
        "holdout_failed",
    ]
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for r in rows:
            tr = r["train"]
            ho = r["holdout"] or {}
            w.writerow(
                {
                    "seq_id": r["seq_id"],
                    "kind": r["kind"],
                    "window_mins": r["window_mins"],
                    "direction": r["direction"],
                    "train_qualified": int(r["train_qualified"]),
                    "train_n": tr["n"],
                    "train_coins": tr["coins"],
                    "train_days": tr["days"],
                    "train_excess_4h": (
                        ""
                        if tr["excess_4h_mean"] is None
                        else f"{tr['excess_4h_mean']:.6f}"
                    ),
                    "train_p_boot": f"{tr['p_boot']:.6f}",
                    "train_q_bh": (
                        "" if r["train_q_bh"] is None else f"{r['train_q_bh']:.6f}"
                    ),
                    "carried_to_holdout": int(r["carried_to_holdout"]),
                    "holdout_n": ho.get("n", ""),
                    "holdout_days": ho.get("days", ""),
                    "holdout_excess_4h": (
                        ""
                        if ho.get("excess_4h_mean") is None
                        else f"{ho['excess_4h_mean']:.6f}"
                    ),
                    "holdout_excess_4h_6m": (
                        ""
                        if ho.get("excess_4h_6m_mean") is None
                        else f"{ho['excess_4h_6m_mean']:.6f}"
                    ),
                    "holdout_p_boot": (
                        "" if ho.get("p_boot") is None else f"{ho['p_boot']:.6f}"
                    ),
                    "holdout_p_holm": (
                        ""
                        if r["holdout_p_holm"] is None
                        else f"{r['holdout_p_holm']:.6f}"
                    ),
                    "holdout_dv7_1m_excess": (
                        ""
                        if ho.get("dv7_1m_excess_mean") is None
                        else f"{ho['dv7_1m_excess_mean']:.6f}"
                    ),
                    "holdout_drop_best_day": (
                        ""
                        if ho.get("drop_best_day") is None
                        else f"{ho['drop_best_day']:.6f}"
                    ),
                    "holdout_drop_best_coin": (
                        ""
                        if ho.get("drop_best_coin") is None
                        else f"{ho['drop_best_coin']:.6f}"
                    ),
                    "holdout_passed": int(r["holdout_passed"]),
                    "holdout_failed": ";".join(r["holdout_failed"]),
                }
            )
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Per-coin per-day full-column cache (DIR/cache_55) & read-only DB extraction
# ---------------------------------------------------------------------------


def _m1_day_cache_path(cache_dir: Path, symbol: str, day_str: str) -> Path:
    return cache_dir / "m1" / f"{symbol.replace('/', '_')}_{day_str}.csv.gz"


def _sym_manifest_path(cache_dir: Path, symbol: str) -> Path:
    return cache_dir / "manifests" / f"{symbol.replace('/', '_')}.json"


def _load_merged_m1_manifest(cache_dir: Path) -> dict[str, list[str]]:
    """Merge shared m1_manifest.json with per-symbol manifests (parallel-safe)."""
    merged: dict[str, list[str]] = {}
    shared = cache_dir / "m1_manifest.json"
    if shared.exists():
        merged.update(json.loads(shared.read_text(encoding="utf-8")))
    per_dir = cache_dir / "manifests"
    if per_dir.exists():
        for fp in sorted(per_dir.glob("*.json")):
            data = json.loads(fp.read_text(encoding="utf-8"))
            if isinstance(data, dict) and "symbol" in data and "days" in data:
                merged[str(data["symbol"])] = list(data["days"])
    return merged


def _row_to_csv_dict(raw: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for col in MINUTE_COLUMNS:
        val = raw.get(col)
        if isinstance(val, datetime):
            out[col] = _as_utc(val).isoformat()
        elif val is None:
            out[col] = ""
        else:
            out[col] = val
    return out


def save_m1_full_day_cache(
    cache_dir: Path,
    symbol: str,
    day_str: str,
    rows: Sequence[Mapping[str, Any]],
) -> Path:
    path = _m1_day_cache_path(cache_dir, symbol, day_str)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_path_for(path)
    with gzip.open(tmp, "wt", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(MINUTE_COLUMNS))
        w.writeheader()
        for r in rows:
            w.writerow(_row_to_csv_dict(r))
    os.replace(tmp, path)
    return path


def load_m1_full_day_cache(
    cache_dir: Path, symbol: str, day_str: str
) -> list[dict[str, Any]]:
    path = _m1_day_cache_path(cache_dir, symbol, day_str)
    with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _date_range(lo: datetime, hi: datetime) -> list[date]:
    days: list[date] = []
    cur = lo.date()
    end_d = hi.date()
    while cur < end_d:
        days.append(cur)
        cur += timedelta(days=1)
    return days


async def iter_symbol_full_m1(
    out_dir: Path,
    *,
    offline: bool = False,
    extract_only: bool = False,
    chunk_sleep: float = DEFAULT_SLEEP,
    symbols_filter: Sequence[str] | None = None,
) -> AsyncIterator[tuple[str, list[dict[str, Any]]]]:
    """Yield ONE coin's full MINUTE_COLUMNS 1m rows at a time (cache_55)."""
    cache_dir = out_dir / CACHE_DIR_NAME
    sym_manifest = cache_dir / "symbols.json"
    filter_set = set(symbols_filter) if symbols_filter else None
    m1_map = _load_merged_m1_manifest(cache_dir)

    cached_syms: list[str] = []
    if sym_manifest.exists():
        cached_syms = json.loads(sym_manifest.read_text(encoding="utf-8"))
    elif m1_map:
        cached_syms = sorted(m1_map)

    if cached_syms and m1_map:
        target = sorted(s for s in cached_syms if not filter_set or s in filter_set)
        if target and all(
            s in m1_map
            and all(_m1_day_cache_path(cache_dir, s, d).exists() for d in m1_map[s])
            for s in target
        ):
            for s in target:
                if extract_only:
                    yield s, []
                    continue
                sym_rows: list[dict[str, Any]] = []
                for d_str in m1_map[s]:
                    sym_rows.extend(load_m1_full_day_cache(cache_dir, s, d_str))
                sym_rows.sort(key=lambda r: _as_utc(r["time"]))
                yield s, sym_rows
                del sym_rows
            return

    if offline:
        if not cached_syms:
            raise FileNotFoundError(
                f"Offline mode requested but cache_55 missing: {sym_manifest}"
            )
        target = sorted(s for s in cached_syms if not filter_set or s in filter_set)
        for s in target:
            sym_rows = []
            for d_str in m1_map.get(s, ()):
                if _m1_day_cache_path(cache_dir, s, d_str).exists():
                    sym_rows.extend(load_m1_full_day_cache(cache_dir, s, d_str))
            sym_rows.sort(key=lambda r: _as_utc(r["time"]))
            yield s, sym_rows
            del sym_rows
        return

    cache_dir.mkdir(parents=True, exist_ok=True)
    conn = await asyncpg.connect(_resolve_dsn())
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")

        if filter_set:
            candidate_syms = sorted(s for s in filter_set if s not in EXCLUDED_SYMBOLS)
        else:
            disc_rows = await conn.fetch(
                DISCOVER_SYMBOLS_LAST_DAY_SQL, HOLDOUT_END - DAY, HOLDOUT_END
            )
            candidate_syms = sorted(
                str(r["symbol"])
                for r in disc_rows
                if str(r["symbol"]) not in EXCLUDED_SYMBOLS
            )

        bounds_by_sym: dict[str, tuple[datetime, datetime]] = {}
        symbols: list[str] = []
        for sym in candidate_syms:
            b_row = await conn.fetchrow(
                SYMBOL_BOUNDS_SQL, sym, EXTRACT_START_UTC, EXTRACT_END_UTC
            )
            if (
                b_row is None
                or b_row["first_time"] is None
                or b_row["last_time"] is None
            ):
                continue
            symbols.append(sym)
            lo = max(
                EXTRACT_START_UTC,
                _as_utc(b_row["first_time"]).replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
            )
            hi = min(
                EXTRACT_END_UTC,
                _as_utc(b_row["last_time"]).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                + DAY,
            )
            bounds_by_sym[sym] = (lo, hi)

        if not symbols_filter:
            _atomic_write_text(sym_manifest, json.dumps(symbols, indent=2))

        for sym in symbols:
            lo, hi = bounds_by_sym[sym]
            days = _date_range(lo, hi)
            day_strs = [d.strftime("%Y%m%d") for d in days]
            sym_rows = []
            for d, d_str in zip(days, day_strs, strict=True):
                if _m1_day_cache_path(cache_dir, sym, d_str).exists():
                    if not extract_only:
                        sym_rows.extend(load_m1_full_day_cache(cache_dir, sym, d_str))
                else:
                    d_start = datetime(d.year, d.month, d.day, tzinfo=UTC)
                    d_end = d_start + DAY
                    db_rows = await conn.fetch(
                        EXTRACT_M1_FULL_CHUNK_SQL, sym, d_start, d_end
                    )
                    day_dicts = [dict(r) for r in db_rows]
                    save_m1_full_day_cache(cache_dir, sym, d_str, day_dicts)
                    if not extract_only:
                        sym_rows.extend(day_dicts)
                    if chunk_sleep > 0:
                        await asyncio.sleep(chunk_sleep)
            # Atomic per-symbol manifest (parallel-container safe, zero shared race)
            _atomic_write_text(
                _sym_manifest_path(cache_dir, sym),
                json.dumps({"symbol": sym, "days": day_strs}, indent=2),
            )
            if not extract_only:
                sym_rows.sort(key=lambda r: _as_utc(r["time"]))
            yield sym, sym_rows
            del sym_rows

        if not symbols_filter:
            merged = _load_merged_m1_manifest(cache_dir)
            _atomic_write_text(
                cache_dir / "m1_manifest.json", json.dumps(merged, indent=2)
            )
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Decision 55 v2 Part C: OKX minute atom sequence study."
    )
    parser.add_argument(
        "--out",
        required=True,
        help="Output dir for cache_55/, atoms/, report.md, summary.json, sequences.csv",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Run strictly from cached csv.gz files in --out/cache_55 without DB",
    )
    parser.add_argument(
        "--extract-only",
        action="store_true",
        help="Extract/populate cache_55 only (parallel-safe with --symbols)",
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
        help="Stage-1 day-block bootstrap sample count (default 2000)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help="Deterministic random seed (default 55)",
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
    if getattr(args, "extract_only", False):
        extracted: list[str] = []
        async for sym, _ in iter_symbol_full_m1(
            out_dir,
            offline=bool(args.offline),
            extract_only=True,
            chunk_sleep=float(args.sleep),
            symbols_filter=sym_filter,
        ):
            extracted.append(sym)
        return {"extract_only": True, "symbols_extracted": len(extracted)}

    acc = SequenceStudyAccumulator(
        n_bootstrap=int(args.bootstrap),
        seed=int(args.seed),
        atoms_out_dir=out_dir / "atoms",
    )
    async for sym, sym_rows in iter_symbol_full_m1(
        out_dir,
        offline=bool(args.offline),
        chunk_sleep=float(args.sleep),
        symbols_filter=sym_filter,
    ):
        acc.add_symbol(sym, sym_rows)
        del sym_rows
        gc.collect()
    summary, seq_rows = acc.finalize()
    _atomic_write_text(
        out_dir / "summary.json",
        json.dumps(summary, ensure_ascii=False, indent=2),
    )
    _atomic_write_text(out_dir / "report.md", render_report_md(summary))
    write_sequences_csv(out_dir / "sequences.csv", seq_rows)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run_cli(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
