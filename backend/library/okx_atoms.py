"""Decision 55 (v2 FROZEN) Part A: Causal 1-minute OKX market atoms.

Pure Python, no DB, no I/O. Shared by both:
- Part B (cycle minute timelines in ``backend/library/okx_report_pack.py``)
- Part C (all-coin sequence study in ``backend/research/okx_sequences_55.py``)

Exact schema gates and frozen 18 Part-C + 3 Part-B-only atom table from
``REVIEW-55-minute-timeline.md`` (§1 & §3):
- Strictly causal: minute ``t`` only reads rows with ``time <= t`` and
  source timestamps ``<= t + 1m`` (closed minute end).
- Rolling 7d baselines (min 3d valid: 4,320 1m rows; 864 5m updates for crowd)
  paired with fixed economic floors.
- >= 80% valid minutes per rolling window (12/15, 48/60, 1,152/1,440).
- 10-minute cooldown per ``(symbol, atom)``, counter/edge reset across gaps > 1m,
  downtime ``2026-11-12 09:35 .. 2026-11-14 03:36 UTC`` excluded, BTC/ETH -> ``[]``.
- Crowd atoms edge-triggered strictly on a new ``account_ls_time`` /
  ``top_position_ls_time`` (never backdated).
"""

from __future__ import annotations

import math
from bisect import bisect_left, bisect_right, insort
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
WINDOW_7D = timedelta(days=7)
WINDOW_24H = timedelta(hours=24)
COOLDOWN_10M = timedelta(minutes=10)

DOWNTIME_START = datetime(2026, 11, 12, 9, 35, tzinfo=UTC)
DOWNTIME_END = datetime(2026, 11, 14, 3, 36, tzinfo=UTC)
BOOK_START_UTC = datetime(2026, 11, 8, 12, 33, tzinfo=UTC)
OKX_LIQ_START = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
TPOS_START_UTC = datetime(2026, 12, 13, 3, 1, tzinfo=UTC)
LIQ_ACCURATE_START_UTC = datetime(2026, 12, 6, 0, 0, tzinfo=UTC)

EXCLUDED_SYMBOLS: frozenset[str] = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})

MIN_VALID_15M = 12  # >= 80% of 15
MIN_VALID_60M = 48  # >= 80% of 60
MIN_VALID_24H = 1152  # >= 80% of 1,440
MIN_HISTORY_1M = 3 * 1440  # 3 days of 1m samples (4,320)
MIN_HISTORY_5M = 3 * 288  # 3 days of 5m crowd updates (864)

# Exact market_features_1m columns required by Part A, Part B, and Part C (review §1).
# Dropped broken/redundant columns: buy_sell_ratio, oi_volume_ratio, oi_delta,
# oi_change_pct, funding_trend, volatility, cvd, bid/ask_depth_10, obi,
# mark_close, index_close, liquidation_intensity.
MINUTE_COLUMNS: tuple[str, ...] = (
    "time",
    "price_open",
    "price_high",
    "price_low",
    "price_close",
    "amplitude_pct",
    "volume_usd",
    "delta_usd",
    "trade_count",
    "trade_status",
    "oi_usd",
    "oi_status",
    "oi_time",
    "account_ls_ratio",
    "account_ls_status",
    "account_ls_time",
    "top_account_ls_ratio",
    "top_account_ls_status",
    "top_account_ls_time",
    "top_position_ls_ratio",
    "top_position_ls_status",
    "top_position_ls_time",
    "spread_bps",
    "book_status",
    "book_time",
    "bid_depth_10bps_usd",
    "ask_depth_10bps_usd",
    "obi_10bps",
    "obi_10bps_status",
    "funding_rate",
    "funding_status",
    "funding_time",
    "basis_mark_index_bps",
    "basis_status",
    "short_liq_usd",
    "long_liq_usd",
    "liq_status",
)

# Frozen atom metadata: name -> (family, default_direction, part_c)
ATOM_META: dict[str, tuple[str, int, bool]] = {
    # 18 Part-C atoms (review §3)
    "PX_UP_15M": ("price", 1, True),
    "PX_DN_15M": ("price", -1, True),
    "PX_HIGH_24H": ("price", 1, True),
    "AMP_SPIKE_15M": ("price", 0, True),
    "VOL_SURGE_15M": ("volume", 0, True),
    "ATS_WHALE_15M": ("trades", 0, True),
    "TAKER_BUY_15M": ("taker", 1, True),
    "TAKER_SELL_15M": ("taker", -1, True),
    "OI_BUILD_15M": ("oi", 1, True),
    "OI_UNWIND_15M": ("oi", -1, True),
    "ACC_LS_DROP_60M": ("crowd", -1, True),
    "ACC_LS_RISE_60M": ("crowd", 1, True),
    "OBI_BID_15M": ("book", 1, True),
    "OBI_ASK_15M": ("book", -1, True),
    "BOOK_STRESS_15M": ("book", 0, True),
    "FUND_NEG_EXTREME": ("funding", -1, True),
    "FUND_POS_EXTREME": ("funding", 1, True),
    "BASIS_DISC_15M": ("basis", -1, True),
    # 3 Part-B-only atoms (excluded from Part C search)
    "TPOS_DIVERGE_60M": ("crowd", 0, False),
    "SHORT_LIQ_BURST_15M": ("liq", 1, False),
    "LONG_LIQ_BURST_15M": ("liq", -1, False),
}

PART_C_ATOM_NAMES: tuple[str, ...] = tuple(
    name for name, (_, _, pc) in ATOM_META.items() if pc
)
PART_B_ONLY_ATOM_NAMES: tuple[str, ...] = tuple(
    name for name, (_, _, pc) in ATOM_META.items() if not pc
)
ATOM_NAMES: tuple[str, ...] = tuple(ATOM_META)


@dataclass(frozen=True, slots=True)
class Atom:
    """One causal 1-minute market atom."""

    symbol: str
    t: datetime  # minute start, UTC
    name: str
    family: str
    direction: int  # +1 / -1 / 0
    strength: float
    part_c: bool
    values: dict[str, float | None]


def is_downtime(ts: datetime) -> bool:
    """Return True if UTC minute falls in the 2026-11-12..14 collector downtime."""
    t_utc = _as_utc(ts)
    return DOWNTIME_START <= t_utc < DOWNTIME_END


def _as_utc(val: Any) -> datetime:
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(UTC)
        return val.replace(tzinfo=UTC)
    if isinstance(val, str):
        dt = datetime.fromisoformat(val)
        return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    raise TypeError(f"Expected datetime or ISO str, got {type(val)!r}")


def _opt_utc(val: Any) -> datetime | None:
    if val is None or val == "":
        return None
    return _as_utc(val)


def _finite(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        x = float(val)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _finite_pos(val: Any) -> float | None:
    x = _finite(val)
    return x if (x is not None and x > 0.0) else None


def _finite_nonneg(val: Any) -> float | None:
    x = _finite(val)
    return x if (x is not None and x >= 0.0) else None


def _opt_str(val: Any) -> str | None:
    if val is None or val == "":
        return None
    return str(val)


def _src_ok(src_time: datetime | None, end_t: datetime) -> bool:
    """Enforce causal source-time gate ``source_time <= t + 1m`` when present."""
    return src_time is None or src_time <= end_t


class _ChunkedSortedList:
    """Fast pure-Python 2-level sorted container for rolling percentile windows."""

    __slots__ = ("_chunks", "_maxes", "_len", "_load")

    def __init__(self, load: int = 128) -> None:
        self._chunks: list[list[float]] = []
        self._maxes: list[float] = []
        self._len = 0
        self._load = load

    def __len__(self) -> int:
        return self._len

    def add(self, val: float) -> None:
        self._len += 1
        chunks = self._chunks
        maxes = self._maxes
        if not chunks:
            chunks.append([val])
            maxes.append(val)
            return
        pos = bisect_right(maxes, val)
        if pos == len(chunks):
            pos -= 1
            chunks[pos].append(val)
            maxes[pos] = val
        else:
            insort(chunks[pos], val)
        if len(chunks[pos]) > 2 * self._load:
            chunk = chunks[pos]
            half = chunk[self._load :]
            del chunk[self._load :]
            maxes[pos] = chunk[-1]
            chunks.insert(pos + 1, half)
            maxes.insert(pos + 1, half[-1])

    def remove(self, val: float) -> None:
        chunks = self._chunks
        maxes = self._maxes
        pos = bisect_left(maxes, val)
        chunk = chunks[pos]
        idx = bisect_left(chunk, val)
        del chunk[idx]
        self._len -= 1
        if chunk:
            maxes[pos] = chunk[-1]
        else:
            del chunks[pos]
            del maxes[pos]

    def quantile(self, q: float) -> float:
        idx = int(q * (self._len - 1))
        if idx < 0:
            idx = 0
        elif idx >= self._len:
            idx = self._len - 1
        for chunk in self._chunks:
            n = len(chunk)
            if idx < n:
                return chunk[idx]
            idx -= n
        return self._chunks[-1][-1]


class _RollingBaseline:
    """Causal time-bounded rolling percentile & mean tracker over ``[t - span, t]``."""

    __slots__ = ("_span", "_q", "_sl", "_sum")

    def __init__(self, span: timedelta) -> None:
        self._span = span
        self._q: deque[tuple[datetime, float]] = deque()
        self._sl = _ChunkedSortedList()
        self._sum = 0.0

    def add_and_prune(self, ts: datetime, val: float) -> None:
        self._q.append((ts, val))
        self._sl.add(val)
        self._sum += val
        self.prune(ts)

    def prune(self, ts: datetime) -> None:
        cutoff = ts - self._span
        q = self._q
        sl = self._sl
        while q and q[0][0] < cutoff:
            _, old = q.popleft()
            sl.remove(old)
            self._sum -= old

    @property
    def count(self) -> int:
        return len(self._sl)

    def quantile(self, q: float) -> float:
        return self._sl.quantile(q)

    def mean(self) -> float:
        return self._sum / len(self._sl)


class _SlidingSum:
    """Causal fixed-span sliding window of count and sum over ``[t - span, t]``."""

    __slots__ = ("_span", "_q", "_sum")

    def __init__(self, span: timedelta) -> None:
        self._span = span
        self._q: deque[tuple[datetime, float]] = deque()
        self._sum = 0.0

    def push(self, ts: datetime, val: float | None) -> None:
        if val is not None:
            self._q.append((ts, val))
            self._sum += val
        self.prune(ts)

    def prune(self, ts: datetime) -> None:
        cutoff = ts - self._span
        q = self._q
        while q and q[0][0] < cutoff:
            _, old = q.popleft()
            self._sum -= old

    @property
    def count(self) -> int:
        return len(self._q)

    @property
    def total(self) -> float:
        return self._sum


class _SlidingMax:
    """Causal monotonic-deque max + valid count over ``[t - span, t - 1m]``."""

    __slots__ = ("_span", "_valid", "_mono")

    def __init__(self, span: timedelta) -> None:
        self._span = span
        self._valid: deque[datetime] = deque()
        self._mono: deque[tuple[datetime, float]] = deque()

    def prune_for_query(self, ts: datetime) -> None:
        """Keep strictly prior timestamps in ``[ts - span, ts - 1m]``."""
        cutoff = ts - self._span
        v = self._valid
        while v and v[0] < cutoff:
            v.popleft()
        m = self._mono
        while m and m[0][0] < cutoff:
            m.popleft()

    @property
    def count(self) -> int:
        return len(self._valid)

    @property
    def max_val(self) -> float | None:
        return self._mono[0][1] if self._mono else None

    def push(self, ts: datetime, val: float) -> None:
        self._valid.append(ts)
        m = self._mono
        while m and m[-1][1] <= val:
            m.pop()
        m.append((ts, val))


def _prune_ts_map(
    store: dict[datetime, float],
    order: deque[datetime],
    cutoff: datetime,
) -> None:
    while order and order[0] < cutoff:
        old_t = order.popleft()
        store.pop(old_t, None)


def compute_atoms(
    symbol: str,
    rows: Sequence[Mapping[str, Any]],
) -> list[Atom]:
    """Compute causal 1-minute OKX atoms for one symbol from sorted 1m feature rows.

    Parameters
    ----------
    symbol:
        OKX perpetual symbol (e.g. ``"SOL-USDT-SWAP"``). ``BTC-USDT-SWAP`` and
        ``ETH-USDT-SWAP`` always return ``[]``.
    rows:
        Sequence of 1-minute mappings keyed by ``MINUTE_COLUMNS``, sorted by
        ``time`` ascending (one row per minute).
    """
    if symbol in EXCLUDED_SYMBOLS or not rows:
        return []

    win15_span = timedelta(minutes=14)
    win60_span = timedelta(minutes=59)
    hist_lookback_60 = timedelta(minutes=60)
    hist_lookback_15 = timedelta(minutes=15)

    # Exact-timestamp point lookup buffers (pruned to <= 65m)
    px_map: dict[datetime, float] = {}
    px_ord: deque[datetime] = deque()
    oic_map: dict[datetime, float] = {}
    oic_ord: deque[datetime] = deque()
    acc_map: dict[datetime, float] = {}
    acc_ord: deque[datetime] = deque()
    tpos_map: dict[datetime, float] = {}
    tpos_ord: deque[datetime] = deque()
    fr_map: dict[datetime, float] = {}
    fr_ord: deque[datetime] = deque()

    # Fixed-window accumulators
    px_cnt_15 = _SlidingSum(win15_span)
    high_24h = _SlidingMax(WINDOW_24H)
    amp_15 = _SlidingSum(win15_span)
    vol_15 = _SlidingSum(win15_span)
    taker_vol_15 = _SlidingSum(win15_span)
    delta_15 = _SlidingSum(win15_span)
    ats_vol_15 = _SlidingSum(win15_span)
    ats_tc_15 = _SlidingSum(win15_span)
    oic_cnt_15 = _SlidingSum(win15_span)
    acc_cnt_60 = _SlidingSum(win60_span)
    tpos_cnt_60 = _SlidingSum(win60_span)
    obi_15 = _SlidingSum(win15_span)
    spread_15 = _SlidingSum(win15_span)
    depth_15 = _SlidingSum(win15_span)
    fr_cnt_60 = _SlidingSum(win60_span)
    basis_15 = _SlidingSum(win15_span)
    sliq_15 = _SlidingSum(win15_span)
    lliq_15 = _SlidingSum(win15_span)

    # Rolling 7d (and 24h depth) baselines
    bl_r15 = _RollingBaseline(WINDOW_7D)
    bl_amp15 = _RollingBaseline(WINDOW_7D)
    bl_vol15 = _RollingBaseline(WINDOW_7D)
    bl_ats15 = _RollingBaseline(WINDOW_7D)
    bl_oi15 = _RollingBaseline(WINDOW_7D)
    bl_acc60 = _RollingBaseline(WINDOW_7D)
    bl_obi15 = _RollingBaseline(WINDOW_7D)
    bl_spread15 = _RollingBaseline(WINDOW_7D)
    bl_depth24 = _RollingBaseline(WINDOW_24H)
    bl_basis15 = _RollingBaseline(WINDOW_7D)

    # Gap-resettable state, sort guard & cooldown tracker
    last_raw_t: datetime | None = None
    prev_t: datetime | None = None
    last_acc_ls_time: datetime | None = None
    last_tpos_ls_time: datetime | None = None
    last_emitted: dict[str, datetime] = {}

    out: list[Atom] = []

    def _emit(
        t_cur: datetime,
        name: str,
        strength: float,
        values: dict[str, float | None],
        *,
        direction: int | None = None,
    ) -> None:
        prev_em = last_emitted.get(name)
        if prev_em is not None and (t_cur - prev_em) < COOLDOWN_10M:
            return
        fam, def_dir, part_c = ATOM_META[name]
        out.append(
            Atom(
                symbol=symbol,
                t=t_cur,
                name=name,
                family=fam,
                direction=def_dir if direction is None else direction,
                strength=round(float(strength), 6),
                part_c=part_c,
                values=values,
            )
        )
        last_emitted[name] = t_cur

    for raw in rows:
        t = _as_utc(raw["time"])
        if last_raw_t is not None and t <= last_raw_t:
            raise ValueError(
                "Input rows must be strictly sorted by ascending time: "
                f"{t.isoformat()} <= {last_raw_t.isoformat()}"
            )
        last_raw_t = t
        if DOWNTIME_START <= t < DOWNTIME_END:
            # Downtime excluded: force gap reset on next valid minute
            prev_t = None
            last_acc_ls_time = None
            last_tpos_ls_time = None
            continue

        # Reset edge trackers over any gap > 1m
        if prev_t is None or (t - prev_t) != MINUTE:
            last_acc_ls_time = None
            last_tpos_ls_time = None
        prev_t = t
        end_t = t + MINUTE

        # Prune point-lookup maps
        cutoff_15 = t - timedelta(minutes=20)
        cutoff_60 = t - timedelta(minutes=65)
        _prune_ts_map(px_map, px_ord, cutoff_15)
        _prune_ts_map(oic_map, oic_ord, cutoff_15)
        _prune_ts_map(acc_map, acc_ord, cutoff_60)
        _prune_ts_map(tpos_map, tpos_ord, cutoff_60)
        _prune_ts_map(fr_map, fr_ord, cutoff_60)

        # ---- 1. Price (atoms 1-4) ----
        c_now = _finite_pos(raw.get("price_close"))
        h_now = _finite_pos(raw.get("price_high"))
        amp_now = _finite_nonneg(raw.get("amplitude_pct"))

        # Query 24h high strictly over [t - 24h, t - 1m] BEFORE pushing h_now
        high_24h.prune_for_query(t)
        prev_h24_cnt = high_24h.count
        prev_h24_max = high_24h.max_val
        if h_now is not None:
            high_24h.push(t, h_now)

        if c_now is not None:
            px_map[t] = c_now
            px_ord.append(t)
            px_cnt_15.push(t, 1.0)
        else:
            px_cnt_15.push(t, None)

        if c_now is not None and px_cnt_15.count >= MIN_VALID_15M:
            c_old15 = px_map.get(t - hist_lookback_15)
            if c_old15 is not None and c_old15 > 0.0:
                r15 = c_now / c_old15 - 1.0
                bl_r15.add_and_prune(t, r15)
                if bl_r15.count >= MIN_HISTORY_1M:
                    p98 = bl_r15.quantile(0.98)
                    p02 = bl_r15.quantile(0.02)
                    if r15 >= 0.03 and r15 >= p98:
                        _emit(
                            t,
                            "PX_UP_15M",
                            r15 / 0.03,
                            {"r15": r15, "p98": p98, "price_close": c_now},
                        )
                    if r15 <= -0.03 and r15 <= p02:
                        _emit(
                            t,
                            "PX_DN_15M",
                            abs(r15) / 0.03,
                            {"r15": r15, "p02": p02, "price_close": c_now},
                        )

        if (
            c_now is not None
            and prev_h24_cnt >= MIN_VALID_24H
            and prev_h24_max is not None
            and c_now > prev_h24_max
        ):
            brk = c_now / prev_h24_max - 1.0
            _emit(
                t,
                "PX_HIGH_24H",
                1.0 + brk / 0.01,
                {"price_close": c_now, "high_24h": prev_h24_max, "breakout_pct": brk},
            )

        amp_15.push(t, amp_now)
        if amp_15.count >= MIN_VALID_15M:
            amp_mean = amp_15.total / amp_15.count
            bl_amp15.add_and_prune(t, amp_mean)
            if bl_amp15.count >= MIN_HISTORY_1M:
                p98 = bl_amp15.quantile(0.98)
                if amp_mean >= 1.5 and amp_mean >= p98:
                    _emit(
                        t,
                        "AMP_SPIKE_15M",
                        amp_mean / 1.5,
                        {"amp_15m": amp_mean, "p98": p98},
                    )

        # ---- 2. Volume, Trades & Taker Flow (atoms 5-8) ----
        t_stat = _opt_str(raw.get("trade_status"))
        vol_v: float | None = None
        del_v: float | None = None
        if t_stat == "VALID":
            vol_v = _finite_nonneg(raw.get("volume_usd"))
            del_v = _finite(raw.get("delta_usd"))
        elif t_stat == "ZERO":
            vol_v = _finite_nonneg(raw.get("volume_usd"))
            if vol_v is None:
                vol_v = 0.0
            del_v = _finite(raw.get("delta_usd"))
            if del_v is None:
                del_v = 0.0

        vol_15.push(t, vol_v)
        paired_ok = vol_v is not None and del_v is not None
        taker_vol_15.push(t, vol_v if paired_ok else None)
        delta_15.push(t, del_v if paired_ok else None)

        vol_15m: float | None = None
        if vol_15.count >= MIN_VALID_15M:
            vol_15m = vol_15.total
            bl_vol15.add_and_prune(t, vol_15m)
            if bl_vol15.count >= MIN_HISTORY_1M:
                vol_p98 = bl_vol15.quantile(0.98)
                vol_p90 = bl_vol15.quantile(0.90)
                vol_mean7 = bl_vol15.mean()
                if (
                    vol_mean7 > 0.0
                    and vol_15m >= vol_p98
                    and vol_15m >= 5.0 * vol_mean7
                ):
                    _emit(
                        t,
                        "VOL_SURGE_15M",
                        vol_15m / (5.0 * vol_mean7),
                        {
                            "vol_15m": vol_15m,
                            "vol_7d_mean": vol_mean7,
                            "ratio": vol_15m / vol_mean7,
                            "p98": vol_p98,
                        },
                    )
                if (
                    delta_15.count >= MIN_VALID_15M
                    and taker_vol_15.total > 0.0
                    and vol_15m >= vol_p90
                ):
                    d_pct = delta_15.total / taker_vol_15.total
                    d_vals = {
                        "d_pct_15m": d_pct,
                        "vol_15m": taker_vol_15.total,
                        "vol_p90": vol_p90,
                    }
                    if d_pct >= 0.15:
                        _emit(t, "TAKER_BUY_15M", d_pct / 0.15, d_vals)
                    if d_pct <= -0.15:
                        _emit(t, "TAKER_SELL_15M", abs(d_pct) / 0.15, d_vals)

        tc_raw = _finite_pos(raw.get("trade_count")) if t_stat == "VALID" else None
        if t_stat == "VALID" and vol_v is not None and tc_raw is not None:
            ats_vol_15.push(t, vol_v)
            ats_tc_15.push(t, tc_raw)
        else:
            ats_vol_15.push(t, None)
            ats_tc_15.push(t, None)

        if ats_tc_15.count >= MIN_VALID_15M and ats_tc_15.total > 0.0:
            ats_15m = ats_vol_15.total / ats_tc_15.total
            bl_ats15.add_and_prune(t, ats_15m)
            if bl_ats15.count >= MIN_HISTORY_1M and ats_tc_15.total >= 20.0:
                ats_p98 = bl_ats15.quantile(0.98)
                ats_med = bl_ats15.quantile(0.50)
                if ats_15m >= ats_p98 and ats_15m > ats_med and ats_15m > 0.0:
                    st = ats_15m / ats_p98 if ats_p98 > 0.0 else 1.0
                    _emit(
                        t,
                        "ATS_WHALE_15M",
                        st,
                        {
                            "ats_15m": ats_15m,
                            "trade_count_15m": ats_tc_15.total,
                            "p98": ats_p98,
                        },
                    )

        # ---- 3. OI in coin units (atoms 9-10) ----
        oi_stat = _opt_str(raw.get("oi_status"))
        oi_time = _opt_utc(raw.get("oi_time"))
        oi_usd = _finite_pos(raw.get("oi_usd"))
        oic_now: float | None = None
        if (
            oi_stat == "VALID"
            and oi_usd is not None
            and c_now is not None
            and _src_ok(oi_time, end_t)
        ):
            oic_now = oi_usd / c_now
            oic_map[t] = oic_now
            oic_ord.append(t)
            oic_cnt_15.push(t, 1.0)
        else:
            oic_cnt_15.push(t, None)

        if oic_now is not None and oic_cnt_15.count >= MIN_VALID_15M:
            oic_old15 = oic_map.get(t - hist_lookback_15)
            if oic_old15 is not None and oic_old15 > 0.0:
                oi_chg = oic_now / oic_old15 - 1.0
                bl_oi15.add_and_prune(t, oi_chg)
                if bl_oi15.count >= MIN_HISTORY_1M:
                    p98 = bl_oi15.quantile(0.98)
                    p02 = bl_oi15.quantile(0.02)
                    if oi_chg >= 0.02 and oi_chg >= p98:
                        _emit(
                            t,
                            "OI_BUILD_15M",
                            oi_chg / 0.02,
                            {"oi_chg_15m": oi_chg, "oic": oic_now, "p98": p98},
                        )
                    if oi_chg <= -0.02 and oi_chg <= p02:
                        _emit(
                            t,
                            "OI_UNWIND_15M",
                            abs(oi_chg) / 0.02,
                            {"oi_chg_15m": oi_chg, "oic": oic_now, "p02": p02},
                        )

        # ---- 4. Crowd L/S (atoms 11-12 + Part-B-only B1) ----
        acc_stat = _opt_str(raw.get("account_ls_status"))
        acc_time = _opt_utc(raw.get("account_ls_time"))
        acc_now = _finite_pos(raw.get("account_ls_ratio"))
        acc_valid = (
            acc_stat == "VALID" and acc_now is not None and _src_ok(acc_time, end_t)
        )
        if acc_valid and acc_now is not None:
            acc_map[t] = acc_now
            acc_ord.append(t)
            acc_cnt_60.push(t, 1.0)
        else:
            acc_cnt_60.push(t, None)

        if acc_valid and acc_now is not None and acc_time is not None:
            is_new_acc = last_acc_ls_time is not None and acc_time > last_acc_ls_time
            if last_acc_ls_time is None or acc_time > last_acc_ls_time:
                last_acc_ls_time = acc_time
            if is_new_acc and acc_cnt_60.count >= MIN_VALID_60M:
                acc_old60 = acc_map.get(t - hist_lookback_60)
                if acc_old60 is not None and acc_old60 > 0.0:
                    ls_chg = acc_now / acc_old60 - 1.0
                    bl_acc60.add_and_prune(t, ls_chg)
                    if bl_acc60.count >= MIN_HISTORY_5M:
                        p05 = bl_acc60.quantile(0.05)
                        p95 = bl_acc60.quantile(0.95)
                        if ls_chg <= -0.05 and ls_chg <= p05:
                            _emit(
                                t,
                                "ACC_LS_DROP_60M",
                                abs(ls_chg) / 0.05,
                                {"acc_ls": acc_now, "ls_chg_60m": ls_chg, "p05": p05},
                            )
                        if ls_chg >= 0.05 and ls_chg >= p95:
                            _emit(
                                t,
                                "ACC_LS_RISE_60M",
                                ls_chg / 0.05,
                                {"acc_ls": acc_now, "ls_chg_60m": ls_chg, "p95": p95},
                            )

        # Part-B-only B1: TPOS_DIVERGE_60M (>= 12-13 03:01 UTC, edge on tpos time)
        tpos_stat = _opt_str(raw.get("top_position_ls_status"))
        tpos_time = _opt_utc(raw.get("top_position_ls_time"))
        tpos_now = _finite_pos(raw.get("top_position_ls_ratio"))
        tpos_valid = (
            t >= TPOS_START_UTC
            and tpos_stat == "VALID"
            and tpos_now is not None
            and _src_ok(tpos_time, end_t)
        )
        if tpos_valid and tpos_now is not None:
            tpos_map[t] = tpos_now
            tpos_ord.append(t)
            tpos_cnt_60.push(t, 1.0)
        else:
            tpos_cnt_60.push(t, None)

        if tpos_valid and tpos_now is not None and tpos_time is not None:
            is_new_tpos = (
                last_tpos_ls_time is not None and tpos_time > last_tpos_ls_time
            )
            if last_tpos_ls_time is None or tpos_time > last_tpos_ls_time:
                last_tpos_ls_time = tpos_time
            if (
                is_new_tpos
                and acc_valid
                and acc_now is not None
                and tpos_cnt_60.count >= MIN_VALID_60M
                and acc_cnt_60.count >= MIN_VALID_60M
            ):
                tpos_old60 = tpos_map.get(t - hist_lookback_60)
                acc_old60 = acc_map.get(t - hist_lookback_60)
                if (
                    tpos_old60 is not None
                    and tpos_old60 > 0.0
                    and acc_old60 is not None
                    and acc_old60 > 0.0
                ):
                    tpos_chg = tpos_now / tpos_old60 - 1.0
                    acc_chg = acc_now / acc_old60 - 1.0
                    if (
                        tpos_chg * acc_chg < 0.0
                        and abs(tpos_chg) >= 0.05
                        and abs(acc_chg) >= 0.05
                    ):
                        div_dir = 1 if tpos_chg > 0.0 else -1
                        _emit(
                            t,
                            "TPOS_DIVERGE_60M",
                            min(abs(tpos_chg), abs(acc_chg)) / 0.05,
                            {
                                "tpos_ls": tpos_now,
                                "tpos_chg_60m": tpos_chg,
                                "acc_ls": acc_now,
                                "acc_chg_60m": acc_chg,
                            },
                            direction=div_dir,
                        )

        # ---- 5. Order Book (atoms 13-15, from 11-08 12:33 UTC) ----
        bk_stat = _opt_str(raw.get("book_status"))
        bk_time = _opt_utc(raw.get("book_time"))
        obi_stat = _opt_str(raw.get("obi_10bps_status"))
        bk_time_ok = t >= BOOK_START_UTC and _src_ok(bk_time, end_t)

        obi_v = (
            _finite(raw.get("obi_10bps"))
            if (bk_time_ok and obi_stat == "VALID")
            else None
        )
        obi_15.push(t, obi_v)
        if obi_15.count >= MIN_VALID_15M:
            obi_mean = obi_15.total / obi_15.count
            bl_obi15.add_and_prune(t, obi_mean)
            if bl_obi15.count >= MIN_HISTORY_1M:
                p98 = bl_obi15.quantile(0.98)
                p02 = bl_obi15.quantile(0.02)
                if obi_mean >= 0.25 and obi_mean >= p98:
                    _emit(
                        t,
                        "OBI_BID_15M",
                        obi_mean / 0.25,
                        {"obi_15m": obi_mean, "p98": p98},
                    )
                if obi_mean <= -0.25 and obi_mean <= p02:
                    _emit(
                        t,
                        "OBI_ASK_15M",
                        abs(obi_mean) / 0.25,
                        {"obi_15m": obi_mean, "p02": p02},
                    )

        sp_v = (
            _finite_nonneg(raw.get("spread_bps"))
            if (bk_time_ok and bk_stat == "VALID")
            else None
        )
        spread_15.push(t, sp_v)
        sp_mean: float | None = None
        sp_p98: float | None = None
        sp_stress = False
        if spread_15.count >= MIN_VALID_15M:
            sp_mean = spread_15.total / spread_15.count
            bl_spread15.add_and_prune(t, sp_mean)
            if bl_spread15.count >= MIN_HISTORY_1M:
                sp_p98 = bl_spread15.quantile(0.98)
                sp_med = bl_spread15.quantile(0.50)
                if sp_mean >= sp_p98 and sp_mean > sp_med and sp_mean > 0.0:
                    sp_stress = True

        dep_v: float | None = None
        if bk_time_ok and obi_stat == "VALID":
            b10 = _finite_nonneg(raw.get("bid_depth_10bps_usd"))
            a10 = _finite_nonneg(raw.get("ask_depth_10bps_usd"))
            if b10 is not None and a10 is not None:
                dep_v = b10 + a10
        elif bk_time_ok and obi_stat == "ZERO":
            b10 = _finite_nonneg(raw.get("bid_depth_10bps_usd")) or 0.0
            a10 = _finite_nonneg(raw.get("ask_depth_10bps_usd")) or 0.0
            dep_v = b10 + a10

        depth_15.push(t, dep_v)
        if dep_v is not None:
            bl_depth24.add_and_prune(t, dep_v)
        else:
            bl_depth24.prune(t)

        dep_mean: float | None = None
        dep_med24: float | None = None
        dep_stress = False
        if depth_15.count >= MIN_VALID_15M:
            dep_mean = depth_15.total / depth_15.count
            if bl_depth24.count >= MIN_VALID_24H:
                dep_med24 = bl_depth24.quantile(0.50)
                if dep_med24 >= 1000.0 and dep_mean <= 0.5 * dep_med24:
                    dep_stress = True

        if sp_stress or dep_stress:
            s_sp = (
                sp_mean / sp_p98
                if (sp_stress and sp_mean is not None and sp_p98 and sp_p98 > 0.0)
                else 0.0
            )
            s_dp = (
                (0.5 * dep_med24) / max(dep_mean, 1.0)
                if (dep_stress and dep_med24 is not None and dep_mean is not None)
                else 0.0
            )
            _emit(
                t,
                "BOOK_STRESS_15M",
                max(1.0, s_sp, s_dp),
                {
                    "spread_15m": sp_mean,
                    "spread_p98": sp_p98,
                    "depth_15m": dep_mean,
                    "depth_24h_med": dep_med24,
                },
            )

        # ---- 6. Funding (atoms 16-17) ----
        fr_stat = _opt_str(raw.get("funding_status"))
        fr_time = _opt_utc(raw.get("funding_time"))
        fr_now = _finite(raw.get("funding_rate"))
        fr_valid = fr_stat == "VALID" and fr_now is not None and _src_ok(fr_time, end_t)
        if fr_valid and fr_now is not None:
            fr_map[t] = fr_now
            fr_ord.append(t)
            fr_cnt_60.push(t, 1.0)
        else:
            fr_cnt_60.push(t, None)

        if fr_valid and fr_now is not None:
            fr_diff60: float | None = None
            if fr_cnt_60.count >= MIN_VALID_60M:
                fr_old60 = fr_map.get(t - hist_lookback_60)
                if fr_old60 is not None:
                    fr_diff60 = fr_now - fr_old60
            neg_hit = fr_now <= -0.0005 or (
                fr_diff60 is not None and fr_diff60 <= -0.0003
            )
            pos_hit = fr_now >= 0.0005 or (
                fr_diff60 is not None and fr_diff60 >= 0.0003
            )
            if neg_hit:
                st_neg = max(
                    abs(fr_now) / 0.0005 if fr_now <= -0.0005 else 0.0,
                    (
                        abs(fr_diff60) / 0.0003
                        if (fr_diff60 is not None and fr_diff60 <= -0.0003)
                        else 0.0
                    ),
                )
                _emit(
                    t,
                    "FUND_NEG_EXTREME",
                    st_neg,
                    {"funding_rate": fr_now, "fr_diff_60m": fr_diff60},
                )
            if pos_hit:
                st_pos = max(
                    fr_now / 0.0005 if fr_now >= 0.0005 else 0.0,
                    (
                        fr_diff60 / 0.0003
                        if (fr_diff60 is not None and fr_diff60 >= 0.0003)
                        else 0.0
                    ),
                )
                _emit(
                    t,
                    "FUND_POS_EXTREME",
                    st_pos,
                    {"funding_rate": fr_now, "fr_diff_60m": fr_diff60},
                )

        # ---- 7. Basis (atom 18) ----
        bas_stat = _opt_str(raw.get("basis_status"))
        bas_v = (
            _finite(raw.get("basis_mark_index_bps")) if bas_stat == "VALID" else None
        )
        basis_15.push(t, bas_v)
        if basis_15.count >= MIN_VALID_15M:
            bas_mean = basis_15.total / basis_15.count
            bl_basis15.add_and_prune(t, bas_mean)
            if bl_basis15.count >= MIN_HISTORY_1M:
                p02 = bl_basis15.quantile(0.02)
                if bas_mean <= -25.0 and bas_mean <= p02:
                    _emit(
                        t,
                        "BASIS_DISC_15M",
                        abs(bas_mean) / 25.0,
                        {"basis_15m": bas_mean, "p02": p02},
                    )

        # ---- 8. Liquidations (Part-B-only B2 & B3, >= OKX_LIQ_START) ----
        liq_stat = _opt_str(raw.get("liq_status"))
        sl_v: float | None = None
        ll_v: float | None = None
        if t >= OKX_LIQ_START:
            if liq_stat == "OBSERVED":
                sl_v = _finite_nonneg(raw.get("short_liq_usd"))
                if sl_v is None:
                    sl_v = 0.0
                ll_v = _finite_nonneg(raw.get("long_liq_usd"))
                if ll_v is None:
                    ll_v = 0.0
            elif liq_stat == "NONE_OBSERVED":
                sl_v = 0.0
                ll_v = 0.0
        sliq_15.push(t, sl_v)
        lliq_15.push(t, ll_v)

        if (
            t >= OKX_LIQ_START
            and liq_stat == "OBSERVED"
            and sliq_15.count >= MIN_VALID_15M
            and vol_15m is not None
        ):
            liq_floor = max(10_000.0, 0.01 * vol_15m)
            lb_flag = 1.0 if t < LIQ_ACCURATE_START_UTC else 0.0
            if sl_v is not None and sl_v > 0.0 and sliq_15.total >= liq_floor:
                _emit(
                    t,
                    "SHORT_LIQ_BURST_15M",
                    sliq_15.total / liq_floor,
                    {
                        "short_liq_15m": sliq_15.total,
                        "vol_15m": vol_15m,
                        "liq_lower_bound_strong": lb_flag,
                    },
                )
            if ll_v is not None and ll_v > 0.0 and lliq_15.total >= liq_floor:
                _emit(
                    t,
                    "LONG_LIQ_BURST_15M",
                    lliq_15.total / liq_floor,
                    {
                        "long_liq_15m": lliq_15.total,
                        "vol_15m": vol_15m,
                        "liq_lower_bound_strong": lb_flag,
                    },
                )

    return out
