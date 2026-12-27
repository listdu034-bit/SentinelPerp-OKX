"""Unit tests for Decision 52 v2 frozen OKX rules study (synthetic frames)."""

from __future__ import annotations

import asyncio
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from backend.opportunities.exit_signals import ExitTrigger
from backend.research import okx_rules_52 as r52

UTC = timezone.utc
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


def _bar(
    hour: datetime,
    *,
    close: float = 1.0,
    open_p: float | None = None,
    high: float | None = None,
    low: float | None = None,
    open_15m: float | None = None,
    post15_high: float | None = None,
    post15_low: float | None = None,
    minutes: int = 60,
    price_minutes: int = 60,
    trade_minutes: int = 60,
    volume_usd: float = 100_000.0,
    delta_usd: float = 10_000.0,
    delta_paired_volume_usd: float | None = None,
    oi_minutes: int = 60,
    oi_coin: float = 1_000_000.0,
    acc_ls_minutes: int = 60,
    account_ls: float = 1.0,
    funding_minutes: int = 60,
    funding_last: float = 0.0001,
    basis_minutes: int = 60,
    basis_1h: float = 2.0,
    book_minutes: int = 60,
    depth_10bps_usd: float = 10_000.0,
    obi_valid_minutes: int = 60,
    obi_1h: float = 0.05,
) -> r52.HourlyBar:
    o = close if open_p is None else open_p
    hi = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    o15 = o if open_15m is None else open_15m
    p15_hi = hi if post15_high is None else post15_high
    p15_lo = lo if post15_low is None else post15_low
    dpv = volume_usd if delta_paired_volume_usd is None else delta_paired_volume_usd
    return r52.HourlyBar(
        hour=hour,
        minutes=minutes,
        price_minutes=price_minutes,
        open=o,
        high=hi,
        low=lo,
        close=close,
        open_15m=o15,
        post15_high=p15_hi,
        post15_low=p15_lo,
        trade_minutes=trade_minutes,
        volume_usd=volume_usd,
        delta_usd=delta_usd,
        delta_paired_volume_usd=dpv,
        oi_minutes=oi_minutes,
        oi_coin=oi_coin,
        acc_ls_minutes=acc_ls_minutes,
        account_ls=account_ls,
        funding_minutes=funding_minutes,
        funding_last=funding_last,
        basis_minutes=basis_minutes,
        basis_1h=basis_1h,
        book_minutes=book_minutes,
        depth_10bps_usd=depth_10bps_usd,
        obi_valid_minutes=obi_valid_minutes,
        obi_1h=obi_1h,
    )


def _make_baseline_series(
    signal_time: datetime,
    *,
    warmup_hours: int = 180,
    post_hours: int = 80,
    base_price: float = 1.0,
    base_vol: float = 100_000.0,
    base_oi: float = 1_000_000.0,
    base_acc: float = 1.0,
    base_depth: float = 10_000.0,
    base_basis: float = 2.0,
    base_obi: float = 0.05,
) -> dict[datetime, r52.HourlyBar]:
    """Build full-coverage flat hourly bars around ``signal_time``."""
    out: dict[datetime, r52.HourlyBar] = {}
    start_h = signal_time - timedelta(hours=warmup_hours)
    end_h = signal_time + timedelta(hours=post_hours)
    cur = start_h
    while cur <= end_h:
        out[cur] = _bar(
            cur,
            close=base_price,
            volume_usd=base_vol,
            delta_usd=0.0,
            oi_coin=base_oi,
            account_ls=base_acc,
            depth_10bps_usd=base_depth,
            basis_1h=base_basis,
            obi_1h=base_obi,
        )
        cur += HOUR
    return out


def _replace_bar(
    bars: dict[datetime, r52.HourlyBar],
    hour: datetime,
    **overrides: Any,
) -> None:
    d = r52.bar_to_dict(bars[hour])
    d["hour"] = hour
    d.update(overrides)
    bars[hour] = r52.bar_from_mapping(d)


def test_sql_hygiene_and_frozen_constants():
    """Verify read-only SQL bounds, timeout, and zero banned features."""
    assert "symbol = $1" in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert "time >= $2::timestamptz" in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert "time < $3::timestamptz" in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert "top_position_ls" not in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert "liq_usd" not in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert "oi_usd / price_close" in r52.EXTRACT_HOURLY_CHUNK_SQL
    assert r52.STATEMENT_TIMEOUT_MS == 20000
    assert r52.PRIMARY_COST == 0.0030
    assert r52.COST_LEVELS == (0.0030, 0.0010, 0.0050)
    assert r52.EXCLUDED_SYMBOLS == frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})


def test_embargo_downtime_exclusion_and_72h_path_censoring():
    """Verify exact train/holdout split, 72h embargo, and downtime rules."""
    assert r52.classify_split(datetime(2026, 11, 9, 12, 0, tzinfo=UTC)) is None
    assert r52.classify_split(datetime(2026, 11, 9, 13, 0, tzinfo=UTC)) == "train"
    assert r52.classify_split(datetime(2026, 12, 4, 23, 0, tzinfo=UTC)) == "train"
    # 72h embargo between train and holdout
    assert r52.classify_split(datetime(2026, 12, 5, 0, 0, tzinfo=UTC)) is None
    assert r52.classify_split(datetime(2026, 12, 7, 23, 0, tzinfo=UTC)) is None
    assert r52.classify_split(datetime(2026, 12, 8, 0, 0, tzinfo=UTC)) == "holdout"
    assert r52.classify_split(datetime(2026, 12, 21, 23, 0, tzinfo=UTC)) == "holdout"
    assert r52.classify_split(datetime(2026, 12, 22, 0, 0, tzinfo=UTC)) is None

    # Signal inside downtime
    assert r52.signal_in_downtime(datetime(2026, 11, 12, 10, 0, tzinfo=UTC)) is True
    assert r52.signal_in_downtime(datetime(2026, 11, 14, 4, 0, tzinfo=UTC)) is True
    assert r52.signal_in_downtime(datetime(2026, 11, 14, 5, 0, tzinfo=UTC)) is False
    # 72h path crossing downtime is censored even when signal is before downtime
    assert (
        r52.trade_path_crosses_downtime(datetime(2026, 11, 10, 12, 15, tzinfo=UTC))
        is True
    )
    assert (
        r52.trade_path_crosses_downtime(datetime(2026, 11, 15, 0, 15, tzinfo=UTC))
        is False
    )


def test_coverage_liquidity_btc_exclusion_and_24h_cooldown():
    """Verify >=48m/bar, >=80% lookback, liquidity gate, BTC exclusion, cooldown."""
    sig_t = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
    sig_h = sig_t - HOUR

    def _build_valid_b_and_e1(sym: str) -> list[r52.HourlyBar]:
        bars = _make_baseline_series(sig_t, post_hours=96)
        # Trigger B & E1 at sig_t (closing bar sig_h)
        _replace_bar(
            bars,
            sig_h,
            close=1.12,
            high=1.13,
            low=1.08,
            volume_usd=600_000.0,
            delta_usd=100_000.0,
            delta_paired_volume_usd=600_000.0,
            oi_coin=1_200_000.0,
            account_ls=0.88,
            funding_last=0.0002,
        )
        # Also trigger again 12h later (must be blocked by 24h cooldown)
        sig_h2 = sig_h + 12 * HOUR
        _replace_bar(
            bars,
            sig_h2,
            close=1.25,
            high=1.26,
            low=1.20,
            volume_usd=700_000.0,
            delta_usd=120_000.0,
            delta_paired_volume_usd=700_000.0,
            oi_coin=1_450_000.0,
            account_ls=0.75,
            funding_last=0.0002,
        )
        return list(bars.values())

    # 1) BTC-USDT-SWAP excluded; valid coin fires once (cooldown blocks +12h repeat)
    summary, trades = r52.run_study_on_frames(
        {
            "BTC-USDT-SWAP": _build_valid_b_and_e1("BTC-USDT-SWAP"),
            "TEST-USDT-SWAP": _build_valid_b_and_e1("TEST-USDT-SWAP"),
        },
        n_bootstrap=50,
    )
    assert summary["symbols"] == ["TEST-USDT-SWAP"]
    assert summary["counts"]["excluded_symbols"] == 1
    b_trades = [t for t in trades if t.rule == "B"]
    e1_trades = [t for t in trades if t.rule == "E1"]
    assert len(b_trades) == 1 and b_trades[0].signal_time == sig_t
    assert len(e1_trades) == 1 and e1_trades[0].signal_time == sig_t

    # 2) Per-hour coverage < 48 valid minutes on signal bar rejects signal
    bars_low_min = _make_baseline_series(sig_t)
    _replace_bar(
        bars_low_min,
        sig_h,
        close=1.12,
        high=1.13,
        trade_minutes=47,
        volume_usd=600_000.0,
        delta_usd=100_000.0,
        delta_paired_volume_usd=600_000.0,
        oi_coin=1_200_000.0,
        account_ls=0.88,
    )
    _, trades_low_min = r52.run_study_on_frames(
        {"LOWM-USDT-SWAP": list(bars_low_min.values())}, n_bootstrap=20
    )
    assert [t for t in trades_low_min if t.rule == "B"] == []

    # 3) Lookback coverage < 80% over 6h OI window rejects B
    bars_low_lb = _make_baseline_series(sig_t)
    for k in (1, 2):
        _replace_bar(bars_low_lb, sig_h - k * HOUR, oi_minutes=0, oi_coin=None)
    _replace_bar(
        bars_low_lb,
        sig_h,
        close=1.12,
        high=1.13,
        volume_usd=600_000.0,
        delta_usd=100_000.0,
        delta_paired_volume_usd=600_000.0,
        oi_coin=1_200_000.0,
        account_ls=0.88,
    )
    _, trades_low_lb = r52.run_study_on_frames(
        {"LOWLB-USDT-SWAP": list(bars_low_lb.values())}, n_bootstrap=20
    )
    assert [t for t in trades_low_lb if t.rule == "B"] == []

    # 4) Liquidity gate: depth_6h < $2,000 or vol_24h < $500k skips entry
    bars_thin = _make_baseline_series(sig_t, base_depth=1_500.0)
    _replace_bar(
        bars_thin,
        sig_h,
        close=1.12,
        high=1.13,
        volume_usd=600_000.0,
        delta_usd=100_000.0,
        delta_paired_volume_usd=600_000.0,
        oi_coin=1_200_000.0,
        depth_10bps_usd=1_500.0,
    )
    _, trades_thin = r52.run_study_on_frames(
        {"THIN-USDT-SWAP": list(bars_thin.values())}, n_bootstrap=20
    )
    assert [t for t in trades_thin if t.rule == "B"] == []


def test_t_plus_15m_entry_bracket_stop_first_and_short_stop_min_h_20pct():
    """Verify t+15m open entry, post15 H/L, conservative stop-first, short stop."""
    sig_t = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
    bars = _make_baseline_series(sig_t)

    # First hour at sig_t has open_15m=1.20 (differs from open=1.00 and pre-15m dip).
    # Pre-15m low=0.50 MUST NOT stop out the trade; post15_low=1.18 stays above -10%.
    _replace_bar(
        bars,
        sig_t,
        open=1.00,
        low=0.50,
        high=1.22,
        close=1.21,
        open_15m=1.20,
        post15_high=1.22,
        post15_low=1.18,
    )
    # Bar sig_t + 1h stays flat around entry; sig_t + 2h hits +20% target (1.44)
    _replace_bar(bars, sig_t + HOUR, high=1.25, low=1.19, close=1.22)
    _replace_bar(bars, sig_t + 2 * HOUR, high=1.45, low=1.19, close=1.40)
    tr_win = r52.simulate_long_bracket("E1", "train", "AAA-USDT-SWAP", sig_t, bars)
    assert tr_win is not None
    assert tr_win.entry_time == sig_t + timedelta(minutes=15)
    assert tr_win.entry_price == 1.20
    assert tr_win.exit_reason == "target"
    assert abs(tr_win.gross_return - 0.20) < 1e-9

    # Same-bar touch of BOTH stop (-10%=1.08) and target (+20%=1.44) -> stop-first
    _replace_bar(bars, sig_t + 2 * HOUR, high=1.50, low=1.05, close=1.40)
    tr_sf = r52.simulate_long_bracket("E1", "train", "AAA-USDT-SWAP", sig_t, bars)
    assert tr_sf is not None
    assert tr_sf.exit_reason == "stop"
    assert abs(tr_sf.gross_return - (-0.10)) < 1e-9

    # Short stop = min(H, entry * 1.20):
    # Case A: H=1.30 < entry*1.20 (1.44) -> stops at H=1.30
    bars_s = _make_baseline_series(sig_t, base_price=1.20)
    _replace_bar(
        bars_s,
        sig_t,
        open_15m=1.20,
        post15_high=1.21,
        post15_low=1.19,
        high=1.21,
        low=1.19,
        close=1.20,
    )
    _replace_bar(bars_s, sig_t + 3 * HOUR, high=1.31, low=1.15, close=1.25)
    tr_sh = r52.simulate_short_bracket(
        "S1", "train", "AAA-USDT-SWAP", sig_t, 1.30, bars_s
    )
    assert tr_sh is not None
    assert tr_sh.exit_reason == "stop"
    assert abs(tr_sh.exit_price - 1.30) < 1e-9
    assert abs(tr_sh.gross_return - (1.20 - 1.30) / 1.20) < 1e-9

    # Case B: H=2.00 > entry*1.20 (1.44) -> capped at entry*1.20=1.44
    _replace_bar(bars_s, sig_t + 3 * HOUR, high=1.46, low=1.15, close=1.40)
    tr_sc = r52.simulate_short_bracket(
        "S1", "train", "AAA-USDT-SWAP", sig_t, 2.00, bars_s
    )
    assert tr_sc is not None
    assert tr_sc.exit_reason == "stop"
    assert abs(tr_sc.exit_price - 1.44) < 1e-9
    assert abs(tr_sc.gross_return - (-0.20)) < 1e-9

    # Case C: short target -20% (0.96)
    _replace_bar(bars_s, sig_t + 3 * HOUR, high=1.22, low=0.95, close=0.98)
    tr_st = r52.simulate_short_bracket(
        "S1", "train", "AAA-USDT-SWAP", sig_t, 1.35, bars_s
    )
    assert tr_st is not None
    assert tr_st.exit_reason == "target"
    assert abs(tr_st.gross_return - 0.20) < 1e-9


def test_all_eight_rules_f1_f2_x1_x2_exit_benchmarks_and_s1_s2():
    """Exercise E1, E2, F1, F2, X1, X2, X benchmarks, S1, S2 on synthetic coins."""
    sig_t = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)  # holdout
    sig_h = sig_t - HOUR

    # Coin 1: triggers B, E1, F1_kept, F2_vetoed, X1, X2, X_trail_15, X_exit_signals
    b1 = _make_baseline_series(sig_t, base_vol=100_000.0)
    # Last 3h negative delta + negative OBI + near 24h high -> F2 vetoed
    # 6h delta positive overall (earlier 3h big positive, last 3h tiny negative) -> E1!
    for k in (5, 4, 3):
        _replace_bar(
            b1,
            sig_h - k * HOUR,
            volume_usd=100_000.0,
            delta_usd=80_000.0,
            delta_paired_volume_usd=100_000.0,
        )
    for k in (2, 1):
        _replace_bar(
            b1,
            sig_h - k * HOUR,
            volume_usd=100_000.0,
            delta_usd=-5_000.0,
            delta_paired_volume_usd=100_000.0,
            obi_1h=-0.10,
        )
    _replace_bar(
        b1,
        sig_h,
        close=1.14,
        high=1.15,
        low=1.10,
        volume_usd=600_000.0,
        delta_usd=-1_000.0,
        delta_paired_volume_usd=600_000.0,
        oi_coin=1_200_000.0,
        account_ls=0.85,  # -15% -> E1 passes, F1 kept
        funding_last=0.0002,
        basis_1h=5.0,
        obi_1h=-0.15,
    )
    # Post-entry path: open_15m=1.15, rallies to 1.30 at +1h, stalls, X1 fires at +5h,
    # X2 fires at +4h, crashes to 0.90 by +72h
    _replace_bar(
        b1, sig_t, open_15m=1.15, post15_high=1.20, post15_low=1.14, close=1.20
    )
    _replace_bar(
        b1,
        sig_t + HOUR,
        open_15m=1.20,
        high=1.30,
        low=1.19,
        close=1.30,
        oi_coin=1_250_000.0,
        basis_1h=4.0,
    )
    for k in (2, 3, 4):
        _replace_bar(
            b1,
            sig_t + k * HOUR,
            open_15m=1.28,
            high=1.29,
            low=1.25,
            close=1.27,
            delta_usd=-20_000.0,
            delta_paired_volume_usd=100_000.0,
            obi_1h=-0.20,
            oi_coin=1_240_000.0,
            basis_1h=3.0,
        )
    # At sig_t + 5h close (bar sig_t + 4h): X2 has hours_since_new_high=3 (new high at
    # sig_t+2h close = bar sig_t+1h), delta_ratio_3h<0, obi_3h<0 -> exits at +5h+15m!
    # At sig_t + 6h close (bar sig_t + 5h): OI -12% over 3h & basis < t-6h -> X1!
    _replace_bar(
        b1,
        sig_t + 5 * HOUR,
        open_15m=1.26,
        high=1.27,
        low=1.22,
        close=1.24,
        delta_usd=-30_000.0,
        delta_paired_volume_usd=100_000.0,
        oi_coin=1_050_000.0,
        basis_1h=-2.0,
    )
    _replace_bar(b1, sig_t + 6 * HOUR, open_15m=1.22, high=1.23, low=1.05, close=1.08)
    for k in range(7, 75):
        _replace_bar(
            b1, sig_t + k * HOUR, open_15m=0.95, high=0.96, low=0.90, close=0.92
        )

    # Coin 2: triggers E2 (ret_6h=+8% in [5%,15%), vol_x=12, oi+25%, acc-8%, delta>1%)
    b2 = _make_baseline_series(sig_t, base_vol=100_000.0)
    _replace_bar(
        b2,
        sig_h,
        close=1.08,
        high=1.09,
        low=1.05,
        volume_usd=1_200_000.0,
        delta_usd=60_000.0,
        delta_paired_volume_usd=1_200_000.0,
        oi_coin=1_250_000.0,
        account_ls=0.92,
    )
    _replace_bar(b2, sig_t, open_15m=1.08, post15_high=1.10, post15_low=1.07)
    _replace_bar(b2, sig_t + 2 * HOUR, high=1.35, low=1.07, close=1.32)

    # Coin 3: triggers B + F1_vetoed (acc_ls_chg_6h = +10% >= +5%)
    b3 = _make_baseline_series(sig_t, base_vol=100_000.0)
    _replace_bar(
        b3,
        sig_h,
        close=1.12,
        high=1.13,
        low=1.09,
        volume_usd=600_000.0,
        delta_usd=50_000.0,
        delta_paired_volume_usd=600_000.0,
        oi_coin=1_200_000.0,
        account_ls=1.10,
    )
    _replace_bar(b3, sig_t, open_15m=1.12, post15_high=1.13, post15_low=0.98)

    # Coin 4: triggers S1 (basis_1h < 0) AND S2 (acc_ls_chg_6h >= +5%)
    b4 = _make_baseline_series(sig_t, base_vol=100_000.0)
    # Rally from 1.00 to H=1.50 (+50% >= +30%) 4h before sig_h -> hours_since_new_high=4
    _replace_bar(b4, sig_h - 4 * HOUR, close=1.50, high=1.52, low=1.30)
    for k in (3, 2, 1):
        _replace_bar(
            b4,
            sig_h - k * HOUR,
            close=1.42,
            high=1.44,
            low=1.38,
            delta_usd=-20_000.0,
            delta_paired_volume_usd=100_000.0,
        )
    _replace_bar(
        b4,
        sig_h,
        close=1.30,  # <= 0.90 * 1.50 = 1.35
        high=1.35,
        low=1.29,
        oi_coin=1_100_000.0,  # +10% >= +5%
        delta_usd=-30_000.0,
        delta_paired_volume_usd=100_000.0,
        basis_1h=-5.0,
        account_ls=1.08,  # +8% >= +5%
    )
    _replace_bar(b4, sig_t, open_15m=1.30, post15_high=1.31, post15_low=1.28)
    _replace_bar(b4, sig_t + 3 * HOUR, high=1.29, low=1.00, close=1.02)

    exits = {
        "C1-USDT-SWAP": [
            ExitTrigger(
                signal="top_watch",
                event_at=sig_t + 3 * HOUR + timedelta(minutes=5),
            )
        ]
    }
    summary, trades = r52.run_study_on_frames(
        {
            "C1-USDT-SWAP": list(b1.values()),
            "C2-USDT-SWAP": list(b2.values()),
            "C3-USDT-SWAP": list(b3.values()),
            "C4-USDT-SWAP": list(b4.values()),
        },
        exit_events_by_symbol=exits,
        n_bootstrap=100,
        seed=52,
    )
    by_rule = {r: [t for t in trades if t.rule == r] for r in r52.RULE_ORDER}
    assert len(by_rule["B"]) == 2  # C1 and C3
    assert [t.symbol for t in by_rule["E1"]] == ["C1-USDT-SWAP"]
    assert [t.symbol for t in by_rule["E2"]] == ["C2-USDT-SWAP"]
    assert [t.symbol for t in by_rule["F1_kept"]] == ["C1-USDT-SWAP"]
    assert [t.symbol for t in by_rule["F1_vetoed"]] == ["C3-USDT-SWAP"]
    assert [t.symbol for t in by_rule["F2_vetoed"]] == ["C1-USDT-SWAP"]
    assert [t.symbol for t in by_rule["F2_kept"]] == ["C3-USDT-SWAP"]
    c1_x1 = next(t for t in by_rule["X1"] if t.symbol == "C1-USDT-SWAP")
    c1_x2 = next(t for t in by_rule["X2"] if t.symbol == "C1-USDT-SWAP")
    c1_xs = next(t for t in by_rule["X_exit_signals"] if t.symbol == "C1-USDT-SWAP")
    c1_tr = next(t for t in by_rule["X_trail_15"] if t.symbol == "C1-USDT-SWAP")
    assert c1_x1.exit_reason == "x1_unwind"
    assert c1_x2.exit_reason == "x2_absorption"
    assert c1_xs.exit_reason == "exit_signal:top_watch"
    assert c1_tr.exit_reason == "trail_15"
    assert len(by_rule["S1"]) == 1 and by_rule["S1"][0].exit_reason == "target"
    assert len(by_rule["S2"]) == 1 and by_rule["S2"][0].exit_reason == "target"

    # All 3 costs present and ordered (10bp > 30bp > 50bp mean net)
    m_e2 = summary["metrics"]["E2"]["holdout"]
    assert (
        m_e2["10bp"]["mean_net"]
        > m_e2["30bp"]["mean_net"]
        > m_e2["50bp"]["mean_net"]
    )


def test_day_clustered_bootstrap_concentration_pass_bar_and_offline_cache(
    tmp_path: Path,
):
    """Verify deterministic bootstrap, drop-best-day/coin, pass bar & cache."""
    # Construct 30 train trades across 10 days & 5 coins (well-diversified winners)
    trades_good: list[r52.TradeRecord] = []
    base_d = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    coins = [f"COIN{i}-USDT-SWAP" for i in range(5)]
    for i in range(30):
        st = base_d + (i % 10) * DAY + (i // 10) * HOUR
        gross = 0.20 if (i % 3 != 0) else -0.10
        trades_good.append(
            r52.TradeRecord(
                rule="E1",
                split="train",
                symbol=coins[i % 5],
                direction="long",
                signal_time=st,
                entry_time=st + timedelta(minutes=15),
                entry_price=1.0,
                exit_time=st + 10 * HOUR,
                exit_price=1.0 + gross,
                exit_reason="target" if gross > 0 else "stop",
                gross_return=gross,
                hold_hours=9.75,
            )
        )
    m1 = r52.summarize_trades(trades_good, cost=0.0030, n_bootstrap=400, seed=52)
    m2 = r52.summarize_trades(trades_good, cost=0.0030, n_bootstrap=400, seed=52)
    assert m1 == m2  # deterministic seeded bootstrap
    assert m1["n"] == 30 and m1["days"] == 10 and m1["coins"] == 5
    assert m1["ci95"][0] > 0.0 and m1["ci90"][0] >= m1["ci95"][0]
    assert m1["drop_best_day_mean"] > 0.0
    assert m1["drop_best_coin_mean"] > 0.0
    assert m1["max_coin_pnl_share"] <= 0.30
    checks, fails = r52._check_train_bar(m1)
    assert fails == [] and all(checks.values())

    # Single-coin dominance fails coin_share<=30% and drop_best_coin>0
    trades_conc: list[r52.TradeRecord] = []
    for i in range(30):
        st = base_d + (i % 10) * DAY
        sym = "DOM-USDT-SWAP" if i < 20 else coins[i % 4]
        gross = 0.20 if sym == "DOM-USDT-SWAP" else -0.05
        trades_conc.append(
            r52.TradeRecord(
                rule="E1",
                split="train",
                symbol=sym,
                direction="long",
                signal_time=st,
                entry_time=st + timedelta(minutes=15),
                entry_price=1.0,
                exit_time=st + 10 * HOUR,
                exit_price=1.0 + gross,
                exit_reason="target" if gross > 0 else "stop",
                gross_return=gross,
                hold_hours=9.75,
            )
        )
    mc = r52.summarize_trades(trades_conc, cost=0.0030, n_bootstrap=200, seed=52)
    assert mc["drop_best_coin_mean"] < 0.0
    assert mc["max_coin_pnl_share"] > 0.30
    _, fails_c = r52._check_train_bar(mc)
    assert "drop_best_coin>0" in fails_c
    assert "coin_share<=30%" in fails_c

    # Offline csv.gz cache round-trip + CLI output files (json, md, csv)
    sig_t = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    bars_c = _make_baseline_series(sig_t)
    _replace_bar(
        bars_c,
        sig_t - HOUR,
        close=1.08,
        high=1.09,
        volume_usd=1_200_000.0,
        delta_usd=60_000.0,
        delta_paired_volume_usd=1_200_000.0,
        oi_coin=1_250_000.0,
        account_ls=0.92,
    )
    _replace_bar(bars_c, sig_t, open_15m=1.08, post15_high=1.10, post15_low=1.07)
    _replace_bar(bars_c, sig_t + 2 * HOUR, high=1.35, low=1.07, close=1.32)

    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    r52.save_symbol_cache(cache_dir, "CACHE-USDT-SWAP", list(bars_c.values()))
    (cache_dir / "symbols.json").write_text(json.dumps(["CACHE-USDT-SWAP"]))
    (cache_dir / "exit_events.json").write_text(json.dumps({}))
    (cache_dir / "t4_journal.json").write_text(json.dumps([]))

    args = r52.parse_args(
        ["--out", str(tmp_path), "--offline", "--bootstrap", "100", "--seed", "52"]
    )
    summary_out = asyncio.run(r52.run_cli(args))
    assert (tmp_path / "summary.json").exists()
    assert (tmp_path / "report.md").exists()
    assert (tmp_path / "trades.csv").exists()
    md = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "决策 52（v2.1 冻结版）" in md
    assert "共检验 10 条规则" in md
    assert "未通过" in md
    with (tmp_path / "trades.csv").open(encoding="utf-8") as fh:
        rows_csv = list(csv.DictReader(fh))
    assert any(r["rule"] == "E2" for r in rows_csv)
    assert summary_out["metrics"]["E2"]["holdout"]["30bp"]["n"] == 1


def test_v21_p1_p2_tokyo_exit_72h_cap_funding_sensitivity_and_pass_bar():
    """Verify v2.1 rules P1/P2, Tokyo exit (-5%/BE+10%/trail-20%), 72h cap & sens."""
    assert len(r52.PRIMARY_RULES) == 10
    assert "P1" in r52.PRIMARY_RULES and "P2" in r52.PRIMARY_RULES

    sig_t = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    # 1) Tokyo exit: initial -5% stop
    b_stop = _make_baseline_series(sig_t, base_price=1.00)
    _replace_bar(b_stop, sig_t, open_15m=1.00, post15_high=1.02, post15_low=0.98)
    _replace_bar(b_stop, sig_t + HOUR, high=1.01, low=0.94, close=0.95)
    tr_s = r52.simulate_tokyo_long_exit("P1", "holdout", "T1-USDT-SWAP", sig_t, b_stop)
    assert tr_s is not None
    assert tr_s.exit_reason == "stop_5pct"
    assert abs(tr_s.gross_return - (-0.05)) < 1e-9

    # 2) Tokyo exit: breakeven after +10%
    b_be = _make_baseline_series(sig_t, base_price=1.05)
    _replace_bar(b_be, sig_t, open_15m=1.00, post15_high=1.05, post15_low=0.99)
    _replace_bar(b_be, sig_t + HOUR, high=1.12, low=1.03, close=1.10)
    _replace_bar(b_be, sig_t + 2 * HOUR, high=1.08, low=0.98, close=0.99)
    tr_be = r52.simulate_tokyo_long_exit("P1", "holdout", "T2-USDT-SWAP", sig_t, b_be)
    assert tr_be is not None
    assert tr_be.exit_reason == "breakeven"
    assert abs(tr_be.exit_price - 1.00) < 1e-9
    assert abs(tr_be.gross_return) < 1e-9

    # 3) Tokyo exit: trail -20% after +100% rally past 72h vs 72h-cap variant
    b_tr = _make_baseline_series(sig_t, post_hours=95, base_price=1.50)
    _replace_bar(
        b_tr, sig_t, open_15m=1.00, post15_high=1.15, post15_low=0.99, close=1.12
    )
    for k in range(1, 75):
        px = 1.15 + k * 0.005
        _replace_bar(
            b_tr, sig_t + k * HOUR, open_15m=px, high=px + 0.01, low=px - 0.01, close=px
        )
    # Rally to 2.00 at +80h, drop to 1.58 at +82h -> trails out at 1.60 (+60%)
    for k in range(75, 81):
        _replace_bar(b_tr, sig_t + k * HOUR, high=2.00, low=1.52, close=1.95)
    _replace_bar(b_tr, sig_t + 81 * HOUR, high=1.96, low=1.90, close=1.92)
    _replace_bar(b_tr, sig_t + 82 * HOUR, high=1.90, low=1.58, close=1.62)
    tr_nocap = r52.simulate_tokyo_long_exit(
        "P1", "holdout", "T3-USDT-SWAP", sig_t, b_tr
    )
    tr_72h = r52.simulate_tokyo_long_exit(
        "P1_72h", "holdout", "T3-USDT-SWAP", sig_t, b_tr, max_hours=72
    )
    assert tr_nocap is not None and tr_72h is not None
    assert tr_nocap.exit_reason == "trail_20"
    assert abs(tr_nocap.gross_return - 0.60) < 1e-9
    assert tr_72h.exit_reason == "time_72h"
    assert tr_72h.hold_hours <= 72.5
    assert tr_nocap.gross_return > tr_72h.gross_return

    # 4) No time cap marks at last close when never stopped out
    b_mk = _make_baseline_series(sig_t, post_hours=10, base_price=1.20)
    _replace_bar(
        b_mk, sig_t, open_15m=1.00, post15_high=1.04, post15_low=0.98, close=1.03
    )
    for k in range(1, 11):
        px = 1.03 + k * 0.03
        _replace_bar(b_mk, sig_t + k * HOUR, high=px + 0.01, low=px - 0.01, close=px)
    tr_mk = r52.simulate_tokyo_long_exit("P1", "holdout", "T4-USDT-SWAP", sig_t, b_mk)
    assert tr_mk is not None
    assert tr_mk.exit_reason == "mark_last_close"
    assert abs(tr_mk.exit_price - 1.33) < 1e-9

    # 5) End-to-end P1 (0 < fr <= 0.01%), P1_fr_gt_1bp (fr > 0.01%), and P2 veto
    sig_tr = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
    sig_ho = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    def _p_coin(
        st: datetime, *, fr: float, basis: float, drop_after: bool = False
    ) -> list[r52.HourlyBar]:
        bars = _make_baseline_series(st, base_price=1.00)
        _replace_bar(
            bars,
            st - HOUR,
            close=1.12,
            high=1.13,
            low=1.08,
            oi_coin=1_050_000.0,  # +5% >= +3%
            account_ls=0.82,  # -18% <= -15%
            funding_last=fr,
            basis_1h=basis,
        )
        _replace_bar(bars, st, open_15m=1.12, post15_high=1.13, post15_low=1.10)
        if drop_after:
            _replace_bar(bars, st + HOUR, high=1.11, low=1.00, close=1.01)
        else:
            for k in range(1, 75):
                _replace_bar(bars, st + k * HOUR, high=1.25, low=1.11, close=1.20)
        return list(bars.values())

    summary, trades = r52.run_study_on_frames(
        {
            # 0 < funding <= 0.01%: fires P1 & P1_72h ONLY (NOT P1_fr_gt_1bp)
            "P1LOW-USDT-SWAP": _p_coin(sig_ho, fr=0.00005, basis=3.0),
            # funding > 0.01%: fires P1, P1_72h, P1_fr_gt_1bp, P1_fr_gt_1bp_72h
            "P1HI-USDT-SWAP": _p_coin(sig_ho, fr=0.0002, basis=4.0),
            # P2 in train (funding < 0) and holdout (basis < 0), both lose -> P2 passes!
            "P2TR-USDT-SWAP": _p_coin(sig_tr, fr=-0.0001, basis=2.0, drop_after=True),
            "P2HO-USDT-SWAP": _p_coin(sig_ho, fr=0.0002, basis=-2.0, drop_after=True),
        },
        n_bootstrap=80,
        seed=52,
    )
    assert summary["rules_tested_count"] == 10
    p1_syms = sorted(t.symbol for t in trades if t.rule == "P1")
    p1s_syms = sorted(t.symbol for t in trades if t.rule == "P1_fr_gt_1bp")
    p2_syms = sorted(t.symbol for t in trades if t.rule == "P2")
    assert p1_syms == ["P1HI-USDT-SWAP", "P1LOW-USDT-SWAP"]
    assert p1s_syms == ["P1HI-USDT-SWAP"]
    assert p2_syms == ["P2HO-USDT-SWAP", "P2TR-USDT-SWAP"]
    assert len([t for t in trades if t.rule == "P1_72h"]) == 2
    assert len([t for t in trades if t.rule == "P1_fr_gt_1bp_72h"]) == 1
    assert len([t for t in trades if t.rule == "P2_72h"]) == 2

    v_p2 = summary["verdicts"]["P2"]
    assert v_p2["passed_train"] is True
    assert v_p2["passed_holdout"] is True
    assert v_p2["passed_overall"] is True
    assert v_p2["rules_tested"] == 10

    md_p = r52.render_report_md(summary)
    assert "P2（共检验 10 条规则）" in md_p
    assert "**通过**（共检验 10 条规则）" in md_p
    assert "4.4 东京线索复现" in md_p
    assert "P1_fr_gt_1bp=" in md_p
