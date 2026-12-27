"""Unit tests for Decisions 53 & 54 OKX R1/R2 & dynamic position state machine."""

from __future__ import annotations

import asyncio
import csv
import gc
import json
import weakref
from datetime import datetime, timedelta, timezone
from pathlib import Path

from backend.research import okx_r1r2 as r12

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
BAR15 = timedelta(minutes=15)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


def _b15(
    tb: datetime,
    *,
    c: float = 1.0,
    h: float | None = None,
    low: float | None = None,
    vol_usd: float = 20_000.0,
    acc: float = 1.0,
    fr: float = 0.0001,
    oic: float = 1_000_000.0,
    valid_mins: int = 15,
    price_mins: int = 15,
    trade_mins: int = 15,
    oi_mins: int = 15,
    acc_mins: int = 15,
    funding_mins: int = 15,
) -> r12.Bar15:
    return r12.Bar15(
        tb=tb,
        o=c,
        h=c if h is None else h,
        low=c if low is None else low,
        c=c,
        vol_usd=vol_usd,
        acc=acc,
        fr=fr,
        oic=oic,
        valid_mins=valid_mins,
        price_mins=price_mins,
        trade_mins=trade_mins,
        oi_mins=oi_mins,
        acc_mins=acc_mins,
        funding_mins=funding_mins,
    )


def _m1(
    ts: datetime,
    *,
    c: float = 1.0,
    o: float | None = None,
    h: float | None = None,
    low: float | None = None,
    oic: float = 1_000_000.0,
    oi_status: str = "VALID",
    acc: float = 1.0,
    acc_status: str = "VALID",
    fr: float = 0.0001,
    fr_status: str = "VALID",
    trade_status: str = "VALID",
    vol: float | None = 10_000.0,
    delta: float | None = 0.0,
    sliq: float | None = 0.0,
    liq_status: str = "OBSERVED",
) -> r12.MinuteRow:
    op = c if o is None else o
    return r12.MinuteRow(
        time=ts,
        price_open=op,
        price_high=max(op, c) if h is None else h,
        price_low=min(op, c) if low is None else low,
        price_close=c,
        oi_usd=oic * c,
        oi_status=oi_status,
        account_ls_ratio=acc,
        account_ls_status=acc_status,
        funding_rate=fr,
        funding_status=fr_status,
        trade_status=trade_status,
        volume_usd=vol,
        delta_usd=delta,
        short_liq_usd=sliq,
        liq_status=liq_status,
    )


def _build_bars15_history(
    end_tb: datetime,
    *,
    days: int = 22,
    base_c: float = 1.0,
    base_acc: float = 1.5,
    base_oic: float = 1_000_000.0,
    base_fr: float = 0.0001,
    vol_per_15m: float = 20_000.0,
) -> dict[datetime, r12.Bar15]:
    out: dict[datetime, r12.Bar15] = {}
    n_bars = days * 96
    start_tb = end_tb - (n_bars - 1) * BAR15
    for i in range(n_bars):
        tb = start_tb + i * BAR15
        # Slight deterministic spread in acc/c so 7d percentile & 30d range are defined
        acc = base_acc + (i % 10) * 0.05
        c = base_c + (i % 5) * 0.01
        out[tb] = _b15(tb, c=c, acc=acc, oic=base_oic, fr=base_fr, vol_usd=vol_per_15m)
    return out


def test_sql_hygiene_funding_conversion_and_causal_percentile():
    """Verify read-only SQL bounds, funding bps/h 8h vs 4h, and causal 7d rank."""
    for sql in (r12.EXTRACT_BARS15_CHUNK_SQL, r12.EXTRACT_1M_CHUNK_SQL):
        assert "symbol = $1" in sql
        assert "time >= $2::timestamptz" in sql
        assert "time < $3::timestamptz" in sql
    assert "oi_usd / price_close" in r12.EXTRACT_BARS15_CHUNK_SQL
    assert r12.STATEMENT_TIMEOUT_MS == 20000

    # Funding -0.0003: -0.375 bps/h (8h -> normal) vs -0.75 bps/h (4h -> short_keg)
    fr8 = r12.funding_to_bps_per_hour(-0.0003, interval_hours=8)
    fr4 = r12.funding_to_bps_per_hour(-0.0003, interval_hours=4)
    assert fr8 is not None and abs(fr8 - (-0.375)) < 1e-9
    assert fr4 is not None and abs(fr4 - (-0.75)) < 1e-9
    assert r12.classify_r1_group(fr8, 0.10, 0.05) == "normal"
    assert r12.classify_r1_group(fr4, 0.10, 0.05) == "short_keg"

    # Causal 7d percentile: future low values after mark_tb MUST NOT change acc_q
    t_mark = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    bars_a = _build_bars15_history(t_mark, days=8, base_acc=1.5)
    bars_a[t_mark] = _b15(t_mark, acc=1.0)  # lowest in trailing 7d
    st_before = r12.Bars15Index(list(bars_a.values())).state_at_mark(t_mark)
    assert st_before["acc_q"] is not None and st_before["acc_q"] <= 0.05

    # Append 200 future bars with acc=0.2 after t_mark -> causal rank unchanged
    bars_b = dict(bars_a)
    for k in range(1, 201):
        tb_f = t_mark + k * BAR15
        bars_b[tb_f] = _b15(tb_f, acc=0.2)
    st_after = r12.Bars15Index(list(bars_b.values())).state_at_mark(t_mark)
    assert st_after["acc_q"] == st_before["acc_q"]


def test_r1_first_crossing_state_at_s_oi_coin_dedupe_and_4h_sensitivity():
    """Verify r15 first-crossing, s=t-15m state, same-minute coin OI, dedupe & 4h."""
    t_trig = datetime(2026, 12, 10, 12, 30, tzinfo=UTC)
    s_t = t_trig - BAR15  # 12:15
    bars15 = _build_bars15_history(t_trig + 4 * DAY, days=12, base_c=1.0, base_oic=1e6)
    # Set coin OI +5% at s_t's closed 15m bar (12:00) and acc low (<=20%)
    tb_s = r12.floor_15m(s_t) - BAR15  # 12:00
    bars15[tb_s] = _b15(tb_s, c=1.0, acc=0.90, oic=1_050_000.0, fr=-0.0006)

    # Build 1m rows across [t_trig - 30m, t_trig + 25h]
    m1_map: dict[datetime, r12.MinuteRow] = {}
    cur = t_trig - timedelta(minutes=30)
    while cur <= t_trig + 25 * HOUR:
        m1_map[cur] = _m1(cur, c=1.0, oic=1_050_000.0, acc=0.90, fr=-0.0006)
        cur += MINUTE

    # First crossing at t_trig (+4%), still >=+3% at t_trig+1m -> only t_trig fires
    m1_map[t_trig] = _m1(t_trig, c=1.04, oic=1_050_000.0, acc=0.90, fr=-0.0006)
    m1_map[t_trig + MINUTE] = _m1(
        t_trig + MINUTE, c=1.05, oic=1_050_000.0, acc=0.90, fr=-0.0006
    )
    # Second crossing 6h later -> blocked by 24h dedupe; crossing 24h+5m later -> fires
    t_dup = t_trig + 6 * HOUR
    m1_map[t_dup] = _m1(t_dup, c=1.05, oic=1_050_000.0, acc=0.90, fr=-0.0006)
    t_ok2 = t_trig + 24 * HOUR + 5 * MINUTE
    m1_map[t_ok2] = _m1(t_ok2, c=1.05, oic=1_050_000.0, acc=0.90, fr=-0.0006)

    r1_evs, _, _ = r12.detect_events_for_symbol(
        "AAA-USDT-SWAP",
        list(bars15.values()),
        list(m1_map.values()),
        funding_interval_hours=8,
    )
    assert [e.t for e in r1_evs] == [t_trig, t_ok2]
    assert r1_evs[0].group == "short_keg"
    assert r1_evs[0].frh is not None and r1_evs[0].frh < -0.5

    # State MUST be measured at s = t - 15m, NOT at t:
    # If funding is positive at s_t and only turns negative at t_trig -> normal, NOT R1!
    m1_late = dict(m1_map)
    m1_late[s_t] = _m1(s_t, c=1.0, oic=1_050_000.0, acc=0.90, fr=0.0002)
    m1_late[t_trig] = _m1(t_trig, c=1.04, oic=1_050_000.0, acc=0.90, fr=-0.0010)
    r1_late, _, _ = r12.detect_events_for_symbol(
        "AAA-USDT-SWAP",
        list(bars15.values()),
        list(m1_late.values()),
        funding_interval_hours=8,
    )
    assert r1_late[0].t == t_trig and r1_late[0].group == "normal"

    # Same-minute coin OI: price is 1.10 (oi_usd +10%) while coin OI stays flat (1e6)
    # -> oi24 == 0% (<= +3%), so group MUST be normal!
    m1_flatoi: dict[datetime, r12.MinuteRow] = {}
    cur = t_trig - timedelta(minutes=30)
    while cur <= t_trig + 25 * HOUR:
        px = 1.15 if cur == t_trig else 1.10
        m1_flatoi[cur] = _m1(cur, c=px, oic=1_000_000.0, acc=0.90, fr=-0.0006)
        cur += MINUTE
    r1_flatoi, _, _ = r12.detect_events_for_symbol(
        "AAA-USDT-SWAP",
        list(bars15.values()),
        list(m1_flatoi.values()),
        funding_interval_hours=8,
    )
    assert r1_flatoi[0].t == t_trig and r1_flatoi[0].group == "normal"


def test_r2_conditions_paired_exits_bracket_and_funding_carry():
    """Verify R2 crowded/control, paired exits (trail15/R2/72h), bracket & carry."""
    # 1) R2 classification: p30>=0.85 & r7d>0.30
    assert r12.classify_r2_group(0.90, 0.35, 0.15, -0.10) == "crowded"
    assert r12.classify_r2_group(0.90, 0.35, 0.50, 0.05) == "control"
    assert r12.classify_r2_group(0.90, 0.35, 0.85, 0.20) is None  # crowd_long excluded
    assert r12.classify_r2_group(0.80, 0.35, 0.15, -0.10) is None  # p30 < 0.85
    assert r12.classify_r2_group(0.90, 0.25, 0.15, -0.10) is None  # r7d <= 0.30

    # 2) Discrete funding carry: long receives -funding_rate every 8h (00, 08, 16 UTC)
    t0 = datetime(2026, 12, 10, 7, 0, tzinfo=UTC)
    m1_carry: dict[datetime, r12.MinuteRow] = {}
    for m in range(18 * 60 + 5):
        ts = t0 + m * MINUTE
        m1_carry[ts] = _m1(ts, c=1.0, fr=-0.0010)
    # Over (07:02, 23:02]: hits 08:00 and 16:00 under 8h -> 2 * (+0.0010) = +0.0020
    c8, n8 = r12.compute_settlement_carry(
        m1_carry, t0 + 2 * MINUTE, t0 + 16 * HOUR + 2 * MINUTE, side=1, interval_hours=8
    )
    assert n8 == 2 and abs(c8 - 0.0020) < 1e-12
    # Under 4h: hits 08:00, 12:00, 16:00, 20:00 -> 4 * (+0.0010) = +0.0040
    c4, n4 = r12.compute_settlement_carry(
        m1_carry, t0 + 2 * MINUTE, t0 + 16 * HOUR + 2 * MINUTE, side=1, interval_hours=4
    )
    assert n4 == 4 and abs(c4 - 0.0040) < 1e-12

    # 3) Paired exit: R2 fires at t+10m -> exits at open(t+11m)
    ev = r12.SignalEvent(
        signal="R1",
        group="short_keg",
        symbol="AAA-USDT-SWAP",
        t=t0,
        price_c=1.0,
        dv7_usd=2_000_000.0,
        liq_1m=True,
        frh=-1.0,
        acc=0.8,
        acc_q=0.1,
        oi24=0.1,
        r15=0.04,
        p30=None,
        r7d=None,
    )
    m1_px: dict[datetime, r12.MinuteRow] = {
        t0 + m * MINUTE: _m1(t0 + m * MINUTE, c=1.00, fr=-0.0010)
        for m in range(73 * 60)
    }
    m1_px[t0 + 2 * MINUTE] = _m1(t0 + 2 * MINUTE, o=1.00, c=1.01, fr=-0.0010)
    m1_px[t0 + 11 * MINUTE] = _m1(t0 + 11 * MINUTE, o=1.08, c=1.08, fr=-0.0010)
    tr_r2 = r12.simulate_r1_paired_trade(
        ev, m1_px, r2_times=[t0 + 10 * MINUTE], interval_hours=8
    )
    assert tr_r2 is not None
    assert tr_r2.exit_reason == "r2_exit"
    assert tr_r2.exit_time == t0 + 11 * MINUTE
    assert abs(tr_r2.gross_ret - 0.08) < 1e-9
    assert abs(tr_r2.net_ret - (0.08 - r12.FEE_ROUND_TRIP)) < 1e-9

    # 4) Paired exit: 15% trailing stop beats 72h timeout
    m1_tr = dict(m1_px)
    m1_tr[t0 + 20 * MINUTE] = _m1(t0 + 20 * MINUTE, c=1.40, h=1.40, low=1.35)
    m1_tr[t0 + 25 * MINUTE] = _m1(t0 + 25 * MINUTE, c=1.18, h=1.22, low=1.18)
    tr_t15 = r12.simulate_r1_paired_trade(ev, m1_tr, r2_times=[], interval_hours=8)
    assert tr_t15 is not None
    assert tr_t15.exit_reason == "trail15"
    assert abs(tr_t15.exit_price - 1.40 * 0.85) < 1e-9

    # 5) Paired exit: 72h timeout (includes 9 settlements of 8h carry)
    tr_to = r12.simulate_r1_paired_trade(ev, m1_px, r2_times=[], interval_hours=8)
    assert tr_to is not None
    assert tr_to.exit_reason == "timeout_72h"
    assert abs(tr_to.carry - 9 * 0.0010) < 1e-9

    # 6) Doc-75 bracket (+10% / -5% / 24h): TP10 hit vs SL5 hit (tie -> SL5)
    m1_br = dict(m1_px)
    m1_br[t0 + 15 * MINUTE] = _m1(t0 + 15 * MINUTE, c=1.10, h=1.11, low=1.02)
    tr_tp = r12.simulate_r1_bracket_trade(ev, m1_br, interval_hours=8)
    assert tr_tp is not None and tr_tp.exit_reason == "tp10"
    assert abs(tr_tp.gross_ret - 0.10) < 1e-9

    m1_br[t0 + 15 * MINUTE] = _m1(t0 + 15 * MINUTE, c=0.96, h=1.12, low=0.94)
    tr_sl = r12.simulate_r1_bracket_trade(ev, m1_br, interval_hours=8)
    assert tr_sl is not None and tr_sl.exit_reason == "sl5"
    assert abs(tr_sl.gross_ret - (-0.05)) < 1e-9


def test_downtime_censoring_pass_rules_controls_bootstrap_and_offline_cache(
    tmp_path: Path,
):
    """Verify downtime censoring, controls, bootstrap, pass rules & csv.gz cache."""
    # 1) Downtime censoring: 11-11 12:00 crosses 11-12 09:35 within 72h -> censored
    t_pre_dt = datetime(2026, 11, 11, 12, 0, tzinfo=UTC)
    bars_dt = _build_bars15_history(t_pre_dt + 4 * DAY, days=10, base_oic=1e6)
    tb_s = r12.floor_15m(t_pre_dt - BAR15) - BAR15
    bars_dt[tb_s] = _b15(tb_s, c=1.0, acc=0.8, oic=1_060_000.0, fr=-0.0008)
    m1_dt = [
        _m1(
            t_pre_dt + m * MINUTE,
            c=1.05 if m == 0 else 1.0,
            oic=1_060_000.0,
            acc=0.8,
            fr=-0.0008,
        )
        for m in range(-20, 73 * 60)
    ]
    b15_dt_list = list(bars_dt.values())
    sum_dt, evs_dt, trs_dt = r12.run_study_on_data(
        {"BTC-USDT-SWAP": b15_dt_list, "DT-USDT-SWAP": b15_dt_list},
        {"BTC-USDT-SWAP": m1_dt, "DT-USDT-SWAP": m1_dt},
        n_bootstrap=50,
    )
    assert sum_dt["funding_8h"]["counts"]["excluded_symbols"] == 1
    assert sum_dt["funding_8h"]["counts"]["r1_censored_downtime"] == 1
    assert evs_dt == [] and trs_dt == []

    # 2) Pass-rule evaluation + day-clustered bootstrap (R1 & R2 pass vs fail)
    base_d = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)
    r1_trades: list[r12.TradeRecord] = []
    for i in range(30):
        st = base_d + (i % 12) * DAY + (i // 12) * HOUR
        sym = f"C{i % 16}-USDT-SWAP"
        # R1 wins +8% net, same-day normal control loses -1% net
        r1_trades.append(
            r12.TradeRecord(
                model="bracket",
                group="short_keg",
                symbol=sym,
                t=st,
                entry_time=st + 2 * MINUTE,
                entry_price=1.0,
                exit_time=st + 6 * HOUR,
                exit_price=1.08,
                exit_reason="tp10",
                hold_minutes=358,
                gross_ret=0.08,
                carry=0.003,
                net_ret=0.08,
                liq_1m=True,
                dv7_usd=2_000_000.0,
            )
        )
        r1_trades.append(
            r12.TradeRecord(
                model="bracket",
                group="normal",
                symbol=f"N{i % 16}-USDT-SWAP",
                t=st,
                entry_time=st + 2 * MINUTE,
                entry_price=1.0,
                exit_time=st + 6 * HOUR,
                exit_price=0.99,
                exit_reason="sl5",
                hold_minutes=358,
                gross_ret=-0.01,
                carry=0.0,
                net_ret=-0.013,
                liq_1m=True,
                dv7_usd=2_000_000.0,
            )
        )
    res_r1_a = r12._summarize_r1_model(
        r1_trades, slice_name="all", n_bootstrap=300, seed=53
    )
    res_r1_b = r12._summarize_r1_model(
        r1_trades, slice_name="all", n_bootstrap=300, seed=53
    )
    assert res_r1_a == res_r1_b  # deterministic
    assert res_r1_a["passed"] is True
    assert res_r1_a["r1"]["n"] == 30
    assert res_r1_a["r1"]["coins"] == 16
    assert res_r1_a["r1"]["days"] == 12
    assert res_r1_a["vs_same_day_normal"]["ci95"][0] > 0.0

    # R2 passing set: n=25, 16 coins, 12 days, tot48=-8%, control=+1%, dn10=80%
    r2_evs: list[r12.SignalEvent] = []
    for i in range(25):
        st = base_d + (i % 12) * DAY + (i // 12) * HOUR
        r2_evs.append(
            r12.SignalEvent(
                signal="R2",
                group="crowded",
                symbol=f"R{i % 16}-USDT-SWAP",
                t=st,
                price_c=2.0,
                dv7_usd=2_000_000.0,
                liq_1m=True,
                frh=-0.2,
                acc=0.8,
                acc_q=0.1,
                oi24=0.1,
                r15=None,
                p30=0.92,
                r7d=0.45,
                entry_price=2.0,
                p48h=-0.09,
                carry48h=0.01,
                tot48h=-0.08,
                dn10_48h=(i % 5 != 0),  # 80% >= 65%
                missed_up10_48h=False,
                exit_now_tot=0.0,
                exit_trail8_tot=-0.04,
                exit_trail15_tot=-0.07,
            )
        )
        r2_evs.append(
            r12.SignalEvent(
                signal="R2",
                group="control",
                symbol=f"K{i % 16}-USDT-SWAP",
                t=st,
                price_c=2.0,
                dv7_usd=2_000_000.0,
                liq_1m=True,
                frh=0.05,
                acc=1.2,
                acc_q=0.5,
                oi24=0.1,
                r15=None,
                p30=0.92,
                r7d=0.45,
                entry_price=2.0,
                p48h=0.01,
                carry48h=0.0,
                tot48h=0.01,
                dn10_48h=False,
                missed_up10_48h=False,
                exit_now_tot=0.0,
                exit_trail8_tot=0.01,
                exit_trail15_tot=0.01,
            )
        )
    res_r2 = r12._summarize_r2(r2_evs, slice_name="all", n_bootstrap=300, seed=53)
    assert res_r2["passed"] is True
    assert res_r2["vs_same_day_control"]["diff_mean"] <= -0.05
    assert res_r2["vs_same_day_control"]["ci95"][1] < 0.0
    assert res_r2["r2"]["dn10_rate"] == 0.8

    # 3) Offline csv.gz cache + CLI generates md, json, events.csv, trades.csv
    t_ok = datetime(2026, 12, 10, 12, 30, tzinfo=UTC)
    b15_c = _build_bars15_history(t_ok + 4 * DAY, days=10, base_oic=1e6)
    tb_c = r12.floor_15m(t_ok - BAR15) - BAR15
    b15_c[tb_c] = _b15(tb_c, c=1.0, acc=0.8, oic=1_060_000.0, fr=-0.0008)
    m1_c = [
        _m1(
            t_ok + m * MINUTE,
            c=1.05 if m >= 0 else 1.0,
            o=1.05 if m >= 0 else 1.0,
            oic=1_060_000.0,
            acc=0.8,
            fr=-0.0008,
        )
        for m in range(-20, 73 * 60)
    ]
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    r12.save_bars15_cache(cache_dir, "OK-USDT-SWAP", list(b15_c.values()))
    r12.save_m1_day_cache(cache_dir, "OK-USDT-SWAP", "20261210", m1_c)
    (cache_dir / "symbols.json").write_text(json.dumps(["OK-USDT-SWAP"]))
    (cache_dir / "m1_manifest.json").write_text(
        json.dumps({"OK-USDT-SWAP": ["20261210"]})
    )

    args = r12.parse_args(
        ["--out", str(tmp_path), "--offline", "--bootstrap", "80", "--seed", "53"]
    )
    summary = asyncio.run(r12.run_cli(args))
    assert (tmp_path / "summary.json").exists()
    assert (tmp_path / "report.md").exists()
    assert (tmp_path / "events.csv").exists()
    assert (tmp_path / "trades.csv").exists()
    assert (tmp_path / "trades_state.csv").exists()
    assert summary["funding_8h"]["slices"]["all"]["r1_paired"]["r1"]["n"] == 1
    assert summary["funding_8h"]["slices"]["all"]["r1_bracket"]["r1"]["n"] == 1
    assert summary["dynamic_state_54"]["r1_underpowered"] is True
    assert summary["dynamic_state_54"]["primary_pool"] == "normal"
    md = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "决策 53" in md
    assert "决策 54" in md
    assert "4h 结算周期" in md
    assert "未通过" in md
    with (tmp_path / "events.csv").open(encoding="utf-8") as fh:
        ev_rows = list(csv.DictReader(fh))
    assert any(r["signal"] == "R1" and r["group"] == "short_keg" for r in ev_rows)
    with (tmp_path / "trades.csv").open(encoding="utf-8") as fh:
        tr_rows = list(csv.DictReader(fh))
    assert {r["model"] for r in tr_rows} == {"paired", "bracket"}
    with (tmp_path / "trades_state.csv").open(encoding="utf-8") as fh:
        st_rows = list(csv.DictReader(fh))
    assert len(st_rows) == 1
    assert st_rows[0]["pool"] == "r1"
    assert st_rows[0]["ctrl_c_exit_reason"] != ""


def _make_r1_event(
    t: datetime, *, symbol: str = "AAA-USDT-SWAP", group: str = "short_keg"
) -> r12.SignalEvent:
    return r12.SignalEvent(
        signal="R1",
        group=group,
        symbol=symbol,
        t=t,
        price_c=1.0,
        dv7_usd=2_000_000.0,
        liq_1m=True,
        frh=-1.0 if group == "short_keg" else 0.0,
        acc=0.8,
        acc_q=0.1,
        oi24=0.1,
        r15=0.04,
        p30=None,
        r7d=None,
    )


def test_dec54_state_priority_s2_latch_and_coverage_gate():
    """Verify strict priority S3 > S4 > S2 > S1 > neutral, S2 latch & VALID gating."""
    mark = datetime(2026, 12, 10, 14, 0, tzinfo=UTC)

    def _base_window(
        *,
        c_old60: float = 1.0,
        c_old30: float = 1.0,
        c_now: float = 1.0,
        oic_old60: float = 1_000_000.0,
        oic_old30: float = 1_000_000.0,
        oic_now: float = 1_000_000.0,
        acc_old60: float = 1.0,
        acc_now: float = 1.0,
        fr_now: float = 0.0001,
        delta: float = 0.0,
        sliq: float = 0.0,
    ) -> dict[datetime, r12.MinuteRow]:
        out: dict[datetime, r12.MinuteRow] = {}
        for back in range(61):
            ts = mark - back * MINUTE
            c = c_now if back == 0 else (c_old30 if back == 30 else c_old60)
            oic = oic_now if back == 0 else (oic_old30 if back == 30 else oic_old60)
            acc = acc_now if back == 0 else acc_old60
            out[ts] = _m1(
                ts,
                c=c,
                oic=oic,
                acc=acc,
                fr=fr_now if back == 0 else 0.0001,
                delta=delta,
                sliq=sliq if back == 5 else 0.0,
            )
        return out

    # 1) S3 beats S4 when BOTH hold and s2_seen=True; without s2_seen -> falls to S4
    m_both = _base_window(
        c_old60=1.0,
        c_old30=1.0,
        c_now=0.96,  # px_60m = -4% <= -3%
        oic_old60=1_000_000.0,
        oic_now=950_000.0,  # oi_60m < 0
        acc_old60=1.0,
        acc_now=1.15,  # ls_60m > 0
        fr_now=0.0010,  # > +0.05% (S3)
    )
    st_latched, _ = r12.classify_position_state(
        m_both,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=True,
    )
    assert st_latched == "S3"
    st_unlatched, _ = r12.classify_position_state(
        m_both,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=False,
    )
    assert st_unlatched == "S4"

    # 2) S3 OI+LS and S3 absorb clauses only trigger after s2_seen=True
    m_s3_oils = _base_window(oic_now=990_000.0, acc_now=1.12)
    assert (
        r12.classify_position_state(
            m_s3_oils,
            mark,
            entry_price=1.0,
            oi_entry=1_000_000.0,
            ls_post_low=1.0,
            s2_seen=True,
        )[0]
        == "S3"
    )
    assert (
        r12.classify_position_state(
            m_s3_oils,
            mark,
            entry_price=1.0,
            oi_entry=1_000_000.0,
            ls_post_low=1.0,
            s2_seen=False,
        )[0]
        == "neutral"
    )

    m_s3_abs = _base_window(c_old30=1.0, c_now=0.96, delta=500.0)
    assert (
        r12.classify_position_state(
            m_s3_abs,
            mark,
            entry_price=1.0,
            oi_entry=1_000_000.0,
            ls_post_low=1.0,
            s2_seen=True,
        )[0]
        == "S3"
    )

    # 3) S4 beats S2 when both hold (px_60m=-5.7%, px_30m=+4.2%)
    m_s4_s2 = _base_window(
        c_old60=1.06,
        c_old30=0.96,
        c_now=1.00,
        oic_old60=1_050_000.0,
        oic_old30=1_050_000.0,
        oic_now=1_000_000.0,  # oi_30m = -4.8% <= -2%, oi_60m < 0
        acc_old60=1.0,
        acc_now=1.05,  # ls_60m > 0
        delta=500.0,
    )
    assert (
        r12.classify_position_state(
            m_s4_s2,
            mark,
            entry_price=1.0,
            oi_entry=1_000_000.0,
            ls_post_low=1.0,
            s2_seen=False,
        )[0]
        == "S4"
    )

    # 4) S2 fires WITH or WITHOUT short_liq_30m > 0 (diagnostic flag only)
    m_s2_no_liq = _base_window(
        c_old30=1.0, c_now=1.04, oic_old30=1_000_000.0, oic_now=970_000.0, delta=500.0
    )
    assert r12.classify_position_state(
        m_s2_no_liq,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=False,
    ) == ("S2", False)

    m_s2_liq = _base_window(
        c_old30=1.0,
        c_now=1.04,
        oic_old30=1_000_000.0,
        oic_now=970_000.0,
        delta=500.0,
        sliq=1_200.0,
    )
    assert r12.classify_position_state(
        m_s2_liq,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=False,
    ) == ("S2", True)

    # 5) S1 fuel build: c >= entry - 3%, oi_60m > 0, ls_60m <= 0, dv_60m <= 0
    m_s1 = _base_window(
        c_now=0.98,
        oic_old60=1_000_000.0,
        oic_now=1_020_000.0,
        acc_old60=1.0,
        acc_now=0.98,
        delta=-200.0,
    )
    assert r12.classify_position_state(
        m_s1,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=False,
    ) == ("S1", False)

    # 6) Coverage / VALID gate: >20% missing trade_status in 30m -> S2 becomes neutral
    m_bad_cov = dict(m_s2_no_liq)
    for back in range(10):  # 10/30 invalid -> 66.7% < 80%
        ts = mark - back * MINUTE
        m_bad_cov[ts] = _m1(ts, c=1.04, oic=970_000.0, delta=500.0, trade_status="GAP")
    assert r12.classify_position_state(
        m_bad_cov,
        mark,
        entry_price=1.0,
        oi_entry=1_000_000.0,
        ls_post_low=1.0,
        s2_seen=False,
    ) == ("neutral", False)


def test_dec54_t2m_fill_safety_stop_before_fill_and_s2_latch():
    """Verify t+2m fill, +6m sens, S2 latch, and 1m safety stop intercepting fill."""
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    entry_t = t0 + 2 * MINUTE
    ev = _make_r1_event(t0)

    def _build_series(
        *,
        with_s2: bool = True,
        k71_low: float | None = None,
        k72_open: float = 1.12,
        k76_open: float = 1.09,
    ) -> dict[datetime, r12.MinuteRow]:
        out: dict[datetime, r12.MinuteRow] = {}
        for m in range(-70, 200):
            ts = entry_t + m * MINUTE
            # Pre-entry baseline (60m before entry_t)
            c = 1.00
            oic = 1_000_000.0
            acc = 1.00
            fr = 0.0001
            delta = 0.0
            sliq = 0.0
            # k=5..20: S1 fuel accumulation (oi up vs 60m, ls down, delta <= 0)
            if 5 <= m <= 20:
                c = 1.00
                oic = 1_030_000.0
                acc = 0.96
                delta = -100.0
            # k=35: S2 squeeze mark (px_30m = +6%, oi_30m = -5.8% <= -2%, dv_30m > 0)
            if with_s2 and 21 <= m <= 40:
                c = 1.06 if m >= 35 else 1.02
                oic = 970_000.0 if m >= 35 else 1_030_000.0
                acc = 0.95
                delta = 500.0
                sliq = 1_500.0 if m == 35 else 0.0
            # k=41..199: hold high at 1.10; at k=70 funding spikes > +0.05% -> S3
            if m >= 41:
                c = 1.10
                oic = 1_010_000.0
                acc = 0.98
                fr = 0.0010 if m == 70 else 0.0001
            op = c
            lo = c
            if m == 71 and k71_low is not None:
                lo = k71_low
            if m == 72:
                op = k72_open
            if m == 76:
                op = k76_open
            out[ts] = _m1(
                ts,
                c=c,
                o=op,
                h=max(op, c),
                low=min(op, lo),
                oic=oic,
                acc=acc,
                fr=fr,
                delta=delta,
                sliq=sliq,
            )
        return out

    # 1) Clean fill at open(t_mark + 2m) = open(entry_t + 72m) = 1.12; +6m = 1.09
    m_clean = _build_series(with_s2=True)
    tr2 = r12.simulate_dynamic_state_trade(
        ev, m_clean, pool="r1", mode="state", exit_delay_mins=2, horizon_mins=180
    )
    assert tr2 is not None
    assert tr2.exit_reason == "s3_exit"
    assert tr2.trigger_min == 70
    assert tr2.exit_time == entry_t + 72 * MINUTE
    assert abs(tr2.exit_price - 1.12) < 1e-9
    assert tr2.s2_seen is True and tr2.s2_first_min == 35
    assert tr2.s2_short_liq_flag is True
    assert tr2.marks_s1 > 0 and tr2.marks_s2 > 0 and tr2.marks_s3 == 1

    tr6 = r12.simulate_dynamic_state_trade(
        ev, m_clean, pool="r1", mode="state", exit_delay_mins=6, horizon_mins=180
    )
    assert tr6 is not None
    assert tr6.exit_reason == "s3_exit"
    assert tr6.exit_time == entry_t + 76 * MINUTE
    assert abs(tr6.exit_price - 1.09) < 1e-9

    # 2) 1m safety stop at k=71 (t_mark + 1m) intercepts BEFORE t+2m fill!
    # Peak is 1.10 -> sl5 = 0.95 > trail20 = 0.88 -> stop_px = 0.95 (safety_sl5)
    m_stop1 = _build_series(with_s2=True, k71_low=0.90)
    tr_s1 = r12.simulate_dynamic_state_trade(
        ev, m_stop1, pool="r1", mode="state", exit_delay_mins=2, horizon_mins=180
    )
    assert tr_s1 is not None
    assert tr_s1.exit_reason == "safety_sl5"
    assert tr_s1.exit_time == entry_t + 71 * MINUTE
    assert abs(tr_s1.exit_price - 0.95) < 1e-9

    # 3) Gap below safety stop on the t+2m open bar itself -> credited to safety stop
    m_gap = _build_series(with_s2=True, k72_open=0.91)
    tr_gap = r12.simulate_dynamic_state_trade(
        ev, m_gap, pool="r1", mode="state", exit_delay_mins=2, horizon_mins=180
    )
    assert tr_gap is not None
    assert tr_gap.exit_reason == "safety_sl5"
    assert tr_gap.exit_time == entry_t + 72 * MINUTE
    assert abs(tr_gap.exit_price - 0.91) < 1e-9

    # 4) Without S2 latch, S3 at k=70 MUST NOT fire -> holds to 180m timeout
    m_no_s2 = _build_series(with_s2=False)
    tr_ns2 = r12.simulate_dynamic_state_trade(
        ev, m_no_s2, pool="r1", mode="state", exit_delay_mins=2, horizon_mins=180
    )
    assert tr_ns2 is not None
    assert tr_ns2.s2_seen is False
    assert tr_ns2.exit_reason == "safety_72h"


def test_dec54_controls_d_and_d2_and_post_exit_savings():
    """Verify (d) S2-stratified random, (d2) price-only state, and savings vs (c)."""
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    entry_t = t0 + 2 * MINUTE
    ev1 = _make_r1_event(t0, symbol="S1-USDT-SWAP", group="normal")
    ev2 = _make_r1_event(t0 + 2 * HOUR, symbol="S2-USDT-SWAP", group="normal")

    # S1: S2 latches at k=35, funding-only S3 fires at k=70 (exit ~1.10), then crashes
    # to 0.90 at k=120 -> full state saves money vs (c) and beats (d2) which ignores fr!
    m1_s1: list[r12.MinuteRow] = []
    for m in range(-70, r12.STATE_SAFETY_HORIZON_MINS + 10):
        ts = entry_t + m * MINUTE
        c = 1.00
        oic = 1_000_000.0
        fr = 0.0001
        delta = 0.0
        if 25 <= m <= 40:
            c = 1.06 if m >= 35 else 1.02
            oic = 960_000.0 if m >= 35 else 1_000_000.0
            delta = 500.0
        elif 41 <= m <= 119:
            c = 1.10
            oic = 1_010_000.0
            fr = 0.0010 if m == 70 else 0.0001
        elif m >= 120:
            c = 0.90
            oic = 1_010_000.0
        m1_s1.append(_m1(ts, c=c, oic=oic, acc=1.0, fr=fr, delta=delta))

    # S2: price +5% at k=35 (NO OI drop -> full state does NOT latch S2), then -4% at
    # k=70 -> (d2) price-only latches S2 and exits S3, while full state does NOT!
    e2_t = ev2.t + 2 * MINUTE
    m1_s2: list[r12.MinuteRow] = []
    for m in range(-70, r12.STATE_SAFETY_HORIZON_MINS + 10):
        ts = e2_t + m * MINUTE
        c = 1.00
        if 35 <= m <= 65:
            c = 1.05
        elif m >= 70:
            c = 1.01  # px_30m = 1.01/1.05 - 1 = -3.8% <= -3% (d2 S3!)
        m1_s2.append(_m1(ts, c=c, oic=1_000_000.0, acc=1.0, fr=0.0001, delta=0.0))

    m1_map = {"S1-USDT-SWAP": m1_s1, "S2-USDT-SWAP": m1_s2}
    sum_a, recs_a = r12.run_dynamic_state_study(
        [ev1, ev2], [], [], m1_map, n_bootstrap=60, seed=54, random_draws=12
    )
    sum_b, recs_b = r12.run_dynamic_state_study(
        [ev1, ev2], [], [], m1_map, n_bootstrap=60, seed=54, random_draws=12
    )
    assert sum_a == sum_b  # deterministic control (d) and bootstrap
    by_sym = {r.symbol: r for r in recs_a}
    r_s1 = by_sym["S1-USDT-SWAP"]
    r_s2 = by_sym["S2-USDT-SWAP"]

    # S1: full state exits via s3_exit on funding spike (~+10%), beats safety stop (c)
    assert r_s1.exit_reason == "s3_exit"
    assert r_s1.ctrl_c_exit_reason == "safety_sl5"
    assert r_s1.ctrl_c_net_8h is not None and r_s1.net_8h > r_s1.ctrl_c_net_8h
    # (d2) ignores funding -> crashes at k=120 like safety stop (c), NOT k=72!
    assert r_s1.ctrl_d2_exit_reason == "safety_sl5"
    assert r_s1.ctrl_d2_net_8h is not None and r_s1.net_8h > r_s1.ctrl_d2_net_8h
    # (d) stratified random is deterministic and evaluated for S1
    by_sym_b = {r.symbol: r for r in recs_b}
    assert r_s1.ctrl_d_net_8h is not None
    assert r_s1.ctrl_d_net_8h == by_sym_b["S1-USDT-SWAP"].ctrl_d_net_8h

    # S2: (d2) price-only exits S3 on pure price move while full state holds to 72h
    assert r_s2.exit_reason == "safety_72h"
    assert r_s2.ctrl_d2_exit_reason == "s3_exit"

    # Post-exit counterfactual savings vs (c) on S3/S4 exits is strictly positive
    norm_all = sum_a["pools"]["normal"]["slices"]["all"]
    sv = norm_all["post_exit_savings_vs_c"]["all_s3_s4"]
    assert sv["n"] == 1
    assert sv["mean_net_8h"] is not None and sv["mean_net_8h"] > 0.10


def test_dec54_paired_bootstrap_ex1205_path_and_underpowered_fallback():
    """Verify paired CI + drop-best-2, ex-12/05-06 72h path filter, & R1 fallback."""

    def _rec(
        pool: str,
        sym: str,
        t: datetime,
        *,
        exit_reason: str = "s3_exit",
        net_8h: float = 0.08,
        ctrl_net: float = 0.02,
    ) -> r12.StateTradeRecord:
        return r12.StateTradeRecord(
            pool=pool,
            symbol=sym,
            t=t,
            entry_time=t + 2 * MINUTE,
            entry_price=1.0,
            exit_time=t + 2 * HOUR,
            exit_price=1.08,
            exit_reason=exit_reason,
            hold_minutes=118,
            gross_ret=net_8h + r12.FEE_ROUND_TRIP,
            carry_8h=0.0,
            net_8h=net_8h,
            net_price_only=net_8h,
            s2_seen=(exit_reason == "s3_exit"),
            s2_first_min=35 if exit_reason == "s3_exit" else None,
            s2_short_liq_flag=False,
            trigger_min=70 if exit_reason in ("s3_exit", "s4_exit") else None,
            marks_s1=5,
            marks_s2=3,
            marks_s3=1 if exit_reason == "s3_exit" else 0,
            marks_s4=1 if exit_reason == "s4_exit" else 0,
            marks_neutral=1,
            liq_1m=True,
            dv7_usd=2_000_000.0,
            ctrl_a_net_8h=ctrl_net,
            ctrl_a_net_price=ctrl_net,
            ctrl_b_net_8h=ctrl_net,
            ctrl_b_net_price=ctrl_net,
            ctrl_c_exit_reason="safety_72h",
            ctrl_c_exit_price=1.02,
            ctrl_c_net_8h=ctrl_net,
            ctrl_c_net_price=ctrl_net,
            ctrl_d_net_8h=ctrl_net,
            ctrl_d_net_price=ctrl_net,
            ctrl_d2_exit_reason="safety_72h",
            ctrl_d2_net_8h=ctrl_net,
            ctrl_d2_net_price=ctrl_net,
        )

    # 1) R1 with only 4 S3/S4 exits -> underpowered (<15 total, <5 per half)
    r1_small = [
        _rec("r1", f"R{i}-USDT-SWAP", datetime(2026, 11, 15 + i, 12, 0, tzinfo=UTC))
        for i in range(4)
    ]
    s_r1_small = r12._summarize_state_pool(r1_small, n_bootstrap=100, seed=54)
    assert s_r1_small["powered"] is False
    assert s_r1_small["s3_s4_exits_total"] == 4

    # 2) R1 with 16 S3/S4 exits (8 half1 + 8 half2) -> powered!
    r1_big = [
        _rec("r1", f"H1_{i}-USDT-SWAP", datetime(2026, 11, 15 + i, 12, 0, tzinfo=UTC))
        for i in range(8)
    ] + [
        _rec("r1", f"H2_{i}-USDT-SWAP", datetime(2026, 12, 8 + i, 12, 0, tzinfo=UTC))
        for i in range(8)
    ]
    s_r1_big = r12._summarize_state_pool(r1_big, n_bootstrap=100, seed=54)
    assert s_r1_big["powered"] is True
    assert s_r1_big["s3_s4_exits_half1"] == 8 and s_r1_big["s3_s4_exits_half2"] == 8

    # 3) Normal pool: 12 half1 + 12 half2 winning trades (+6% vs all 5 controls) PLUS
    # 2 Dec-03 trades whose 72h path overlaps 12-05/06 with bad -50% state return!
    norm_recs: list[r12.StateTradeRecord] = []
    for i in range(12):
        norm_recs.append(
            _rec(
                "normal",
                f"N1_{i}-USDT-SWAP",
                datetime(2026, 11, 15 + i, 10, 0, tzinfo=UTC),
                net_8h=0.08,
                ctrl_net=0.02,
            )
        )
        norm_recs.append(
            _rec(
                "normal",
                f"N2_{i}-USDT-SWAP",
                datetime(2026, 12, 8 + i, 10, 0, tzinfo=UTC),
                net_8h=0.08,
                ctrl_net=0.02,
            )
        )
    # Dec-03 12:00 + 72h = Dec-06 12:00 -> touches 12-05/06 -> excluded by path filter
    for j in range(2):
        norm_recs.append(
            _rec(
                "normal",
                f"X{j}-USDT-SWAP",
                datetime(2026, 12, 3, 12 + j, 0, tzinfo=UTC),
                net_8h=-0.50,
                ctrl_net=0.02,
            )
        )
    s_norm = r12._summarize_state_pool(norm_recs, n_bootstrap=200, seed=54)
    assert s_norm["powered"] is True
    assert s_norm["slices"]["all"]["n"] == 26
    assert s_norm["slices"]["ex_1205_06_path"]["n"] == 24
    # In ex_1205_06_path, state beats ALL 5 controls (a, b, c, d, d2) by +6%
    ex_blk = s_norm["slices"]["ex_1205_06_path"]
    for ck in r12.STATE_CONTROL_KEYS:
        assert ex_blk["controls"][ck]["beats_ci95"] is True
        assert ex_blk["controls"][ck]["beats_drop2"] is True
    # Note: half1 includes the 2 Dec-03 -50% trades -> half1 fails, so overall fails
    assert s_norm["passed"] is False

    # Remove the 2 Dec-03 outliers -> all 3 slices (half1, half2, ex_1205_06_path) pass!
    s_norm_clean = r12._summarize_state_pool(norm_recs[:-2], n_bootstrap=200, seed=54)
    assert s_norm_clean["passed"] is True
    assert s_norm_clean["failed"] == []
    # State time shares sum to ~1.0
    sh = s_norm_clean["slices"]["all"]["state_time_shares"]
    assert abs(sh["S1"] + sh["S2"] + sh["S3"] + sh["S4"] + sh["neutral"] - 1.0) < 1e-3


class _TrackedList(list):
    """Weakref-able list used to prove per-symbol 15m/1m frames are released."""


def test_streaming_releases_per_symbol_frames_and_matches_in_memory(tmp_path: Path):
    """Verify 1-symbol streaming releases frames, calls loader once & matches in-mem."""
    t_a = datetime(2026, 12, 10, 7, 30, tzinfo=UTC)
    t_b = datetime(2026, 12, 11, 10, 30, tzinfo=UTC)
    t_c = datetime(2026, 12, 12, 12, 30, tzinfo=UTC)

    def _build_sym_data(
        t_trig: datetime,
        *,
        is_short_keg: bool,
        with_s2_s3: bool,
        crash_at_k: int | None = None,
    ) -> tuple[list[r12.Bar15], list[r12.MinuteRow]]:
        b15 = _build_bars15_history(t_trig + 4 * DAY, days=10, base_c=1.0, base_oic=1e6)
        tb_s = r12.floor_15m(t_trig - BAR15) - BAR15
        fr_s = -0.0008 if is_short_keg else 0.0001
        oic_s = 1_060_000.0 if is_short_keg else 1_000_000.0
        b15[tb_s] = _b15(tb_s, c=1.0, acc=0.80, oic=oic_s, fr=fr_s)
        entry_t = t_trig + 2 * MINUTE
        m1: list[r12.MinuteRow] = []
        for m in range(-70, r12.STATE_SAFETY_HORIZON_MINS + 10):
            ts = entry_t + m * MINUTE
            c = 1.0
            oic = oic_s
            acc = 0.80
            fr = fr_s
            delta = 0.0
            if m == -2:
                # Trigger minute t_trig: +4% above t_trig - 15m
                c = 1.04
            elif m >= 0:
                c = 1.04
                fr = -0.0004 if is_short_keg else 0.0001
                if with_s2_s3 and 25 <= m <= 40:
                    c = 1.10 if m >= 35 else 1.05
                    oic = 950_000.0 if m >= 35 else oic_s
                    delta = 600.0
                elif with_s2_s3 and m >= 41:
                    c = 1.14
                    fr = 0.0010 if m == 70 else -0.0004
                if crash_at_k is not None and m >= crash_at_k:
                    c = 0.88
            m1.append(_m1(ts, c=c, oic=oic, acc=acc, fr=fr, delta=delta))
        return list(b15.values()), m1

    # 1) Verify _precompute_random_exit_table matches simulate_dynamic_state_trade
    #    bit-for-bit across EVERY 5m step (incl. 8h settlement & safety-stop boundary)
    _, m1_probe = _build_sym_data(
        t_a, is_short_keg=True, with_s2_s3=True, crash_at_k=92
    )
    m1_probe_map = {r.time: r for r in m1_probe}
    ev_probe = _make_r1_event(t_a, symbol="AAA-USDT-SWAP", group="short_keg")
    tbl = r12._precompute_random_exit_table(
        ev_probe, m1_probe_map, exit_delay_mins=2, horizon_mins=300
    )
    assert tbl is not None
    for sched in range(5, 300, 5):
        ref_tr = r12.simulate_dynamic_state_trade(
            ev_probe,
            m1_probe_map,
            pool="r1",
            mode="random_at",
            exit_delay_mins=2,
            scheduled_exit_min=sched,
            horizon_mins=300,
        )
        v8, vp = tbl.lookup(sched)
        assert ref_tr is not None and v8 is not None and vp is not None
        assert abs(v8 - ref_tr.net_8h) < 1e-12
        assert abs(vp - ref_tr.net_price_only) < 1e-12

    # 2) Build 3-symbol + excluded-BTC dataset and compute reference in-memory outputs
    b_a, m_a = _build_sym_data(t_a, is_short_keg=True, with_s2_s3=True, crash_at_k=120)
    b_b, m_b = _build_sym_data(t_b, is_short_keg=False, with_s2_s3=True, crash_at_k=140)
    b_c, m_c = _build_sym_data(t_c, is_short_keg=True, with_s2_s3=False, crash_at_k=90)
    b15_mem = {
        "BTC-USDT-SWAP": b_a,
        "AAA-USDT-SWAP": b_a,
        "BBB-USDT-SWAP": b_b,
        "CCC-USDT-SWAP": b_c,
    }
    m1_mem = {
        "BTC-USDT-SWAP": m_a,
        "AAA-USDT-SWAP": m_a,
        "BBB-USDT-SWAP": m_b,
        "CCC-USDT-SWAP": m_c,
    }

    ref_8h, ref_evs, ref_trs = r12.run_variant_on_data(
        b15_mem, m1_mem, funding_interval_hours=8, n_bootstrap=60, seed=53
    )
    ref_4h, _, _ = r12.run_variant_on_data(
        b15_mem, m1_mem, funding_interval_hours=4, n_bootstrap=60, seed=53
    )
    ref_state_sum, ref_state_trs = r12.run_dynamic_state_study(
        ref_evs,
        [t for t in ref_trs if t.model == "paired"],
        [t for t in ref_trs if t.model == "bracket"],
        m1_mem,
        n_bootstrap=60,
        seed=53,
        random_draws=12,
    )

    # 3) Stream one symbol at a time; assert loader called once & previous frames freed
    load_counts: dict[str, int] = {}
    live_refs: list[tuple[str, weakref.ref[object], weakref.ref[object]]] = []

    def _loader(sym: str) -> tuple[list[r12.Bar15], list[r12.MinuteRow]]:
        gc.collect()
        for prev_sym, b_ref, m_ref in live_refs:
            assert b_ref() is None, f"15m frame for {prev_sym} still alive before {sym}"
            assert m_ref() is None, f"1m frame for {prev_sym} still alive before {sym}"
        load_counts[sym] = load_counts.get(sym, 0) + 1
        b_copy = _TrackedList(b15_mem[sym])
        m_copy = _TrackedList(m1_mem[sym])
        live_refs.append((sym, weakref.ref(b_copy), weakref.ref(m_copy)))
        return b_copy, m_copy

    st_sum, st_evs, st_trs, st_state_trs = r12.run_study_streaming(
        ["CCC-USDT-SWAP", "BTC-USDT-SWAP", "AAA-USDT-SWAP", "BBB-USDT-SWAP"],
        _loader,
        n_bootstrap=60,
        seed=53,
        state_random_draws=12,
    )
    gc.collect()
    for sym, b_ref, m_ref in live_refs:
        assert b_ref() is None and m_ref() is None, f"frame for {sym} leaked"
    assert load_counts == {
        "AAA-USDT-SWAP": 1,
        "BBB-USDT-SWAP": 1,
        "CCC-USDT-SWAP": 1,
    }

    assert st_sum["funding_8h"] == ref_8h
    assert st_sum["funding_4h"] == ref_4h
    assert st_sum["dynamic_state_54"] == ref_state_sum
    assert st_evs == ref_evs
    assert st_trs == ref_trs
    assert st_state_trs == ref_state_trs

    # 4) Cache compatibility: iter_symbol_data streams existing cache files cleanly
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    for sym, d_str in (
        ("AAA-USDT-SWAP", "20261210"),
        ("BBB-USDT-SWAP", "20261211"),
    ):
        r12.save_bars15_cache(cache_dir, sym, b15_mem[sym])
        r12.save_m1_day_cache(cache_dir, sym, d_str, m1_mem[sym])
    (cache_dir / "symbols.json").write_text(
        json.dumps(["BBB-USDT-SWAP", "AAA-USDT-SWAP"])
    )
    (cache_dir / "m1_manifest.json").write_text(
        json.dumps({"AAA-USDT-SWAP": ["20261210"], "BBB-USDT-SWAP": ["20261211"]})
    )

    async def _collect_syms() -> list[str]:
        seen: list[str] = []
        async for sym, b_rows, m_rows in r12.iter_symbol_data(tmp_path, offline=True):
            assert b_rows and m_rows
            seen.append(sym)
        return seen

    assert asyncio.run(_collect_syms()) == ["AAA-USDT-SWAP", "BBB-USDT-SWAP"]
