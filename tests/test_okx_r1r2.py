"""Unit tests for Decision 53 OKX R1 / R2 replication (synthetic data)."""

from __future__ import annotations

import asyncio
import csv
import json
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
    l: float | None = None,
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
        l=c if l is None else l,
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
    l: float | None = None,
    oic: float = 1_000_000.0,
    oi_status: str = "VALID",
    acc: float = 1.0,
    acc_status: str = "VALID",
    fr: float = 0.0001,
    fr_status: str = "VALID",
    trade_status: str = "VALID",
) -> r12.MinuteRow:
    op = c if o is None else o
    return r12.MinuteRow(
        time=ts,
        price_open=op,
        price_high=max(op, c) if h is None else h,
        price_low=min(op, c) if l is None else l,
        price_close=c,
        oi_usd=oic * c,
        oi_status=oi_status,
        account_ls_ratio=acc,
        account_ls_status=acc_status,
        funding_rate=fr,
        funding_status=fr_status,
        trade_status=trade_status,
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
    m1_tr[t0 + 20 * MINUTE] = _m1(t0 + 20 * MINUTE, c=1.40, h=1.40, l=1.35)
    m1_tr[t0 + 25 * MINUTE] = _m1(t0 + 25 * MINUTE, c=1.18, h=1.22, l=1.18)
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
    m1_br[t0 + 15 * MINUTE] = _m1(t0 + 15 * MINUTE, c=1.10, h=1.11, l=1.02)
    tr_tp = r12.simulate_r1_bracket_trade(ev, m1_br, interval_hours=8)
    assert tr_tp is not None and tr_tp.exit_reason == "tp10"
    assert abs(tr_tp.gross_ret - 0.10) < 1e-9

    m1_br[t0 + 15 * MINUTE] = _m1(t0 + 15 * MINUTE, c=0.96, h=1.12, l=0.94)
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
    assert summary["funding_8h"]["slices"]["all"]["r1_paired"]["r1"]["n"] == 1
    assert summary["funding_8h"]["slices"]["all"]["r1_bracket"]["r1"]["n"] == 1
    md = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "决策 53" in md
    assert "4h 结算周期" in md
    assert "未通过" in md
    with (tmp_path / "events.csv").open(encoding="utf-8") as fh:
        ev_rows = list(csv.DictReader(fh))
    assert any(r["signal"] == "R1" and r["group"] == "short_keg" for r in ev_rows)
    with (tmp_path / "trades.csv").open(encoding="utf-8") as fh:
        tr_rows = list(csv.DictReader(fh))
    assert {r["model"] for r in tr_rows} == {"paired", "bracket"}
