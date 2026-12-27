"""Unit tests for Decision 55 Part A causal 1-minute OKX atoms."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from backend.library import okx_atoms as oa

UTC = timezone.utc
MINUTE = timedelta(minutes=1)


def _row(t: datetime, **overrides: Any) -> dict[str, Any]:
    """Build one clean valid 1-minute feature row with safe neutral defaults."""
    base: dict[str, Any] = {
        "time": t,
        "price_open": 1.0,
        "price_high": 1.002,
        "price_low": 0.998,
        "price_close": 1.0,
        "amplitude_pct": 0.4,
        "volume_usd": 10_000.0,
        "delta_usd": 0.0,
        "trade_count": 50,
        "trade_status": "VALID",
        "oi_usd": 1_000_000.0,
        "oi_status": "VALID",
        "oi_time": t + timedelta(seconds=30),
        "account_ls_ratio": 1.0,
        "account_ls_status": "VALID",
        "account_ls_time": t - timedelta(minutes=t.minute % 5),
        "top_account_ls_ratio": 1.0,
        "top_account_ls_status": "VALID",
        "top_account_ls_time": t - timedelta(minutes=t.minute % 5),
        "top_position_ls_ratio": 1.0,
        "top_position_ls_status": "VALID",
        "top_position_ls_time": t - timedelta(minutes=t.minute % 5),
        "spread_bps": 2.0,
        "book_status": "VALID",
        "book_time": t + timedelta(seconds=30),
        "bid_depth_10bps_usd": 5_000.0,
        "ask_depth_10bps_usd": 5_000.0,
        "obi_10bps": 0.0,
        "obi_10bps_status": "VALID",
        "funding_rate": 0.0001,
        "funding_status": "VALID",
        "funding_time": t + timedelta(seconds=30),
        "basis_mark_index_bps": 0.0,
        "basis_status": "VALID",
        "short_liq_usd": None,
        "long_liq_usd": None,
        "liq_status": "NONE_OBSERVED",
    }
    base.update(overrides)
    return base


def _baseline_rows(
    start: datetime,
    n_mins: int,
) -> list[dict[str, Any]]:
    """Build ``n_mins`` calm synthetic 1m rows with subtle variation for percentiles."""
    rows: list[dict[str, Any]] = []
    for i in range(n_mins):
        t = start + i * MINUTE
        jitter = ((i % 7) - 3) * 0.0001
        c = 1.0 + jitter
        rows.append(
            _row(
                t,
                price_open=c,
                price_high=c + 0.001,
                price_low=c - 0.001,
                price_close=c,
                amplitude_pct=0.2 + (i % 5) * 0.02,
                volume_usd=10_000.0 + (i % 10) * 100.0,
                delta_usd=((i % 5) - 2) * 100.0,
                trade_count=40 + (i % 5),
                oi_usd=(1_000_000.0 + (i % 7) * 500.0) * c,
                account_ls_ratio=1.0 + ((i % 11) - 5) * 0.001,
                top_position_ls_ratio=1.0 + ((i % 9) - 4) * 0.001,
                spread_bps=2.0 + (i % 4) * 0.1,
                bid_depth_10bps_usd=5_000.0,
                ask_depth_10bps_usd=5_000.0,
                obi_10bps=((i % 7) - 3) * 0.01,
                basis_mark_index_bps=((i % 5) - 2) * 1.0,
            )
        )
    return rows


def test_schema_contract_btc_eth_exclusion_and_3d_history_gate():
    """Verify MINUTE_COLUMNS, 18+3 atom table, BTC/ETH=[], and 3d percentile gate."""
    assert len(oa.PART_C_ATOM_NAMES) == 18
    assert len(oa.PART_B_ONLY_ATOM_NAMES) == 3
    assert set(oa.PART_B_ONLY_ATOM_NAMES) == {
        "TPOS_DIVERGE_60M",
        "SHORT_LIQ_BURST_15M",
        "LONG_LIQ_BURST_15M",
    }
    for dropped in (
        "buy_sell_ratio",
        "oi_volume_ratio",
        "oi_delta",
        "funding_trend",
        "volatility",
        "cvd",
        "bid_depth_10",
        "obi",
        "mark_close",
        "index_close",
    ):
        assert dropped not in oa.MINUTE_COLUMNS

    start = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    short_rows = _baseline_rows(start, 200)
    # Huge +10% move at minute 190 -> still NO percentile-gated PX_UP_15M (< 3d hist)
    short_rows[190]["price_close"] = 1.10
    short_rows[190]["funding_rate"] = -0.0010  # fixed threshold -> fires
    assert oa.compute_atoms("BTC-USDT-SWAP", short_rows) == []
    assert oa.compute_atoms("ETH-USDT-SWAP", short_rows) == []

    atoms = oa.compute_atoms("SOL-USDT-SWAP", short_rows)
    names = {a.name for a in atoms}
    assert "PX_UP_15M" not in names  # requires >= 3d (4,320m) history
    assert "FUND_NEG_EXTREME" in names


def test_all_21_atoms_fire_on_synthetic_minutes():
    """Trigger every single one of the 18 Part-C + 3 Part-B-only atoms."""
    # Start on Dec 14 so book (>=11-08), tpos (>=12-13 03:01), and post-12-06 liq active
    start = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    n_base = oa.MIN_HISTORY_1M + 120  # > 3d history (4,440 mins)
    rows = _baseline_rows(start, n_base + 300)

    def _idx(offset_from_base: int) -> int:
        return n_base + offset_from_base

    # 1) PX_UP_15M + PX_HIGH_24H at +20
    k = _idx(20)
    rows[k]["price_close"] = 1.06
    rows[k]["price_high"] = 1.06

    # 2) PX_DN_15M at +50
    k = _idx(50)
    rows[k]["price_close"] = 0.94

    # 3) AMP_SPIKE_15M: 15m mean amplitude_pct >= 1.5%
    for j in range(_idx(70), _idx(85)):
        rows[j]["amplitude_pct"] = 2.5

    # 4) VOL_SURGE_15M + TAKER_BUY_15M + ATS_WHALE_15M
    for j in range(_idx(95), _idx(110)):
        rows[j]["volume_usd"] = 100_000.0
        rows[j]["delta_usd"] = 40_000.0
        rows[j]["trade_count"] = 20

    # 5) TAKER_SELL_15M
    for j in range(_idx(120), _idx(135)):
        rows[j]["volume_usd"] = 50_000.0
        rows[j]["delta_usd"] = -25_000.0

    # 6) OI_BUILD_15M at +150, OI_UNWIND_15M at +180
    rows[_idx(150)]["oi_usd"] = 1_050_000.0 * rows[_idx(150)]["price_close"]
    rows[_idx(180)]["oi_usd"] = 940_000.0 * rows[_idx(180)]["price_close"]

    # 7) ACC_LS_DROP_60M at +200 (on 5m boundary), ACC_LS_RISE_60M at +220
    # Ensure exact 5m edge timestamp
    k_drop = _idx(200)
    assert rows[k_drop]["time"].minute % 5 == 0
    rows[k_drop]["account_ls_ratio"] = 0.90
    rows[k_drop]["account_ls_time"] = rows[k_drop]["time"]
    # Also trigger B1 TPOS_DIVERGE_60M at k_drop (whales +8%, retail -10%)
    rows[k_drop]["top_position_ls_ratio"] = 1.08
    rows[k_drop]["top_position_ls_time"] = rows[k_drop]["time"]

    k_rise = _idx(220)
    assert rows[k_rise]["time"].minute % 5 == 0
    rows[k_rise]["account_ls_ratio"] = 1.12
    rows[k_rise]["account_ls_time"] = rows[k_rise]["time"]

    # 8) OBI_BID_15M, OBI_ASK_15M, BOOK_STRESS_15M (spread + depth drop)
    for j in range(_idx(230), _idx(245)):
        rows[j]["obi_10bps"] = 0.45
        rows[j]["spread_bps"] = 25.0
        rows[j]["bid_depth_10bps_usd"] = 1_000.0
        rows[j]["ask_depth_10bps_usd"] = 1_000.0
    for j in range(_idx(255), _idx(270)):
        rows[j]["obi_10bps"] = -0.45

    # 9) FUND_NEG_EXTREME, FUND_POS_EXTREME, BASIS_DISC_15M
    rows[_idx(275)]["funding_rate"] = -0.0008
    rows[_idx(280)]["funding_rate"] = 0.0008
    for j in range(_idx(270), _idx(285)):
        rows[j]["basis_mark_index_bps"] = -45.0

    # 10) Part-B-only B2 SHORT_LIQ_BURST_15M & B3 LONG_LIQ_BURST_15M
    rows[_idx(290)]["liq_status"] = "OBSERVED"
    rows[_idx(290)]["short_liq_usd"] = 25_000.0
    rows[_idx(295)]["liq_status"] = "OBSERVED"
    rows[_idx(295)]["long_liq_usd"] = 25_000.0

    atoms = oa.compute_atoms("SOL-USDT-SWAP", rows)
    seen = {a.name for a in atoms}
    missing = set(oa.ATOM_NAMES) - seen
    assert not missing, f"Missing atoms: {sorted(missing)}"

    # Verify part_c flag & TPOS direction (+1 at k_drop: whales up, retail down)
    by_name = {a.name: a for a in atoms}
    for name in oa.PART_C_ATOM_NAMES:
        assert by_name[name].part_c is True
    for name in oa.PART_B_ONLY_ATOM_NAMES:
        assert by_name[name].part_c is False
    tpos_at_drop = [
        a
        for a in atoms
        if a.name == "TPOS_DIVERGE_60M" and a.t == rows[k_drop]["time"]
    ]
    assert len(tpos_at_drop) == 1 and tpos_at_drop[0].direction == 1
    assert by_name["SHORT_LIQ_BURST_15M"].values["liq_lower_bound_strong"] == 0.0


def test_causality_future_mutation_never_changes_past_atoms():
    """Appending or altering rows > t_cut MUST NOT change atoms at <= t_cut."""
    start = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    n_base = oa.MIN_HISTORY_1M + 60
    rows_a = _baseline_rows(start, n_base + 60)
    # Trigger real atoms before t_cut
    rows_a[n_base + 20]["price_close"] = 1.07
    rows_a[n_base + 20]["price_high"] = 1.07
    rows_a[n_base + 25]["funding_rate"] = -0.0009
    t_cut = rows_a[n_base + 30]["time"]

    atoms_a = [a for a in oa.compute_atoms("SOL-USDT-SWAP", rows_a) if a.t <= t_cut]
    assert atoms_a

    # Mutate all rows strictly after t_cut + append 120 extreme future rows
    rows_b = [dict(r) for r in rows_a]
    for r in rows_b:
        if r["time"] > t_cut:
            r["price_close"] = 9.99
            r["price_high"] = 10.5
            r["volume_usd"] = 99_000_000.0
            r["oi_usd"] = 500_000_000.0
            r["funding_rate"] = 0.05
    last_t = rows_b[-1]["time"]
    for m in range(1, 121):
        rows_b.append(_row(last_t + m * MINUTE, price_close=50.0, volume_usd=1e8))

    atoms_b = [a for a in oa.compute_atoms("SOL-USDT-SWAP", rows_b) if a.t <= t_cut]
    assert atoms_b == atoms_a


def test_status_gates_source_time_cooldown_gap_reset_downtime_and_ls_edge():
    """Verify P0 schema gates, source_time <= t+1m, 10m cooldown, gap & downtime."""
    start = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    n_base = oa.MIN_HISTORY_1M + 40
    rows = _baseline_rows(start, n_base + 120)

    # 1) Status gate: PARTIAL trade_status MUST NOT trigger VOL_SURGE / TAKER_BUY
    for j in range(n_base + 5, n_base + 20):
        rows[j]["trade_status"] = "PARTIAL"
        rows[j]["volume_usd"] = 500_000.0
        rows[j]["delta_usd"] = 400_000.0
    # STALE book_status MUST NOT trigger spread stress
    for j in range(n_base + 5, n_base + 20):
        rows[j]["book_status"] = "STALE"
        rows[j]["spread_bps"] = 500.0

    # 2) Source time gate: oi_time = t + 61s (> t+1m) MUST be rejected;
    #    oi_time = t + 59s (<= t+1m) MUST be accepted!
    k_bad_src = n_base + 30
    rows[k_bad_src]["oi_usd"] = 1_100_000.0 * rows[k_bad_src]["price_close"]
    rows[k_bad_src]["oi_time"] = rows[k_bad_src]["time"] + timedelta(seconds=61)

    k_ok_src = n_base + 50
    rows[k_ok_src]["oi_usd"] = 1_100_000.0 * rows[k_ok_src]["price_close"]
    rows[k_ok_src]["oi_time"] = rows[k_ok_src]["time"] + timedelta(seconds=59)

    # 3) 10-minute cooldown: funding spikes at +60, +65 (blocked), +70 (allowed!)
    rows[n_base + 60]["funding_rate"] = -0.0010
    rows[n_base + 65]["funding_rate"] = -0.0012
    rows[n_base + 70]["funding_rate"] = -0.0012

    # 4) 5m L/S edge trigger: same account_ls_time across 5 consecutive minutes
    #    MUST fire ONLY ONCE on the first arrival minute (+80), NOT +81..+84
    k_ls = n_base + 80
    assert rows[k_ls]["time"].minute % 5 == 0
    ls_ts = rows[k_ls]["time"]
    for off in range(5):
        rows[k_ls + off]["account_ls_ratio"] = 0.85
        rows[k_ls + off]["account_ls_time"] = ls_ts

    # 5) Gap reset (> 1m): drop 2 minutes before +95 so +95 resets edge tracker and
    #    MUST NOT fire a spurious ACC_LS_RISE_60M right on the first post-gap row
    k_gap = n_base + 95
    assert rows[k_gap]["time"].minute % 5 == 0
    rows[k_gap]["account_ls_ratio"] = 1.25
    rows[k_gap]["account_ls_time"] = rows[k_gap]["time"]
    drop_idx = {k_gap - 2, k_gap - 1}
    filtered_rows = [r for idx, r in enumerate(rows) if idx not in drop_idx]

    atoms = oa.compute_atoms("SOL-USDT-SWAP", filtered_rows)
    by_name: dict[str, list[oa.Atom]] = {}
    for a in atoms:
        by_name.setdefault(a.name, []).append(a)

    # Status gates blocked PARTIAL trade & STALE book during [n_base+5, n_base+20)
    stale_lo = rows[n_base + 5]["time"]
    stale_hi = rows[n_base + 20]["time"]
    assert "VOL_SURGE_15M" not in by_name
    assert "TAKER_BUY_15M" not in by_name
    assert not any(
        stale_lo <= a.t < stale_hi for a in by_name.get("BOOK_STRESS_15M", [])
    )

    # Source-time gate rejected +30 (> t+1m) and accepted +45 (<= t+1m)
    oi_times = [a.t for a in by_name.get("OI_BUILD_15M", [])]
    assert rows[k_bad_src]["time"] not in oi_times
    assert rows[k_ok_src]["time"] in oi_times

    # 10m cooldown allowed +60 and +70, blocked +65
    fr_times = [a.t for a in by_name.get("FUND_NEG_EXTREME", [])]
    assert rows[n_base + 60]["time"] in fr_times
    assert rows[n_base + 65]["time"] not in fr_times
    assert rows[n_base + 70]["time"] in fr_times

    # 5m L/S edge trigger fired strictly ONCE at k_ls
    drop_times = [a.t for a in by_name.get("ACC_LS_DROP_60M", [])]
    assert drop_times == [rows[k_ls]["time"]]

    # Gap reset blocked first post-gap crowd edge at k_gap
    rise_times = [a.t for a in by_name.get("ACC_LS_RISE_60M", [])]
    assert rows[k_gap]["time"] not in rise_times

    # 6) Downtime exclusion + pre-12-06 liquidation lower-bound tag
    dt_rows = [
        _row(
            datetime(2026, 11, 12, 12, m, tzinfo=UTC),
            funding_rate=-0.0020,
        )
        for m in range(20)
    ]
    assert oa.compute_atoms("SOL-USDT-SWAP", dt_rows) == []

    pre1206_start = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    pre_rows = _baseline_rows(pre1206_start, 30)
    pre_rows[25]["liq_status"] = "OBSERVED"
    pre_rows[25]["short_liq_usd"] = 30_000.0
    pre_atoms = [
        a
        for a in oa.compute_atoms("SOL-USDT-SWAP", pre_rows)
        if a.name == "SHORT_LIQ_BURST_15M"
    ]
    assert len(pre_atoms) == 1
    assert pre_atoms[0].values["liq_lower_bound_strong"] == 1.0


def test_review_p2_sorted_guard_taker_pairing_and_liq_side_and_start_gate():
    """Verify unsorted/dup raises, paired taker denom, liq side >0 & OKX_LIQ_START."""
    t0 = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)

    # 1) Unsorted and duplicate timestamps MUST raise ValueError
    dup_rows = [_row(t0), _row(t0)]
    raised_dup = False
    try:
        oa.compute_atoms("SOL-USDT-SWAP", dup_rows)
    except ValueError:
        raised_dup = True
    assert raised_dup

    unsorted_rows = [_row(t0 + MINUTE), _row(t0)]
    raised_unsorted = False
    try:
        oa.compute_atoms("SOL-USDT-SWAP", unsorted_rows)
    except ValueError:
        raised_unsorted = True
    assert raised_unsorted

    # 2) Taker pairing: VALID minute with volume_usd but delta_usd=None must NOT
    #    dilute taker_vol_15 denominator for TAKER_BUY_15M
    n_base = oa.MIN_HISTORY_1M + 30
    rows = _baseline_rows(t0, n_base + 30)
    # 14 paired minutes with +20% delta/vol (+2000 / 10000), plus 1 VALID minute with
    # huge 500_000 volume_usd and delta_usd=None:
    # - unpaired denom would give 28_000 / 640_000 = 4.4% (< 15%, missed!)
    # - paired denom gives 28_000 / 140_000 = 20.0% (>= 15%, triggers!)
    for j in range(n_base + 5, n_base + 19):
        rows[j]["volume_usd"] = 10_000.0
        rows[j]["delta_usd"] = 2_000.0
    rows[n_base + 19]["volume_usd"] = 500_000.0
    rows[n_base + 19]["delta_usd"] = None
    t_atoms = [
        a
        for a in oa.compute_atoms("SOL-USDT-SWAP", rows)
        if a.name == "TAKER_BUY_15M" and a.t == rows[n_base + 19]["time"]
    ]
    assert len(t_atoms) == 1
    assert abs((t_atoms[0].values["d_pct_15m"] or 0.0) - 0.20) < 1e-6

    # 3) Liquidation: pre-OKX_LIQ_START (2026-11-04) emits NO liq atoms
    early_rows = _baseline_rows(datetime(2026, 11, 4, 0, 0, tzinfo=UTC), 30)
    early_rows[25]["liq_status"] = "OBSERVED"
    early_rows[25]["short_liq_usd"] = 50_000.0
    assert not any(
        a.family == "liq" for a in oa.compute_atoms("SOL-USDT-SWAP", early_rows)
    )

    # 4) Long-only liq minute 12m after a short burst (past 10m cooldown, still inside
    #    15m rolling window) MUST NOT re-trigger SHORT_LIQ_BURST_15M!
    liq_rows = _baseline_rows(datetime(2026, 12, 10, 0, 0, tzinfo=UTC), 45)
    liq_rows[20]["liq_status"] = "OBSERVED"
    liq_rows[20]["short_liq_usd"] = 30_000.0
    liq_rows[20]["long_liq_usd"] = 0.0
    liq_rows[32]["liq_status"] = "OBSERVED"
    liq_rows[32]["short_liq_usd"] = 0.0
    liq_rows[32]["long_liq_usd"] = 30_000.0
    liq_atoms = oa.compute_atoms("SOL-USDT-SWAP", liq_rows)
    short_hits = [a.t for a in liq_atoms if a.name == "SHORT_LIQ_BURST_15M"]
    long_hits = [a.t for a in liq_atoms if a.name == "LONG_LIQ_BURST_15M"]
    assert short_hits == [liq_rows[20]["time"]]
    assert long_hits == [liq_rows[32]["time"]]
