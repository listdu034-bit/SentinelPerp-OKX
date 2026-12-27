"""Unit tests for Decision 55 v2 Part C OKX minute atom sequence study."""

from __future__ import annotations

import asyncio
import csv
import gc
import gzip
import json
import weakref
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from backend.library import okx_atoms as oa
from backend.research import okx_sequences_55 as s55

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


def _atom(
    t: datetime,
    name: str,
    *,
    symbol: str = "SOL-USDT-SWAP",
    strength: float = 1.5,
) -> oa.Atom:
    fam, direction, part_c = oa.ATOM_META[name]
    return oa.Atom(
        symbol=symbol,
        t=t,
        name=name,
        family=fam,
        direction=direction,
        strength=strength,
        part_c=part_c,
        values={},
    )


def _m1_row(t: datetime, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "time": t,
        "price_open": 1.0,
        "price_high": 1.002,
        "price_low": 0.998,
        "price_close": 1.0,
        "amplitude_pct": 0.3,
        "volume_usd": 1_000.0,
        "delta_usd": 0.0,
        "trade_count": 20,
        "trade_status": "VALID",
        "oi_usd": 500_000.0,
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
    row.update(overrides)
    return row


def test_candidate_universe_sql_hygiene_and_part_c_only_atoms():
    """Verify 18 + 306*2 + 10*2 specs, SQL bounds, cache_55 dir & no Part-B atoms."""
    specs = s55.build_candidate_specs()
    singles = [x for x in specs if x.kind == "single"]
    pairs = [x for x in specs if x.kind == "pair"]
    triples = [x for x in specs if x.kind == "triple"]
    assert len(singles) == 18
    assert len(pairs) == 18 * 17 * 2
    assert len(triples) == len(s55.PRE_REGISTERED_TRIPLES) * 2
    assert len(s55.PRE_REGISTERED_TRIPLES) <= 10
    assert len(s55.PRE_REGISTERED_EXHAUSTION) <= 2

    part_b_set = set(oa.PART_B_ONLY_ATOM_NAMES)
    for sp in specs:
        assert not (set(sp.atoms) & part_b_set)
    for _, exh_pair, _ in s55.PRE_REGISTERED_EXHAUSTION:
        assert not (set(exh_pair) & part_b_set)

    assert s55.CACHE_DIR_NAME == "cache_55"
    assert "symbol = $1" in s55.EXTRACT_M1_FULL_CHUNK_SQL
    assert "is_final = true" in s55.EXTRACT_M1_FULL_CHUNK_SQL
    assert "time >= $2::timestamptz" in s55.EXTRACT_M1_FULL_CHUNK_SQL
    assert "time < $3::timestamptz" in s55.EXTRACT_M1_FULL_CHUNK_SQL
    for col in oa.MINUTE_COLUMNS:
        assert col in s55.EXTRACT_M1_FULL_CHUNK_SQL


def test_sequence_matcher_strict_order_windows_triples_and_24h_dedupe():
    """Verify strict t_A < t_B < t_C order, W=15/60, Part-B exclusion & 24h dedupe."""
    t0 = datetime(2026, 11, 15, 10, 0, tzinfo=UTC)
    atoms = [
        # Same minute -> MUST NOT form strictly ordered pair
        _atom(t0, "VOL_SURGE_15M"),
        _atom(t0, "OI_BUILD_15M"),
        # Part-B-only atom -> MUST be ignored in Part C
        _atom(t0 + 2 * MINUTE, "SHORT_LIQ_BURST_15M"),
        # Strictly ordered triple: VOL (t0) -> OI (t0+5m) -> PX_UP (t0+12m) within 15m
        _atom(t0 + 5 * MINUTE, "OI_BUILD_15M"),
        _atom(t0 + 12 * MINUTE, "PX_UP_15M"),
        # 30m after PX_UP -> P60 only, NOT P15
        _atom(t0 + 42 * MINUTE, "TAKER_BUY_15M"),
        # 6h later -> blocked by 24h dedupe for S:PX_UP_15M
        _atom(t0 + 6 * HOUR, "PX_UP_15M"),
        # 24h + 20m after first PX_UP -> allowed again!
        _atom(t0 + 24 * HOUR + 20 * MINUTE, "PX_UP_15M"),
    ]
    hits = s55.match_sequences_for_symbol(atoms)
    by_id: dict[str, list[datetime]] = {}
    for sid, ts in hits:
        by_id.setdefault(sid, []).append(ts)

    # Part-B-only never matched
    assert "S:SHORT_LIQ_BURST_15M" not in by_id
    # Pair VOL->OI did NOT fire at t0 (same minute); fired at t0+5m
    assert by_id["P15:VOL_SURGE_15M->OI_BUILD_15M"] == [t0 + 5 * MINUTE]
    # Pre-registered triple T01 fired at t0+12m for BOTH W15 and W60
    assert by_id["T01_VOL_OI_PXUP_W15"] == [t0 + 12 * MINUTE]
    assert by_id["T01_VOL_OI_PXUP_W60"] == [t0 + 12 * MINUTE]
    # 30m span triggers P60 only, NOT P15
    assert "P15:PX_UP_15M->TAKER_BUY_15M" not in by_id
    assert by_id["P60:PX_UP_15M->TAKER_BUY_15M"] == [t0 + 42 * MINUTE]
    # 24h dedupe on S:PX_UP_15M: t0+12m and t0+24h20m only (t0+6h blocked)
    assert by_id["S:PX_UP_15M"] == [t0 + 12 * MINUTE, t0 + 24 * HOUR + 20 * MINUTE]


def test_bh_fdr_holm_carry_cap_5_and_holdout_robustness_gates():
    """Verify BH q<=0.10, <=5 carry cap, Holm p<0.05, dv7>=1M, drop-best-day/coin."""
    q_bh = s55.benjamini_hochberg([0.001, 0.02, 0.50])
    assert q_bh[0] <= 0.003 and q_bh[1] <= 0.03 and q_bh[2] == 0.5
    p_holm = s55.holm_bonferroni([0.005, 0.02, 0.04])
    assert p_holm == [0.015, 0.04, 0.04]

    acc = s55.SequenceStudyAccumulator(n_bootstrap=200, seed=55)
    # Seed 8 distinct sequences that ALL crush train (so BH survivors = 8 > cap 5)
    seq_ids = [f"S:{name}" for name in oa.PART_C_ATOM_NAMES[:8]]
    tr_base = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
    ho_base = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)

    for s_idx, sid in enumerate(seq_ids):
        # Train: 30 events across 15 coins & 12 days, strong +6%..+8% excess (ordered)
        tr_ret = 0.08 - s_idx * 0.002
        for i in range(30):
            t = tr_base + (i % 12) * DAY + (i // 12) * HOUR
            acc._seq_events[sid].append(
                s55.SeqEvent(
                    seq_id=sid,
                    symbol=f"C{i % 15}-USDT-SWAP",
                    t=t,
                    day_utc=t.strftime("%Y-%m-%d"),
                    split="train",
                    bucket="flat",
                    ret_4h_raw=tr_ret,
                    ret_4h_6m_raw=tr_ret - 0.001,
                    ret_1h_raw=0.02,
                    ret_24h_raw=0.05,
                    max_up_4h=0.09,
                    max_dn_4h=-0.01,
                    liq_1m=True,
                    dv7_usd=2_000_000.0,
                )
            )

        # Holdout scenarios for the top 5 carried sequences:
        # 0: clean pass across 16 events / 8 days / 8 coins / dv7>=1M
        # 1: wins ONLY due to 1 monster day -> fails drop_best_day
        # 2: wins ONLY due to 1 monster coin -> fails drop_best_coin
        # 3: wins, but ZERO liquid (dv7 < $1M) -> fails dv7_1m>0
        # 4: loses on holdout -> fails holm_p<0.05
        for i in range(16):
            t = ho_base + (i % 8) * DAY + (i // 8) * HOUR
            sym = f"H{i % 8}-USDT-SWAP"
            liq = True
            ret = 0.06
            if s_idx == 1:
                ret = 0.50 if (i % 8 == 0) else -0.005
            elif s_idx == 2:
                ret = 0.50 if (i % 8 == 0) else -0.005
                # Spread monster coin across days so drop_best_day stays > 0
                t = ho_base + (i // 2) * DAY + (i % 2) * HOUR
                sym = "MONSTER-USDT-SWAP" if i < 2 else f"H{i}-USDT-SWAP"
                ret = 0.60 if sym == "MONSTER-USDT-SWAP" else -0.005
            elif s_idx == 3:
                liq = False
            elif s_idx == 4:
                ret = -0.04
            acc._seq_events[sid].append(
                s55.SeqEvent(
                    seq_id=sid,
                    symbol=sym,
                    t=t,
                    day_utc=t.strftime("%Y-%m-%d"),
                    split="holdout",
                    bucket="flat",
                    ret_4h_raw=ret,
                    ret_4h_6m_raw=ret,
                    ret_1h_raw=0.01,
                    ret_24h_raw=0.02,
                    max_up_4h=0.08,
                    max_dn_4h=-0.01,
                    liq_1m=liq,
                    dv7_usd=2_000_000.0 if liq else 100_000.0,
                )
            )

    summary, seq_rows = acc.finalize()
    assert summary["counts"]["train_bh_survivors"] == 8
    assert summary["counts"]["carried_to_holdout"] == 5
    carried_by_id = {r["seq_id"]: r for r in summary["carried"]}
    assert set(carried_by_id) == set(seq_ids[:5])

    assert carried_by_id[seq_ids[0]]["holdout_passed"] is True
    assert "drop_best_day>0" in carried_by_id[seq_ids[1]]["holdout_failed"]
    assert "drop_best_coin>0" in carried_by_id[seq_ids[2]]["holdout_failed"]
    assert "dv7_1m>0" in carried_by_id[seq_ids[3]]["holdout_failed"]
    assert "holm_p<0.05" in carried_by_id[seq_ids[4]]["holdout_failed"]
    assert summary["counts"]["holdout_passed"] == 1
    assert len(seq_rows) == len(s55.build_candidate_specs()) * 2


def test_post_entry_1m_exhaustion_safety_stop_before_fill_and_controls():
    """Verify 1m exhaustion fill at t+2m / +6m and 1m safety stop intercepting fill."""
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    entry_t = t0 + 2 * MINUTE
    row_by_ts: dict[datetime, dict[str, Any]] = {}
    for k in range(-70, 200):
        ts = entry_t + k * MINUTE
        c = 1.10 if 10 <= k <= 60 else (0.90 if k > 60 else 1.00)
        op = 1.12 if k == 42 else (1.09 if k == 46 else c)
        row_by_ts[ts] = _m1_row(
            ts,
            price_open=op,
            price_high=max(op, c),
            price_low=min(op, c),
            price_close=c,
        )

    exh_atoms = [
        _atom(entry_t + 20 * MINUTE, "PX_HIGH_24H"),
        _atom(entry_t + 40 * MINUTE, "TAKER_SELL_15M"),
    ]
    exh_map = s55._find_exhaustion_times(exh_atoms)
    assert entry_t + 40 * MINUTE in exh_map["EXH_1_HIGH_SELL"]

    # Clean fill at open(t+2m) = 1.12, and +6m sensitivity at open(t+6m) = 1.09
    r2 = s55._sim_safety_or_exit(
        row_by_ts,
        entry_t,
        exit_signal_times=exh_map["EXH_1_HIGH_SELL"],
        exit_delay_mins=2,
        horizon_mins=180,
    )
    r6 = s55._sim_safety_or_exit(
        row_by_ts,
        entry_t,
        exit_signal_times=exh_map["EXH_1_HIGH_SELL"],
        exit_delay_mins=6,
        horizon_mins=180,
    )
    assert r2 is not None and r2[1] == "exh_exit" and r2[2] == 42
    assert abs(r2[0] - (1.12 - 1.0 - s55.FEE_ROUND_TRIP)) < 1e-9
    assert r6 is not None and r6[1] == "exh_exit" and r6[2] == 46
    assert abs(r6[0] - (1.09 - 1.0 - s55.FEE_ROUND_TRIP)) < 1e-9

    # 1m safety stop at k=41 BEFORE t+2m fill -> safety_sl5 beats exh_exit!
    row_stop = dict(row_by_ts)
    row_stop[entry_t + 41 * MINUTE] = _m1_row(
        entry_t + 41 * MINUTE,
        price_open=1.08,
        price_high=1.08,
        price_low=0.90,
        price_close=0.92,
    )
    rs = s55._sim_safety_or_exit(
        row_stop,
        entry_t,
        exit_signal_times=exh_map["EXH_1_HIGH_SELL"],
        exit_delay_mins=2,
        horizon_mins=180,
    )
    assert rs is not None and rs[1] == "safety_sl5" and rs[2] == 41


class _TrackedRows(list):
    """Weakref-able row container to verify per-coin frames are freed on stream."""


def test_streaming_frame_release_offline_cache55_cli_and_okx_only_report(
    tmp_path: Path,
):
    """Verify per-coin streaming frees 1m frames, CLI outputs, and OKX-only report."""
    start = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    sym_rows_a = [
        _m1_row(start + i * MINUTE, funding_rate=-0.0010 if i == 30 else 0.0001)
        for i in range(400)
    ]
    sym_rows_b = [
        _m1_row(start + i * MINUTE, funding_rate=0.0010 if i == 30 else 0.0001)
        for i in range(400)
    ]
    raw_by_sym = {
        "AAA-USDT-SWAP": sym_rows_a,
        "BBB-USDT-SWAP": sym_rows_b,
        "BTC-USDT-SWAP": sym_rows_a,
    }

    calls: dict[str, int] = {}
    refs: list[tuple[str, weakref.ref[object]]] = []

    def _loader(sym: str) -> list[dict[str, Any]]:
        gc.collect()
        for prev_sym, ref in refs:
            assert ref() is None, f"1m rows for {prev_sym} still alive before {sym}"
        calls[sym] = calls.get(sym, 0) + 1
        wrapped = _TrackedRows(raw_by_sym[sym])
        refs.append((sym, weakref.ref(wrapped)))
        return wrapped

    st_sum, _ = s55.run_sequence_study_streaming(
        ["BBB-USDT-SWAP", "BTC-USDT-SWAP", "AAA-USDT-SWAP"],
        _loader,
        n_bootstrap=40,
        seed=55,
    )
    gc.collect()
    for sym, ref in refs:
        assert ref() is None, f"1m rows for {sym} leaked"
    assert calls == {"AAA-USDT-SWAP": 1, "BBB-USDT-SWAP": 1}
    assert st_sum["counts"]["symbols_count"] == 2
    assert st_sum["counts"]["excluded_symbols"] == 1

    # Offline CLI from cache_55 writes report.md, summary.json, sequences.csv, atoms/
    cache_dir = tmp_path / s55.CACHE_DIR_NAME
    s55.save_m1_full_day_cache(cache_dir, "AAA-USDT-SWAP", "20261110", sym_rows_a)
    (cache_dir / "symbols.json").write_text(json.dumps(["AAA-USDT-SWAP"]))
    (cache_dir / "m1_manifest.json").write_text(
        json.dumps({"AAA-USDT-SWAP": ["20261110"]})
    )

    args = s55.parse_args(
        ["--out", str(tmp_path), "--offline", "--bootstrap", "40", "--seed", "55"]
    )
    cli_sum = asyncio.run(s55.run_cli(args))
    assert cli_sum["counts"]["symbols_count"] == 1
    assert (tmp_path / "summary.json").exists()
    assert (tmp_path / "report.md").exists()
    assert (tmp_path / "sequences.csv").exists()
    atom_gz = tmp_path / "atoms" / "AAA-USDT-SWAP.csv.gz"
    assert atom_gz.exists()
    with gzip.open(atom_gz, "rt", encoding="utf-8") as fh:
        atom_rows = list(csv.DictReader(fh))
    assert any(r["name"] == "FUND_NEG_EXTREME" for r in atom_rows)

    md = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "决策 55" in md and "OKX" in md
    banned = ("Binance", "binance", "币安", "Bybit", "bybit", "Bitget", "bitget")
    for forbidden in banned:
        assert forbidden not in md
