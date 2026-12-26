"""Unit and real-DB integration tests for OKX v3 deep cycle reports (okxlib)."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from backend.api.routes import library_cycles_v3 as v3_routes
from backend.features.hourly import HOUR
from backend.library import okx_report_pack as pack_mod
from backend.library import okx_reports as rep_mod
from backend.library import okx_review as rev_mod

UTC = timezone.utc
REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = REPO_ROOT / "scripts"


def _make_raw_row(
    hour: datetime,
    *,
    close: float,
    open_p: float | None = None,
    high: float | None = None,
    low: float | None = None,
    volume_usd: float = 1_000_000.0,
    delta_usd: float = 150_000.0,
    oi_coin: float | None = 10_000_000.0,
    funding_rate: float | None = 0.0001,
    account_ls: float | None = 1.20,
    top_position_ls: float | None = 1.15,
    top_account_ls: float | None = None,
    long_liq_usd: float | None = 5_000.0,
    short_liq_usd: float | None = 10_000.0,
    liq_minutes: int = 60,
    bid_depth_10bps_usd: float | None = 120_000.0,
    ask_depth_10bps_usd: float | None = 130_000.0,
    obi_10bps: float | None = 0.05,
    avg_trade_size_usd: float | None = 250.0,
    basis_bps: float | None = 5.0,
    minutes: int = 60,
) -> dict[str, Any]:
    o = close if open_p is None else open_p
    h = max(o, close) if high is None else high
    lo = min(o, close) if low is None else low
    return {
        "hour": hour,
        "open": o,
        "high": h,
        "low": lo,
        "close": close,
        "volume_usd": volume_usd,
        "delta_usd": delta_usd,
        "oi_coin": oi_coin,
        "funding_rate": funding_rate,
        "account_ls": account_ls,
        "top_position_ls": top_position_ls,
        "top_account_ls": top_account_ls,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
        "liq_minutes": liq_minutes,
        "bid_depth_10bps_usd": bid_depth_10bps_usd,
        "ask_depth_10bps_usd": ask_depth_10bps_usd,
        "obi_10bps": obi_10bps,
        "avg_trade_size_usd": avg_trade_size_usd,
        "basis_bps": basis_bps,
        "minutes": minutes,
    }


def _build_rich_rows_and_cycle(
    t0: datetime,
    *,
    cycle_id: int = 101,
    symbol: str = "BICO-USDT-SWAP",
    funding_rate: float = 0.0001,
    bid_pre: float = 120_000.0,
    bid_rise: float = 60_000.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    # Pre-start h-4..h-1: flat price 1.0, oi_coin 100M
    for h in range(-4, 0):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.0,
                volume_usd=2_000_000.0,
                delta_usd=0.0,
                oi_coin=100_000_000.0,
                funding_rate=funding_rate,
                long_liq_usd=1_000.0,
                short_liq_usd=1_000.0,
                bid_depth_10bps_usd=bid_pre,
                ask_depth_10bps_usd=bid_pre,
            )
        )
    # Rise h0..h5: price 1.0 -> 2.0, oi_coin 100M -> 80M (coin drops while USD rises!)
    for idx in range(6):
        px = 1.0 + (idx + 1) * (1.0 / 6.0)
        oic = 100_000_000.0 - (idx + 1) * (20_000_000.0 / 6.0)
        rows.append(
            _make_raw_row(
                t0 + idx * HOUR,
                close=px,
                high=px * 1.01,
                low=px * 0.99,
                volume_usd=10_000_000.0,
                delta_usd=2_000_000.0,
                oi_coin=oic,
                funding_rate=funding_rate,
                short_liq_usd=150_000.0,
                long_liq_usd=5_000.0,
                account_ls=1.20 - idx * 0.08,
                top_position_ls=1.10 + idx * 0.03,
                bid_depth_10bps_usd=bid_rise,
                ask_depth_10bps_usd=bid_rise * 1.1,
            )
        )
    # Fall h6..h17 (12h drop 2.0 -> 1.1) with OI flip:
    # h6..h11 unwind (80M -> 56M), h12..h17 new shorts (56M -> 78M)
    for idx in range(12):
        h = 6 + idx
        px = 2.0 - (idx + 1) * (0.9 / 12.0)
        if idx < 6:
            oic = 80_000_000.0 - (idx + 1) * 4_000_000.0
            delta = -1_500_000.0
        else:
            oic = 56_000_000.0 + (idx - 5) * 3_666_667.0
            delta = -2_500_000.0
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=px,
                volume_usd=8_000_000.0,
                delta_usd=delta,
                oi_coin=oic,
                funding_rate=funding_rate,
                long_liq_usd=120_000.0,
                short_liq_usd=2_000.0,
                bid_depth_10bps_usd=bid_rise,
                ask_depth_10bps_usd=bid_rise,
            )
        )
    # Post-end tail h18..h21
    for h in range(18, 22):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.12,
                volume_usd=2_000_000.0,
                delta_usd=100_000.0,
                oi_coin=76_000_000.0,
                funding_rate=funding_rate,
                bid_depth_10bps_usd=bid_rise,
                ask_depth_10bps_usd=bid_rise,
            )
        )

    cycle = {
        "id": cycle_id,
        "symbol": symbol,
        "status": "complete",
        "start_at": t0,
        "start_price": 1.0,
        "trigger_at": t0 + 2 * HOUR,
        "extreme_at": t0 + 5 * HOUR,
        "extreme_price": 2.0,
        "top_at": t0 + 5 * HOUR,
        "top_price": 2.0,
        "low_at": t0 + 17 * HOUR,
        "low_price": 1.1,
        "end_at": t0 + 17 * HOUR,
        "end_reason": "round_trip",
        "rise_pct": 100.0,
        "fall_pct": 45.0,
    }
    return rows, cycle


def _valid_report_for_pack(pack: dict[str, Any]) -> dict[str, Any]:
    s2t = pack["aggregates"]["start_to_top"]
    t2l = pack["aggregates"]["top_to_latest"]
    cur = pack["aggregates"]["current_state"]
    phases_out: list[dict[str, Any]] = []
    for ph in pack["phases"]:
        px = ph["price"]
        oi = ph["oi_coin"]
        oi_str = f"{oi['end']}{oi['unit']}" if oi["end"] is not None else "无"
        phases_out.append(
            {
                "id": ph["id"],
                "start_bj": ph["start_bj"],
                "end_bj": ph["end_bj"],
                "title": "阶段推进",
                "narrative": (
                    f"价格从 {px['start']} 走到 {px['end']}，"
                    f"成交 {ph['volume_m']}M，持仓(币)至 {oi_str}。"
                ),
                "who_buys": "主动买盘推升",
                "who_sells": "获利盘兑现",
                "evidence": [
                    {"ref": f"{ph['id']}.price.end", "value": str(px["end"])},
                    {"ref": f"{ph['id']}.volume_m", "value": f"{ph['volume_m']}M"},
                ],
            }
        )

    dq = set(pack.get("data_quality") or ())
    gap_bits = ["无现货与新闻数据"]
    if "no_liq" in dq or any(x.startswith("no_liq_before:") for x in dq):
        gap_bits.append("部分或全部时段无爆仓数据")
    if "liq_lower_bound_strong" in dq:
        gap_bits.append("2026-12-06前爆仓约11%延迟到达，属强下限")
    if "no_book" in dq or any(x.startswith("no_book_before:") for x in dq):
        gap_bits.append("部分或全部时段无盘口深度数据")
    if "book_low_base" in dq:
        gap_bits.append("部分阶段盘口基数低于1000美元（LOW_BASE），深度变化%无意义")
    if "no_account_ls" in dq or any(x.startswith("no_account_ls_before:") for x in dq):
        gap_bits.append("缺少账户多空比（account_ls）")
    if "no_top_position_ls" in dq or any(
        x.startswith("no_top_position_ls_before:") for x in dq
    ):
        gap_bits.append("缺少大户持仓比（top_position_ls）")
    if "no_tacc" in dq:
        gap_bits.append("缺少大户账户多空比（top_account_ls）")
    if "hourly_only" in dq:
        gap_bits.append("仅小时线数据（无 1 分钟特征）")

    return {
        "one_liner": (
            f"价格从 {s2t['price_start']} 涨至 {s2t['price_top']}，"
            f"随后回落至 {t2l['price_end']}，当前价 {cur['price']}。"
        ),
        "phases": phases_out,
        "anomalies": [
            {
                "metric": "峰值持仓(币)",
                "summary": (
                    f"起涨至见顶成交 {s2t['vol_sum_m']}M，"
                    f"持仓(币)到达 {s2t['oi_coin_top']}{pack['oi_coin_unit']}。"
                ),
            }
        ],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "hypotheses": ["推测可能存在现货推动或外部消息刺激，仅靠合约数据无法证实。"],
        "watch": [f"周期结束后最新价 {cur['price']}，资金费率 {cur['funding_pct']}%。"],
        "data_gaps_note": "；".join(gap_bits) + "。",
    }


# ---------------------------------------------------------------------------
# Pure unit tests: OKX data rules & pack builder
# ---------------------------------------------------------------------------


def test_pack_okx_oi_coin_oi_flip_and_beijing_time():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[2_000_000.0] * 24,
        has_1m=True,
        now=t0 + 24 * HOUR,
    )

    assert pack["exchange"] == "okx"
    assert pack["timezone"] == "Asia/Shanghai"
    assert pack["funding_interval_hours"] == 8
    assert pack["neutral_funding_pct"] == 0.01
    # 00:00 UTC -> 08:00 Beijing time
    assert pack["window"]["cycle_start_bj"] == "12-15 08:00"
    assert pack["aggregates"]["start_to_top"]["oi_coin_chg_pct"] == -20.0
    # 100% contiguous hour coverage across all phases
    assert sum(p["hours"] for p in pack["phases"]) == len(rows)
    # OI-flip split in fall phase (unwind -30% then fresh shorts +39%)
    fall_phases = [
        p
        for p in pack["phases"]
        if p["start_bj"] > pack["window"]["cycle_top_bj"]
        and p["end_bj"] <= "12-16 01:59"
    ]
    assert len(fall_phases) >= 2
    assert any((p["oi_coin"]["chg_pct"] or 0) < -10 for p in fall_phases)
    assert any((p["oi_coin"]["chg_pct"] or 0) > 10 for p in fall_phases)

    prompt_text = pack_mod.format_pack_for_prompt(pack)
    assert "0.01%/8h" in prompt_text
    assert "币安" not in prompt_text
    assert "0.005%/4h" not in prompt_text


def test_pack_okx_data_cutoffs_low_base_and_liq_lower_bound_strong():
    # 1) Pre-11-08 & pre-12-06 cycle: liq exists (from 11-05) -> liq_lower_bound_strong;
    #    book, account_ls, top_position_ls must all be stripped as missing!
    t_early = datetime(2026, 11, 6, 4, 0, tzinfo=UTC)
    rows_early, cycle_early = _build_rich_rows_and_cycle(t_early)
    pack_early = pack_mod.build_okx_report_pack_from_rows(
        cycle_early, rows_early, has_1m=True, now=t_early + 30 * HOUR
    )
    dq_early = set(pack_early["data_quality"])
    assert "liq_lower_bound_strong" in dq_early
    assert "no_book" in dq_early
    assert "no_account_ls" in dq_early
    assert "no_top_position_ls" in dq_early
    assert pack_early["data_gaps"]["liq_lower_bound_strong"] is True
    assert pack_early["data_gaps"]["has_book"] is False
    assert pack_early["data_gaps"]["has_account_ls"] is False
    assert pack_early["data_gaps"]["has_top_position_ls"] is False
    assert any(p["liq_lower_bound_strong"] for p in pack_early["phases"])
    assert all(p["top_position_ls"]["end"] is None for p in pack_early["phases"])
    assert all(p["account_ls"]["end"] is None for p in pack_early["phases"])
    assert all(p["bid_depth_10bps_k"] is None for p in pack_early["phases"])

    # 2) Post-12-13 cycle with base depth < $1,000 -> LOW_BASE flagged
    t_late = datetime(2026, 12, 16, 0, 0, tzinfo=UTC)
    rows_low, cycle_low = _build_rich_rows_and_cycle(
        t_late, bid_pre=600.0, bid_rise=2_400.0
    )
    pack_low = pack_mod.build_okx_report_pack_from_rows(
        cycle_low, rows_low, has_1m=True, now=t_late + 30 * HOUR
    )
    assert "book_low_base" in pack_low["data_quality"]
    assert pack_low["data_gaps"]["has_low_base_book"] is True
    assert pack_low["phases"][0]["book_depth_low_base"] is True
    assert pack_low["phases"][1]["bid_depth_chg_flag"] == "LOW_BASE"
    assert pack_low["phases"][1]["bid_depth_chg_pct"] is None
    assert "LOW_BASE" in pack_mod.format_pack_for_prompt(pack_low)

    # 3) Normal base depth >= $1,000 -> computes exact depth % change
    rows_ok, cycle_ok = _build_rich_rows_and_cycle(
        t_late, bid_pre=5_000.0, bid_rise=2_500.0
    )
    pack_ok = pack_mod.build_okx_report_pack_from_rows(
        cycle_ok, rows_ok, has_1m=True, now=t_late + 30 * HOUR
    )
    assert "book_low_base" not in pack_ok["data_quality"]
    assert pack_ok["phases"][1]["bid_depth_chg_pct"] == -50.0
    assert pack_ok["phases"][1]["bid_depth_chg_flag"] is None


# ---------------------------------------------------------------------------
# Pure unit tests: lint rules, tag gates, warnings, markdown, CLI parser
# ---------------------------------------------------------------------------


def test_lint_valid_report_and_okx_rejection_rules():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0, funding_rate=0.0001)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle, rows, has_1m=True, now=t0 + 24 * HOUR
    )
    good = _valid_report_for_pack(pack)
    assert rep_mod.lint_report(pack, good) == []

    md = rep_mod.render_report_markdown(pack, good)
    assert "## 一句话" in md
    assert "## 逐段走势（时间连续，不跳段）" in md
    assert "## 现在状态" in md
    assert "## 数据缺口" in md
    assert "OKX" in md
    assert "币安" not in md

    # Invented number outside pack
    bad_num = json.loads(json.dumps(good))
    bad_num["one_liner"] += " 另成交 987.65M。"
    faults = rep_mod.lint_report(pack, bad_num)
    assert any(f["category"] == "number_mismatch" for f in faults)

    # Binance wording / 0.005%/4h forbidden
    bad_bn = json.loads(json.dumps(good))
    bad_bn["one_liner"] += " 费率触及币安 0.005%/4h 最低档。"
    faults_bn = rep_mod.lint_report(pack, bad_bn)
    assert any(f["category"] == "funding_floor_trap" for f in faults_bn)
    assert any("币安" in f["detail"] for f in faults_bn)

    # Unlabelled spot claim forbidden in main narrative (allowed in hypotheses)
    bad_spot = json.loads(json.dumps(good))
    bad_spot["phases"][1]["narrative"] += " 这是典型的现货主导行情。"
    faults_spot = rep_mod.lint_report(pack, bad_spot)
    assert any(f["category"] == "spot_overclaim" for f in faults_spot)

    # OKX neutral funding tag gate: 0.01%/8h must block long_crowding_exhaustion
    bad_fr_tag = json.loads(json.dumps(good))
    bad_fr_tag["tags"]["top_signal"] = ["long_crowding_exhaustion"]
    faults_fr = rep_mod.lint_report(pack, bad_fr_tag)
    assert any(
        f["category"] == "tags_mismatch" and "0.01%" in f["detail"]
        for f in faults_fr
    )

    # Higher funding > 0.01%/8h allows long_crowding_exhaustion
    rows_hi_fr, cycle_hi_fr = _build_rich_rows_and_cycle(t0, funding_rate=0.0005)
    pack_hi_fr = pack_mod.build_okx_report_pack_from_rows(
        cycle_hi_fr, rows_hi_fr, has_1m=True, now=t0 + 24 * HOUR
    )
    ok_fr_rep = _valid_report_for_pack(pack_hi_fr)
    ok_fr_rep["tags"]["top_signal"] = ["long_crowding_exhaustion"]
    assert rep_mod.lint_report(pack_hi_fr, ok_fr_rep) == []

    # Meta-talk forbidden everywhere including data_gaps_note
    bad_meta = json.loads(json.dumps(good))
    bad_meta["data_gaps_note"] += " 按上次复核意见补充。"
    assert any("审稿过程" in f["detail"] for f in rep_mod.lint_report(pack, bad_meta))

    # LOW_BASE phase forbids depth % change citation
    rows_low, cycle_low = _build_rich_rows_and_cycle(t0, bid_pre=500.0, bid_rise=2500.0)
    pack_low = pack_mod.build_okx_report_pack_from_rows(
        cycle_low, rows_low, has_1m=True, now=t0 + 24 * HOUR
    )
    bad_low = _valid_report_for_pack(pack_low)
    bad_low["phases"][1]["narrative"] += " 盘口深度暴增 +400%。"
    faults_low = rep_mod.lint_report(pack_low, bad_low)
    assert any(f["category"] == "book_overclaim" for f in faults_low)

    # Pre-12-06 / pre-12-13 pack: missing top_position_ls & liq_lower_bound_strong
    t_early = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    rows_e, cycle_e = _build_rich_rows_and_cycle(t_early)
    pack_e = pack_mod.build_okx_report_pack_from_rows(
        cycle_e, rows_e, has_1m=True, now=t_early + 24 * HOUR
    )
    bad_e = _valid_report_for_pack(pack_e)
    bad_e["phases"][1]["narrative"] += " 大户持仓比 1.2 偏多。"
    bad_e["data_gaps_note"] = "无现货数据。"
    faults_e = rep_mod.lint_report(pack_e, bad_e)
    assert any(f["category"] == "missing_metric_claim" for f in faults_e)
    assert any("liq_lower_bound_strong" in f["detail"] for f in faults_e)
    assert any("大户持仓比" in f["detail"] for f in faults_e)


def test_lint_warnings_and_prompt_builder():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle, rows, has_1m=True, now=t0 + 24 * HOUR
    )
    rep = _valid_report_for_pack(pack)
    rep["phases"][1]["narrative"] += " 资金同时开出多单与空单，被动挂单承接明显。"
    # Hard lint still passes; soft lint_warnings flag boilerplate for lead audit
    assert rep_mod.lint_report(pack, rep) == []
    warnings = rep_mod.collect_lint_warnings(pack, rep)
    assert any("同时开出多单与空单" in w for w in warnings)
    assert any("被动挂单承接" in w for w in warnings)

    prompt = rep_mod.build_writer_prompt(
        pack,
        prior_faults=[
            {"category": "number_mismatch", "location": "P1", "detail": "数字不符"}
        ],
        lead_note="请说明见顶时的爆仓占比",
    )
    assert "请说明见顶时的爆仓占比" in prompt
    assert "数字不符" in prompt


def test_cli_arguments_match_contract():
    a1 = rep_mod.arguments(
        ["--export", "5", "--lease-minutes", "15", "--cycle-ids", "1,2"]
    )
    assert a1.export == 5
    assert a1.lease_minutes == 15.0
    assert rep_mod.parse_cycle_ids(a1.cycle_ids) == [1, 2]

    a2 = rep_mod.arguments(["--apply-responses", "-"])
    assert a2.apply_responses == "-"

    a3 = rep_mod.arguments(["--list-written", "--cycle-ids", "10,20"])
    assert a3.list_written is True
    assert rep_mod.parse_cycle_ids(a3.cycle_ids) == [10, 20]

    a4 = rep_mod.arguments(["--approve", "1,2,3"])
    assert rep_mod.parse_cycle_ids(a4.approve) == [1, 2, 3]

    a5 = rep_mod.arguments(["--flag", "1,2", "--note", "rewrite top"])
    assert rep_mod.parse_cycle_ids(a5.flag) == [1, 2]
    assert a5.note == "rewrite top"

    a6 = rep_mod.arguments(["--release", "1,2"])
    assert rep_mod.parse_cycle_ids(a6.release) == [1, 2]

    a7 = rep_mod.arguments(["--status"])
    assert a7.status is True

    # --flag without --note returns exit code 2 before connecting to DB
    bad_flag = rep_mod.arguments(["--flag", "1"])
    assert asyncio.run(rep_mod._run_cli(bad_flag)) == 2


# ---------------------------------------------------------------------------
# Real-DB integration tests (requires TEST_M2_DATABASE_URL)
# ---------------------------------------------------------------------------


async def _insert_feature_rows(
    conn: asyncpg.Connection,
    symbol: str,
    rows: list[dict[str, Any]],
) -> None:
    await conn.executemany(
        """
        INSERT INTO public.feature_hourly (
            symbol, hour, open, high, low, close, volume_usd, delta_usd,
            oi_usd, funding_avg, funding_last, basis_avg, obi_10bps_avg,
            long_liq_usd, short_liq_usd, account_ls_last, top_position_ls_last,
            minutes, final_minutes, trade_minutes, oi_minutes,
            funding_minutes, basis_minutes, obi_minutes
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8,
            $9, $10, $10, $11, $12,
            $13, $14, $15, $16,
            60, 60, 60, 60,
            60, 60, 60
        )
        ON CONFLICT (hour, symbol) DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume_usd = EXCLUDED.volume_usd,
            delta_usd = EXCLUDED.delta_usd,
            oi_usd = EXCLUDED.oi_usd
        """,
        [
            (
                symbol,
                r["hour"],
                r["open"],
                r["high"],
                r["low"],
                r["close"],
                r["volume_usd"],
                r["delta_usd"],
                (r["oi_coin"] * r["close"]) if r["oi_coin"] is not None else None,
                r["funding_rate"],
                r["basis_bps"],
                r["obi_10bps"],
                r["long_liq_usd"] or 0.0,
                r["short_liq_usd"] or 0.0,
                r["account_ls"],
                r["top_position_ls"],
            )
            for r in rows
        ],
    )
    await conn.executemany(
        """
        INSERT INTO public.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, buy_volume_usd, sell_volume_usd, delta_usd,
            avg_trade_size_usd, oi_usd, funding_rate,
            bid_depth_10bps_usd, ask_depth_10bps_usd, obi_10bps,
            long_liq_usd, short_liq_usd,
            account_ls_ratio, top_position_ls_ratio, basis_mark_index_bps,
            trade_status, book_status, obi_10bps_status, oi_status,
            funding_status, liq_status, account_ls_status,
            top_position_ls_status, basis_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13,
            $14, $15, $16,
            $17, $18,
            $19, $20, $21,
            'VALID', 'VALID', 'VALID', 'VALID',
            'VALID', 'OBSERVED', 'VALID',
            'VALID', 'VALID',
            1.0, 1.0, 0, 0, TRUE
        )
        """,
        [
            (
                r["hour"],
                symbol,
                r["open"],
                r["high"],
                r["low"],
                r["close"],
                r["volume_usd"],
                max(0.0, (r["volume_usd"] + r["delta_usd"]) / 2.0),
                max(0.0, (r["volume_usd"] - r["delta_usd"]) / 2.0),
                r["delta_usd"],
                r["avg_trade_size_usd"],
                (r["oi_coin"] * r["close"]) if r["oi_coin"] is not None else None,
                r["funding_rate"],
                r["bid_depth_10bps_usd"],
                r["ask_depth_10bps_usd"],
                r["obi_10bps"],
                r["long_liq_usd"] or 0.0,
                r["short_liq_usd"] or 0.0,
                r["account_ls"],
                r["top_position_ls"],
                r["basis_bps"],
            )
            for r in rows
        ],
    )


async def _insert_okx_cycle(
    conn: asyncpg.Connection,
    *,
    symbol: str,
    status: str,
    start_at: datetime,
    top_at: datetime,
    end_at: datetime | None,
    end_reason: str | None = "round_trip",
    review_verdict: str | None = "keep",
    merge_has_end: bool = True,
) -> int:
    cid = await conn.fetchval(
        """
        INSERT INTO okxlib.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down
        ) VALUES (
            $1, 'up', 'fast', $2,
            $3, 1.0, $4,
            $5, 2.0, $6, 1.1,
            $7, $8, $9,
            1.0, 45.0, 5.0, 12.0
        )
        RETURNING id
        """,
        symbol,
        status,
        start_at,
        start_at + 2 * HOUR,
        top_at,
        end_at or top_at,
        end_at,
        end_reason if status != "open" else None,
        end_at or top_at,
    )
    if review_verdict is not None:
        merge_end_iso = end_at.isoformat() if (merge_has_end and end_at) else None
        new_bounds = (
            json.dumps({"end_at": merge_end_iso})
            if review_verdict == "merge_next"
            else None
        )
        await conn.execute(
            """
            INSERT INTO okxlib.library_cycle_reviews (
                cycle_id, symbol, trigger_at, verdict, new_bounds,
                reason, model, prompt_version, applied
            ) VALUES ($1, $2, $3, $4, $5::jsonb, 'ok', 'claude', 'v1', TRUE)
            """,
            cid,
            symbol,
            start_at + 2 * HOUR,
            review_verdict,
            new_bounds,
        )
    return int(cid)


@pytest.fixture
async def okxlib_reports_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    try:
        await conn.execute((SCRIPTS / "migrate_okxlib.sql").read_text())
        # Verify rollback + migrate + idempotent re-migrate
        await conn.execute((SCRIPTS / "rollback_okxlib_reports.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_okxlib_reports.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_okxlib_reports.sql").read_text())
        yield conn, symbols
    finally:
        await conn.execute("DELETE FROM okxlib.library_cycle_reports")
        await conn.execute("DELETE FROM okxlib.library_cycle_feedback")
        await conn.execute("DELETE FROM okxlib.library_cycle_review_claims")
        await conn.execute("DELETE FROM okxlib.library_cycle_reviews")
        await conn.execute("DELETE FROM okxlib.library_cycles")
        if symbols:
            await conn.execute(
                "DELETE FROM public.library_cycles WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM public.market_features_1m WHERE symbol = ANY($1::text[])",
                symbols,
            )
            await conn.execute(
                "DELETE FROM public.feature_hourly WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


async def test_okxlib_reports_end_to_end_cli_api_and_bounds_reset(okxlib_reports_db):
    conn, symbols = okxlib_reports_db
    sym_ok1 = f"OKXR1-{uuid4().hex[:6]}-USDT-SWAP"
    sym_ok2 = f"OKXR2-{uuid4().hex[:6]}-USDT-SWAP"
    sym_skip = f"OKXSK-{uuid4().hex[:6]}-USDT-SWAP"
    canary_sym = f"OKXCN-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([sym_ok1, sym_ok2, sym_skip, canary_sym])

    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    now_dt = t0 + 48 * HOUR
    rows1, _ = _build_rich_rows_and_cycle(t0, symbol=sym_ok1)
    rows2, _ = _build_rich_rows_and_cycle(t0, symbol=sym_ok2)
    await _insert_feature_rows(conn, sym_ok1, rows1)
    await _insert_feature_rows(conn, sym_ok2, rows2)

    # Seed public.library_cycles canary to assert zero writes to public.*
    canary_id = await conn.fetchval(
        """
        INSERT INTO public.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 1.0, $3, $4, 2.0, $5, 1.1,
            $5, 'round_trip', $5, 1.0, 45.0, 5.0, 12.0
        )
        RETURNING id
        """,
        canary_sym,
        t0,
        t0 + 2 * HOUR,
        t0 + 5 * HOUR,
        t0 + 17 * HOUR,
    )

    # 1) Eligibility checks: 2 eligible (keep + merge_next with end), 4 ineligible
    cid1 = await _insert_okx_cycle(
        conn,
        symbol=sym_ok1,
        status="complete",
        start_at=t0,
        top_at=t0 + 5 * HOUR,
        end_at=t0 + 17 * HOUR,
        review_verdict="keep",
    )
    cid2 = await _insert_okx_cycle(
        conn,
        symbol=sym_ok2,
        status="complete",
        start_at=t0,
        top_at=t0 + 5 * HOUR,
        end_at=t0 + 17 * HOUR,
        review_verdict="merge_next",
        merge_has_end=True,
    )
    # Ineligible: open, unverified, unreviewed, rejected
    await _insert_okx_cycle(
        conn,
        symbol=sym_skip,
        status="open",
        start_at=t0,
        top_at=t0 + 5 * HOUR,
        end_at=None,
        review_verdict=None,
    )
    await _insert_okx_cycle(
        conn,
        symbol=sym_skip,
        status="complete",
        start_at=t0 - 100 * HOUR,
        top_at=t0 - 95 * HOUR,
        end_at=t0 - 80 * HOUR,
        end_reason="unverified",
        review_verdict="keep",
    )
    await _insert_okx_cycle(
        conn,
        symbol=sym_skip,
        status="complete",
        start_at=t0 - 200 * HOUR,
        top_at=t0 - 195 * HOUR,
        end_at=t0 - 180 * HOUR,
        review_verdict=None,
    )
    await _insert_okx_cycle(
        conn,
        symbol=sym_skip,
        status="rejected",
        start_at=t0 - 300 * HOUR,
        top_at=t0 - 295 * HOUR,
        end_at=t0 - 280 * HOUR,
        review_verdict="keep",
    )

    st0 = await rep_mod.get_report_status(conn, now=now_dt)
    assert st0["eligible_total"] == 2
    assert st0["eligible_backlog"] == 2

    # 2) Export contract + lease prevents duplicate export
    tasks = await rep_mod.export_report_tasks(conn, 10, lease_minutes=15, now=now_dt)
    assert {t["cycle_id"] for t in tasks} == {cid1, cid2}
    for task in tasks:
        assert set(task.keys()) == {
            "cycle_id",
            "symbol",
            "task_id",
            "prompt_version",
            "system_prompt",
            "user_prompt",
            "json_schema",
        }
    assert await rep_mod.export_report_tasks(conn, 10, now=now_dt) == []

    # Release cid1 -> pending -> re-export gets new task_id -> stale task_id skipped
    t1_old = next(t for t in tasks if t["cycle_id"] == cid1)
    t2 = next(t for t in tasks if t["cycle_id"] == cid2)
    rel = await rep_mod.release_report_claims(conn, [cid1], now=now_dt)
    assert rel == {"released": 1, "cycle_ids": [cid1]}
    re_exp = await rep_mod.export_report_tasks(conn, 1, cycle_ids=[cid1], now=now_dt)
    assert len(re_exp) == 1
    t1 = re_exp[0]
    assert t1["task_id"] != t1_old["task_id"]

    stale_res = await rep_mod.apply_report_responses(
        conn,
        [
            {
                "cycle_id": cid1,
                "task_id": t1_old["task_id"],
                "response": {},
                "model": "gemini (advisor agy)",
            }
        ],
        now=now_dt,
    )
    assert stale_res["skipped"] == 1
    assert stale_res["written"] == 0

    # 3) Lint-fail 3 times on cid2 -> pending (1), pending (2), failed (3)
    for attempt in range(1, 4):
        if attempt == 1:
            cur_t2 = t2
        else:
            batch = await rep_mod.export_report_tasks(
                conn, 1, cycle_ids=[cid2], now=now_dt
            )
            cur_t2 = batch[0]
        if attempt > 1:
            assert "代码校验未通过的问题" in cur_t2["user_prompt"]
        fail_res = await rep_mod.apply_report_responses(
            conn,
            [
                {
                    "cycle_id": cid2,
                    "task_id": cur_t2["task_id"],
                    "response": {"one_liner": "缺少必填字段"},
                    "model": "gemini (advisor agy)",
                }
            ],
            now=now_dt,
        )
        assert fail_res["written"] == 0
        assert len(fail_res["lint_failed"]) == 1
        assert fail_res["lint_failed"][0]["cycle_id"] == cid2
        assert fail_res["lint_failed"][0]["errors"]
        row2 = await conn.fetchrow(
            "SELECT status, attempts FROM okxlib.library_cycle_reports "
            "WHERE cycle_id = $1",
            cid2,
        )
        assert row2["attempts"] == attempt
        assert row2["status"] == ("failed" if attempt == 3 else "pending")

    # Failed cycle is no longer exported
    assert (
        await rep_mod.export_report_tasks(conn, 1, cycle_ids=[cid2], now=now_dt) == []
    )

    # 4) Valid report on cid1 -> written -> API still 404 until lead approves!
    pack1 = json.loads(
        await conn.fetchval(
            "SELECT pack::text FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
            cid1,
        )
    )
    good_rep = _valid_report_for_pack(pack1)
    ok_res = await rep_mod.apply_report_responses(
        conn,
        [
            {
                "cycle_id": cid1,
                "task_id": t1["task_id"],
                "response": good_rep,
                "model": "gemini (advisor agy)",
            }
        ],
        now=now_dt,
    )
    assert ok_res == {
        "processed": 1,
        "written": 1,
        "lint_failed": [],
        "skipped": 0,
    }

    written_list = await rep_mod.list_written_reports(conn, cycle_ids=[cid1])
    assert len(written_list) == 1
    w0 = written_list[0]
    assert w0["cycle_id"] == cid1
    assert w0["symbol"] == sym_ok1
    assert w0["start"] and w0["top"] and w0["end"]
    assert w0["rise_pct"] == 100.0
    assert w0["fall_pct"] == 45.0
    assert "## 一句话" in w0["markdown"]
    assert isinstance(w0["lint_warnings"], list)

    # API MUST return 404 while status='written'
    with pytest.raises(HTTPException) as exc_written:
        await v3_routes.v3_cycle_report(cid1, conn)
    assert exc_written.value.status_code == 404

    # 5) Lead --flag -> pending + rewrite_count+1 + note injected in next prompt
    flg = await rep_mod.flag_reports(
        conn, [cid1], "请明确交代见顶阶段的卖压与爆仓占比", now=now_dt
    )
    assert flg["flagged"] == [cid1]
    row1_flg = await conn.fetchrow(
        "SELECT status, rewrite_count, lead_note FROM okxlib.library_cycle_reports "
        "WHERE cycle_id = $1",
        cid1,
    )
    assert row1_flg["status"] == "pending"
    assert row1_flg["rewrite_count"] == 1
    assert "见顶阶段" in row1_flg["lead_note"]

    rew_tasks = await rep_mod.export_report_tasks(conn, 1, cycle_ids=[cid1], now=now_dt)
    assert len(rew_tasks) == 1
    assert "请明确交代见顶阶段的卖压与爆仓占比" in rew_tasks[0]["user_prompt"]

    # Submit rewrite -> written -> lead --approve -> passed
    await rep_mod.apply_report_responses(
        conn,
        [
            {
                "cycle_id": cid1,
                "task_id": rew_tasks[0]["task_id"],
                "response": good_rep,
                "model": "gemini (advisor agy)",
            }
        ],
        now=now_dt,
    )
    app_res = await rep_mod.approve_reports(conn, [cid1, cid2], now=now_dt)
    assert app_res == {"approved": [cid1], "skipped": [cid2]}
    row1_pass = await conn.fetchrow(
        "SELECT status, auditor_model FROM okxlib.library_cycle_reports "
        "WHERE cycle_id = $1",
        cid1,
    )
    assert row1_pass["status"] == "passed"
    assert row1_pass["auditor_model"] == "lead claude-opus-5-5"

    # 6) API returns 200 with exact contract payload when passed
    api_payload = await v3_routes.v3_cycle_report(cid1, conn)
    assert set(api_payload.keys()) == {
        "status",
        "markdown",
        "report",
        "writer_model",
        "updated_at",
    }
    assert api_payload["status"] == "passed"
    assert api_payload["writer_model"] == "gemini (advisor agy)"
    assert "## 一句话" in api_payload["markdown"]
    assert api_payload["report"]["one_liner"] == good_rep["one_liner"]

    # 7) If review changes bounds later, report resets to pending & API returns 404
    cycle1_row = dict(
        await conn.fetchrow("SELECT * FROM okxlib.library_cycles WHERE id = $1", cid1)
    )
    await rev_mod._apply_bounds_and_recompute(
        conn,
        cycle1_row,
        {
            "start_at": t0.isoformat(),
            "start_price": 1.0,
            "extreme_at": (t0 + 5 * HOUR).isoformat(),
            "extreme_price": 2.0,
            "low_at": (t0 + 16 * HOUR).isoformat(),
            "low_price": 1.15,
            "end_at": (t0 + 16 * HOUR).isoformat(),
            "kind": "fast",
            "move_pct": 1.0,
            "fall_pct": 42.5,
            "hours_up": 5.0,
            "hours_down": 11.0,
        },
    )
    row1_reset = await conn.fetchrow(
        "SELECT status, version, pack, report, markdown "
        "FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
        cid1,
    )
    assert row1_reset["status"] == "pending"
    assert row1_reset["version"] == 2
    assert row1_reset["pack"] is None
    assert row1_reset["report"] is None
    assert row1_reset["markdown"] is None

    with pytest.raises(HTTPException) as exc_reset:
        await v3_routes.v3_cycle_report(cid1, conn)
    assert exc_reset.value.status_code == 404

    # 8) Verify public.library_cycles canary is untouched
    canary_still = await conn.fetchrow(
        "SELECT id, status FROM public.library_cycles WHERE id = $1", canary_id
    )
    assert canary_still is not None
    assert canary_still["status"] == "complete"
