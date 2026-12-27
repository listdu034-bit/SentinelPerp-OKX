"""Unit and real-DB integration tests for OKX v3 deep cycle reports (okxlib)."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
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
from backend.library import okx_v3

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
    trade_minutes: int = 60,
    volume_usd: float | None = 1_000_000.0,
    delta_usd: float | None = 150_000.0,
    oi_coin: float | None = 10_000_000.0,
    funding_rate: float | None = 0.0001,
    account_ls: float | None = 1.20,
    top_position_ls: float | None = 1.15,
    top_position_ls_source: str | None = None,
    top_account_ls: float | None = 1.10,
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
        "trade_minutes": trade_minutes,
        "volume_usd": volume_usd,
        "delta_usd": delta_usd,
        "oi_coin": oi_coin,
        "funding_rate": funding_rate,
        "account_ls": account_ls,
        "top_position_ls": top_position_ls,
        "top_position_ls_source": top_position_ls_source,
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
    account_ls: float | None = 1.20,
    top_account_ls: float | None = 1.10,
    top_position_ls: float | None = 1.15,
    top_position_ls_source: str | None = None,
    trade_minutes: int = 60,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for h in range(-4, 0):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.0,
                trade_minutes=trade_minutes,
                volume_usd=2_000_000.0 if trade_minutes > 0 else None,
                delta_usd=0.0 if trade_minutes > 0 else None,
                oi_coin=100_000_000.0,
                funding_rate=funding_rate,
                account_ls=account_ls,
                top_account_ls=top_account_ls,
                top_position_ls=top_position_ls,
                top_position_ls_source=top_position_ls_source,
                long_liq_usd=1_000.0,
                short_liq_usd=1_000.0,
                bid_depth_10bps_usd=bid_pre,
                ask_depth_10bps_usd=bid_pre,
            )
        )
    for idx in range(6):
        px = 1.0 + (idx + 1) * (1.0 / 6.0)
        oic = 100_000_000.0 - (idx + 1) * (20_000_000.0 / 6.0)
        rows.append(
            _make_raw_row(
                t0 + idx * HOUR,
                close=px,
                high=px * 1.01,
                low=px * 0.99,
                trade_minutes=trade_minutes,
                volume_usd=10_000_000.0 if trade_minutes > 0 else None,
                delta_usd=2_000_000.0 if trade_minutes > 0 else None,
                oi_coin=oic,
                funding_rate=funding_rate,
                short_liq_usd=150_000.0,
                long_liq_usd=5_000.0,
                account_ls=(
                    account_ls - idx * 0.08 if account_ls is not None else None
                ),
                top_account_ls=top_account_ls,
                top_position_ls=(
                    top_position_ls + idx * 0.03
                    if top_position_ls is not None
                    else None
                ),
                top_position_ls_source=top_position_ls_source,
                bid_depth_10bps_usd=bid_rise,
                ask_depth_10bps_usd=bid_rise,
            )
        )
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
                trade_minutes=trade_minutes,
                volume_usd=8_000_000.0 if trade_minutes > 0 else None,
                delta_usd=delta if trade_minutes > 0 else None,
                oi_coin=oic,
                funding_rate=funding_rate,
                account_ls=account_ls,
                top_account_ls=top_account_ls,
                top_position_ls=top_position_ls,
                top_position_ls_source=top_position_ls_source,
                long_liq_usd=120_000.0,
                short_liq_usd=2_000.0,
                bid_depth_10bps_usd=bid_rise,
                ask_depth_10bps_usd=bid_rise,
            )
        )
    for h in range(18, 22):
        rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=1.12,
                trade_minutes=trade_minutes,
                volume_usd=2_000_000.0 if trade_minutes > 0 else None,
                delta_usd=100_000.0 if trade_minutes > 0 else None,
                oi_coin=76_000_000.0,
                funding_rate=funding_rate,
                account_ls=account_ls,
                top_account_ls=top_account_ls,
                top_position_ls=top_position_ls,
                top_position_ls_source=top_position_ls_source,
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
    t2e = pack["aggregates"]["top_to_end"]
    post = pack["aggregates"]["post_end_state"]
    phases_out: list[dict[str, Any]] = []
    for ph in pack["phases"]:
        px = ph["price"]
        oi = ph["oi_coin"]
        oi_str = f"{oi['end']}{oi['unit']}" if oi["end"] is not None else "无"
        if ph.get("has_trade") and ph.get("volume_m") is not None:
            driver = (
                f"价格 {px['start']}→{px['end']}，"
                f"成交 {ph['volume_m']}M，持仓(币)至 {oi_str}。"
            )
            ev = [
                {"ref": f"{ph['id']}.price.end", "value": str(px["end"])},
                {"ref": f"{ph['id']}.volume_m", "value": f"{ph['volume_m']}M"},
            ]
        else:
            driver = f"价格 {px['start']}→{px['end']}，数据不足以判断。"
            ev = [{"ref": f"{ph['id']}.price.end", "value": str(px["end"])}]
        phases_out.append(
            {
                "id": ph["id"],
                "label": "阶段推进",
                "start_bj": ph["start_bj"],
                "end_bj": ph["end_bj"],
                "driver": driver,
                "evidence": ev,
            }
        )

    dq = set(pack.get("data_quality") or ())
    gap_bits = ["无现货与新闻数据"]
    if "no_trade" in dq or any(x.startswith("no_trade_before:") for x in dq):
        gap_bits.append("无成交与主动买卖数据")
    if "no_liq" in dq or any(x.startswith("no_liq_before:") for x in dq):
        gap_bits.append("部分或全部时段无爆仓数据")
    if "liq_lower_bound_strong" in dq:
        gap_bits.append("2026-12-06前爆仓约11%延迟到达，属强下限")
    if "no_book" in dq or any(x.startswith("no_book_before:") for x in dq):
        gap_bits.append("部分或全部时段无盘口深度数据")
    if "book_low_base" in dq:
        gap_bits.append("部分阶段盘口基数低于1000美元（LOW_BASE），深度变化%无意义")
    if "no_basis" in dq or any(x.startswith("no_basis_before:") for x in dq):
        gap_bits.append("缺少基差数据")
    if "no_account_ls" in dq or any(x.startswith("no_account_ls_before:") for x in dq):
        gap_bits.append("缺少全部账户多空比（account_ls）")
    if "no_top_position_ls" in dq or any(
        x.startswith("no_top_position_ls_before:") for x in dq
    ):
        gap_bits.append("缺少大户持仓比（top_position_ls）")
    if "no_tacc" in dq:
        gap_bits.append("缺少大户账户人数多空比（top_account_ls）")
    if "hourly_only" in dq:
        gap_bits.append("仅小时线数据（无 1 分钟特征）")
    gaps = pack.get("data_gaps") or {}
    if gaps.get("collector_downtime_overlap") or "collector_downtime_1112_1114" in dq:
        gap_bits.append("11-12 17:35 至 11-14 11:35（北京时间）采集停机，期间数据缺失")
    if any(p.get("trade_partial") and p.get("has_trade") for p in pack["phases"]):
        gap_bits.append("部分阶段成交覆盖率低于80%")
    rise_tags = (
        ["active_chase_buy"]
        if (s2t.get("has_trade") and (s2t.get("delta_sum_m") or 0) > 0)
        else ["perp_flow_unexplained"]
    )
    crowd = (
        "data_insufficient"
        if (not gaps.get("has_account_ls") and not gaps.get("has_top_position_ls"))
        else (
            "whale_retail_diverge"
            if s2t.get("crowd_diverge")
            else "no_clear_crowd_signal"
        )
    )
    tl_moments = list(((pack.get("timeline") or {}).get("moments")) or ())
    timeline_out: list[str] = []
    if tl_moments:
        m0 = tl_moments[0]
        m0_rows = [
            *(r for r in (m0.get("pre_summary"),) if isinstance(r, dict)),
            *(r for r in (m0.get("rows") or ()) if isinstance(r, dict)),
            *(r for r in (m0.get("post_summary"),) if isinstance(r, dict)),
        ]
        m0_px = next((r["px"] for r in m0_rows if r.get("px") is not None), None)
        if m0_px is not None:
            timeline_out.append(f"{m0['t_bj']} 价格运行至 {m0_px}，关键分钟节点异动。")
        else:
            timeline_out.append(f"{m0['t_bj']} 关键分钟节点出现异动。")
    return {
        "one_liner": (
            f"价格从 {s2t['price_start']} 涨至 {s2t['price_top']}，"
            f"随后回落至 {t2e['price_end']}。"
        ),
        "phases": phases_out,
        "timeline": timeline_out,
        "anomalies": [],
        "tags": {
            "rise_driver": rise_tags,
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": crowd,
        },
        "hypotheses": [],
        "post_end_state": (
            f"截至 {post['as_of_bj']} 收于 {post['price']}，"
            f"资金费率 {post['funding_pct']}%。"
        ),
        "data_gaps_note": "；".join(gap_bits) + "。",
    }


# ---------------------------------------------------------------------------
# Pure unit tests: OKX data rules, ratios, cutoffs, max 8 phases
# ---------------------------------------------------------------------------


def test_pack_okx_ratios_max8_phases_and_beijing_time():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0, bid_pre=10_000.0, bid_rise=4_000.0)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        rows,
        prior_7d_vols=[2_000_000.0] * 24,
        has_1m=True,
        now=t0 + 24 * HOUR,
    )

    assert pack["exchange"] == "okx"
    assert pack["timezone"] == "Asia/Shanghai"
    assert pack["neutral_funding_pct"] == 0.01
    assert pack["window"]["cycle_start_bj"] == "12-15 08:00"
    assert len(pack["phases"]) <= pack_mod.MAX_PHASES == 8
    assert sum(p["hours"] for p in pack["phases"]) == len(rows)

    # Precomputed ratios present on rising phase P2
    p2 = pack["phases"][1]
    assert p2["vol_vs_pre_x"] == 5.0
    assert p2["delta_vol_pct"] == 20.0
    assert p2["depth_chg_vs_pre_pct"] == -60.0
    assert p2["book_low_base"] is False
    assert p2["basis_bps"]["mean"] == 5.0
    assert p2["top_position_ls_source"] == "1m"
    assert p2["has_top_account_ls"] is True

    prompt_text = pack_mod.format_pack_for_prompt(pack)
    assert "结束后状态" in prompt_text
    assert "全部账户多空比" in prompt_text
    assert "大户账户人数多空比" in prompt_text
    assert "币安" not in prompt_text
    assert "0.005%/4h" not in prompt_text

    # Stress-test MAX_PHASES=8 cap on a 200-hour choppy cycle
    chop_rows: list[dict[str, Any]] = []
    for h in range(-12, 188):
        px = 1.0 + 0.5 * (1 + (h % 6) * 0.25 if h < 20 else ((h % 8) - 4) * 0.12)
        chop_rows.append(_make_raw_row(t0 + h * HOUR, close=max(0.4, px)))
    chop_cycle = {
        **cycle,
        "start_at": t0,
        "extreme_at": t0 + 18 * HOUR,
        "top_at": t0 + 18 * HOUR,
        "end_at": t0 + 160 * HOUR,
    }
    chop_pack = pack_mod.build_okx_report_pack_from_rows(
        chop_cycle, chop_rows, now=t0 + 190 * HOUR
    )
    assert len(chop_pack["phases"]) <= 8
    assert sum(p["hours"] for p in chop_pack["phases"]) == len(chop_rows)


def test_pack_okx_cutoffs_seed_tpos_zero_book_and_uncollected_trade():
    # 1) Pre-12-06 cycle with hourly_seed top_position_ls preserved + pre-11-08 no book
    t_early = datetime(2026, 11, 6, 4, 0, tzinfo=UTC)
    rows_e, cycle_e = _build_rich_rows_and_cycle(
        t_early,
        account_ls=None,
        top_account_ls=None,
        top_position_ls=1.35,
        top_position_ls_source="hourly_seed",
    )
    pack_e = pack_mod.build_okx_report_pack_from_rows(
        cycle_e, rows_e, has_1m=True, now=t_early + 30 * HOUR
    )
    dq_e = set(pack_e["data_quality"])
    assert "liq_lower_bound_strong" in dq_e
    assert "no_book" in dq_e
    assert "no_account_ls" in dq_e
    assert "no_tacc" in dq_e
    assert "no_top_position_ls" not in dq_e
    assert pack_e["data_gaps"]["top_position_ls_source"] == "hourly_seed"
    assert pack_e["phases"][1]["top_position_ls"]["end"] is not None

    # 1b) P1-4: valid 2026-11-07 account_ls & top_account_ls rows MUST be preserved
    t_nov7 = datetime(2026, 11, 7, 10, 0, tzinfo=UTC)
    rows_n7, cycle_n7 = _build_rich_rows_and_cycle(
        t_nov7, account_ls=1.25, top_account_ls=1.18
    )
    pack_n7 = pack_mod.build_okx_report_pack_from_rows(
        cycle_n7, rows_n7, has_1m=True, now=t_nov7 + 30 * HOUR
    )
    assert "no_account_ls" not in pack_n7["data_quality"]
    assert "no_tacc" not in pack_n7["data_quality"]
    assert pack_n7["data_gaps"]["has_account_ls"] is True
    assert pack_n7["data_gaps"]["has_top_account_ls"] is True
    assert pack_n7["phases"][1]["account_ls"]["end"] is not None

    # 2) Uncollected trade hours (trade_minutes=0) emit NULL, NEVER 0.0
    t_late = datetime(2026, 12, 16, 0, 0, tzinfo=UTC)
    rows_nt, cycle_nt = _build_rich_rows_and_cycle(t_late, trade_minutes=0)
    pack_nt = pack_mod.build_okx_report_pack_from_rows(
        cycle_nt, rows_nt, has_1m=True, now=t_late + 30 * HOUR
    )
    assert "no_trade" in pack_nt["data_quality"]
    assert pack_nt["phases"][1]["has_trade"] is False
    assert pack_nt["phases"][1]["volume_m"] is None
    assert pack_nt["phases"][1]["delta_m"] is None

    # 3) ZERO book depth (0.0) retained and LOW_BASE (<$1,000) suppresses depth_chg
    rows_zero, cycle_zero = _build_rich_rows_and_cycle(
        t_late, bid_pre=0.0, bid_rise=2_400.0
    )
    pack_zero = pack_mod.build_okx_report_pack_from_rows(
        cycle_zero, rows_zero, has_1m=True, now=t_late + 30 * HOUR
    )
    assert pack_zero["phases"][0]["has_book"] is True
    assert pack_zero["phases"][0]["bid_depth_10bps_k"] == 0.0
    assert pack_zero["phases"][1]["book_low_base"] is True
    assert pack_zero["phases"][1]["depth_chg_vs_pre_pct"] is None
    assert "book_low_base" in pack_zero["data_quality"]


# ---------------------------------------------------------------------------
# Pure unit tests: amended lint rules, tag gates, warnings, markdown, CLI
# ---------------------------------------------------------------------------


def test_lint_amended_schema_banned_phrases_and_tag_gates():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0, funding_rate=0.0001)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle, rows, has_1m=True, now=t0 + 24 * HOUR
    )
    good = _valid_report_for_pack(pack)
    assert rep_mod.lint_report(pack, good) == []
    assert "spot_or_external_led" not in rep_mod.RISE_DRIVER_TAGS
    assert "perp_flow_unexplained" in rep_mod.RISE_DRIVER_TAGS

    md = rep_mod.render_report_markdown(pack, good)
    assert "## 结束后状态（截至" in md
    assert "现在状态" not in md
    assert "币安" not in md
    # Empty anomalies/hypotheses omitted (no boilerplate fallback)
    assert "哪里反常" not in md
    assert "推测（数据证明不了）" not in md

    # Hard-banned phrases (§4.4 + Amendments)
    for banned in (
        "同时开出多单与空单",
        "被动挂单承接",
        "散户多空比",
        "0.005%/4h",
        "币安",
    ):
        bad = json.loads(json.dumps(good))
        bad["phases"][1]["driver"] += f" 出现{banned}。"
        assert rep_mod.lint_report(pack, bad), f"expected {banned} to fail lint"

    # Spot claim banned in driver; in hypotheses requires perp_flow_unexplained
    bad_spot = json.loads(json.dumps(good))
    bad_spot["phases"][1]["driver"] += " 明显是现货主导。"
    assert any(
        f["category"] == "spot_overclaim" for f in rep_mod.lint_report(pack, bad_spot)
    )
    bad_hyp = json.loads(json.dumps(good))
    bad_hyp["hypotheses"] = ["推测可能存在现货推动，合约数据无法证实。"]
    assert any(
        f["category"] == "hypothesis_overclaim"
        for f in rep_mod.lint_report(pack, bad_hyp)
    )
    ok_hyp = json.loads(json.dumps(bad_hyp))
    ok_hyp["tags"]["rise_driver"] = ["perp_flow_unexplained"]
    assert rep_mod.lint_report(pack, ok_hyp) == []

    # Tag gate: long_crowding_exhaustion blocked at 0.01% OKX neutral
    bad_fr = json.loads(json.dumps(good))
    bad_fr["tags"]["top_signal"] = ["long_crowding_exhaustion"]
    assert any(
        f["category"] == "tags_mismatch" and "0.01%" in f["detail"]
        for f in rep_mod.lint_report(pack, bad_fr)
    )

    # Tag gate: thin_book_spike ALLOWED on LOW_BASE (when has_book=True)
    rows_low, cycle_low = _build_rich_rows_and_cycle(t0, bid_pre=500.0, bid_rise=2500.0)
    pack_low = pack_mod.build_okx_report_pack_from_rows(
        cycle_low, rows_low, has_1m=True, now=t0 + 24 * HOUR
    )
    ok_thin = _valid_report_for_pack(pack_low)
    ok_thin["tags"]["rise_driver"] = ["thin_book_spike"]
    assert rep_mod.lint_report(pack_low, ok_thin) == []
    # But depth % citation on LOW_BASE is rejected
    ok_thin["phases"][1]["driver"] += " 盘口深度大增 +400%。"
    assert any(
        f["category"] == "book_overclaim"
        for f in rep_mod.lint_report(pack_low, ok_thin)
    )

    # Tag gates for missing trade & missing crowd data (§2.2)
    t_early = datetime(2026, 11, 6, 4, 0, tzinfo=UTC)
    rows_m, cycle_m = _build_rich_rows_and_cycle(
        t_early,
        account_ls=None,
        top_account_ls=None,
        top_position_ls=None,
        trade_minutes=0,
    )
    pack_m = pack_mod.build_okx_report_pack_from_rows(
        cycle_m, rows_m, has_1m=True, now=t_early + 24 * HOUR
    )
    bad_m = _valid_report_for_pack(pack_m)
    bad_m["tags"]["rise_driver"] = ["active_chase_buy"]
    bad_m["tags"]["crowd_pattern"] = "whale_retail_diverge"
    bad_m["phases"][1]["driver"] += " 没有爆仓冲击，主动净买 5M。"
    faults_m = rep_mod.lint_report(pack_m, bad_m)
    assert any("active_chase_buy" in f["detail"] for f in faults_m)
    assert any("data_insufficient" in f["detail"] for f in faults_m)
    assert any("whale_retail_diverge" in f["detail"] for f in faults_m)
    assert any("强下限" in f["detail"] for f in faults_m)
    assert any("无成交/主动买卖" in f["detail"] for f in faults_m)


def test_lint_warnings_cliches_small_cohort_and_cli():
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows, cycle = _build_rich_rows_and_cycle(t0)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle, rows, has_1m=True, now=t0 + 24 * HOUR
    )
    rep = _valid_report_for_pack(pack)
    rep["phases"][0]["driver"] += " 多空博弈激烈，获利盘回吐明显。"
    rep["anomalies"] = [{"metric": "持仓", "summary": "分位极高，属库中最极端一批。"}]
    assert rep_mod.lint_report(pack, rep) == []
    warnings = rep_mod.collect_lint_warnings(pack, rep)
    assert any("多空博弈激烈" in w for w in warnings)
    assert any("获利盘回吐" in w for w in warnings)
    assert any("样本偏小" in w for w in warnings)

    a_pack = rep_mod.arguments(["--show-pack", "42"])
    assert a_pack.show_pack == 42
    bad_flag = rep_mod.arguments(["--flag", "1"])
    assert asyncio.run(rep_mod._run_cli(bad_flag)) == 2


def test_api_report_payload_includes_chinese_tag_labels_for_every_present_tag():
    """GET /library/v3/cycles/{id}/report populates tag_labels from TAG_LABELS_ZH."""
    all_tags = (
        rep_mod.RISE_DRIVER_TAGS
        | rep_mod.TOP_SIGNAL_TAGS
        | rep_mod.FALL_DRIVER_TAGS
        | rep_mod.CROWD_PATTERN_TAGS
    )
    assert all_tags <= set(rep_mod.TAG_LABELS_ZH)

    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    t_top = t0 + 5 * HOUR
    t_end = t0 + 17 * HOUR
    stored_report = {
        "one_liner": "价格翻倍后回落。",
        "phases": [],
        "anomalies": [],
        "tags": {
            "rise_driver": ["active_chase_buy", "short_squeeze"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "broad_consensus_long",
        },
        "hypotheses": [],
        "post_end_state": "截至 12-16 01:59 收于 1.1。",
        "data_gaps_note": "无现货数据。",
    }

    class _FakeDB:
        async def fetchrow(self, _sql: str, _cid: int) -> dict[str, Any]:
            return {
                "status": "passed",
                "markdown": "# BICO\n",
                "report": json.dumps(stored_report, ensure_ascii=False),
                "writer_model": "gemini (advisor agy)",
                "updated_at": t_end,
                "last_cycle_start_at": t0,
                "last_cycle_extreme_at": t_top,
                "last_cycle_end_at": t_end,
                "start_at": t0,
                "extreme_at": t_top,
                "end_at": t_end,
            }

    payload = asyncio.run(v3_routes.read_v3_cycle_report(_FakeDB(), 101))
    assert payload is not None
    assert payload["status"] == "passed"
    labels = payload["report"]["tag_labels"]
    tags = payload["report"]["tags"]
    present_tags = [
        *tags["rise_driver"],
        *tags["top_signal"],
        *tags["fall_driver"],
        tags["crowd_pattern"],
    ]
    for tag in present_tags:
        assert labels[tag] == rep_mod.TAG_LABELS_ZH[tag]
        assert labels[tag] != tag


def test_review_fixes_p1_2_p1_3_p1_6_and_nits_2_3_4_6():
    """Cover P1-2, P1-3, P1-5 CLI, P1-6, and backend Nits 2, 3, 4, 6."""
    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)

    # P1-2: 1-hour mid-cycle hiccup does NOT emit false no_basis_before:<hour_0>;
    # material interior gap emits partial_top_position_ls and prints in prompt.
    rows_h, cycle_h = _build_rich_rows_and_cycle(t0)
    # Build 26 cycle hours so 1 missing basis hour (<5% and <3h) is ignored,
    # while 4 missing interior top_position_ls hours emit partial_top_position_ls:4h.
    long_rows: list[dict[str, Any]] = []
    for h in range(-4, 28):
        px = 1.0 if h < 0 else (1.0 + h * 0.1 if h <= 10 else 2.0 - (h - 10) * 0.05)
        long_rows.append(
            _make_raw_row(
                t0 + h * HOUR,
                close=max(0.5, px),
                basis_bps=None if h == 12 else 5.0,
                top_position_ls=None if h in (6, 7, 8, 9) else 1.2,
            )
        )
    long_cycle = {
        **cycle_h,
        "extreme_at": t0 + 10 * HOUR,
        "top_at": t0 + 10 * HOUR,
        "end_at": t0 + 25 * HOUR,
        "low_at": t0 + 25 * HOUR,
    }
    pack_h = pack_mod.build_okx_report_pack_from_rows(
        long_cycle, long_rows, now=t0 + 30 * HOUR
    )
    dq_h = set(pack_h["data_quality"])
    assert not any(x.startswith("no_basis_before:") for x in dq_h)
    assert not any(x.startswith("partial_basis:") for x in dq_h)
    assert "partial_top_position_ls:4h" in dq_h
    prompt_h = pack_mod.format_pack_for_prompt(pack_h)
    assert "部分时段缺失大户持仓比（top_position_ls）（缺 4h）" in prompt_h

    # Leading gap on top_position_ls emits no_top_position_ls_before:<first_bj>
    lead_rows = [
        {**r, "top_position_ls": None if r["hour"] < t0 + 3 * HOUR else 1.2}
        for r in long_rows
    ]
    pack_lead = pack_mod.build_okx_report_pack_from_rows(
        long_cycle, lead_rows, now=t0 + 30 * HOUR
    )
    assert any(
        x.startswith("no_top_position_ls_before:") for x in pack_lead["data_quality"]
    )
    assert "前无大户持仓比（top_position_ls）" in pack_mod.format_pack_for_prompt(
        pack_lead
    )

    # P1-6: one_liner & post_end_state enforce liq_lower_bound_strong & all-LOW_BASE
    t_pre = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    rows_lb, cycle_lb = _build_rich_rows_and_cycle(t_pre, bid_pre=400.0, bid_rise=800.0)
    pack_lb = pack_mod.build_okx_report_pack_from_rows(
        cycle_lb, rows_lb, now=t_pre + 24 * HOUR
    )
    bad_top = _valid_report_for_pack(pack_lb)
    bad_top["one_liner"] += " 全程无强平冲击。"
    bad_top["post_end_state"] += " 盘口深度下降 80%。"
    faults_lb = rep_mod.lint_report(pack_lb, bad_top)
    assert any(
        f["location"] == "one_liner" and f["category"] == "liq_overclaim"
        for f in faults_lb
    )
    assert any(
        f["location"] == "post_end_state" and f["category"] == "book_overclaim"
        for f in faults_lb
    )

    # Nit 2: top_long_liq_hours[0] omitted triggers lint warning
    rep_ok = _valid_report_for_pack(pack_lb)
    warns_lb = rep_mod.collect_lint_warnings(pack_lb, rep_ok)
    assert any("最大单小时多爆" in w for w in warns_lb)

    # Nit 3: timestamps & negated missing-data clauses do NOT false-positive
    t_early = datetime(2026, 11, 6, 4, 0, tzinfo=UTC)
    rows_nd, cycle_nd = _build_rich_rows_and_cycle(
        t_early, account_ls=None, top_account_ls=None, trade_minutes=0
    )
    pack_nd = pack_mod.build_okx_report_pack_from_rows(
        cycle_nd, rows_nd, now=t_early + 24 * HOUR
    )
    rep_nd = _valid_report_for_pack(pack_nd)
    rep_nd["phases"][1]["driver"] = (
        f"无成交，价格从 {pack_nd['phases'][1]['price']['start']} "
        f"涨至 {pack_nd['phases'][1]['price']['end']}；盘口深度仅覆盖 11-08 后。"
    )
    assert rep_mod.lint_report(pack_nd, rep_nd) == []

    # Nit 6: WRITER_SYSTEM_PROMPT hints quiet/insufficient phases may use evidence: []
    assert "evidence 可留空数组 []" in rep_mod.WRITER_SYSTEM_PROMPT

    # P1-5 CLI arg: --retry-failed accepts IDs or 'all'
    a_rf = rep_mod.arguments(["--retry-failed", "7,8"])
    assert rep_mod.parse_cycle_ids(a_rf.retry_failed) == [7, 8]
    a_rf_all = rep_mod.arguments(["--retry-failed", "all"])
    assert a_rf_all.retry_failed == "all"

    # P1-3 + Nit 4: export_report_tasks fetches cohort ONCE before lock, and
    # build_okx_report_pack merges feature_hourly rows for missing 1m hours.
    events: list[str] = []

    class _FakeTx:
        async def __aenter__(self):
            events.append("tx_begin")
            return self

        async def __aexit__(self, *_a):
            events.append("tx_end")

    class _FakeConn:
        def transaction(self):
            return _FakeTx()

        async def execute(self, sql: str, *_args):
            if "pg_advisory_xact_lock" in sql:
                events.append("lock")

        async def fetch(self, sql: str, *args):
            if "WITH reviewed AS" in sql:
                events.append("cohort")
                return []
            if "FROM okxlib.library_cycles c" in sql:
                return [
                    {
                        **cycle_h,
                        "id": cid,
                        "report_id": None,
                        "report_version": None,
                        "report_status": None,
                        "report_pack": None,
                        "report_audit": None,
                        "report_lead_note": None,
                        "report_attempts": 0,
                        "report_rewrite_count": 0,
                        "report_claimed_until": None,
                        "bounds_drifted": False,
                    }
                    for cid in (101, 102, 103)
                ]
            if "FROM public.market_features_1m" in sql:
                events.append("1m")
                # Only return second half -> triggers Nit 4 hourly fallback merge
                return rows_h[len(rows_h) // 2 :]
            if "FROM public.feature_hourly" in sql and "SELECT volume_usd" not in sql:
                events.append("fh_fallback")
                return rows_h
            return []

    exported = asyncio.run(
        rep_mod.export_report_tasks(_FakeConn(), 3, now=t0 + 24 * HOUR)
    )
    assert len(exported) == 3
    assert events.count("cohort") == 1
    assert events.index("cohort") < events.index("lock")
    assert events.count("fh_fallback") == 3


def test_trial_audit_hard_gates_crowd_hypotheses_and_length():
    """Verify v3/v4 hard lint gates: crowd direction, hypotheses, and length."""
    assert rep_mod.REPORT_PROMPT_VERSION == "okx-cycle-report-v5"
    assert "no_clear_crowd_signal" in rep_mod.CROWD_PATTERN_TAGS
    assert rep_mod.TAG_LABELS_ZH["no_clear_crowd_signal"] == "人群无明显信号"
    schema = rep_mod.REPORT_WRITER_JSON_SCHEMA["properties"]
    crowd_enum = schema["tags"]["properties"]["crowd_pattern"]["enum"]
    assert "no_clear_crowd_signal" in crowd_enum
    assert schema["hypotheses"]["maxItems"] == 1
    assert "no_clear_crowd_signal" in rep_mod.WRITER_SYSTEM_PROMPT
    assert "perp_flow_unexplained" in rep_mod.WRITER_SYSTEM_PROMPT
    assert "≤ 2 句" in rep_mod.WRITER_SYSTEM_PROMPT
    assert "≤ 1 句" in rep_mod.WRITER_SYSTEM_PROMPT

    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)

    # 1) Divergent case (account_ls -33.3%, tpos +13.0%) -> crowd_diverge=True
    rows_div, cycle_div = _build_rich_rows_and_cycle(t0)
    pack_div = pack_mod.build_okx_report_pack_from_rows(
        cycle_div, rows_div, has_1m=True, now=t0 + 24 * HOUR
    )
    s2t_div = pack_div["aggregates"]["start_to_top"]
    assert s2t_div["account_ls_chg_pct"] == -33.3
    assert s2t_div["tpos_chg_pct"] == 13.0
    assert s2t_div["crowd_diverge"] is True
    assert "crowd_diverge=True" in pack_mod.format_pack_for_prompt(pack_div)

    rep_div = _valid_report_for_pack(pack_div)
    rep_div["tags"]["crowd_pattern"] = "whale_retail_diverge"
    assert rep_mod.lint_report(pack_div, rep_div) == []
    rep_div["tags"]["crowd_pattern"] = "retail_contrarian"
    assert rep_mod.lint_report(pack_div, rep_div) == []
    rep_div["tags"]["crowd_pattern"] = "broad_consensus_long"
    assert any(
        f["category"] == "tags_mismatch" for f in rep_mod.lint_report(pack_div, rep_div)
    )
    rep_div["tags"]["crowd_pattern"] = "retail_fomo_chase"
    assert any(
        f["category"] == "tags_mismatch" for f in rep_mod.lint_report(pack_div, rep_div)
    )

    # 2) Level-gap-only case (account_ls 1.80->1.75, tpos 0.90->0.94): <10% move
    rows_flat, cycle_flat = _build_rich_rows_and_cycle(t0)
    for r in rows_flat:
        h_off = int((r["hour"] - t0).total_seconds() // 3600)
        if h_off < 0:
            r["account_ls"] = 1.80
            r["top_position_ls"] = 0.90
        elif h_off <= 5:
            r["account_ls"] = 1.80 - h_off * 0.01
            r["top_position_ls"] = 0.90 + h_off * 0.008
    pack_flat = pack_mod.build_okx_report_pack_from_rows(
        cycle_flat, rows_flat, has_1m=True, now=t0 + 24 * HOUR
    )
    assert pack_flat["aggregates"]["start_to_top"]["crowd_diverge"] is False
    for bad_crowd in (
        "whale_retail_diverge",
        "retail_contrarian",
        "retail_fomo_chase",
        "broad_consensus_long",
    ):
        r_bad = _valid_report_for_pack(pack_flat)
        r_bad["tags"]["crowd_pattern"] = bad_crowd
        assert any(
            f["category"] == "tags_mismatch"
            for f in rep_mod.lint_report(pack_flat, r_bad)
        ), f"expected {bad_crowd} to fail on flat crowd"
    r_ok_flat = _valid_report_for_pack(pack_flat)
    r_ok_flat["tags"]["crowd_pattern"] = "no_clear_crowd_signal"
    assert rep_mod.lint_report(pack_flat, r_ok_flat) == []

    # 3) Same-direction up (+20% both) -> broad_consensus_long & fomo allowed
    rows_up, cycle_up = _build_rich_rows_and_cycle(t0)
    for r in rows_up:
        h_off = int((r["hour"] - t0).total_seconds() // 3600)
        if h_off < 0:
            r["account_ls"] = 1.00
            r["top_position_ls"] = 1.00
        elif h_off <= 5:
            r["account_ls"] = 1.00 + h_off * 0.04
            r["top_position_ls"] = 1.00 + h_off * 0.04
    pack_up = pack_mod.build_okx_report_pack_from_rows(
        cycle_up, rows_up, has_1m=True, now=t0 + 24 * HOUR
    )
    assert pack_up["aggregates"]["start_to_top"]["crowd_diverge"] is False
    for good_c in (
        "broad_consensus_long",
        "retail_fomo_chase",
        "no_clear_crowd_signal",
    ):
        r_up = _valid_report_for_pack(pack_up)
        r_up["tags"]["crowd_pattern"] = good_c
        assert rep_mod.lint_report(pack_up, r_up) == []
    for bad_c in ("whale_retail_diverge", "retail_contrarian"):
        r_up = _valid_report_for_pack(pack_up)
        r_up["tags"]["crowd_pattern"] = bad_c
        assert any(
            f["category"] == "tags_mismatch" for f in rep_mod.lint_report(pack_up, r_up)
        )

    # 4) Hypotheses hard gates: max 1, external/spot requires perp_flow_unexplained
    rep_h = _valid_report_for_pack(pack_div)
    rep_h["hypotheses"] = ["或受资金费率结算换仓影响。", "或与做市商调仓有关。"]
    assert any(
        f["category"] == "hypothesis_overclaim"
        for f in rep_mod.lint_report(pack_div, rep_h)
    )
    rep_h["hypotheses"] = ["或受资金费率结算前仓位调整影响。"]
    assert rep_mod.lint_report(pack_div, rep_h) == []

    for kw in ("现货", "外部", "跨所", "其他交易所"):
        rep_ext = _valid_report_for_pack(pack_div)
        rep_ext["hypotheses"] = [f"上涨或受{kw}买盘影响。"]
        assert any(
            f["category"] == "hypothesis_overclaim"
            for f in rep_mod.lint_report(pack_div, rep_ext)
        ), f"expected {kw} without perp_flow_unexplained to fail"
        rep_ext["tags"]["rise_driver"] = ["perp_flow_unexplained"]
        assert rep_mod.lint_report(pack_div, rep_ext) == []

    # Fall-side external hypothesis requires perp_flow_unexplained in fall_driver
    rep_fall = _valid_report_for_pack(pack_div)
    rep_fall["hypotheses"] = ["下跌或受跨所抛压传导影响。"]
    rep_fall["tags"]["rise_driver"] = ["perp_flow_unexplained"]
    assert any(
        f["category"] == "hypothesis_overclaim"
        for f in rep_mod.lint_report(pack_div, rep_fall)
    )
    rep_fall["tags"]["fall_driver"] = ["perp_flow_unexplained"]
    assert rep_mod.lint_report(pack_div, rep_fall) == []

    # 5) Hard length limits: one_liner > 120, driver > 160 -> hard error
    rep_len = _valid_report_for_pack(pack_div)
    base_ol = rep_len["one_liner"]
    rep_len["one_liner"] = base_ol + "测" * (120 - len(base_ol))
    assert len(rep_len["one_liner"]) == 120
    assert rep_mod.lint_report(pack_div, rep_len) == []
    rep_len["one_liner"] += "长"
    assert any(
        f["category"] == "too_long" and f["location"] == "one_liner"
        for f in rep_mod.lint_report(pack_div, rep_len)
    )

    rep_dlen = _valid_report_for_pack(pack_div)
    base_drv = rep_dlen["phases"][1]["driver"]
    rep_dlen["phases"][1]["driver"] = base_drv + "测" * (160 - len(base_drv))
    assert len(rep_dlen["phases"][1]["driver"]) == 160
    assert rep_mod.lint_report(pack_div, rep_dlen) == []
    rep_dlen["phases"][1]["driver"] += "长"
    assert any(
        f["category"] == "too_long" and f["location"] == "P2.driver"
        for f in rep_mod.lint_report(pack_div, rep_dlen)
    )


def test_coverage_pairing_partial_suppression_downtime_and_lint():
    """Verify per-phase coverage, paired ratios, <80% suppression, downtime & lint."""
    assert pack_mod.PACK_VERSION == 5
    assert rep_mod.REPORT_PROMPT_VERSION == "okx-cycle-report-v5"
    assert "trade_partial" in rep_mod.WRITER_SYSTEM_PROMPT
    assert "oi_partial" in rep_mod.WRITER_SYSTEM_PROMPT

    # 1) BARD-like collector downtime (11-12 07:00 -> 11-13 15:00 UTC)
    t_bard = datetime(2026, 11, 12, 7, 0, tzinfo=UTC)
    bard_rows: list[dict[str, Any]] = []
    # Pre-start 4h (full coverage)
    for h in range(-4, 0):
        bard_rows.append(
            _make_raw_row(
                t_bard + h * HOUR,
                close=1.0,
                trade_minutes=60,
                volume_usd=2_000_000.0,
                delta_usd=0.0,
                oi_coin=10_000_000.0,
                short_liq_usd=1_000.0,
                long_liq_usd=1_000.0,
            )
        )
    # Rise 33h (11-12 07:00..11-13 15:00 UTC): 154 valid trade min total
    # (60 + 60 + 34 in first 3h -> 0.48M vol), short_liq summed across all 33h = 68k
    for h in range(33):
        px = 1.0 + (h + 1) * (1.0 / 33.0)
        if h < 2:
            tm, vol, dl = 60, 180_000.0, 40_000.0
        elif h == 2:
            tm, vol, dl = 34, 120_000.0, 20_000.0
        else:
            tm, vol, dl = 0, None, None
        bard_rows.append(
            _make_raw_row(
                t_bard + h * HOUR,
                close=px,
                trade_minutes=tm,
                volume_usd=vol,
                delta_usd=dl,
                oi_coin=10_000_000.0 + h * 100_000.0,
                short_liq_usd=68_000.0 / 33.0,
                long_liq_usd=3_300.0 / 33.0,
                liq_minutes=60,
            )
        )
    # Fall 12h after downtime ends (11-14 04:00..15:00 UTC, full coverage)
    t_fall = datetime(2026, 11, 14, 4, 0, tzinfo=UTC)
    for h in range(12):
        px = 2.0 - (h + 1) * (0.9 / 12.0)
        bard_rows.append(
            _make_raw_row(
                t_fall + h * HOUR,
                close=px,
                trade_minutes=60,
                volume_usd=5_000_000.0,
                delta_usd=-800_000.0,
                oi_coin=13_000_000.0 - h * 200_000.0,
                long_liq_usd=50_000.0,
                short_liq_usd=1_000.0,
            )
        )
    bard_cycle = {
        "id": 32,
        "symbol": "BARD-USDT-SWAP",
        "status": "complete",
        "start_at": t_bard,
        "start_price": 1.0,
        "trigger_at": t_bard + 4 * HOUR,
        "extreme_at": t_bard + 32 * HOUR,
        "extreme_price": 2.0,
        "top_at": t_bard + 32 * HOUR,
        "top_price": 2.0,
        "low_at": t_fall + 11 * HOUR,
        "low_price": 1.1,
        "end_at": t_fall + 11 * HOUR,
        "end_reason": "round_trip",
        "rise_pct": 100.0,
        "fall_pct": 45.0,
    }
    bard_pack = pack_mod.build_okx_report_pack_from_rows(
        bard_cycle, bard_rows, has_1m=True, now=t_fall + 16 * HOUR
    )
    rise_ph = next(p for p in bard_pack["phases"] if p["trade_partial"])
    assert rise_ph["trade_coverage_pct"] < 80.0
    assert rise_ph["trade_partial"] is True
    assert rise_ph["short_liq_vol_pct"] is None
    assert rise_ph["long_liq_vol_pct"] is None
    assert rise_ph["delta_vol_pct"] is None
    assert rise_ph["vol_vs_pre_x"] is None

    s2t_b = bard_pack["aggregates"]["start_to_top"]
    assert s2t_b["trade_partial"] is True
    assert s2t_b["trade_coverage_pct"] < 80.0
    assert s2t_b["short_liq_vol_pct"] is None
    assert s2t_b["long_liq_vol_pct"] is None
    assert s2t_b["delta_vol_pct"] is None

    gaps_b = bard_pack["data_gaps"]
    assert gaps_b["collector_downtime_overlap"] is True
    assert gaps_b["collector_downtime_note"] == pack_mod.OKX_DOWNTIME_NOTE_BJ
    assert any(e["id"] == rise_ph["id"] for e in gaps_b["low_coverage_phases"])
    prompt_b = pack_mod.format_pack_for_prompt(bard_pack)
    assert pack_mod.OKX_DOWNTIME_NOTE_BJ in prompt_b
    assert "低覆盖阶段（<80%）" in prompt_b
    assert "14.07%" not in prompt_b

    # Lint on BARD pack: plain missing-data wording (including coverage %) passes
    rep_b = _valid_report_for_pack(bard_pack)
    rise_idx = next(
        i for i, p in enumerate(bard_pack["phases"]) if p["id"] == rise_ph["id"]
    )
    rep_b["phases"][rise_idx]["driver"] = (
        f"本段成交覆盖率仅 {rise_ph['trade_coverage_pct']}%，数据缺失无法判断驱动。"
    )
    rep_b["phases"][rise_idx]["evidence"] = []
    assert rep_mod.lint_report(bard_pack, rep_b) == []

    # Citing liq/vol %, delta %, or vol multiple in trade_partial phase fails lint
    for bad_txt in (
        "空爆下限 14.07%，推动拉升。",
        "主动净买占成交 +20.0%。",
        "成交放量 5.0 倍。",
    ):
        bad_p = json.loads(json.dumps(rep_b))
        bad_p["phases"][rise_idx]["driver"] = bad_txt
        assert any(
            f["category"] == "missing_metric_claim"
            and f["location"] == f"{rise_ph['id']}.driver"
            for f in rep_mod.lint_report(bard_pack, bad_p)
        ), f"expected trade_partial violation for: {bad_txt}"

    # Citing suppressed ratio in evidence[].ref fails lint
    bad_ev = json.loads(json.dumps(rep_b))
    bad_ev["phases"][rise_idx]["evidence"] = [
        {"ref": f"{rise_ph['id']}.short_liq_vol_pct", "value": "14.07%"}
    ]
    assert any(
        f["category"] == "missing_metric_claim"
        and f["location"] == f"{rise_ph['id']}.evidence[0]"
        for f in rep_mod.lint_report(bard_pack, bad_ev)
    )

    # one_liner must not cite ratios from partial phases
    for bad_ol in (
        "价格从 1.0 涨至 2.0，空爆占成交 14.07% 后回落至 1.1。",
        "价格从 1.0 涨至 2.0，主动净买占成交 +20% 后回落至 1.1。",
        "价格从 1.0 涨至 2.0，成交放量 3.0x 后回落至 1.1。",
    ):
        bad_o = json.loads(json.dumps(rep_b))
        bad_o["one_liner"] = bad_ol
        assert any(
            f["category"] == "missing_metric_claim" and f["location"] == "one_liner"
            for f in rep_mod.lint_report(bard_pack, bad_o)
        ), f"expected one_liner violation for: {bad_ol}"

    # Omitting downtime disclosure in data_gaps_note fails lint
    bad_note = json.loads(json.dumps(rep_b))
    bad_note["data_gaps_note"] = "无现货数据，部分时段缺成交，12-06前爆仓强下限。"
    assert any(
        f["location"] == "data_gaps_note" and "停机" in f["detail"]
        for f in rep_mod.lint_report(bard_pack, bad_note)
    )

    # 2) Paired numerator/denominator when trade_coverage_pct >= 80%
    # 2a) Minute-level paired columns: 54/60 min = 90% coverage
    t_pair = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    rows_p, cyc_p = _build_rich_rows_and_cycle(t_pair)
    for r in rows_p:
        if t_pair <= r["hour"] <= t_pair + 5 * HOUR:
            r["trade_minutes"] = 54
            r["volume_usd"] = 10_000_000.0
            r["short_liq_usd"] = 500_000.0
            r["liq_paired_short_liq_usd"] = 200_000.0
            r["liq_paired_long_liq_usd"] = 10_000.0
            r["liq_paired_volume_usd"] = 10_000_000.0
    pack_p = pack_mod.build_okx_report_pack_from_rows(
        cyc_p, rows_p, has_1m=True, now=t_pair + 24 * HOUR
    )
    p2_pair = pack_p["phases"][1]
    assert p2_pair["trade_coverage_pct"] == 90.0
    assert p2_pair["trade_partial"] is False
    # 200k / 10M = 2.0%, NOT 500k / 10M = 5.0%
    assert p2_pair["short_liq_vol_pct"] == 2.0
    assert pack_p["aggregates"]["start_to_top"]["short_liq_vol_pct"] == 2.0

    # 2b) Hour-level pairing (fallback rows): 5/6h valid = 83.3% >= 80%
    rows_hp, cyc_hp = _build_rich_rows_and_cycle(t_pair)
    for r in rows_hp:
        if t_pair <= r["hour"] <= t_pair + 5 * HOUR:
            if r["hour"] == t_pair + 2 * HOUR:
                r["trade_minutes"] = 0
                r["volume_usd"] = None
                r["delta_usd"] = None
                r["short_liq_usd"] = 1_000_000.0
            else:
                r["trade_minutes"] = 60
                r["volume_usd"] = 10_000_000.0
                r["short_liq_usd"] = 100_000.0
    pack_hp = pack_mod.build_okx_report_pack_from_rows(
        cyc_hp, rows_hp, has_1m=False, now=t_pair + 24 * HOUR
    )
    p3_hp = next(p for p in pack_hp["phases"] if p["trade_coverage_pct"] < 100.0)
    assert p3_hp["trade_coverage_pct"] == 80.0
    assert p3_hp["trade_partial"] is False
    # Paired over the valid trade hours only: 100k/10M = 1.0% (NOT inflated by missing)
    assert p3_hp["short_liq_vol_pct"] == 1.0
    assert pack_hp["aggregates"]["start_to_top"]["trade_coverage_pct"] == 83.3
    assert pack_hp["aggregates"]["start_to_top"]["short_liq_vol_pct"] == 1.0

    # 3) oi_partial (<80% OI coverage) & book_coverage_pct + oi lint gate
    rows_oi, cyc_oi = _build_rich_rows_and_cycle(t_pair)
    for r in rows_oi:
        if t_pair <= r["hour"] <= t_pair + 5 * HOUR:
            r["oi_minutes"] = 30
            r["book_minutes"] = 40
    pack_oi = pack_mod.build_okx_report_pack_from_rows(
        cyc_oi, rows_oi, has_1m=True, now=t_pair + 24 * HOUR
    )
    p2_oi = pack_oi["phases"][1]
    assert p2_oi["oi_coverage_pct"] == 50.0
    assert p2_oi["oi_partial"] is True
    assert p2_oi["oi_coin"]["chg_pct"] is None
    assert p2_oi["book_coverage_pct"] == 66.7
    assert any(e["id"] == "P2" for e in pack_oi["data_gaps"]["low_coverage_phases"])
    rep_oi = _valid_report_for_pack(pack_oi)
    rep_oi["phases"][1]["driver"] = "持仓(币)大幅上升 +20.0%。"
    assert any(
        f["category"] == "missing_metric_claim" and f["location"] == "P2.driver"
        for f in rep_mod.lint_report(pack_oi, rep_oi)
    )

    # 4) Downtime overlap via pre_start and post-end windows (and non-overlap)
    t_after = datetime(2026, 11, 14, 6, 0, tzinfo=UTC)
    rows_pre_ov, cyc_pre_ov = _build_rich_rows_and_cycle(t_after)
    pack_pre_ov = pack_mod.build_okx_report_pack_from_rows(
        cyc_pre_ov, rows_pre_ov, has_1m=True, now=t_after + 24 * HOUR
    )
    assert pack_pre_ov["data_gaps"]["collector_downtime_overlap"] is True

    t_before = datetime(2026, 11, 11, 16, 0, tzinfo=UTC)
    rows_post_ov, cyc_post_ov = _build_rich_rows_and_cycle(t_before)
    pack_post_ov = pack_mod.build_okx_report_pack_from_rows(
        cyc_post_ov, rows_post_ov, has_1m=True, now=t_before + 24 * HOUR
    )
    assert pack_post_ov["data_gaps"]["collector_downtime_overlap"] is True

    assert pack_p["data_gaps"]["collector_downtime_overlap"] is False
    assert pack_p["data_gaps"]["collector_downtime_note"] is None


# ---------------------------------------------------------------------------
# Real-DB integration tests (requires TEST_M2_DATABASE_URL)
# ---------------------------------------------------------------------------


async def _insert_feature_rows(
    conn: asyncpg.Connection,
    symbol: str,
    rows: list[dict[str, Any]],
    *,
    seed_tpos_hourly_only: bool = False,
) -> None:
    await conn.executemany(
        """
        INSERT INTO public.feature_hourly (
            symbol, hour, open, high, low, close, volume_usd, delta_usd,
            oi_usd, funding_avg, funding_last, basis_avg, obi_10bps_avg,
            long_liq_usd, short_liq_usd, account_ls_last, top_account_ls_last,
            top_position_ls_last,
            minutes, final_minutes, trade_minutes, oi_minutes,
            funding_minutes, basis_minutes, obi_minutes
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8,
            $9, $10, $10, $11, $12,
            $13, $14, $15, $16,
            $17,
            60, 60, $18, 60,
            60, 60, 60
        )
        ON CONFLICT (hour, symbol) DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            top_position_ls_last = EXCLUDED.top_position_ls_last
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
                r["top_account_ls"],
                r["top_position_ls"],
                r["trade_minutes"],
            )
            for r in rows
        ],
    )
    rows_1m_params: list[tuple[Any, ...]] = []
    for r in rows:
        n_mins = max(1, int(r.get("minutes") or 60))
        t_mins = max(0, int(r["trade_minutes"]))
        l_mins = max(0, int(r["liq_minutes"]))
        vol_pm = (
            (r["volume_usd"] / t_mins)
            if (t_mins > 0 and r["volume_usd"] is not None)
            else None
        )
        del_pm = (
            (r["delta_usd"] / t_mins)
            if (t_mins > 0 and r["delta_usd"] is not None)
            else None
        )
        lliq_pm = ((r["long_liq_usd"] or 0.0) / l_mins) if l_mins > 0 else 0.0
        sliq_pm = ((r["short_liq_usd"] or 0.0) / l_mins) if l_mins > 0 else 0.0
        oic_usd = (r["oi_coin"] * r["close"]) if r["oi_coin"] is not None else None
        for m in range(n_mins):
            t_ok = m < t_mins
            l_ok = m < l_mins
            v_m = vol_pm if t_ok else None
            d_m = del_pm if t_ok else None
            rows_1m_params.append(
                (
                    r["hour"] + timedelta(minutes=m),
                    symbol,
                    r["open"],
                    r["high"],
                    r["low"],
                    r["close"],
                    v_m,
                    max(0.0, ((v_m or 0.0) + (d_m or 0.0)) / 2.0) if t_ok else None,
                    max(0.0, ((v_m or 0.0) - (d_m or 0.0)) / 2.0) if t_ok else None,
                    d_m,
                    r["avg_trade_size_usd"] if t_ok else None,
                    oic_usd,
                    r["funding_rate"],
                    r["bid_depth_10bps_usd"],
                    r["ask_depth_10bps_usd"],
                    r["obi_10bps"],
                    lliq_pm if l_ok else 0.0,
                    sliq_pm if l_ok else 0.0,
                    r["account_ls"],
                    r["top_account_ls"],
                    None if seed_tpos_hourly_only else r["top_position_ls"],
                    r["basis_bps"],
                    "VALID" if t_ok else "NOT_COLLECTED",
                    "OBSERVED" if l_ok else "NOT_COLLECTED",
                    "NOT_COLLECTED" if seed_tpos_hourly_only else "VALID",
                )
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
            account_ls_ratio, top_account_ls_ratio, top_position_ls_ratio,
            basis_mark_index_bps,
            trade_status, book_status, obi_10bps_status, oi_status,
            funding_status, liq_status, account_ls_status,
            top_account_ls_status, top_position_ls_status, basis_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13,
            $14, $15, $16,
            $17, $18,
            $19, $20, $21,
            $22,
            $23, 'VALID', 'VALID', 'VALID',
            'VALID', $24, 'VALID',
            'VALID', $25, 'VALID',
            1.0, 1.0, 0, 0, TRUE
        )
        """,
        rows_1m_params,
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


async def test_okxlib_reports_end_to_end_amended_contract_and_invalidations(
    okxlib_reports_db,
):
    conn, symbols = okxlib_reports_db
    sym_ok1 = f"OKXR1-{uuid4().hex[:6]}-USDT-SWAP"
    sym_ok2 = f"OKXR2-{uuid4().hex[:6]}-USDT-SWAP"
    sym_seed = f"OKXSD-{uuid4().hex[:6]}-USDT-SWAP"
    sym_skip = f"OKXSK-{uuid4().hex[:6]}-USDT-SWAP"
    canary_sym = f"OKXCN-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.extend([sym_ok1, sym_ok2, sym_seed, sym_skip, canary_sym])

    t0 = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    t_seed = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    now_dt = t0 + 48 * HOUR
    rows1, _ = _build_rich_rows_and_cycle(t0, symbol=sym_ok1)
    rows2, _ = _build_rich_rows_and_cycle(t0, symbol=sym_ok2)
    rows_seed, _ = _build_rich_rows_and_cycle(t_seed, symbol=sym_seed)
    await _insert_feature_rows(conn, sym_ok1, rows1)
    await _insert_feature_rows(conn, sym_ok2, rows2)
    await _insert_feature_rows(conn, sym_seed, rows_seed, seed_tpos_hourly_only=True)

    canary_id = await conn.fetchval(
        """
        INSERT INTO public.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down, sources
        ) VALUES (
            $1, 'up', 'fast', 'complete',
            $2, 1.0, $3, $4, 2.0, $5, 1.1,
            $5, 'round_trip', $5, 1.0, 45.0, 5.0, 12.0, ARRAY['detector']
        )
        RETURNING id
        """,
        canary_sym,
        t0,
        t0 + 2 * HOUR,
        t0 + 5 * HOUR,
        t0 + 17 * HOUR,
    )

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
    cid_seed = await _insert_okx_cycle(
        conn,
        symbol=sym_seed,
        status="complete",
        start_at=t_seed,
        top_at=t_seed + 5 * HOUR,
        end_at=t_seed + 17 * HOUR,
        review_verdict="keep",
    )
    # Ineligible: open & unverified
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

    # Verify pre-12-13 1m pack LEFT JOINs feature_hourly.top_position_ls_last seed
    seed_cycle = dict(
        await conn.fetchrow(
            "SELECT * FROM okxlib.library_cycles WHERE id = $1", cid_seed
        )
    )
    seed_pack = await pack_mod.build_okx_report_pack(conn, seed_cycle, now=now_dt)
    assert seed_pack["data_gaps"]["has_1m"] is True
    assert seed_pack["data_gaps"]["top_position_ls_source"] == "hourly_seed"
    assert seed_pack["data_gaps"]["liq_lower_bound_strong"] is True

    # Export cid1 & cid2; verify claim_token persisted and exact match enforced
    tasks = await rep_mod.export_report_tasks(
        conn, 10, cycle_ids=[cid1, cid2], lease_minutes=15, now=now_dt
    )
    assert {t["cycle_id"] for t in tasks} == {cid1, cid2}
    t1_old = next(t for t in tasks if t["cycle_id"] == cid1)
    t2 = next(t for t in tasks if t["cycle_id"] == cid2)
    stored_tok = await conn.fetchval(
        "SELECT claim_token FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
        cid1,
    )
    assert stored_tok == t1_old["task_id"]

    # --release returns {"released": [...]} and preserves attempts
    rel = await rep_mod.release_report_claims(conn, [cid1], now=now_dt)
    assert rel == {"released": [cid1]}
    re_exp = await rep_mod.export_report_tasks(conn, 1, cycle_ids=[cid1], now=now_dt)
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

    # Lint-fail 3 times on cid2 -> failed; --flag on failed is skipped (§3.5)
    for attempt in range(1, 4):
        if attempt == 1:
            cur_t2 = t2
        else:
            batch = await rep_mod.export_report_tasks(
                conn, 1, cycle_ids=[cid2], now=now_dt
            )
            cur_t2 = batch[0]
        await rep_mod.apply_report_responses(
            conn,
            [
                {
                    "cycle_id": cid2,
                    "task_id": cur_t2["task_id"],
                    "response": {"one_liner": "缺少字段"},
                    "model": "gemini (advisor agy)",
                }
            ],
            now=now_dt,
        )
    # P1-5: --retry-failed resets failed -> pending (attempts=0); --flag also works
    retry_res = await rep_mod.retry_failed_reports(conn, [cid2, cid1], now=now_dt)
    assert retry_res == {"retried": [cid2], "skipped": [cid1]}
    row2_retried = await conn.fetchrow(
        "SELECT status, attempts FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
        cid2,
    )
    assert row2_retried["status"] == "pending"
    assert row2_retried["attempts"] == 0
    # Flagging a pending row is skipped; flagging a failed row succeeds
    flag_pending = await rep_mod.flag_reports(conn, [cid2], "skip pending", now=now_dt)
    assert flag_pending["flagged"] == []
    assert flag_pending["skipped"] == [cid2]
    await conn.execute(
        "UPDATE okxlib.library_cycle_reports SET status = 'failed', attempts = 3 "
        "WHERE cycle_id = $1",
        cid2,
    )
    flag_failed = await rep_mod.flag_reports(conn, [cid2], "guide retry", now=now_dt)
    assert flag_failed["flagged"] == [cid2]
    row2_flagged = await conn.fetchrow(
        "SELECT status, attempts, lead_note FROM okxlib.library_cycle_reports "
        "WHERE cycle_id = $1",
        cid2,
    )
    assert row2_flagged["status"] == "pending"
    assert row2_flagged["attempts"] == 0
    assert row2_flagged["lead_note"] == "guide retry"

    # Valid response on cid1 -> written -> --list-written has pack_summary; API 404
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
    assert ok_res["written"] == 1
    written_list = await rep_mod.list_written_reports(conn, cycle_ids=[cid1])
    assert len(written_list) == 1
    assert "pack_summary" in written_list[0]
    assert written_list[0]["pack_summary"]["phases"]
    assert written_list[0]["writer_model"] == "gemini (advisor agy)"
    with pytest.raises(HTTPException) as exc_w:
        await v3_routes.v3_cycle_report(cid1, conn)
    assert exc_w.value.status_code == 404

    # --flag resets attempts=0, increments rewrite_count, appends note
    flg = await rep_mod.flag_reports(conn, [cid1], "请补充见顶阶段盘口变化", now=now_dt)
    assert flg["flagged"] == [cid1]
    rew_tasks = await rep_mod.export_report_tasks(conn, 1, cycle_ids=[cid1], now=now_dt)
    assert "请补充见顶阶段盘口变化" in rew_tasks[0]["user_prompt"]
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

    # API 200 with report.tag_labels covering every present tag when passed
    api_payload = await v3_routes.v3_cycle_report(cid1, conn)
    assert api_payload["status"] == "passed"
    api_tags = api_payload["report"]["tags"]
    api_labels = api_payload["report"]["tag_labels"]
    for tag in (
        *api_tags["rise_driver"],
        *api_tags["top_signal"],
        *api_tags["fall_driver"],
        api_tags["crowd_pattern"],
    ):
        assert api_labels[tag] == rep_mod.TAG_LABELS_ZH[tag]
    assert "post_end_state" in api_payload["report"]

    # Mutation path 1: review adjust resets passed report -> pending & API 404
    c1_row = dict(
        await conn.fetchrow("SELECT * FROM okxlib.library_cycles WHERE id = $1", cid1)
    )
    await rev_mod._apply_bounds_and_recompute(
        conn,
        c1_row,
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
    assert (
        await conn.fetchval(
            "SELECT status FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
            cid1,
        )
        == "pending"
    )
    with pytest.raises(HTTPException) as exc_adj:
        await v3_routes.v3_cycle_report(cid1, conn)
    assert exc_adj.value.status_code == 404

    # Mutation path 5: okx_v3.supersede_cycle also invalidates any passed report
    await conn.execute(
        "UPDATE okxlib.library_cycle_reports SET status = 'passed' WHERE cycle_id = $1",
        cid1,
    )
    await okx_v3.supersede_cycle(conn, cid1, now=now_dt)
    assert (
        await conn.fetchval(
            "SELECT status FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
            cid1,
        )
        == "pending"
    )

    # Canary untouched
    assert (
        await conn.fetchval(
            "SELECT status FROM public.library_cycles WHERE id = $1", canary_id
        )
        == "complete"
    )
