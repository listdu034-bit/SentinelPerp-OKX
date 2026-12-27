"""Tests for Decision 55 Part B: cycle 1m timelines in OKX deep reports."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from backend.features.hourly import HOUR
from backend.library import okx_report_pack as pack_mod
from backend.library import okx_reports as rep_mod
from backend.library.okx_atoms import Atom, MINUTE_COLUMNS, compute_atoms

UTC = timezone.utc
MINUTE = timedelta(minutes=1)


def _make_hourly_row(
    hour: datetime,
    *,
    close: float = 1.0,
    oi_coin: float = 10_000_000.0,
    volume_usd: float = 2_000_000.0,
    delta_usd: float = 200_000.0,
) -> dict[str, Any]:
    return {
        "hour": hour,
        "open": close * 0.99,
        "high": close * 1.02,
        "low": close * 0.98,
        "close": close,
        "volume_usd": volume_usd,
        "delta_usd": delta_usd,
        "delta_paired_volume_usd": volume_usd,
        "oi_coin": oi_coin,
        "funding_rate": 0.0001,
        "account_ls": 1.1,
        "top_position_ls": 1.2,
        "top_position_ls_source": "1m",
        "top_account_ls": 1.05,
        "avg_trade_size_usd": 500.0,
        "basis_bps": 2.0,
        "long_liq_usd": 1000.0,
        "short_liq_usd": 5000.0,
        "bid_depth_10bps_usd": 20_000.0,
        "ask_depth_10bps_usd": 18_000.0,
        "obi_10bps": 0.1,
        "minutes": 60,
        "trade_minutes": 60,
        "oi_minutes": 60,
        "liq_minutes": 60,
        "book_minutes": 60,
        "basis_minutes": 60,
        "acc_minutes": 60,
        "tpos_minutes": 60,
        "tacc_minutes": 60,
    }


def _make_minute_row(
    t: datetime,
    *,
    price: float = 1.2345,
    volume_usd: float = 85_200.0,
    delta_usd: float = 27_264.0,
    oi_usd: float = 15_369_525.0,
    account_ls: float = 1.125,
    account_ls_time: datetime | None = None,
    top_pos_ls: float = 1.412,
    top_pos_ls_time: datetime | None = None,
    funding_rate: float = -0.00125,
    basis_bps: float = -4.2,
    obi: float = 0.21,
    short_liq_usd: float = 0.0,
    long_liq_usd: float = 0.0,
    trade_status: str = "VALID",
    oi_status: str = "VALID",
    oi_time: datetime | None = None,
    account_ls_status: str = "VALID",
    top_position_ls_status: str = "VALID",
    funding_status: str = "VALID",
    funding_time: datetime | None = None,
    basis_status: str = "VALID",
    obi_10bps_status: str = "VALID",
    book_status: str = "VALID",
    book_time: datetime | None = None,
    liq_status: str = "OBSERVED",
) -> dict[str, Any]:
    bucket_5m = t.replace(minute=(t.minute // 5) * 5, second=0, microsecond=0)
    return {
        "time": t,
        "price_open": price * 0.999,
        "price_high": price * 1.002,
        "price_low": price * 0.998,
        "price_close": price,
        "amplitude_pct": 0.4,
        "volume_usd": volume_usd,
        "delta_usd": delta_usd,
        "trade_count": 120,
        "trade_status": trade_status,
        "oi_usd": oi_usd,
        "oi_status": oi_status,
        "oi_time": oi_time if oi_time is not None else t,
        "account_ls_ratio": account_ls,
        "account_ls_status": account_ls_status,
        "account_ls_time": (
            account_ls_time if account_ls_time is not None else bucket_5m
        ),
        "top_account_ls_ratio": 1.05,
        "top_account_ls_status": "VALID",
        "top_account_ls_time": bucket_5m,
        "top_position_ls_ratio": top_pos_ls,
        "top_position_ls_status": top_position_ls_status,
        "top_position_ls_time": (
            top_pos_ls_time if top_pos_ls_time is not None else bucket_5m
        ),
        "spread_bps": 4.0,
        "book_status": book_status,
        "book_time": book_time if book_time is not None else t,
        "bid_depth_10bps_usd": 25_000.0,
        "ask_depth_10bps_usd": 19_000.0,
        "obi_10bps": obi,
        "obi_10bps_status": obi_10bps_status,
        "funding_rate": funding_rate,
        "funding_status": funding_status,
        "funding_time": funding_time if funding_time is not None else t,
        "basis_mark_index_bps": basis_bps,
        "basis_status": basis_status,
        "short_liq_usd": short_liq_usd,
        "long_liq_usd": long_liq_usd,
        "liq_status": liq_status,
    }


def _make_cycle_and_hourly(
    t_start: datetime,
    *,
    rise_h: int = 12,
    fall_h: int = 12,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    t_top = t_start + rise_h * HOUR
    t_end = t_top + fall_h * HOUR
    cycle = {
        "id": 77,
        "symbol": "TEST-USDT-SWAP",
        "status": "complete",
        "start_at": t_start,
        "start_price": 1.0,
        "top_at": t_top,
        "extreme_at": t_top,
        "top_price": 2.0,
        "extreme_price": 2.0,
        "end_at": t_end,
        "low_price": 1.1,
        "rise_pct": 100.0,
        "fall_pct": 45.0,
    }
    hourly: list[dict[str, Any]] = []
    for h in range(-12, rise_h + fall_h + 1):
        ts = t_start + h * HOUR
        if h < 0:
            px = 1.0
        elif h <= rise_h:
            px = 1.0 + (h / max(1, rise_h))
        else:
            px = 2.0 - 0.9 * ((h - rise_h) / max(1, fall_h))
        hourly.append(_make_hourly_row(ts, close=round(px, 4)))
    return cycle, hourly


def _valid_base_report(pack: dict[str, Any]) -> dict[str, Any]:
    s2t = pack["aggregates"]["start_to_top"]
    post = pack["aggregates"]["post_end_state"]
    phases = []
    for p in pack["phases"]:
        phases.append(
            {
                "id": p["id"],
                "label": "阶段",
                "start_bj": p["start_bj"],
                "end_bj": p["end_bj"],
                "driver": f"价格由 {p['price']['start']} 变动至 {p['price']['end']}。",
                "evidence": [],
            }
        )
    return {
        "one_liner": (
            f"价格由 {s2t['price_start']} 升至 {s2t['price_top']}"
            f"（+{s2t['price_chg_pct']}%）后回落。"
        ),
        "phases": phases,
        "timeline": [],
        "anomalies": [],
        "tags": {
            "rise_driver": ["active_chase_buy"],
            "top_signal": ["abrupt_dump"],
            "fall_driver": ["voluntary_unwind"],
            "crowd_pattern": "no_clear_crowd_signal",
        },
        "hypotheses": [],
        "post_end_state": (
            f"截至 {post['as_of_bj']}，价格 {post['price']}，"
            f"持仓 {post['oi_coin']}{pack['oi_coin_unit']}。"
        ),
        "data_gaps_note": "无现货数据，爆仓数据仅为下限。",
    }


def test_phase_stratification_10m_merge_and_chronological_order():
    """Selects 2 pre-start, 5-6 rise, 3-4 top, 3-4 fall (12-16 total), merged 10m."""
    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    t_top = t_start + 12 * HOUR
    t_end = t_top + 12 * HOUR

    atoms: list[Atom] = []
    # Pre-start: 4 clusters + 1 close duplicate within 4m of the strongest
    for idx, (off_m, s) in enumerate(
        [(-900, 3.0), (-600, 9.0), (-596, 5.0), (-300, 7.0), (-120, 2.0)]
    ):
        atoms.append(
            Atom(
                "TEST-USDT-SWAP",
                t_start + off_m * MINUTE,
                f"PRE_{idx}",
                "volume",
                1,
                s,
                True,
                {},
            )
        )
    # Rise: 8 well-spaced moments + 1 close duplicate within 8m
    for idx, (off_m, s) in enumerate(
        [
            (30, 4.0),
            (90, 9.5),
            (98, 6.0),
            (150, 8.5),
            (210, 8.0),
            (270, 7.5),
            (330, 7.0),
            (390, 6.5),
            (450, 5.5),
        ]
    ):
        atoms.append(
            Atom(
                "TEST-USDT-SWAP",
                t_start + off_m * MINUTE,
                f"RISE_{idx}",
                "taker",
                1,
                s,
                True,
                {},
            )
        )
    # Top ([t_top - 60m, t_top + 60m]): 6 well-spaced moments
    for idx, (off_m, s) in enumerate(
        [(-50, 9.2), (-30, 8.8), (-10, 9.6), (10, 7.9), (30, 6.2), (50, 5.0)]
    ):
        atoms.append(
            Atom(
                "TEST-USDT-SWAP",
                t_top + off_m * MINUTE,
                f"TOP_{idx}",
                "liq",
                -1,
                s,
                False,
                {},
            )
        )
    # Fall ((t_top + 60m, t_end]): 6 well-spaced moments
    for idx, (off_m, s) in enumerate(
        [(90, 8.9), (150, 9.1), (210, 7.8), (270, 8.3), (330, 6.1), (420, 4.5)]
    ):
        atoms.append(
            Atom(
                "TEST-USDT-SWAP",
                t_top + off_m * MINUTE,
                f"FALL_{idx}",
                "oi",
                -1,
                s,
                True,
                {},
            )
        )

    chosen = pack_mod.select_timeline_moments(
        atoms, start_at=t_start, top_at=t_top, end_at=t_end
    )
    assert 12 <= len(chosen) <= 16
    assert len(chosen) == 16

    counts = {"pre_start": 0, "rise": 0, "top": 0, "fall": 0}
    for m in chosen:
        counts[m["phase"]] += 1
    assert counts["pre_start"] == 2
    assert 5 <= counts["rise"] <= 6
    assert 3 <= counts["top"] <= 4
    assert 3 <= counts["fall"] <= 4

    # Strictly chronological and strictly > 10 min apart
    for prev, cur in zip(chosen, chosen[1:], strict=False):
        assert cur["t"] > prev["t"]
        assert (cur["t"] - prev["t"]).total_seconds() > 600

    # Merged cluster retained strongest center and absorbed nearby atom name
    pre_strong = next(m for m in chosen if m["t"] == t_start - 600 * MINUTE)
    assert pre_strong["primary_atom"] == "PRE_1"
    assert "PRE_2" in pre_strong["atoms"]
    rise_strong = next(m for m in chosen if m["t"] == t_start + 90 * MINUTE)
    assert rise_strong["primary_atom"] == "RISE_1"
    assert "RISE_2" in rise_strong["atoms"]


def test_window_shape_11_columns_5m_ls_dash_tpos_and_liq_cutoffs():
    """Verify [-5,+5] + 2 summaries, 5m L/S dash, tpos >= 12-13, liq < 12-06."""
    # Case A: post 12-13 -> tpos populated, liq_lower_bound_strong False
    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    cycle, hourly = _make_cycle_and_hourly(t_start)
    t_mom = t_start + 4 * HOUR + 25 * MINUTE
    minute_rows: list[dict[str, Any]] = []
    for off in range(-15, 16):
        mt = t_mom + off * MINUTE
        minute_rows.append(
            _make_minute_row(
                mt,
                price=1.25 + off * 0.001,
                volume_usd=80_000.0 + max(0, off) * 1000.0,
                delta_usd=20_000.0,
                account_ls=1.10 + (mt.minute // 5) * 0.01,
                top_pos_ls=1.40 + (mt.minute // 5) * 0.01,
                short_liq_usd=12_500.0 if off == 0 else 0.0,
                long_liq_usd=3_200.0 if off == 2 else 0.0,
            )
        )
    # Inject lookahead oi_time, INVALID trade_status, and ZERO with None vol/delta
    minute_rows[15 + 3]["oi_time"] = t_mom + 5 * MINUTE  # > t + 1m
    minute_rows[15 + 4]["trade_status"] = "INVALID"
    minute_rows[15 + 5]["trade_status"] = "ZERO"
    minute_rows[15 + 5]["volume_usd"] = None
    minute_rows[15 + 5]["delta_usd"] = None

    atoms = [
        Atom(
            "TEST-USDT-SWAP",
            t_mom,
            "SHORT_LIQ_BURST_15M",
            "liq",
            1,
            8.5,
            False,
            {},
        )
    ]
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        hourly,
        has_1m=True,
        now=t_start + 24 * HOUR,
        minute_rows=minute_rows,
        atoms=atoms,
    )
    assert pack["pack_version"] == 5
    tl = pack["timeline"]
    assert tl["columns"] == list(pack_mod.TIMELINE_COLUMNS)
    assert len(tl["columns"]) == 11
    assert tl["count"] == 1

    mom = tl["moments"][0]
    assert mom["id"] == "M1"
    assert mom["liq_lower_bound_strong"] is False
    assert mom["pre_summary"]["t"] == "-15..-6"
    assert mom["post_summary"]["t"] == "+6..+15"
    assert len(mom["rows"]) == 11

    # 5m L/S unchanged minutes emit None -> '-' in formatted table
    non_null_acc = [r for r in mom["rows"] if r["acc"] is not None]
    null_acc = [r for r in mom["rows"] if r["acc"] is None]
    assert 2 <= len(non_null_acc) <= 3
    assert len(null_acc) >= 8
    non_null_tpos = [r for r in mom["rows"] if r["tpos"] is not None]
    assert len(non_null_tpos) == len(non_null_acc)

    # Gating checks: off=+3 lookahead oi_time, off=+4 INVALID, off=+5 ZERO coalesce
    assert mom["rows"][5 + 3]["oi_c"] is None
    assert mom["rows"][5 + 4]["vol_k"] is None
    assert mom["rows"][5 + 4]["d_pct"] is None
    assert mom["rows"][5 + 5]["vol_k"] == 0.0
    assert mom["rows"][5 + 5]["d_pct"] == 0.0

    prompt_txt = pack_mod.format_pack_for_prompt(pack)
    assert "## 逐分钟时间线" in prompt_txt
    assert "|-|" in prompt_txt
    assert "S12.5" in prompt_txt
    assert "L3.2" in prompt_txt
    assert "[liq_lower_bound_strong]" not in pack_mod.format_timeline_for_prompt(tl)

    # Case B: pre 12-06 -> tpos suppressed (None/'-'), liq tagged lower_bound_strong
    t_early = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    cycle_e, hourly_e = _make_cycle_and_hourly(t_early)
    t_mom_e = t_early + 3 * HOUR + 15 * MINUTE
    mrows_e = [
        _make_minute_row(t_mom_e + off * MINUTE, short_liq_usd=5000.0)
        for off in range(-15, 16)
    ]
    atoms_e = [
        Atom("TEST-USDT-SWAP", t_mom_e, "VOL_SURGE_15M", "volume", 0, 6.0, True, {})
    ]
    pack_e = pack_mod.build_okx_report_pack_from_rows(
        cycle_e,
        hourly_e,
        has_1m=True,
        now=t_early + 24 * HOUR,
        minute_rows=mrows_e,
        atoms=atoms_e,
    )
    mom_e = pack_e["timeline"]["moments"][0]
    assert mom_e["liq_lower_bound_strong"] is True
    assert mom_e["pre_summary"]["tpos"] is None
    assert all(r["tpos"] is None for r in mom_e["rows"])
    assert mom_e["post_summary"]["tpos"] is None
    tl_txt_e = pack_mod.format_timeline_for_prompt(pack_e["timeline"])
    assert "[liq_lower_bound_strong]" in tl_txt_e


def test_timeline_prompt_token_cap_under_8k_for_max_16_moments():
    """Maximal 16-moment timeline stays <= 8,000 tokens (chars / 2.5)."""
    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    cycle, hourly = _make_cycle_and_hourly(t_start, rise_h=16, fall_h=16)
    # 16 dense worst-case moments across all 4 phases with 7-dec meme price
    offsets_from_start = [
        -600,
        -300,
        60,
        150,
        240,
        330,
        420,
        510,
        920,
        945,
        970,
        995,
        1080,
        1200,
        1320,
        1440,
    ]
    atoms = [
        Atom(
            "TEST-USDT-SWAP",
            t_start + m * MINUTE,
            f"TAKER_BUY_15M_{i}",
            "taker",
            1,
            10.0 - i * 0.1,
            True,
            {},
        )
        for i, m in enumerate(offsets_from_start)
    ]
    minute_rows: list[dict[str, Any]] = []
    for m in offsets_from_start:
        center = t_start + m * MINUTE
        for off in range(-15, 16):
            mt = center + off * MINUTE
            minute_rows.append(
                _make_minute_row(
                    mt,
                    price=0.0012345,
                    volume_usd=1_456_789.0,
                    delta_usd=543_210.0,
                    oi_usd=123_456_789.0,
                    short_liq_usd=45_600.0,
                    long_liq_usd=12_300.0,
                )
            )
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        hourly,
        has_1m=True,
        now=t_start + 40 * HOUR,
        minute_rows=minute_rows,
        atoms=atoms,
    )
    # P1 #10: TIMELINE_CHARS_PER_TOKEN = 1.6 (12,800 chars), trimmed 1:1 in pack
    assert pack_mod.TIMELINE_CHARS_PER_TOKEN == 1.6
    tl = pack["timeline"]
    assert 12 <= tl["count"] <= 16
    assert tl["count"] == len(tl["moments"])
    assert sum(tl["phase_counts"].values()) == tl["count"]
    assert [m["id"] for m in tl["moments"]] == [
        f"M{i}" for i in range(1, tl["count"] + 1)
    ]
    tl_text = pack_mod.format_timeline_for_prompt(tl)
    tokens_est = len(tl_text) / pack_mod.TIMELINE_CHARS_PER_TOKEN
    assert tokens_est <= 8000, f"timeline token estimate {tokens_est:.0f} > 8000"
    assert len(tl_text) <= pack_mod.TIMELINE_MAX_CHARS

    # Verify dropped weakest moment's unique number is excluded from timeline numbers
    weak_idx = len(offsets_from_start) - 1
    weak_center = t_start + offsets_from_start[weak_idx] * MINUTE
    for row in minute_rows:
        if abs((row["time"] - weak_center).total_seconds()) <= 900:
            row["volume_usd"] = 777_700.0
    pack_trim = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        hourly,
        has_1m=True,
        now=t_start + 40 * HOUR,
        minute_rows=minute_rows,
        atoms=atoms,
    )
    if pack_trim["timeline"]["count"] < 16:
        assert 777.7 not in rep_mod._collect_timeline_numbers(pack_trim)


def test_timeline_report_schema_lint_and_markdown_rendering():
    """Timeline bullets: <=6, <=120 chars, numbers must come from timeline block."""
    assert rep_mod.REPORT_PROMPT_VERSION == "okx-cycle-report-v5"
    assert "timeline" in rep_mod.REPORT_WRITER_JSON_SCHEMA["required"]
    assert "timeline" in rep_mod.REPORT_WRITER_JSON_SCHEMA["properties"]
    assert "逐分钟时间线：谁先动、谁跟进" in rep_mod.WRITER_SYSTEM_PROMPT

    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    cycle, hourly = _make_cycle_and_hourly(t_start)
    t_mom = t_start + 3 * HOUR + 20 * MINUTE
    mrows = [
        _make_minute_row(
            t_mom + off * MINUTE,
            price=1.4567,
            volume_usd=91_400.0,
            delta_usd=45_700.0,
            oi_usd=18_208_750.0,  # oi_coin = 12.5M
            funding_rate=-0.00125,  # -12.5bp = -0.125%
            basis_bps=-63.4,
            obi=0.33,
            short_liq_usd=18_600.0 if off == 0 else 0.0,
        )
        for off in range(-15, 16)
    ]
    atoms = [Atom("TEST-USDT-SWAP", t_mom, "TAKER_BUY_15M", "taker", 1, 9.0, True, {})]
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        hourly,
        has_1m=True,
        now=t_start + 24 * HOUR,
        minute_rows=mrows,
        atoms=atoms,
    )

    # Valid timeline citing timeline-block numbers (incl. fr_bp in %, M1, 5m, S18.6)
    rep = _valid_base_report(pack)
    rep["timeline"] = [
        "M1 12-15 11:20 前 5m 主动净买 +50%（成交 91.4k），2 分钟后空爆 S18.6 跟进，"
        "费率 -0.125%、基差 -63.4bp。",
    ]
    assert rep_mod.lint_report(pack, rep) == []
    md = rep_mod.render_report_markdown(pack, rep)
    assert "## 逐分钟时间线：谁先动、谁跟进" in md
    assert "主动净买 +50%" in md

    # P0 #2: uppercase 99M is NOT stripped by _TIMELINE_STRUCTURAL_RE
    rep_99m = _valid_base_report(pack)
    rep_99m["timeline"] = ["12-15 11:20 成交 91.4k，持仓暴涨至 99M。"]
    faults_99m = rep_mod.lint_report(pack, rep_99m)
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "timeline[0]"
        for f in faults_99m
    )

    # P2 #2: compact S999.9 / L888.8 without spaces is checked against timeline_nums
    rep_sl = _valid_base_report(pack)
    rep_sl["timeline"] = ["12-15 11:20 成交 91.4k，强平 S999.9/L888.8 涌出。"]
    faults_sl = rep_mod.lint_report(pack, rep_sl)
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "timeline[0]"
        for f in faults_sl
    )

    # P1 #9: timeline-only numbers do NOT leak into pack_nums for one_liner/phases
    assert -63.4 in rep_mod._collect_timeline_numbers(pack)
    assert -63.4 not in rep_mod._collect_pack_numbers(pack)
    rep_leak = _valid_base_report(pack)
    rep_leak["timeline"] = ["12-15 11:20 成交 91.4k，基差 -63.4bp。"]
    rep_leak["phases"][0]["driver"] += " 基差 -63.4bp。"
    faults_leak = rep_mod.lint_report(pack, rep_leak)
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "P1.driver"
        for f in faults_leak
    )

    # Missing timeline or empty [] when pack has moments -> fails
    rep_missing = _valid_base_report(pack)
    rep_missing.pop("timeline")
    assert any(
        f["location"] == "timeline" for f in rep_mod.lint_report(pack, rep_missing)
    )
    rep_empty = _valid_base_report(pack)
    rep_empty["timeline"] = []
    assert any(
        f["location"] == "timeline" for f in rep_mod.lint_report(pack, rep_empty)
    )

    # > 6 bullets -> fails
    rep_many = _valid_base_report(pack)
    bullet = "12-15 11:20 主动净买 +50%（成交 91.4k）。"
    rep_many["timeline"] = [bullet for _ in range(7)]
    assert any(
        f["category"] == "too_long" and f["location"] == "timeline"
        for f in rep_mod.lint_report(pack, rep_many)
    )

    # > 120 chars -> fails
    rep_long = _valid_base_report(pack)
    base_b = "12-15 11:20 成交 91.4k，"
    rep_long["timeline"] = [base_b + "字" * (121 - len(base_b))]
    assert any(
        f["category"] == "too_long" and f["location"] == "timeline[0]"
        for f in rep_mod.lint_report(pack, rep_long)
    )

    # Number not in timeline block (even if in hourly pack, e.g. 2.0M) -> fail
    rep_bad_num = _valid_base_report(pack)
    rep_bad_num["timeline"] = ["12-15 11:20 成交 999.9k 推动价格升至 2.0。"]
    faults_num = rep_mod.lint_report(pack, rep_bad_num)
    assert any(
        f["category"] == "number_mismatch" and f["location"] == "timeline[0]"
        for f in faults_num
    )

    # Pack WITHOUT timeline moments: empty [] passes, non-empty fails
    pack_no_tl = pack_mod.build_okx_report_pack_from_rows(
        cycle, hourly, has_1m=True, now=t_start + 24 * HOUR
    )
    rep_no_tl = _valid_base_report(pack_no_tl)
    rep_no_tl["timeline"] = []
    assert rep_mod.lint_report(pack_no_tl, rep_no_tl) == []
    rep_no_tl["timeline"] = ["12-15 11:20 主动买盘放量。"]
    assert any(
        f["location"] == "timeline" for f in rep_mod.lint_report(pack_no_tl, rep_no_tl)
    )


def test_real_compute_atoms_integration_with_pack_builder():
    """Verify real compute_atoms(symbol, rows) integrates cleanly with pack builder."""
    assert "time" in MINUTE_COLUMNS
    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    cycle, hourly = _make_cycle_and_hourly(t_start, rise_h=4, fall_h=4)
    # 60m slice with extreme negative funding (-0.125%) fires real FUND_NEG_EXTREME
    mrows = [_make_minute_row(t_start + m * MINUTE) for m in range(60)]
    real_atoms = compute_atoms("TEST-USDT-SWAP", mrows)
    assert len(real_atoms) > 0
    assert any(a.name == "FUND_NEG_EXTREME" for a in real_atoms)
    pack = pack_mod.build_okx_report_pack_from_rows(
        cycle,
        hourly,
        has_1m=True,
        now=t_start + 12 * HOUR,
        minute_rows=mrows,
    )
    assert 0 < pack["timeline"]["count"] <= len(real_atoms)
    assert "FUND_NEG_EXTREME" in pack_mod.format_pack_for_prompt(pack)


def test_cli_regen_passed_and_requeue_flow():
    """--regen-passed builds packs outside lock, commits per-cycle, resets counters."""
    args_ids = rep_mod.arguments(["--regen-passed", "11,12"])
    assert rep_mod.parse_cycle_ids(args_ids.regen_passed) == [11, 12]
    assert args_ids.dry_run is False
    args_dry = rep_mod.arguments(["--regen-passed", "all", "--dry-run"])
    assert args_dry.regen_passed == "all"
    assert args_dry.dry_run is True

    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    cycle1, hourly = _make_cycle_and_hourly(t_start, rise_h=6, fall_h=6)
    cycle2 = {**cycle1, "id": 78, "symbol": "TEST2-USDT-SWAP"}
    events: list[str] = []
    update_sqls: list[str] = []
    updates: list[tuple[Any, ...]] = []

    class _FakeTx:
        async def __aenter__(self):
            events.append("tx_begin")
            return self

        async def __aexit__(self, *_a):
            events.append("tx_end")
            return None

    class _FakeConn:
        def transaction(self):
            return _FakeTx()

        async def execute(self, sql: str, *_args):
            if "pg_advisory_xact_lock" in sql:
                events.append("lock")
            return None

        async def fetch(self, sql: str, *args):
            if "WITH reviewed AS" in sql:
                events.append("cohort")
                return []
            if "WHERE r.status = 'passed'" in sql:
                events.append("list_passed")
                return [
                    {**cycle1, "report_id": 5, "report_version": 2},
                    {**cycle2, "report_id": 6, "report_version": 3},
                ]
            if "FROM public.market_features_1m" in sql and "GROUP BY" in sql:
                events.append("pack_1m_agg")
                return hourly
            if "FROM public.market_features_1m" in sql:
                events.append("pack_1m_tl")
                return []
            return []

        async def fetchrow(self, sql: str, *args):
            if "UPDATE okxlib.library_cycle_reports" in sql:
                events.append("update")
                update_sqls.append(sql)
                updates.append(args)
                return {"cycle_id": args[0]}
            return None

    # P0 #3: Dry-run acquires NO lock, opens NO transaction, executes NO UPDATE
    res_dry = asyncio.run(
        rep_mod.regenerate_passed_reports(
            _FakeConn(), cycle_ids=[77, 78, 88], dry_run=True, now=t_start + 24 * HOUR
        )
    )
    assert res_dry["dry_run"] is True
    assert res_dry["requeued"] == [77, 78]
    assert res_dry["skipped"] == [88]
    assert res_dry["details"][0]["pack_version"] == 5
    assert updates == []
    assert "tx_begin" not in events
    assert "lock" not in events

    # P0 #3 + P1 #13: Real run builds each pack outside lock, commits per cycle,
    # and resets rewrite_count = 0 and auditor_model = NULL
    events.clear()
    res_real = asyncio.run(
        rep_mod.regenerate_passed_reports(
            _FakeConn(), cycle_ids=[77, 78, 88], dry_run=False, now=t_start + 24 * HOUR
        )
    )
    assert res_real["dry_run"] is False
    assert res_real["requeued"] == [77, 78]
    assert res_real["skipped"] == [88]
    assert len(updates) == 2
    assert updates[0][0] == 77
    assert updates[1][0] == 78
    assert updates[0][2] == rep_mod.REPORT_PROMPT_VERSION
    assert all(
        "rewrite_count = 0" in s and "auditor_model = NULL" in s for s in update_sqls
    )
    # Verify per-cycle short transaction: pack reads happen strictly outside tx/lock
    tx_depth = 0
    for ev in events:
        if ev == "tx_begin":
            tx_depth += 1
        elif ev == "tx_end":
            tx_depth -= 1
        elif ev in ("pack_1m_agg", "pack_1m_tl"):
            assert tx_depth == 0, f"{ev} ran inside locked transaction: {events}"
    assert events.count("tx_begin") == 2
    assert events.count("lock") == 2


def test_review_p1_11_date_gates_downtime_and_p1_12_timeline_availability():
    """Verify BOOK/LIQ/DOWNTIME gates in _extract_minute_row and timeline-only lint."""
    # P1 #11a: Pre-LIQ_START (Nov 4) & pre-BOOK_START (Nov 7) suppress liq & obi
    t_nov4 = datetime(2026, 11, 4, 12, 0, tzinfo=UTC)
    row_nov4 = pack_mod._extract_minute_row(
        _make_minute_row(t_nov4, obi=0.45, short_liq_usd=10_000.0),
        oi_div=1e6,
        price_digits=4,
    )
    assert row_nov4 is not None
    assert row_nov4["obi"] is None
    assert row_nov4["liq_k"] is None

    t_nov7 = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
    row_nov7 = pack_mod._extract_minute_row(
        _make_minute_row(t_nov7, obi=0.45, short_liq_usd=10_000.0),
        oi_div=1e6,
        price_digits=4,
    )
    assert row_nov7 is not None
    assert row_nov7["obi"] is None
    assert row_nov7["liq_k"] == 10.0

    # P1 #11b: Downtime rows (11-12 09:35..11-14 03:36 UTC) are excluded from windows
    t_dt_start = datetime(2026, 11, 12, 0, 0, tzinfo=UTC)
    cycle_dt, hourly_dt = _make_cycle_and_hourly(t_dt_start, rise_h=12, fall_h=12)
    t_edge = datetime(2026, 11, 12, 9, 32, tzinfo=UTC)
    mrows_dt = [_make_minute_row(t_edge + off * MINUTE) for off in range(-15, 16)]
    atoms_dt = [
        Atom("TEST-USDT-SWAP", t_edge, "VOL_SURGE_15M", "volume", 0, 8.0, True, {})
    ]
    pack_dt = pack_mod.build_okx_report_pack_from_rows(
        cycle_dt,
        hourly_dt,
        has_1m=True,
        now=t_dt_start + 30 * HOUR,
        minute_rows=mrows_dt,
        atoms=atoms_dt,
    )
    mom_dt = pack_dt["timeline"]["moments"][0]
    # 09:35 UTC onward must be absent (only -5..+2 -> 09:27..09:34 = 8 rows)
    assert len(mom_dt["rows"]) == 8
    assert mom_dt["post_summary"] is None

    # P1 #12: On 12-01..12-12 cycles, hourly_seed gives gaps.has_top_position_ls=True,
    # while timeline has tpos=None -> citing 大户持仓比 in timeline[0] must fail!
    t_dec10 = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    cycle_10, hourly_10 = _make_cycle_and_hourly(t_dec10, rise_h=8, fall_h=8)
    for h in hourly_10:
        h["top_position_ls_source"] = "hourly_seed"
    t_m10 = t_dec10 + 3 * HOUR
    mrows_10 = [
        _make_minute_row(t_m10 + off * MINUTE, price=1.2345, volume_usd=85_200.0)
        for off in range(-15, 16)
    ]
    atoms_10 = [
        Atom("TEST-USDT-SWAP", t_m10, "VOL_SURGE_15M", "volume", 0, 8.0, True, {})
    ]
    pack_10 = pack_mod.build_okx_report_pack_from_rows(
        cycle_10,
        hourly_10,
        has_1m=True,
        now=t_dec10 + 20 * HOUR,
        minute_rows=mrows_10,
        atoms=atoms_10,
    )
    assert pack_10["data_gaps"]["has_top_position_ls"] is True
    assert rep_mod._timeline_metric_availability(pack_10)["has_tpos"] is False
    rep_10 = _valid_base_report(pack_10)
    rep_10["data_gaps_note"] = "大户持仓比来自小时补种，无现货数据，爆仓仅为下限。"
    # 1.2345 matches timeline px, so only timeline-level missing_metric_claim catches it
    rep_10["timeline"] = ["12-10 11:00 大户持仓比 1.2345 同步走强，成交 85.2k。"]
    faults_10 = rep_mod.lint_report(pack_10, rep_10)
    assert any(
        f["category"] == "missing_metric_claim" and f["location"] == "timeline[0]"
        for f in faults_10
    )


def test_select_timeline_moments_caps_repeated_funding_atoms_per_phase():
    """Repeated high-strength funding atoms cannot crowd out flow/OI/book in a phase."""
    t_start = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    t_top = t_start + 12 * HOUR
    t_end = t_top + 12 * HOUR

    atoms: list[Atom] = []
    # 8 extreme funding atoms (strength 20..27) spaced 30m apart during rise
    for i in range(8):
        atoms.append(
            Atom(
                "TEST-USDT-SWAP",
                t_start + (30 + i * 30) * MINUTE,
                "FUND_NEG_EXTREME",
                "funding",
                -1,
                20.0 + i,
                True,
                {},
            )
        )
    # 5 lower-strength diverse flow/OI/book/liq atoms during rise
    diverse = [
        (45, "TAKER_BUY_15M", "taker", 5.0),
        (105, "VOL_SURGE_15M", "volume", 4.8),
        (165, "OI_BUILD_15M", "oi", 4.6),
        (225, "OBI_BID_15M", "book", 4.4),
        (285, "SHORT_LIQ_BURST_15M", "liq", 4.2),
    ]
    for off, name, fam, st in diverse:
        atoms.append(
            Atom("TEST-USDT-SWAP", t_start + off * MINUTE, name, fam, 1, st, True, {})
        )

    chosen = pack_mod.select_timeline_moments(
        atoms, start_at=t_start, top_at=t_top, end_at=t_end
    )
    rise_chosen = [m for m in chosen if m["phase"] == "rise"]
    fund_in_rise = [m for m in rise_chosen if m["primary_atom"] == "FUND_NEG_EXTREME"]
    other_in_rise = {
        m["primary_atom"]
        for m in rise_chosen
        if m["primary_atom"] != "FUND_NEG_EXTREME"
    }
    assert len(fund_in_rise) == 1
    assert other_in_rise == {name for _, name, _, _ in diverse}

