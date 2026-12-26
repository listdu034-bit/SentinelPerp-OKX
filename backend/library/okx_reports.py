"""Deep per-cycle report pipeline for isolated ``okxlib`` OKX v3 cycles.

Flow (OKX v3 only, zero writes to ``public.*``):
  detector -> Claude cycle review (keep/adjust/merge_next-with-end) -> okx_reports:
    1. Build deterministic OKX data pack (``okx_report_pack.py``, ``oi_coin`` only).
    2. Advisor pane writes structured JSON -> deterministic code lint -> Markdown
       (status ``written`` awaiting lead Claude audit).
    3. Lead Claude inspects ``--list-written`` and either ``--approve`` (-> ``passed``)
       or ``--flag --note`` (-> ``pending`` with ``rewrite_count + 1``).
    4. Only ``passed`` reports are served by ``GET /api/library/v3/cycles/{id}/report``.

CLI contract (inside api container):
  python -m backend.library.okx_reports --export N [--lease-minutes M] [--cycle-ids 1,2]
  python -m backend.library.okx_reports --apply-responses -
  python -m backend.library.okx_reports --list-written [--cycle-ids 1,2]
  python -m backend.library.okx_reports --approve 1,2,3
  python -m backend.library.okx_reports --flag 1,2 --note "text"
  python -m backend.library.okx_reports --release 1,2
  python -m backend.library.okx_reports --status
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import sys
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg

from backend.config.settings import get_settings
from backend.library.okx_report_pack import (
    OKX_NEUTRAL_FUNDING_PCT,
    OKX_TOP_POS_LS_START,
    PACK_VERSION,
    build_okx_report_pack,
    fmt_bj,
    format_pack_for_prompt,
)

UTC = timezone.utc

# Next reserved okxlib advisory lock after okx_v3=420240 and okx_review=420241.
LOCK = 420242
REPORT_PROMPT_VERSION = "okx-cycle-report-v1"
DEFAULT_WRITER_MODEL = "gemini (advisor agy)"
LEAD_AUDITOR_MODEL = "lead claude-opus-5-5"
CLAIM_LEASE_DURATION = timedelta(minutes=30)
MAX_REPORT_ATTEMPTS = 3
MIN_LIQ_VOL_SHARE_PCT = 1.0
NEUTRAL_FUNDING_CLAMP_PCT = OKX_NEUTRAL_FUNDING_PCT
MAX_LEAD_NOTE_LEN = 500
VALID_STATUSES: tuple[str, ...] = (
    "pending",
    "running",
    "written",
    "passed",
    "flagged",
    "failed",
)

RISE_DRIVER_TAGS: frozenset[str] = frozenset(
    {
        "leveraged_long_build",
        "active_chase_buy",
        "short_squeeze",
        "hybrid_buy_squeeze",
        "spot_or_external_led",
        "thin_book_spike",
    }
)
TOP_SIGNAL_TAGS: frozenset[str] = frozenset(
    {
        "long_profit_take",
        "distribution_absorption",
        "short_capitulation",
        "long_crowding_exhaustion",
        "abrupt_dump",
    }
)
FALL_DRIVER_TAGS: frozenset[str] = frozenset(
    {
        "voluntary_unwind",
        "long_liq_cascade",
        "short_attack",
        "squeeze_bounce_bleed",
    }
)
CROWD_PATTERN_TAGS: frozenset[str] = frozenset(
    {
        "retail_contrarian",
        "retail_fomo_chase",
        "whale_retail_diverge",
        "broad_consensus_long",
        "data_insufficient",
    }
)

TAG_LABELS_ZH: dict[str, str] = {
    "leveraged_long_build": "杠杆新仓推升",
    "active_chase_buy": "主动追买",
    "short_squeeze": "空头回补逼空",
    "hybrid_buy_squeeze": "追买 + 逼空混合",
    "spot_or_external_led": "现货/外部主导",
    "thin_book_spike": "薄盘口冲高",
    "long_profit_take": "多头止盈退场",
    "distribution_absorption": "挂单吸收派发",
    "short_capitulation": "空头投降爆仓顶",
    "long_crowding_exhaustion": "多头拥挤衰竭",
    "abrupt_dump": "急跌砸盘见顶",
    "voluntary_unwind": "主动减仓回落",
    "long_liq_cascade": "多头强平冲击",
    "short_attack": "新空单砸盘",
    "squeeze_bounce_bleed": "逼空反抽后阴跌",
    "retail_contrarian": "账户多数逆势",
    "retail_fomo_chase": "散户追涨接盘",
    "whale_retail_diverge": "大户与账户分化",
    "broad_consensus_long": "全市场一致偏多",
    "data_insufficient": "数据不足",
}

REPORT_WRITER_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "one_liner",
        "phases",
        "anomalies",
        "tags",
        "hypotheses",
        "watch",
        "data_gaps_note",
    ],
    "properties": {
        "one_liner": {"type": "string"},
        "phases": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "id",
                    "start_bj",
                    "end_bj",
                    "title",
                    "narrative",
                    "who_buys",
                    "who_sells",
                    "evidence",
                ],
                "properties": {
                    "id": {"type": "string"},
                    "start_bj": {"type": "string"},
                    "end_bj": {"type": "string"},
                    "title": {"type": "string"},
                    "narrative": {"type": "string"},
                    "who_buys": {"type": "string"},
                    "who_sells": {"type": "string"},
                    "evidence": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["ref", "value"],
                            "properties": {
                                "ref": {"type": "string"},
                                "value": {"type": "string"},
                            },
                        },
                    },
                },
            },
        },
        "anomalies": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["metric", "summary"],
                "properties": {
                    "metric": {"type": "string"},
                    "summary": {"type": "string"},
                },
            },
        },
        "tags": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "rise_driver",
                "top_signal",
                "fall_driver",
                "crowd_pattern",
            ],
            "properties": {
                "rise_driver": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(RISE_DRIVER_TAGS)},
                },
                "top_signal": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(TOP_SIGNAL_TAGS)},
                },
                "fall_driver": {
                    "type": "array",
                    "items": {"type": "string", "enum": sorted(FALL_DRIVER_TAGS)},
                },
                "crowd_pattern": {
                    "type": "string",
                    "enum": sorted(CROWD_PATTERN_TAGS),
                },
            },
        },
        "hypotheses": {"type": "array", "items": {"type": "string"}},
        "watch": {"type": "array", "items": {"type": "string"}},
        "data_gaps_note": {"type": "string"},
    },
}

WRITER_SYSTEM_PROMPT = (
    "你是加密货币永续合约一线交易员兼复盘研究员，负责根据程序算好的 OKX 数据包写一份"
    "「谁在买、谁在卖、谁被清」的简体中文周期复盘笔记。\n\n"
    "写法风格（像交易员复盘笔记，短、准、具体，绝不写空话套话）：\n"
    "- 一句话总结：直接说清这轮从起涨到见顶再到回落的驱动与结果。\n"
    "- 逐段复盘（按蓄势/起爆/拉升/见顶/下跌等真实节奏起短标题）："
    "每段只说谁推动了价格——围绕主动买卖（delta）、持仓币数（oi_coin）开平仓、"
    "空爆/多爆占成交比、盘口变薄/变厚（含 OBI）、资金费率与基差，"
    "只引数据包现成数字。\n"
    "- 如果某段数据不足以判断是谁推动，直接写「数据不足以判断」——"
    "绝不用「同时开出多单与空单」「被动挂单承接」等套话敷衍"
    "（除非该段数据包数字确能支撑该具体判断）。\n"
    "- 现在状态（watch 数组）：交代周期结束后的最新价格、持仓(币)、费率与多空状态，"
    "不预测、不给交易建议。\n"
    "- 数据缺口（data_gaps_note）：如实交代缺失项与下限说明。\n\n"
    "必须严格遵守以下 OKX 硬规则（违反任一条都会被代码校验自动退回）：\n"
    "1. 只引用数据包里明确给出的数字，绝不自己心算加总多行数据或编造数字。"
    "一句话总结和现状必须引用数据包「跨阶段汇总」与「最新状态」里的现成数值。\n"
    "2. phases 数组必须与数据包「逐段汇总」完全一一对应"
    "（相同的 id、start_bj、end_bj），不得合并、拆分、跳段或修改时间。"
    "所有时间均为北京时间（UTC+8）。\n"
    "3. 持仓量一律用币的个数（oi_coin = oi_usd / close），"
    "绝不用美元金额（oi_usd）解释开平仓。\n"
    "4. 持仓量下降（oi_coin 减少）同时平掉一份多单和一份空单，"
    "不能单凭持仓下降就断定「多头平仓」或「大户出货」，"
    "必须结合主动净买（delta）、基差（basis）和大户持仓比（如有）说明。"
    "同理：oi_coin 下降 + acc/tpos 上升不能证明新多头抄底（空头平仓同样抬高比值）；"
    "oi_coin 下降 + delta < 0 不能说成空单主动买回平仓；"
    "oi_coin 上升 + tpos 上升不能单独证明是大户新开多单。\n"
    "5. account_ls < 1 且 top_position_ls > 1 仅说明平均每户多单量大于空单量，"
    "绝不能说「大户用杠杆做多」或「高杠杆」；account_ls 统计全部账户，不是仅散户。"
    "2026-12-13 03:01 UTC 前无 top_position_ls，约 2026-11-08 前无 account_ls；"
    "缺失就写缺失，绝不编造。\n"
    "6. 爆仓数据自 2026-11-05 起采集，因 OKX WebSocket 限频推送，一律仅为下限，"
    "绝不能由爆仓/OI 比例断定「没有强平冲击」；"
    "2026-12-06（UTC）前约 11% 爆仓延迟到达（标为 liq_lower_bound_strong 强下限），"
    "必须在 data_gaps_note 明确说明。"
    "同时区分纯逼空（oi_coin 降或平 + 空爆高）与追买+逼空混合"
    "（oi_coin 升 + delta 为正 + 空爆高）；"
    "若爆仓占该段成交额不足 1% 且 oi_coin 上升，不得称为纯逼空或强平瀑布。\n"
    "7. OKX 资金费率按 8 小时结算，中性基准约 0.01%/8h（合约贴近指数），"
    "绝不能称为「最低档」「地板」或「底线」（费率可以转负），"
    "也绝不要写币安或 0.005%/4h。\n"
    "8. 盘口深度与 OBI 仅自 2026-11-08 12:33 UTC 起采集，此前无盘口数据；"
    "基数深度 < $1,000 时标为 LOW_BASE，"
    "深度变化百分比无意义，严禁在正文引用深度变化%。\n"
    "9. 绝不做未来方向预测（如「后面还会被逼空」「必然继续涨/跌」），绝不给交易建议。\n"
    "10. anomalies 只从数据包「特征库对比」里的分位数与计数提炼（大白话）；"
    "tags 必须严格匹配对应阶段数据：无爆仓禁选爆仓/逼空标签，"
    "无盘口禁选 thin_book_spike，"
    "上涨段 delta<=0 禁选 active_chase_buy，"
    "周期最高费率<=0.01% 禁选 long_crowding_exhaustion，"
    "short_squeeze/short_capitulation/long_liq_cascade 须对应爆仓占该段成交 >=1%。\n"
    "11. 本系统无现货数据，基差为标记价对指数价基差（bps）。"
    "数据证明不了的推论（包括现货主导/现货推动、挂单是谁的、消息面）"
    "一律放进 hypotheses 并明确标注推测，绝不得在正文断定现货主导或现货推动。"
    "若周期内某小时最高价高于记录的见顶价，必须在正文说明。\n"
    "12. 必须如实在 data_gaps_note 披露数据包给出的全部数据缺口；"
    "无爆仓、无盘口或无多空比的阶段不得提及或编造对应数值。"
    "若附带退回修正清单或领队意见，须逐条落实，但绝不得在报告任何字段"
    "（含 data_gaps_note）提及「上次复核」「上次审核」"
    "「复核发现」「上次退回」等改稿过程。\n\n"
    "只返回符合 JSON Schema 的纯 JSON 对象。"
)

_META_TALK_PHRASES: tuple[str, ...] = (
    "上次复核",
    "上次审核",
    "复核发现",
    "上次退回",
    "审核退回",
)

_FORBIDDEN_PHRASES: tuple[tuple[str, str], ...] = (
    ("最低档", "funding_floor_trap"),
    ("资金费地板", "funding_floor_trap"),
    ("费率底线", "funding_floor_trap"),
    ("0.005%/4h", "funding_floor_trap"),
    ("币安", "other"),
    ("后面还会被逼空", "forward_prediction"),
    ("接下来一定会", "forward_prediction"),
    ("必然继续", "forward_prediction"),
    ("建议做多", "forward_prediction"),
    ("建议做空", "forward_prediction"),
    ("可以抄底", "forward_prediction"),
    ("可以做空", "forward_prediction"),
    ("逢高做空", "forward_prediction"),
    ("逢低做多", "forward_prediction"),
    ("用杠杆做多", "ratio_leverage_trap"),
    ("高杠杆做多", "ratio_leverage_trap"),
)

_SPOT_OVERCLAIM_PHRASES: tuple[str, ...] = (
    "现货主导",
    "现货推动",
    "现货拉盘",
    "现货砸盘",
)

_BOILERPLATE_WARNING_PHRASES: tuple[str, ...] = (
    "同时开出多单与空单",
    "被动挂单承接",
)

_TIMESTAMP_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?\b"
    r"|\b\d{2}-\d{2}\s+\d{2}:\d{2}\b"
    r"|\b\d{2}-\d{2}\b"
    r"|\b\d{1,2}:\d{2}\b"
)
_STRUCTURAL_RE = re.compile(
    r"\bP\d+\b"
    r"|第\s*\d+\s*(?:段|个|小时|天|次)"
    r"|\b(?:10\s*bps?|8h|12h|24h|48h|72h)\b"
    r"|(?:7|14|30)\s*[日天]"
    r"|1\s*分钟"
    r"|0\.01%"
    r"|\$?1,?000(?:\s*美元)?"
    r"|(?<=[比于到至为<>=])\s*1(?:\.0)?"
    r"(?=\s*(?:以下|以上|附近|下方|上方|左右|。|，|；|）|\)|$))",
    re.IGNORECASE,
)
_NUMBER_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_])([+-]?\d+(?:\.\d+)?)"
    r"\s*(%|万|亿|k|K|m|M|x|倍|bp|bps)?(?![A-Za-z0-9_])"
)
_LIQ_NUM_RE = re.compile(r"(?:爆仓|空爆|多爆|强平)[^，。；;\n]{0,12}\d")
_BOOK_NUM_RE = re.compile(
    r"盘口(?:买方|卖方|买盘|卖盘)?(?:\s*10\s*bps?)?\s*(?:深度|OBI)[^，。；;\n]{0,12}\d",
    re.IGNORECASE,
)
_BOOK_DEPTH_CHG_PCT_RE = re.compile(
    r"(?:盘口|买盘|卖盘|买方|卖方)?深度[^，。；;\n]{0,14}[+-]?\d+(?:\.\d+)?%"
)
_TPOS_NUM_RE = re.compile(
    r"(?:大户持仓比|top_position_ls)[^，。；;\n]{0,10}\d", re.IGNORECASE
)
_ACC_NUM_RE = re.compile(
    r"(?:账户多空比|account_ls)[^，。；;\n]{0,10}\d", re.IGNORECASE
)


_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_WS_RE = re.compile(r"\s+")


def sanitize_lead_note(note: str | None) -> str:
    """Sanitize a lead audit note before storage and prompt inclusion."""
    if not note:
        return ""
    cleaned = _CTRL_RE.sub(" ", str(note))
    cleaned = _WS_RE.sub(" ", cleaned).strip()
    if len(cleaned) > MAX_LEAD_NOTE_LEN:
        cleaned = cleaned[:MAX_LEAD_NOTE_LEN].rstrip()
    return cleaned


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def _iso(ts: datetime | None) -> str | None:
    return ts.astimezone(UTC).isoformat() if ts is not None else None


def _is_pool(db: Any) -> bool:
    return hasattr(db, "acquire") and callable(db.acquire)


@asynccontextmanager
async def _acquire(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


def _decode_json(val: Any) -> Any:
    if isinstance(val, str):
        try:
            return json.loads(val)
        except json.JSONDecodeError:
            return None
    return val


def _resolve_dsn() -> str:
    try:
        raw = get_settings().database_url
        if hasattr(raw, "get_secret_value"):
            val = raw.get_secret_value()
        else:
            val = str(raw)
        if val:
            return val
    except Exception:
        pass
    return os.environ["DATABASE_URL"]


def _collect_pack_numbers(pack: Mapping[str, Any]) -> list[float]:
    """Collect all numeric values (and standard unit conversions) from pack."""
    nums: set[float] = set()

    def _add(v: float) -> None:
        if not math.isfinite(v):
            return
        nums.add(v)
        nums.add(abs(v))

    def _walk(obj: Any, key: str = "") -> None:
        if isinstance(obj, bool) or obj is None:
            return
        if isinstance(obj, (int, float)):
            val = float(obj)
            if not math.isfinite(val):
                return
            _add(val)
            if key in ("value", "median") or "ratio" in key:
                _add(val * 100.0)
                if val > 0:
                    _add((val - 1.0) * 100.0)
            if key == "percentile":
                _add(100.0 - val)
            return
        if isinstance(obj, Mapping):
            for k, v in obj.items():
                if k in ("facts", "start_utc", "end_utc"):
                    continue
                _walk(v, str(k))
            return
        if isinstance(obj, (list, tuple)):
            for item in obj:
                _walk(item, key)

    _walk(pack)
    return sorted(nums)


def _number_matches_pack(
    value: float,
    raw_num_str: str,
    unit: str,
    pack_nums: Sequence[float],
) -> bool:
    """Return True if a number cited in text matches a pack value within rounding."""
    decimals = len(raw_num_str.split(".", 1)[1]) if "." in raw_num_str else 0
    abs_tol = 0.55 * (10.0 ** (-decimals))
    candidates = [value, abs(value)]
    u = (unit or "").lower()
    if u == "万":
        candidates.extend([value * 10.0, value / 100.0])
    elif u == "亿":
        candidates.extend([value * 100.0])
    elif u == "k":
        candidates.extend([value / 10.0, value / 1000.0])
    elif u == "m":
        candidates.extend([value * 1000.0])

    for cand in candidates:
        tol = max(abs_tol, abs(cand) * 0.015)
        for p in pack_nums:
            if abs(p - cand) <= tol:
                return True
    return False


def _extract_unmatched_numbers(text: str, pack_nums: Sequence[float]) -> list[str]:
    cleaned = _TIMESTAMP_RE.sub(" ", text)
    cleaned = _STRUCTURAL_RE.sub(" ", cleaned)
    bad: list[str] = []
    for match in _NUMBER_TOKEN_RE.finditer(cleaned):
        num_str = match.group(1)
        unit = match.group(2) or ""
        try:
            val = float(num_str)
        except ValueError:
            continue
        if not _number_matches_pack(val, num_str, unit, pack_nums):
            bad.append(f"{num_str}{unit}")
    return bad


def _phase_has_liq(phase: Mapping[str, Any]) -> bool:
    return phase.get("short_liq_k") is not None or phase.get("long_liq_k") is not None


def _phase_has_book(phase: Mapping[str, Any]) -> bool:
    return (
        phase.get("bid_depth_10bps_k") is not None
        or phase.get("ask_depth_10bps_k") is not None
        or phase.get("obi_10bps_avg") is not None
    )


def _phase_has_tpos(phase: Mapping[str, Any]) -> bool:
    tp = phase.get("top_position_ls") or {}
    return any(tp.get(k) is not None for k in ("start", "end", "min", "max"))


def _phase_has_acc(phase: Mapping[str, Any]) -> bool:
    acc = phase.get("account_ls") or {}
    return any(acc.get(k) is not None for k in ("start", "end", "min", "max"))


def _lint_tags_against_pack(
    pack: Mapping[str, Any],
    tags: Mapping[str, Any],
) -> list[dict[str, str]]:
    """Deterministic tag sanity lint against OKX pack availability and metrics."""
    faults: list[dict[str, str]] = []
    agg = pack.get("aggregates") or {}
    s2t = agg.get("start_to_top") or {}
    t2l = agg.get("top_to_latest") or {}
    gaps = pack.get("data_gaps") or {}
    lc = pack.get("library_comparison") or {}
    win = pack.get("window") or {}
    pack_phases = list(pack.get("phases") or ())

    cycle_start_bj = str(win.get("cycle_start_bj") or "")
    cycle_top_bj = str(win.get("cycle_top_bj") or "")
    cycle_phases = [
        p
        for p in pack_phases
        if not cycle_start_bj or str(p.get("end_bj") or "") >= cycle_start_bj
    ] or pack_phases
    rising_phases = [
        p for p in cycle_phases if float((p.get("price") or {}).get("chg_pct") or 0) > 0
    ]
    top_phase = next(
        (
            p
            for p in pack_phases
            if cycle_top_bj
            and str(p.get("start_bj") or "")
            <= cycle_top_bj
            <= str(p.get("end_bj") or "")
        ),
        None,
    )

    s2t_has_liq = (
        bool(s2t["has_liq"])
        if "has_liq" in s2t
        else (s2t.get("short_liq_k") is not None)
    )
    s2t_has_book = (
        bool(s2t["has_book"]) if "has_book" in s2t else bool(gaps.get("has_book"))
    )
    t2l_has_liq = (
        bool(t2l["has_liq"])
        if "has_liq" in t2l
        else (t2l.get("long_liq_k") is not None)
    )

    rising_liq_phases = [p for p in rising_phases if _phase_has_liq(p)]
    rising_book_phases = [p for p in rising_phases if _phase_has_book(p)]
    rise_has_liq = s2t_has_liq or bool(rising_liq_phases)
    rise_has_book = s2t_has_book or bool(rising_book_phases)
    top_has_liq = (
        _phase_has_liq(top_phase) if top_phase is not None else False
    ) or s2t_has_liq

    rise_tags = tags.get("rise_driver") or []
    top_tags = tags.get("top_signal") or []
    fall_tags = tags.get("fall_driver") or []

    for t in ("short_squeeze", "hybrid_buy_squeeze"):
        if t not in rise_tags:
            continue
        if not rise_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.rise_driver",
                    "detail": f"上涨段无爆仓数据，禁止选用 {t}",
                }
            )
        elif t == "short_squeeze":
            shares: list[float] = []
            if s2t_has_liq and s2t.get("short_liq_vol_pct") is not None:
                shares.append(float(s2t["short_liq_vol_pct"]))
            elif not s2t_has_liq:
                shares.extend(
                    float(p["short_liq_vol_pct"])
                    for p in rising_liq_phases
                    if p.get("short_liq_vol_pct") is not None
                )
            best_share = max(shares) if shares else 0.0
            if best_share < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.rise_driver",
                        "detail": (
                            f"上涨段空头爆仓占成交仅 {best_share:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），禁止选用 {t}"
                        ),
                    }
                )

    if "thin_book_spike" in rise_tags and not rise_has_book:
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": "上涨段无盘口深度数据，禁止选用 thin_book_spike",
            }
        )

    s2t_delta = s2t.get("delta_sum_m")
    if (
        "active_chase_buy" in rise_tags
        and s2t_delta is not None
        and float(s2t_delta) <= 0.0
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": (
                    f"起涨→见顶主动净买 delta={s2t_delta}M <= 0，"
                    "禁止选用 active_chase_buy"
                ),
            }
        )

    if "short_capitulation" in top_tags:
        if not top_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.top_signal",
                    "detail": "见顶段无爆仓数据，禁止选用 short_capitulation",
                }
            )
        else:
            top_shares: list[float] = []
            if top_phase is not None and top_phase.get("short_liq_vol_pct") is not None:
                top_shares.append(float(top_phase["short_liq_vol_pct"]))
            if s2t_has_liq and s2t.get("short_liq_vol_pct") is not None:
                top_shares.append(float(s2t["short_liq_vol_pct"]))
            best_top = max(top_shares) if top_shares else 0.0
            if best_top < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.top_signal",
                        "detail": (
                            f"见顶段空头爆仓占成交仅 {best_top:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），"
                            "禁止选用 short_capitulation"
                        ),
                    }
                )

    if "long_crowding_exhaustion" in top_tags:
        max_fr = (lc.get("max_funding_pct") or {}).get("value")
        if max_fr is None or round(float(max_fr), 4) <= NEUTRAL_FUNDING_CLAMP_PCT:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.top_signal",
                    "detail": (
                        f"周期最高资金费率 {max_fr}% 未超过 OKX 中性基准 "
                        f"{NEUTRAL_FUNDING_CLAMP_PCT}%/8h，"
                        "禁止选用 long_crowding_exhaustion"
                    ),
                }
            )

    for t in ("long_liq_cascade", "squeeze_bounce_bleed"):
        if t not in fall_tags:
            continue
        if not t2l_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.fall_driver",
                    "detail": f"下跌段无爆仓数据，禁止选用 {t}",
                }
            )
        elif t == "long_liq_cascade":
            fall_share = (
                float(t2l["long_liq_vol_pct"])
                if t2l.get("long_liq_vol_pct") is not None
                else 0.0
            )
            if fall_share < MIN_LIQ_VOL_SHARE_PCT:
                faults.append(
                    {
                        "category": "tags_mismatch",
                        "location": "tags.fall_driver",
                        "detail": (
                            f"下跌段多头爆仓占成交仅 {fall_share:.2f}% "
                            f"（< {MIN_LIQ_VOL_SHARE_PCT:.0f}%），"
                            "禁止选用 long_liq_cascade"
                        ),
                    }
                )

    return faults


def _collect_text_entries(report: Mapping[str, Any]) -> list[tuple[str, str]]:
    text_entries: list[tuple[str, str]] = [("one_liner", str(report["one_liner"]))]
    rep_phases = report.get("phases")
    if isinstance(rep_phases, list):
        for p_rep in rep_phases:
            if not isinstance(p_rep, Mapping):
                continue
            pid = str(p_rep.get("id") or "?")
            for k in ("title", "narrative", "who_buys", "who_sells"):
                if p_rep.get(k):
                    text_entries.append((f"{pid}.{k}", str(p_rep[k])))
            for idx, ev in enumerate(p_rep.get("evidence") or ()):
                if isinstance(ev, Mapping) and ev.get("value"):
                    text_entries.append((f"{pid}.evidence[{idx}]", str(ev["value"])))
    for idx, anom in enumerate(report.get("anomalies") or ()):
        if isinstance(anom, Mapping):
            if anom.get("metric"):
                text_entries.append((f"anomalies[{idx}].metric", str(anom["metric"])))
            if anom.get("summary"):
                text_entries.append((f"anomalies[{idx}]", str(anom["summary"])))
    for idx, w in enumerate(report.get("watch") or ()):
        if w:
            text_entries.append((f"watch[{idx}]", str(w)))
    for idx, h in enumerate(report.get("hypotheses") or ()):
        if h:
            text_entries.append((f"hypotheses[{idx}]", str(h)))
    return text_entries


def lint_report(
    pack: Mapping[str, Any],
    report: Any,
) -> list[dict[str, str]]:
    """Deterministic code-lint checks for OKX v3 reports before lead audit."""
    faults: list[dict[str, str]] = []
    if not isinstance(report, Mapping):
        return [
            {
                "category": "other",
                "location": "report",
                "detail": "报告输出不是 JSON 对象",
            }
        ]

    required = (
        "one_liner",
        "phases",
        "anomalies",
        "tags",
        "hypotheses",
        "watch",
        "data_gaps_note",
    )
    for field in required:
        if field not in report:
            faults.append(
                {
                    "category": "other",
                    "location": field,
                    "detail": f"缺少必填字段 {field}",
                }
            )
    if faults:
        return faults

    if not isinstance(report["one_liner"], str) or not report["one_liner"].strip():
        faults.append(
            {
                "category": "other",
                "location": "one_liner",
                "detail": "one_liner 不能为空",
            }
        )

    pack_phases = list(pack.get("phases") or [])
    rep_phases = report.get("phases")
    if not isinstance(rep_phases, list) or len(rep_phases) != len(pack_phases):
        rep_cnt = len(rep_phases) if isinstance(rep_phases, list) else 0
        faults.append(
            {
                "category": "number_mismatch",
                "location": "phases",
                "detail": (
                    f"阶段数量不一致：数据包有 {len(pack_phases)} 段，"
                    f"报告有 {rep_cnt} 段"
                ),
            }
        )
    else:
        for p_pack, p_rep in zip(pack_phases, rep_phases, strict=True):
            if not isinstance(p_rep, Mapping):
                faults.append(
                    {
                        "category": "other",
                        "location": str(p_pack["id"]),
                        "detail": "阶段项不是对象",
                    }
                )
                continue
            if (
                p_rep.get("id") != p_pack["id"]
                or p_rep.get("start_bj") != p_pack["start_bj"]
                or p_rep.get("end_bj") != p_pack["end_bj"]
            ):
                faults.append(
                    {
                        "category": "number_mismatch",
                        "location": str(p_pack["id"]),
                        "detail": (
                            f"阶段边界不匹配：应为 {p_pack['id']} "
                            f"{p_pack['start_bj']}→{p_pack['end_bj']}，"
                            f"实际为 {p_rep.get('id')} "
                            f"{p_rep.get('start_bj')}→{p_rep.get('end_bj')}"
                        ),
                    }
                )

    tags = report.get("tags")
    if not isinstance(tags, Mapping):
        faults.append(
            {"category": "other", "location": "tags", "detail": "tags 必须是对象"}
        )
    else:
        for field, allowed in (
            ("rise_driver", RISE_DRIVER_TAGS),
            ("top_signal", TOP_SIGNAL_TAGS),
            ("fall_driver", FALL_DRIVER_TAGS),
        ):
            vals = tags.get(field)
            if not isinstance(vals, list):
                faults.append(
                    {
                        "category": "other",
                        "location": f"tags.{field}",
                        "detail": f"{field} 必须是数组",
                    }
                )
                continue
            if len(vals) > 2:
                faults.append(
                    {
                        "category": "other",
                        "location": f"tags.{field}",
                        "detail": f"{field} 最多选 2 个标签（实际 {len(vals)} 个）",
                    }
                )
            for t in vals:
                if t not in allowed:
                    faults.append(
                        {
                            "category": "other",
                            "location": f"tags.{field}",
                            "detail": f"无效标签 {t!r}",
                        }
                    )
        cp = tags.get("crowd_pattern")
        if cp not in CROWD_PATTERN_TAGS:
            faults.append(
                {
                    "category": "other",
                    "location": "tags.crowd_pattern",
                    "detail": f"无效 crowd_pattern 标签 {cp!r}",
                }
            )
        faults.extend(_lint_tags_against_pack(pack, tags))

    # OKX data quality & gap disclosures
    dq = set(pack.get("data_quality") or ())
    gaps_note = str(report.get("data_gaps_note") or "")
    has_liq_gap = "no_liq" in dq or any(x.startswith("no_liq_before:") for x in dq)
    has_book_gap = "no_book" in dq or any(x.startswith("no_book_before:") for x in dq)
    has_acc_gap = "no_account_ls" in dq or any(
        x.startswith("no_account_ls_before:") for x in dq
    )
    has_tpos_gap = "no_top_position_ls" in dq or any(
        x.startswith("no_top_position_ls_before:") for x in dq
    )

    if has_liq_gap and "爆仓" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记爆仓缺失，但 data_gaps_note 未披露爆仓数据缺失",
            }
        )
    if "liq_lower_bound_strong" in dq and not (
        "爆仓" in gaps_note
        and any(tok in gaps_note for tok in ("下限", "延迟", "12-06", "强下限"))
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": (
                    "数据包标记 liq_lower_bound_strong，"
                    "但 data_gaps_note 未披露 12-06 前爆仓延迟/强下限"
                ),
            }
        )
    if has_book_gap and "盘口" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记盘口缺失，但 data_gaps_note 未披露盘口缺失",
            }
        )
    if "book_low_base" in dq and not any(
        tok in gaps_note for tok in ("LOW_BASE", "1,000", "1000", "基数")
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": (
                    "数据包标记 book_low_base，"
                    "但 data_gaps_note 未披露盘口低基数（LOW_BASE / <$1,000）"
                ),
            }
        )
    if (
        has_acc_gap
        and "账户多空" not in gaps_note
        and "account_ls" not in gaps_note.lower()
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记账户多空比缺失，但 data_gaps_note 未披露",
            }
        )
    if (
        has_tpos_gap
        and "大户持仓" not in gaps_note
        and "top_position" not in gaps_note.lower()
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记大户持仓比缺失，但 data_gaps_note 未披露",
            }
        )
    if (
        "no_tacc" in dq
        and "大户账户" not in gaps_note
        and "top_account" not in gaps_note.lower()
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记 no_tacc，但 data_gaps_note 未披露大户账户比",
            }
        )
    if "hourly_only" in dq and "小时" not in gaps_note:
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记 hourly_only，但 data_gaps_note 未披露仅小时线",
            }
        )

    text_entries = _collect_text_entries(report)
    all_meta_entries = [*text_entries, ("data_gaps_note", gaps_note)]
    for loc, txt in all_meta_entries:
        for meta_phrase in _META_TALK_PHRASES:
            if meta_phrase in txt:
                faults.append(
                    {
                        "category": "other",
                        "location": loc,
                        "detail": f"正文不得泄露审稿过程（包含「{meta_phrase}」）",
                    }
                )

    pack_nums = _collect_pack_numbers(pack)
    pack_by_id = {str(p["id"]): p for p in pack_phases}
    gaps = pack.get("data_gaps") or {}
    is_light = pack.get("mode") == "light"
    cycle_has_liq = (not is_light) and bool(gaps.get("has_liq"))
    cycle_has_book = (not is_light) and bool(gaps.get("has_book"))
    cycle_has_tpos = bool(gaps.get("has_top_position_ls"))
    cycle_has_acc = bool(gaps.get("has_account_ls"))

    for loc, txt in text_entries:
        for phrase, cat in _FORBIDDEN_PHRASES:
            if phrase in txt:
                faults.append(
                    {
                        "category": cat,
                        "location": loc,
                        "detail": f"包含禁用表述「{phrase}」",
                    }
                )
        if not loc.startswith("hypotheses"):
            for spot_phrase in _SPOT_OVERCLAIM_PHRASES:
                if spot_phrase in txt:
                    faults.append(
                        {
                            "category": "spot_overclaim",
                            "location": loc,
                            "detail": (
                                f"无现货数据，正文禁止断定「{spot_phrase}」"
                                "（只可在 hypotheses 标注假设）"
                            ),
                        }
                    )
            phase_id = loc.split(".", 1)[0]
            p_pack = pack_by_id.get(phase_id)
            loc_has_liq = (not is_light) and (
                _phase_has_liq(p_pack) if p_pack is not None else cycle_has_liq
            )
            loc_has_book = (not is_light) and (
                _phase_has_book(p_pack) if p_pack is not None else cycle_has_book
            )
            loc_has_tpos = (
                _phase_has_tpos(p_pack) if p_pack is not None else cycle_has_tpos
            )
            loc_has_acc = (
                _phase_has_acc(p_pack) if p_pack is not None else cycle_has_acc
            )
            if not loc_has_liq and _LIQ_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "liq_overclaim",
                        "location": loc,
                        "detail": "该阶段无爆仓数据，不得引用爆仓数值",
                    }
                )
            if not loc_has_book and _BOOK_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "book_overclaim",
                        "location": loc,
                        "detail": "该阶段无盘口深度数据，不得引用盘口深度数值",
                    }
                )
            if (
                p_pack is not None
                and p_pack.get("book_depth_low_base")
                and _BOOK_DEPTH_CHG_PCT_RE.search(txt)
            ):
                faults.append(
                    {
                        "category": "book_overclaim",
                        "location": loc,
                        "detail": (
                            "该阶段盘口基数 < $1,000（LOW_BASE），不得引用深度变化%"
                        ),
                    }
                )
            if not loc_has_tpos and _TPOS_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            "该阶段无大户持仓比数据，不得编造或引用大户持仓比数值"
                        ),
                    }
                )
            if not loc_has_acc and _ACC_NUM_RE.search(txt):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            "该阶段无账户多空比数据，不得编造或引用账户多空比数值"
                        ),
                    }
                )
            if not loc.endswith(".metric"):
                unmatched = _extract_unmatched_numbers(txt, pack_nums)
                if unmatched:
                    faults.append(
                        {
                            "category": "number_mismatch",
                            "location": loc,
                            "detail": (
                                "以下数字未在数据包中找到对应值："
                                + ", ".join(unmatched[:6])
                            ),
                        }
                    )

    return faults


def collect_lint_warnings(
    pack: Mapping[str, Any],
    report: Mapping[str, Any] | None,
) -> list[str]:
    """Return soft audit cues for the lead Claude without blocking lint pass."""
    if not isinstance(report, Mapping):
        return []
    warnings: list[str] = []
    entries = _collect_text_entries(report)
    combined = "\n".join(txt for _, txt in entries)

    for phrase in _BOILERPLATE_WARNING_PHRASES:
        locs = [loc for loc, txt in entries if phrase in txt]
        if locs:
            warnings.append(
                f"套话核查：出现「{phrase}」（{', '.join(locs[:3])}），"
                "请确认该段数字是否确能支撑"
            )

    win = pack.get("window") or {}
    if win.get("cycle_high_exceeds_top") and win.get("cycle_max_high") is not None:
        max_hi_s = str(win["cycle_max_high"])
        if max_hi_s not in combined:
            warnings.append(
                f"遗漏插针高点：周期内最高小时价 {max_hi_s} "
                f"（{win.get('cycle_max_high_at')}）高于记录顶价但正文未提及"
            )

    swings = (pack.get("major_events") or {}).get("oi_coin_swings_gt10pct") or []
    if swings:
        top_swing = swings[0]
        at_bj = str(top_swing.get("at_bj") or "")
        chg_s = str(abs(float(top_swing.get("chg_pct") or 0)))
        if at_bj and at_bj not in combined and chg_s not in combined:
            warnings.append(
                f"遗漏关键事件：最大单小时持仓(币)变动 "
                f"{at_bj} ({top_swing.get('chg_pct'):+.1f}%) 未在正文提及"
            )

    for ph in report.get("phases") or ():
        if isinstance(ph, Mapping):
            nar = str(ph.get("narrative") or "")
            if len(nar) > 350:
                warnings.append(
                    f"篇幅偏长：{ph.get('id')} 正文 {len(nar)} 字，"
                    "建议保持交易笔记简洁"
                )
    return warnings


def _format_phase_price_cell(phase_pack: Mapping[str, Any]) -> str:
    px = phase_pack["price"]
    base = f"{px['start']}→{px['end']}（{px['chg_pct']:+.1f}%）"
    return f"{base}，高 {px['high']} / 低 {px['low']}"


def _format_phase_oi_cell(phase_pack: Mapping[str, Any]) -> str:
    oi = phase_pack["oi_coin"]
    unit = oi.get("unit") or ""
    if oi.get("start") is None or oi.get("end") is None:
        return "无"
    chg = f"，{oi['chg_pct']:+.1f}%" if oi.get("chg_pct") is not None else ""
    return f"{oi['start']}→{oi['end']}{unit}{chg}"


def render_report_markdown(
    pack: Mapping[str, Any],
    report: Mapping[str, Any],
) -> str:
    """Render structured OKX report JSON + pack summaries into clean Markdown."""
    mode_tag = " · 轻量模式" if pack.get("mode") == "light" else ""
    lines: list[str] = [
        f"# {pack['coin']} 周期深度报告 · 周期 {pack['cycle_id']} · 已结束{mode_tag}",
        "时间均为北京时间（UTC+8）。数字全部由程序从 OKX 1 分钟/小时特征算出；"
        "持仓量一律按「币的个数」（oi_coin = oi_usd ÷ 价格）计，不用美元金额。",
    ]

    lines.extend(["", "## 一句话", str(report.get("one_liner") or "").strip()])

    pack_by_id = {p["id"]: p for p in pack.get("phases") or ()}
    lines.extend(
        [
            "",
            "## 逐段走势（时间连续，不跳段）",
            "| 阶段 | 时间 | 价格 | 持仓（币） | 谁在买、谁在卖 |",
            "|---|---|---|---|---|",
        ]
    )
    for ph in report.get("phases") or ():
        pid = ph.get("id")
        p_pack = pack_by_id.get(pid)
        px_cell = _format_phase_price_cell(p_pack) if p_pack else "—"
        oi_cell = _format_phase_oi_cell(p_pack) if p_pack else "—"
        time_cell = f"{ph.get('start_bj', '')}–{ph.get('end_bj', '')}"
        title_cell = f"{pid} {ph.get('title', '')}".strip()
        body_parts = [str(ph.get("narrative") or "").strip()]
        who_b = str(ph.get("who_buys") or "").strip()
        who_s = str(ph.get("who_sells") or "").strip()
        if who_b:
            body_parts.append(f"买方：{who_b}")
        if who_s:
            body_parts.append(f"卖方：{who_s}")
        body_cell = " ".join(part for part in body_parts if part).replace("|", "｜")
        lines.append(
            f"| {title_cell} | {time_cell} | {px_cell} | {oi_cell} | {body_cell} |"
        )

    reviewed_n = (pack.get("library_comparison") or {}).get("reviewed_count", 0)
    lines.extend(["", f"## 和特征库 {reviewed_n} 个已审核周期比，哪里反常"])
    anomalies = report.get("anomalies") or []
    if anomalies:
        for item in anomalies:
            lines.append(f"- **{item.get('metric', '')}**：{item.get('summary', '')}")
    else:
        lines.append("- 各项主要指标均处于特征库常见区间，无明显极端偏离。")

    tags = report.get("tags") or {}
    lines.extend(["", "## 原因标签"])
    for key, label in (
        ("rise_driver", "上涨"),
        ("top_signal", "见顶"),
        ("fall_driver", "下跌"),
    ):
        vals = tags.get(key) or []
        zh = "、".join(TAG_LABELS_ZH.get(v, v) for v in vals) if vals else "—"
        lines.append(f"- {label}：{zh}")
    cp = tags.get("crowd_pattern")
    lines.append(f"- 人群：{TAG_LABELS_ZH.get(cp, cp or '—')}")

    hyps = report.get("hypotheses") or []
    if hyps:
        lines.extend(["", "## 推测（数据证明不了）"])
        for h in hyps:
            lines.append(f"- {h}")

    watch = report.get("watch") or []
    if watch:
        lines.extend(["", "## 现在状态"])
        for w in watch:
            lines.append(f"- {w}")

    gaps_note = str(report.get("data_gaps_note") or "").strip() or "无"
    lines.extend(["", "## 数据缺口", gaps_note])

    return "\n".join(lines) + "\n"


def build_writer_prompt(
    pack: Mapping[str, Any],
    *,
    prior_faults: Sequence[Mapping[str, Any]] = (),
    lead_note: str | None = None,
) -> str:
    """Build user prompt for advisor report writer (initial, lint-retry, or rewrite)."""
    sections = [format_pack_for_prompt(pack)]
    if lead_note:
        clean = sanitize_lead_note(lead_note)
        if clean:
            sections.append(
                "## 领队审核修改意见"
                "（必须逐条落实，但正文与数据缺口不得提及改稿过程）\n"
                + clean
            )
    if prior_faults:
        fault_lines = [
            "## 代码校验未通过的问题（请逐条修正，正文不得提及校验过程）"
        ]
        for flt in prior_faults:
            fault_lines.append(
                f"- [{flt.get('category', 'other')}] {flt.get('location', '')}："
                f"{flt.get('detail', '')}"
            )
        sections.append("\n".join(fault_lines))
    return "\n\n".join(sections)


# ---------------------------------------------------------------------------
# Schema-qualified SQL (okxlib.* only; zero writes to public.*)
# ---------------------------------------------------------------------------

ELIGIBLE_CYCLE_WHERE = """
c.direction = 'up'
AND c.status = 'complete'
AND c.end_at IS NOT NULL
AND coalesce(c.end_reason, '') <> 'unverified'
AND EXISTS (
    SELECT 1 FROM okxlib.library_cycle_reviews rev
    WHERE rev.cycle_id = c.id
      AND rev.applied IS TRUE
      AND (
          rev.verdict IN ('keep', 'adjust')
          OR (
              rev.verdict = 'merge_next'
              AND (rev.new_bounds->>'end_at') IS NOT NULL
          )
      )
)
"""

BOUNDS_DRIFT_EXPR = """
(
    r.id IS NOT NULL
    AND (
        (r.last_cycle_start_at IS NOT NULL
         AND r.last_cycle_start_at IS DISTINCT FROM c.start_at)
        OR (r.last_cycle_extreme_at IS NOT NULL
            AND r.last_cycle_extreme_at IS DISTINCT FROM c.extreme_at)
        OR (r.last_cycle_end_at IS NOT NULL
            AND r.last_cycle_end_at IS DISTINCT FROM c.end_at)
        OR (r.last_cycle_status IS NOT NULL
            AND r.last_cycle_status IS DISTINCT FROM c.status)
    )
)
"""

ELIGIBLE_EXPORT_SQL = f"""
SELECT
    c.*,
    r.id AS report_id,
    r.version AS report_version,
    r.status AS report_status,
    r.pack AS report_pack,
    r.audit AS report_audit,
    r.lead_note AS report_lead_note,
    r.attempts AS report_attempts,
    r.rewrite_count AS report_rewrite_count,
    r.claimed_until AS report_claimed_until,
    {BOUNDS_DRIFT_EXPR} AS bounds_drifted,
    (r.lead_note IS NOT NULL AND btrim(r.lead_note) <> '') AS has_lead_note,
    (coalesce(r.attempts, 0) > 0) AS is_lint_retry,
    (c.start_at >= $4::timestamptz) AS is_rich_era
FROM okxlib.library_cycles c
LEFT JOIN okxlib.library_cycle_reports r ON r.cycle_id = c.id
WHERE {ELIGIBLE_CYCLE_WHERE}
  AND ($2::bigint[] IS NULL OR c.id = ANY($2::bigint[]))
  AND (
      r.id IS NULL
      OR r.status = 'pending'
      OR (
          r.status = 'running'
          AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
      )
      OR (
          {BOUNDS_DRIFT_EXPR}
          AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
      )
  )
  AND (
      r.next_at IS NULL
      OR r.next_at <= $1::timestamptz
      OR {BOUNDS_DRIFT_EXPR}
  )
ORDER BY
    has_lead_note DESC,
    is_lint_retry DESC,
    is_rich_era DESC,
    c.trigger_at DESC,
    c.id DESC
LIMIT $3
"""

LIST_WRITTEN_SQL = """
SELECT
    r.cycle_id,
    c.symbol,
    c.start_at,
    coalesce(c.top_at, c.extreme_at) AS top_at,
    c.end_at,
    c.rise_pct,
    c.fall_pct,
    r.markdown,
    r.pack,
    r.report,
    r.audit,
    r.writer_model,
    r.rewrite_count,
    r.updated_at
FROM okxlib.library_cycle_reports r
JOIN okxlib.library_cycles c ON c.id = r.cycle_id
WHERE r.status = 'written'
  AND ($1::bigint[] IS NULL OR r.cycle_id = ANY($1::bigint[]))
ORDER BY r.updated_at ASC, r.id ASC
"""

STATUS_SUMMARY_SQL = f"""
WITH status_counts AS (
    SELECT status, count(*)::int AS cnt
    FROM okxlib.library_cycle_reports
    GROUP BY status
),
claims AS (
    SELECT
        count(*) FILTER (
            WHERE status = 'running' AND claimed_until > $1::timestamptz
        )::int AS active_claims,
        count(*) FILTER (
            WHERE status = 'running'
              AND (claimed_until IS NULL OR claimed_until <= $1::timestamptz)
        )::int AS expired_claims
    FROM okxlib.library_cycle_reports
),
eligible AS (
    SELECT
        count(*)::int AS eligible_total,
        count(*) FILTER (
            WHERE r.id IS NULL
               OR r.status = 'pending'
               OR (
                   r.status = 'running'
                   AND (r.claimed_until IS NULL OR r.claimed_until <= $1::timestamptz)
               )
               OR {BOUNDS_DRIFT_EXPR}
        )::int AS eligible_backlog
    FROM okxlib.library_cycles c
    LEFT JOIN okxlib.library_cycle_reports r ON r.cycle_id = c.id
    WHERE {ELIGIBLE_CYCLE_WHERE}
)
SELECT
    (SELECT coalesce(jsonb_object_agg(status, cnt), '{{}}'::jsonb)
     FROM status_counts) AS counts,
    (SELECT eligible_total FROM eligible) AS eligible_total,
    (SELECT eligible_backlog FROM eligible) AS eligible_backlog,
    (SELECT active_claims FROM claims) AS active_claims,
    (SELECT expired_claims FROM claims) AS expired_claims
"""


async def export_report_tasks(
    db: Any,
    limit: int,
    *,
    cycle_ids: Sequence[int] | None = None,
    lease_minutes: float | None = None,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Claim up to N eligible okxlib cycles and return export task payloads."""
    if limit <= 0:
        return []
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    lease_dur = (
        timedelta(minutes=float(lease_minutes))
        if lease_minutes is not None
        else CLAIM_LEASE_DURATION
    )
    if lease_dur <= timedelta(0):
        raise ValueError("lease_minutes must be positive")
    lease_until = now_utc + lease_dur
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    exported: list[dict[str, Any]] = []

    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                ELIGIBLE_EXPORT_SQL,
                now_utc,
                target_ids,
                int(limit),
                OKX_TOP_POS_LS_START,
            )
            for row in rows:
                cycle = dict(row)
                cid = int(cycle["id"])
                bounds_drifted = bool(row["bounds_drifted"])
                stored_pack = _decode_json(row["report_pack"])
                can_reuse_pack = (
                    not bounds_drifted
                    and isinstance(stored_pack, Mapping)
                    and stored_pack.get("pack_version") == PACK_VERSION
                    and bool(stored_pack.get("phases"))
                )
                if can_reuse_pack:
                    pack = dict(stored_pack)
                else:
                    pack = await build_okx_report_pack(conn, cycle, now=now_utc)

                prior_audit = (
                    {} if bounds_drifted else (_decode_json(row["report_audit"]) or {})
                )
                prior_faults = (
                    list(prior_audit.get("faults") or ())
                    if prior_audit.get("stage") == "code_lint"
                    and prior_audit.get("verdict") == "fail"
                    else []
                )
                lead_note = (
                    None
                    if bounds_drifted
                    else (
                        str(row["report_lead_note"]).strip()
                        if row["report_lead_note"]
                        else None
                    )
                )

                new_version = int(row["report_version"] or 1)
                if bounds_drifted:
                    new_version += 1

                task_id = f"okxrep-{cid}-{uuid4().hex[:12]}"

                await conn.execute(
                    """
                    INSERT INTO okxlib.library_cycle_reports (
                        cycle_id, version, status, mode, task_id, pack,
                        prompt_version, attempts, rewrite_count, claimed_until,
                        next_at, last_cycle_start_at, last_cycle_extreme_at,
                        last_cycle_end_at, last_cycle_extreme_price,
                        last_cycle_low_price, last_cycle_status, updated_at
                    ) VALUES (
                        $1, $2, 'running', $3, $4, $5::jsonb,
                        $6, 0, 0, $7,
                        $8, $9, $10,
                        $11, $12,
                        $13, $14, $8
                    )
                    ON CONFLICT (cycle_id) DO UPDATE
                    SET version = EXCLUDED.version,
                        status = 'running',
                        mode = EXCLUDED.mode,
                        task_id = EXCLUDED.task_id,
                        pack = EXCLUDED.pack,
                        prompt_version = EXCLUDED.prompt_version,
                        attempts = CASE
                            WHEN $15::boolean THEN 0
                            ELSE okxlib.library_cycle_reports.attempts
                        END,
                        rewrite_count = CASE
                            WHEN $15::boolean THEN 0
                            ELSE okxlib.library_cycle_reports.rewrite_count
                        END,
                        audit = CASE
                            WHEN $15::boolean THEN NULL
                            ELSE okxlib.library_cycle_reports.audit
                        END,
                        lead_note = CASE
                            WHEN $15::boolean THEN NULL
                            ELSE okxlib.library_cycle_reports.lead_note
                        END,
                        claimed_until = EXCLUDED.claimed_until,
                        last_cycle_start_at = EXCLUDED.last_cycle_start_at,
                        last_cycle_extreme_at = EXCLUDED.last_cycle_extreme_at,
                        last_cycle_end_at = EXCLUDED.last_cycle_end_at,
                        last_cycle_extreme_price = EXCLUDED.last_cycle_extreme_price,
                        last_cycle_low_price = EXCLUDED.last_cycle_low_price,
                        last_cycle_status = EXCLUDED.last_cycle_status,
                        updated_at = EXCLUDED.updated_at
                    """,
                    cid,
                    new_version,
                    pack["mode"],
                    task_id,
                    json.dumps(pack, allow_nan=False),
                    REPORT_PROMPT_VERSION,
                    lease_until,
                    now_utc,
                    _as_utc(cycle["start_at"]),
                    _as_utc(cycle.get("extreme_at") or cycle["top_at"]),
                    _as_utc(cycle["end_at"]),
                    (
                        float(cycle["extreme_price"])
                        if cycle.get("extreme_price") is not None
                        else None
                    ),
                    (
                        float(cycle["low_price"])
                        if cycle.get("low_price") is not None
                        else None
                    ),
                    str(cycle["status"]),
                    bounds_drifted,
                )

                exported.append(
                    {
                        "cycle_id": cid,
                        "symbol": str(cycle["symbol"]),
                        "task_id": task_id,
                        "prompt_version": REPORT_PROMPT_VERSION,
                        "system_prompt": WRITER_SYSTEM_PROMPT,
                        "user_prompt": build_writer_prompt(
                            pack,
                            prior_faults=prior_faults,
                            lead_note=lead_note,
                        ),
                        "json_schema": REPORT_WRITER_JSON_SCHEMA,
                    }
                )
    return exported


async def apply_report_responses(
    db: Any,
    items: Sequence[Mapping[str, Any]],
    *,
    now: datetime | None = None,
    default_model: str = DEFAULT_WRITER_MODEL,
) -> dict[str, Any]:
    """Validate advisor JSON responses via code lint and persist status transitions."""
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    processed = 0
    written = 0
    skipped = 0
    lint_failed: list[dict[str, Any]] = []

    for item in items:
        processed += 1
        cycle_id = int(item["cycle_id"])
        item_task_id = item.get("task_id")
        item_model = str(item.get("model") or default_model)
        resp = item.get("response")

        async with _acquire(db) as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                row = await conn.fetchrow(
                    "SELECT * FROM okxlib.library_cycle_reports "
                    "WHERE cycle_id = $1 FOR UPDATE",
                    cycle_id,
                )
                if row is None or row["status"] != "running":
                    skipped += 1
                    continue

                stored_task_id = row["task_id"]
                if stored_task_id and str(item_task_id or "") != str(stored_task_id):
                    skipped += 1
                    continue

                pack = _decode_json(row["pack"]) or {}
                attempts = int(row["attempts"] or 0)
                faults = lint_report(pack, resp)

                if faults:
                    next_attempts = attempts + 1
                    new_status = (
                        "failed"
                        if next_attempts >= MAX_REPORT_ATTEMPTS
                        else "pending"
                    )
                    audit_obj = {
                        "stage": "code_lint",
                        "verdict": "fail",
                        "faults": faults,
                        "warnings": [],
                        "summary": f"代码校验发现 {len(faults)} 处问题",
                    }
                    await conn.execute(
                        "UPDATE okxlib.library_cycle_reports "
                        "SET status = $2, attempts = $3, claimed_until = NULL, "
                        "    task_id = NULL, next_at = $4, audit = $5::jsonb, "
                        "    writer_model = $6, updated_at = $4 "
                        "WHERE id = $1",
                        row["id"],
                        new_status,
                        next_attempts,
                        now_utc,
                        json.dumps(audit_obj, ensure_ascii=False),
                        item_model,
                    )
                    lint_failed.append(
                        {
                            "cycle_id": cycle_id,
                            "errors": [
                                f"[{e['category']}] {e['location']}: {e['detail']}"
                                for e in faults
                            ],
                        }
                    )
                else:
                    warnings = collect_lint_warnings(pack, resp)
                    md = render_report_markdown(pack, resp)
                    audit_obj = {
                        "stage": "code_lint",
                        "verdict": "pass",
                        "faults": [],
                        "warnings": warnings,
                        "summary": "代码校验通过，等待领队审核",
                    }
                    await conn.execute(
                        "UPDATE okxlib.library_cycle_reports "
                        "SET status = 'written', report = $2::jsonb, "
                        "    markdown = $3, audit = $4::jsonb, "
                        "    writer_model = $5, claimed_until = NULL, "
                        "    task_id = NULL, attempts = 0, updated_at = $6 "
                        "WHERE id = $1",
                        row["id"],
                        json.dumps(resp, ensure_ascii=False),
                        md,
                        json.dumps(audit_obj, ensure_ascii=False),
                        item_model,
                        now_utc,
                    )
                    written += 1

    return {
        "processed": processed,
        "written": written,
        "lint_failed": lint_failed,
        "skipped": skipped,
    }


async def list_written_reports(
    db: Any,
    *,
    cycle_ids: Sequence[int] | None = None,
) -> list[dict[str, Any]]:
    """Return all ``written`` reports awaiting lead audit."""
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    async with _acquire(db) as conn:
        rows = await conn.fetch(LIST_WRITTEN_SQL, target_ids)

    items: list[dict[str, Any]] = []
    for r in rows:
        audit = _decode_json(r["audit"]) or {}
        warnings = audit.get("warnings")
        if not isinstance(warnings, list):
            pack = _decode_json(r["pack"]) or {}
            rep = _decode_json(r["report"])
            warnings = collect_lint_warnings(pack, rep)
        start_at = r["start_at"]
        top_at = r["top_at"]
        end_at = r["end_at"]
        items.append(
            {
                "cycle_id": int(r["cycle_id"]),
                "symbol": str(r["symbol"]),
                "start": fmt_bj(start_at) if start_at else None,
                "top": fmt_bj(top_at) if top_at else None,
                "end": fmt_bj(end_at) if end_at else None,
                "start_at": _iso(start_at),
                "top_at": _iso(top_at),
                "end_at": _iso(end_at),
                "rise_pct": (
                    round(float(r["rise_pct"]), 2)
                    if r["rise_pct"] is not None
                    else None
                ),
                "fall_pct": (
                    round(float(r["fall_pct"]), 2)
                    if r["fall_pct"] is not None
                    else None
                ),
                "markdown": str(r["markdown"] or ""),
                "lint_warnings": list(warnings),
                "writer_model": r["writer_model"],
                "rewrite_count": int(r["rewrite_count"] or 0),
                "updated_at": _iso(r["updated_at"]),
            }
        )
    return items


async def approve_reports(
    db: Any,
    cycle_ids: Sequence[int],
    *,
    auditor_model: str = LEAD_AUDITOR_MODEL,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Lead-approve ``written`` reports into ``passed`` status."""
    ids = [int(cid) for cid in cycle_ids]
    if not ids:
        return {"approved": [], "skipped": []}
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    approved_iso = now_utc.isoformat()
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                """
                UPDATE okxlib.library_cycle_reports
                SET status = 'passed',
                    auditor_model = $2,
                    claimed_until = NULL,
                    task_id = NULL,
                    lead_note = NULL,
                    audit = coalesce(audit, '{}'::jsonb) || jsonb_build_object(
                        'lead_verdict', 'pass',
                        'approved_at', $3::text
                    ),
                    updated_at = $4
                WHERE cycle_id = ANY($1::bigint[])
                  AND status = 'written'
                RETURNING cycle_id
                """,
                ids,
                auditor_model,
                approved_iso,
                now_utc,
            )
    approved_set = {int(r["cycle_id"]) for r in rows}
    return {
        "approved": [cid for cid in ids if cid in approved_set],
        "skipped": [cid for cid in ids if cid not in approved_set],
    }


async def flag_reports(
    db: Any,
    cycle_ids: Sequence[int],
    note: str,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Flag reports back to ``pending`` with ``rewrite_count + 1`` and lead note."""
    ids = [int(cid) for cid in cycle_ids]
    clean_note = sanitize_lead_note(note)
    if not clean_note:
        raise ValueError("--note is required and must be non-empty")
    if not ids:
        return {"flagged": [], "skipped": [], "note": clean_note}
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    flagged_iso = now_utc.isoformat()
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                """
                UPDATE okxlib.library_cycle_reports
                SET status = 'pending',
                    rewrite_count = rewrite_count + 1,
                    attempts = 0,
                    lead_note = $2,
                    claimed_until = NULL,
                    task_id = NULL,
                    next_at = $3,
                    audit = coalesce(audit, '{}'::jsonb) || jsonb_build_object(
                        'lead_verdict', 'flag',
                        'lead_note', $2::text,
                        'flagged_at', $4::text
                    ),
                    updated_at = $3
                WHERE cycle_id = ANY($1::bigint[])
                RETURNING cycle_id
                """,
                ids,
                clean_note,
                now_utc,
                flagged_iso,
            )
    flagged_set = {int(r["cycle_id"]) for r in rows}
    return {
        "flagged": [cid for cid in ids if cid in flagged_set],
        "skipped": [cid for cid in ids if cid not in flagged_set],
        "note": clean_note,
    }


async def release_report_claims(
    db: Any,
    cycle_ids: Sequence[int] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Release running/claimed okxlib report rows back to ``pending`` safely."""
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                """
                UPDATE okxlib.library_cycle_reports
                SET status = CASE
                        WHEN status = 'running' THEN 'pending'
                        ELSE status
                    END,
                    claimed_until = NULL,
                    task_id = NULL,
                    updated_at = $2
                WHERE ($1::bigint[] IS NULL OR cycle_id = ANY($1::bigint[]))
                  AND (status = 'running' OR claimed_until IS NOT NULL)
                RETURNING cycle_id, status
                """,
                target_ids,
                now_utc,
            )
    released = [int(r["cycle_id"]) for r in rows]
    return {"released": len(released), "cycle_ids": released}


async def get_report_status(
    db: Any,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Return report status counts and eligible backlog summary."""
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    async with _acquire(db) as conn:
        row = await conn.fetchrow(STATUS_SUMMARY_SQL, now_utc)
    raw_counts = _decode_json(row["counts"]) if row else {}
    counts = {st: int((raw_counts or {}).get(st, 0)) for st in VALID_STATUSES}
    return {
        "counts": counts,
        "eligible_total": int(row["eligible_total"] or 0) if row else 0,
        "eligible_backlog": int(row["eligible_backlog"] or 0) if row else 0,
        "active_claims": int(row["active_claims"] or 0) if row else 0,
        "expired_claims": int(row["expired_claims"] or 0) if row else 0,
    }


def parse_cycle_ids(raw: str | None) -> list[int] | None:
    if raw is None:
        return None
    ids: list[int] = []
    seen: set[int] = set()
    for part in raw.split(","):
        s = part.strip()
        if not s:
            continue
        cid = int(s)
        if cid <= 0:
            raise ValueError(f"cycle id must be positive: {cid}")
        if cid not in seen:
            seen.add(cid)
            ids.append(cid)
    if not ids:
        raise ValueError("at least one cycle id is required")
    return ids


def _parse_responses_payload(raw_text: str) -> list[dict[str, Any]]:
    text = raw_text.strip()
    if not text:
        return []
    parsed = json.loads(text)
    if isinstance(parsed, list):
        return [dict(item) for item in parsed]
    if isinstance(parsed, dict):
        return [dict(parsed)]
    raise ValueError("responses payload must be a JSON list of objects")


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX v3 deep per-cycle report pipeline CLI (okxlib schema)."
    )
    parser.add_argument(
        "--export",
        type=int,
        default=None,
        metavar="N",
        help="claim up to N eligible okxlib cycles and print JSON task list to stdout",
    )
    parser.add_argument(
        "--lease-minutes",
        type=float,
        default=None,
        metavar="M",
        help="lease duration in minutes for --export (default 30)",
    )
    parser.add_argument(
        "--cycle-ids",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs to scope --export or --list-written",
    )
    parser.add_argument(
        "--apply-responses",
        default=None,
        metavar="PATH",
        help="read JSON list of writer responses from PATH ('-' for stdin) and apply",
    )
    parser.add_argument(
        "--list-written",
        action="store_true",
        help="print JSON list of written reports awaiting lead audit",
    )
    parser.add_argument(
        "--approve",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs to approve ('written' -> 'passed')",
    )
    parser.add_argument(
        "--flag",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs to flag back to 'pending' (requires --note)",
    )
    parser.add_argument(
        "--note",
        default=None,
        metavar="TEXT",
        help="lead audit note stored by --flag and appended to the next writer prompt",
    )
    parser.add_argument(
        "--release",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs (or 'all') whose claims should be released",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="print JSON counts by status and eligible backlog",
    )
    return parser.parse_args(argv)


async def _run_cli(args: argparse.Namespace) -> int:
    actions = sum(
        bool(x)
        for x in (
            args.export is not None,
            args.apply_responses is not None,
            args.list_written,
            args.approve is not None,
            args.flag is not None,
            args.release is not None,
            args.status,
        )
    )
    if actions != 1:
        sys.stderr.write(
            "Specify exactly one action: --export, --apply-responses, "
            "--list-written, --approve, --flag, --release, or --status\n"
        )
        return 2

    if args.flag is not None and not (args.note and args.note.strip()):
        sys.stderr.write("--flag requires a non-empty --note\n")
        return 2

    target_ids = parse_cycle_ids(args.cycle_ids)
    pool = await asyncpg.create_pool(
        dsn=_resolve_dsn(),
        min_size=1,
        max_size=4,
        server_settings={
            "application_name": "okxlib_reports",
            "statement_timeout": "30000",
        },
    )
    try:
        if args.export is not None:
            tasks = await export_report_tasks(
                pool,
                args.export,
                cycle_ids=target_ids,
                lease_minutes=args.lease_minutes,
            )
            print(json.dumps(tasks, ensure_ascii=False))
            return 0
        if args.apply_responses is not None:
            if args.apply_responses == "-":
                raw = sys.stdin.read()
            else:
                raw = Path(args.apply_responses).read_text(encoding="utf-8")
            items = _parse_responses_payload(raw)
            res = await apply_report_responses(pool, items)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if args.list_written:
            rows = await list_written_reports(pool, cycle_ids=target_ids)
            print(json.dumps(rows, ensure_ascii=False))
            return 0
        if args.approve is not None:
            ids = parse_cycle_ids(args.approve) or []
            res = await approve_reports(pool, ids)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if args.flag is not None:
            ids = parse_cycle_ids(args.flag) or []
            res = await flag_reports(pool, ids, args.note)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if args.release is not None:
            rel_ids = (
                None
                if args.release.strip().lower() == "all"
                else parse_cycle_ids(args.release)
            )
            res = await release_report_claims(pool, cycle_ids=rel_ids)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if args.status:
            res = await get_report_status(pool)
            print(json.dumps(res, ensure_ascii=False))
            return 0
    finally:
        await pool.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    return asyncio.run(_run_cli(args))


if __name__ == "__main__":
    raise SystemExit(main())
