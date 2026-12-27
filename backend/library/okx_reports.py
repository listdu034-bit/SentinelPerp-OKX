"""Deep per-cycle report pipeline for isolated ``okxlib`` OKX v3 cycles.

Flow (OKX v3 only, zero writes to ``public.*``):
  detector -> Claude cycle review (keep/adjust/merge_next-with-end) -> okx_reports:
    1. Build deterministic OKX data pack (``okx_report_pack.py``, ``oi_coin`` only).
    2. Advisor pane writes structured JSON -> deterministic code lint -> Markdown
       (status ``written`` awaiting lead Claude audit).
    3. Lead Claude inspects ``--list-written`` and either ``--approve`` (-> ``passed``)
       or ``--flag --note`` (-> ``pending`` with ``rewrite_count + 1``, ``attempts=0``).
    4. Only ``passed`` reports matching current cycle state are served by
       ``GET /api/library/v3/cycles/{id}/report``.

CLI contract (JSON arrays on stdout/stdin, inside api container):
  python -m backend.library.okx_reports --export N [--lease-minutes M] [--cycle-ids 1,2]
  python -m backend.library.okx_reports --apply-responses -
  python -m backend.library.okx_reports --list-written [--cycle-ids 1,2]
  python -m backend.library.okx_reports --show-pack ID
  python -m backend.library.okx_reports --approve 1,2,3
  python -m backend.library.okx_reports --flag 1,2 --note "text"
  python -m backend.library.okx_reports --retry-failed 1,2|all
  python -m backend.library.okx_reports --regen-passed 1,2|all [--dry-run]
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
    CROWD_CHG_THRESHOLD_PCT,
    MAX_PHASES,
    OKX_NEUTRAL_FUNDING_PCT,
    OKX_TOP_POS_LS_1M_START,
    PACK_VERSION,
    TIMELINE_CHARS_PER_TOKEN,
    build_okx_report_pack,
    build_pack_summary,
    fetch_library_cohort_metrics,
    fmt_bj,
    format_pack_for_prompt,
    format_timeline_for_prompt,
)

UTC = timezone.utc

# Advisory lock for okxlib reports (next after okx_v3=420240 and okx_review=420241).
LOCK = 420242
REPORT_PROMPT_VERSION = "okx-cycle-report-v5"
DEFAULT_WRITER_MODEL = "gemini (advisor agy)"
LEAD_AUDITOR_MODEL = "lead claude-opus-5-5"
CLAIM_LEASE_DURATION = timedelta(minutes=30)
MAX_REPORT_ATTEMPTS = 3
MIN_LIQ_VOL_SHARE_PCT = 1.0
NEUTRAL_FUNDING_CLAMP_PCT = OKX_NEUTRAL_FUNDING_PCT
MAX_LEAD_NOTE_LEN = 500
MAX_ONE_LINER_CHARS = 120
MAX_PHASE_DRIVER_CHARS = 160
MAX_TIMELINE_BULLETS = 6
MAX_TIMELINE_BULLET_CHARS = 120
MAX_HYPOTHESES = 1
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
        "thin_book_spike",
        "perp_flow_unexplained",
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
        "perp_flow_unexplained",
    }
)
CROWD_PATTERN_TAGS: frozenset[str] = frozenset(
    {
        "retail_contrarian",
        "retail_fomo_chase",
        "whale_retail_diverge",
        "broad_consensus_long",
        "no_clear_crowd_signal",
        "data_insufficient",
    }
)

TAG_LABELS_ZH: dict[str, str] = {
    "leveraged_long_build": "杠杆新仓推升",
    "active_chase_buy": "主动追买",
    "short_squeeze": "空头回补逼空",
    "hybrid_buy_squeeze": "追买 + 逼空混合",
    "thin_book_spike": "薄盘口冲高",
    "perp_flow_unexplained": "合约数据不足以归因",
    "long_profit_take": "多头止盈退场",
    "distribution_absorption": "挂单吸收派发",
    "short_capitulation": "空头投降爆仓顶",
    "long_crowding_exhaustion": "多头拥挤衰竭",
    "abrupt_dump": "急跌砸盘见顶",
    "voluntary_unwind": "主动减仓回落",
    "long_liq_cascade": "多头强平冲击",
    "short_attack": "新空单砸盘",
    "squeeze_bounce_bleed": "逼空反抽后阴跌",
    "retail_contrarian": "全部账户多数逆势",
    "retail_fomo_chase": "全部账户追涨接盘",
    "whale_retail_diverge": "大户与全部账户分化",
    "broad_consensus_long": "全市场一致偏多",
    "no_clear_crowd_signal": "人群无明显信号",
    "data_insufficient": "数据不足",
}

REPORT_WRITER_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "one_liner",
        "phases",
        "timeline",
        "anomalies",
        "tags",
        "hypotheses",
        "post_end_state",
        "data_gaps_note",
    ],
    "properties": {
        "one_liner": {"type": "string"},
        "phases": {
            "type": "array",
            "maxItems": MAX_PHASES,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "id",
                    "label",
                    "start_bj",
                    "end_bj",
                    "driver",
                    "evidence",
                ],
                "properties": {
                    "id": {"type": "string"},
                    "label": {"type": "string"},
                    "start_bj": {"type": "string"},
                    "end_bj": {"type": "string"},
                    "driver": {"type": "string"},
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
        "timeline": {
            "type": "array",
            "maxItems": MAX_TIMELINE_BULLETS,
            "items": {"type": "string"},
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
        "hypotheses": {
            "type": "array",
            "maxItems": MAX_HYPOTHESES,
            "items": {"type": "string"},
        },
        "post_end_state": {"type": "string"},
        "data_gaps_note": {"type": "string"},
    },
}

WRITER_SYSTEM_PROMPT = (
    "你是加密货币永续合约一线交易员兼复盘研究员，负责根据程序算好的 OKX 数据包写一份"
    "「谁推动了价格、谁在开平仓、谁被清」的简体中文周期复盘笔记。\n\n"
    "写法风格（像交易员复盘笔记，短、准、具体，绝不写空话套话）：\n"
    "- one_liner：不超过 120 字，一句话说清起涨到见顶再到回落的主驱动与结果；"
    "若存在 trade_partial（成交覆盖 < 80%）阶段，不得在 one_liner 引用爆仓占成交%、"
    "delta 占比% 或成交倍数。\n"
    "- phases（最多 8 段，严格对应数据包逐段汇总）：每段填 label（如蓄势/起爆/拉升/"
    "见顶/下跌/震荡）和单个简洁字段 driver——每段 driver ≤ 160 字且 ≤ 2 句短句；"
    "平静/横盘震荡段 ≤ 1 句；周期结束点（cycle_end_bj）之后的阶段每段 ≤ 1 句；"
    "只说谁推动了价格（主动买卖 delta 及占比、oi_coin 开平仓、空爆/多爆占成交比、"
    "盘口变薄/变厚与 OBI、资金费率/基差）；若某阶段缺少数据或标有 trade_partial/"
    "oi_partial（覆盖率 < 80%），直接如实写明该阶段数据缺失/覆盖不足，不要绕着"
    "残缺数据强行推算，平静横盘或数据不足段 evidence 可留空数组 []，勿凑数。\n"
    "- timeline（对应「逐分钟时间线：谁先动、谁跟进」，最多 6 条，每条 ≤ 120 字）："
    "若数据包包含「逐分钟时间线（关键时刻 ±15 分钟）」，按时间顺序写 1–6 条，"
    "交代关键分钟节点谁先动、谁跟进（主动买卖/盘口/持仓/爆仓/多空比/费率的先后因果）；"
    "每条引用的所有数字必须全部来自逐分钟时间线区块（不可混用小时段数字或心算）；"
    "若数据包无逐分钟时间线（如仅小时线），直接返回空数组 []。\n"
    "- anomalies：仅在某指标确属极端（如分位 >=85% 或 <=15%，且样本 >=10）时写；"
    "无极端偏离或样本不足直接返回空数组 []。\n"
    "- hypotheses：默认返回空数组 []，最多 1 条。凡涉及「现货/外部/跨所/其他交易所」"
    "的推测，仅在对应 rise_driver（或下跌侧推测对应的 fall_driver）包含 "
    "perp_flow_unexplained（合约数据不足以归因）时才允许填写。\n"
    "- post_end_state：用一句客观事实交代「结束后状态（截至数据包结束时间）」的价格、"
    "持仓(币)、费率与多空状态，绝不做未来预测，不写观察建议。\n"
    "- data_gaps_note：如实披露数据包给出的所有数据缺口、数据来源与下限说明。\n\n"
    "必须严格遵守以下 OKX 硬规则（违反任一条都会被代码校验自动退回）：\n"
    "1. 只引用数据包里明确给出的数字（含预计算倍数与占比），绝不心算加总或编造数字。"
    "one_liner 与 post_end_state 只引用「跨阶段汇总」与「结束后状态」现成数值。\n"
    "2. phases 必须与数据包「逐段汇总」完全一一对应（id、start_bj、end_bj），"
    "不得合并、拆分、跳段或改时间。所有时间均为北京时间（UTC+8）。\n"
    "3. 持仓量一律用币的个数（oi_coin = oi_usd / close），"
    "绝不用美元金额（oi_usd）解释开平仓。\n"
    "4. oi_coin 下降同时平掉一份多单和一份空单，"
    "不能单凭持仓下降断定多头平仓或大户出货，"
    "须结合主动净买（delta）、基差（basis）和大户持仓比（如有）说明。"
    "同理：oi_coin 降 + acc/tpos 升不能证明新多头抄底；"
    "oi_coin 降 + delta < 0 不能说成空单主动买回平仓；"
    "oi_coin 升 + tpos 升不能单独证明是大户新开多单。\n"
    "5. account_ls 是「全部账户多空比」（绝不能称作「散户多空比」）；"
    "top_account_ls 是「大户账户人数多空比」；top_position_ls 来自 1m 实时或"
    "小时级补种（见数据包 source）。account_ls < 1 且 top_position_ls > 1 仅说明"
    "平均每户多单量大于空单量，绝不能说「用杠杆做多」或「高杠杆做多」；"
    "缺失字段只能写缺失，绝不编造。\n"
    "6. 爆仓数据自 2026-11-05 起采集，因 OKX WebSocket 限频推送，一律仅为下限；"
    "2026-12-06 00:00 UTC 前约 11% 爆仓延迟到达（标为 liq_lower_bound_strong 强下限），"
    "必须在 data_gaps_note 说明，且绝不能据此声称「没有爆仓」或「无强平冲击」。"
    "区分纯逼空（oi_coin 降或平 + 空爆高）"
    "与追买+逼空混合（oi_coin 升 + delta>0 + 空爆高）；"
    "若爆仓占成交 <1% 且 oi_coin 上升，不得称为纯逼空或强平瀑布。\n"
    "7. OKX 资金费率历史结算周期未记录（默认 8h，热门币可缩短至 4h/2h/1h），"
    "中性基准约 0.01%/8h，绝不能称为「最低档」「地板」或「底线」，"
    "严禁出现「币安」或「0.005%/4h」。\n"
    "8. 盘口深度与 OBI 自 2026-11-08 12:33 UTC 起采集，此前无盘口数据；"
    "基数深度 < $1,000 时标为 LOW_BASE，严禁在该阶段引用深度变化%。\n"
    "9. 严禁硬性套话「同时开出多单与空单」「被动挂单承接」，"
    "严禁未来方向预测与交易建议。\n"
    "10. tags 严格匹配数据：无爆仓禁选爆仓/逼空标签；无盘口禁选 thin_book_spike；"
    "无成交或 delta<=0 禁选 active_chase_buy；最高费率<=0.01% 禁选 "
    "long_crowding_exhaustion；short_squeeze/short_capitulation/long_liq_cascade "
    "须对应爆仓占成交 >=1%。crowd_pattern 严格按起涨→见顶变化方向校验"
    "（禁止按绝对值高低差判分化）：\n"
    "    - whale_retail_diverge：仅当 crowd_diverge=True"
    "（account_ls_chg_pct 与 tpos_chg_pct 均存在、方向相反且各自幅度 >=10%）；\n"
    "    - broad_consensus_long：仅当 account_ls_chg_pct >= +10% 且 "
    "tpos_chg_pct >= +10%；\n"
    "    - retail_contrarian：仅当 account_ls_chg_pct <= -10%；\n"
    "    - retail_fomo_chase：仅当 account_ls_chg_pct >= +10%；\n"
    "    - data_insufficient：全部账户与大户持仓比都缺失时必选；\n"
    "    - no_clear_crowd_signal（人群无明显信号）：以上门槛均未满足时必须选此项。\n"
    "11. 系统无现货数据，基差为标记价对指数价基差（bps）。"
    "绝不得在正文断定「现货主导」「现货推动」「现货拉盘」「现货砸盘」"
    "（只可在 hypotheses 中标注假设）。"
    "若周期内某小时最高价高于记录见顶价，须在正文说明。\n"
    "12. 无成交/无爆仓/无盘口/无基差/无多空比的阶段不得引用对应数值；"
    "标有 trade_partial（成交覆盖 < 80%）的阶段严禁引用爆仓占成交%、delta 占比% "
    "或成交倍数，标有 oi_partial（持仓覆盖 < 80%）的阶段严禁引用持仓变化%；"
    "数据缺口与采集停机时段须直接如实写明哪些阶段缺少数据，不得绕过缺口强行估算。"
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
    ("散户多空比", "other"),
    ("同时开出多单与空单", "boilerplate"),
    ("被动挂单承接", "boilerplate"),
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

_EXTERNAL_HYPOTHESIS_RE = re.compile(r"现货|外部|跨所|其他交易所")
_FALL_SIDE_HYP_RE = re.compile(r"下跌|砸盘|抛压|卖盘|卖出|出货|回落|崩盘")
_RISE_SIDE_HYP_RE = re.compile(r"上涨|拉升|拉盘|买盘|买入|推升|起爆|冲高")

_NO_LIQ_DENIAL_PHRASES: tuple[str, ...] = (
    "没有爆仓",
    "无爆仓冲击",
    "没有强平",
    "无强平冲击",
)

_CLICHE_WARNING_PHRASES: tuple[str, ...] = (
    "多空博弈激烈",
    "市场情绪高涨",
    "主力吸筹",
    "主力洗盘",
    "筹码交换",
    "资金进场",
)

_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_WS_RE = re.compile(r"\s+")
_TIMESTAMP_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?\b"
    r"|\b\d{2}-\d{2}\s+\d{2}:\d{2}\b"
    r"|\b\d{2}-\d{2}\b"
    r"|\b\d{1,2}:\d{2}\b"
)
_STRUCTURAL_RE = re.compile(
    r"\bP\d+\b"
    r"|第\s*\d+\s*(?:段|个|小时|天|次)"
    r"|\b(?:10\s*bps?|1h|2h|4h|8h|12h|24h|48h|72h)\b"
    r"|(?:7|14|30)\s*[日天]"
    r"|1\s*分钟"
    r"|0\.01%"
    r"|80%"
    r"|\$?1,?000(?:\s*美元)?"
    r"|(?<=[比于到至为<>=])\s*1(?:\.0)?"
    r"(?=\s*(?:以下|以上|附近|下方|上方|左右|。|，|；|）|\)|$))",
    re.IGNORECASE,
)
_TIMELINE_STRUCTURAL_RE = re.compile(r"\bM\d+\b|\b\d{1,2}m\b|\d{1,2}\s*分钟")
_COMPACT_LIQ_PREFIX_RE = re.compile(r"(?<![A-Za-z0-9_])[SL](?=\d)")
_NUMBER_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_])([+-]?\d+(?:\.\d+)?)"
    r"\s*(%|万|亿|k|K|m|M|x|倍|bp|bps)?(?![A-Za-z0-9_])"
)
_TRADE_NUM_RE = re.compile(
    r"(?:主动净买|主动买|主动卖|delta|成交额?)[^，。；;\n]{0,12}\d", re.I
)
_LIQ_NUM_RE = re.compile(r"(?:爆仓|空爆|多爆|强平)[^，。；;\n]{0,12}\d")
_BOOK_NUM_RE = re.compile(
    r"盘口(?:买方|卖方|买盘|卖盘)?(?:\s*10\s*bps?)?\s*(?:深度|OBI)[^，。；;\n]{0,12}\d",
    re.IGNORECASE,
)
_BOOK_DEPTH_CHG_PCT_RE = re.compile(
    r"(?:盘口|买盘|卖盘|买方|卖方)?深度[^，。；;\n]{0,14}[+-]?\d+(?:\.\d+)?%"
)
_BASIS_NUM_RE = re.compile(r"(?:基差|basis)[^，。；;\n]{0,10}[+-]?\d", re.IGNORECASE)
_TPOS_NUM_RE = re.compile(
    r"(?:大户持仓比|top_position_ls)[^，。；;\n]{0,10}\d", re.IGNORECASE
)
_ACC_NUM_RE = re.compile(
    r"(?:全部账户多空比|账户多空比|account_ls)[^，。；;\n]{0,10}\d", re.IGNORECASE
)
_TACC_NUM_RE = re.compile(
    r"(?:大户账户人数多空比|大户账户比|top_account_ls)[^，。；;\n]{0,10}\d",
    re.IGNORECASE,
)
_COVERAGE_PCT_RE = re.compile(
    r"(?:覆盖(?:率)?|完整度)[^，。；;\n]{0,8}?\d+(?:\.\d+)?\s*%"
)
_LIQ_VOL_PCT_RE = re.compile(
    r"(?:爆仓|空爆|多爆|强平|sliq|lliq)"
    r"[^，。；;\n]{0,18}?(?:占(?:成交|比)?|下限|[(（])"
    r"[^，。；;\n]{0,12}?\d+(?:\.\d+)?\s*%",
    re.IGNORECASE,
)
_DELTA_VOL_PCT_RE = re.compile(
    r"(?:主动净买|主动净卖|净买|净卖|主动买卖|delta(?:_vol_pct)?)"
    r"[^，。；;\n]{0,18}?[+-]?\d+(?:\.\d+)?\s*%",
    re.IGNORECASE,
)
_VOL_MULT_RE = re.compile(
    r"(?:(?:成交(?:额|量)?|放量|缩量)[^，。；;\n]{0,14}?\d+(?:\.\d+)?\s*(?:x|倍)"
    r"|(?:vol_vs_pre_x|vs_pre)[^，。；;\n]{0,8}?\d+(?:\.\d+)?\s*(?:x|倍)?)",
    re.IGNORECASE,
)
_OI_CHG_PCT_RE = re.compile(
    r"(?:持仓(?:量|\(币\))?|oi_coin)[^，。；;\n]{0,14}?[+-]?\d+(?:\.\d+)?\s*%",
    re.IGNORECASE,
)
_PARTIAL_TRADE_EVIDENCE_FIELDS: frozenset[str] = frozenset(
    {"short_liq_vol_pct", "long_liq_vol_pct", "delta_vol_pct", "vol_vs_pre_x"}
)
_CLAUSE_SPLIT_RE = re.compile(r"[，。；;、\n]+")


def _has_metric_number_claim(
    text: str,
    pattern: re.Pattern[str],
    neg_markers: tuple[str, ...],
) -> bool:
    """Detect numeric claims for a missing source without timestamp/negation FPs."""
    stripped = _TIMESTAMP_RE.sub(" ", text)
    for clause in _CLAUSE_SPLIT_RE.split(stripped):
        part = clause.strip()
        if not part:
            continue
        if any(neg in part for neg in neg_markers):
            continue
        if pattern.search(part):
            return True
    return False


def _find_trade_ratio_violations(text: str) -> list[str]:
    """Return forbidden volume-ratio kinds cited in text (ignoring coverage %)."""
    cleaned = _COVERAGE_PCT_RE.sub(" ", _TIMESTAMP_RE.sub(" ", text))
    hits: list[str] = []
    checks = (
        (_LIQ_VOL_PCT_RE, "爆仓占成交%"),
        (_DELTA_VOL_PCT_RE, "delta 占比%"),
        (_VOL_MULT_RE, "成交倍数"),
    )
    for clause in _CLAUSE_SPLIT_RE.split(cleaned):
        if any(m in clause for m in ("置空", "不计算", "无法计算", "不可用")):
            continue
        for pat, label in checks:
            if label not in hits and pat.search(clause):
                hits.append(label)
    return hits


def _has_oi_chg_pct_claim(text: str) -> bool:
    """Return True if text cites an oi_coin % change (ignoring coverage %)."""
    cleaned = _COVERAGE_PCT_RE.sub(" ", _TIMESTAMP_RE.sub(" ", text))
    for clause in _CLAUSE_SPLIT_RE.split(cleaned):
        if any(m in clause for m in ("置空", "不计算", "无法计算", "无持仓", "缺持仓")):
            continue
        if _OI_CHG_PCT_RE.search(clause):
            return True
    return False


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
        val = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw)
        if val:
            return val
    except Exception:
        pass
    return os.environ["DATABASE_URL"]


async def invalidate_cycle_report(conn: Any, cycle_id: int) -> None:
    """Reset any okxlib deep report to ``pending`` on cycle mutation (§3.8).

    Called on all 5 mutation paths: review ``adjust``, ``reject``, ``merge_next``
    (surviving + absorbed), ``undo_cycle_review``, and ``okx_v3.supersede_cycle``.
    Fail-soft when ``okxlib.library_cycle_reports`` has not been migrated yet.
    """
    has_tbl = await conn.fetchval(
        "SELECT to_regclass('okxlib.library_cycle_reports') IS NOT NULL"
    )
    if not has_tbl:
        return
    await conn.execute(
        """
        UPDATE okxlib.library_cycle_reports
        SET status = 'pending',
            version = version + 1,
            claim_token = NULL,
            pack = NULL,
            report = NULL,
            markdown = NULL,
            audit = NULL,
            lead_note = NULL,
            auditor_model = NULL,
            attempts = 0,
            rewrite_count = 0,
            claimed_until = NULL,
            next_at = now(),
            updated_at = now()
        WHERE cycle_id = $1
        """,
        int(cycle_id),
    )


def _collect_pack_numbers(pack: Mapping[str, Any]) -> list[float]:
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
            if key == "fr_bp":
                _add(val / 100.0)
            return
        if isinstance(obj, Mapping):
            for k, v in obj.items():
                if k in (
                    "facts",
                    "start_utc",
                    "end_utc",
                    "timeline",
                    "t_utc",
                    "strength",
                    "count",
                    "phase_counts",
                ):
                    continue
                _walk(v, str(k))
            return
        if isinstance(obj, (list, tuple)):
            for item in obj:
                _walk(item, key)

    _walk(pack)
    return sorted(nums)


def _collect_timeline_numbers(pack: Mapping[str, Any]) -> list[float]:
    """Collect numeric values displayed in ``pack['timeline']`` only."""
    timeline = pack.get("timeline")
    if not isinstance(timeline, Mapping):
        return []
    moments = timeline.get("moments")
    if not isinstance(moments, list) or not moments:
        return []

    nums: set[float] = set()
    row_keys = (
        "px",
        "vol_k",
        "d_pct",
        "oi_c",
        "acc",
        "tpos",
        "fr_bp",
        "bas_bp",
        "obi",
        "liq_k",
        "sliq_k",
        "lliq_k",
    )

    def _add(v: float) -> None:
        if not math.isfinite(v):
            return
        nums.add(v)
        nums.add(abs(v))

    def _walk_row(row: Any) -> None:
        if not isinstance(row, Mapping):
            return
        for k in row_keys:
            raw = row.get(k)
            if isinstance(raw, bool) or raw is None:
                continue
            if isinstance(raw, (int, float)):
                val = float(raw)
                _add(val)
                if k == "fr_bp":
                    _add(val / 100.0)

    for m in moments:
        if not isinstance(m, Mapping):
            continue
        _walk_row(m.get("pre_summary"))
        for r in m.get("rows") or ():
            _walk_row(r)
        _walk_row(m.get("post_summary"))

    return sorted(nums)


def _timeline_metric_availability(pack: Mapping[str, Any]) -> dict[str, bool]:
    """Derive actual metric presence across rows inside ``pack['timeline']``."""
    avail = {
        "has_trade": False,
        "has_liq": False,
        "has_book": False,
        "has_basis": False,
        "has_tpos": False,
        "has_acc": False,
        "has_tacc": False,
        "liq_lb_strong": False,
    }
    timeline = pack.get("timeline")
    if not isinstance(timeline, Mapping):
        return avail
    for m in timeline.get("moments") or ():
        if not isinstance(m, Mapping):
            continue
        if m.get("liq_lower_bound_strong"):
            avail["liq_lb_strong"] = True
        rows_iter: list[Any] = []
        if m.get("pre_summary") is not None:
            rows_iter.append(m["pre_summary"])
        rows_iter.extend(m.get("rows") or ())
        if m.get("post_summary") is not None:
            rows_iter.append(m["post_summary"])
        for r in rows_iter:
            if not isinstance(r, Mapping):
                continue
            if r.get("vol_k") is not None or r.get("d_pct") is not None:
                avail["has_trade"] = True
            if r.get("liq_k") is not None:
                avail["has_liq"] = True
            if r.get("obi") is not None:
                avail["has_book"] = True
            if r.get("bas_bp") is not None:
                avail["has_basis"] = True
            if r.get("tpos") is not None:
                avail["has_tpos"] = True
            if r.get("acc") is not None:
                avail["has_acc"] = True
    return avail


def _number_matches_pack(
    value: float,
    raw_num_str: str,
    unit: str,
    pack_nums: Sequence[float],
) -> bool:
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


def _extract_unmatched_numbers(
    text: str,
    pack_nums: Sequence[float],
    *,
    extra_structural_re: re.Pattern[str] | None = None,
    expand_compact_liq: bool = False,
) -> list[str]:
    cleaned = _TIMESTAMP_RE.sub(" ", text)
    cleaned = _STRUCTURAL_RE.sub(" ", cleaned)
    if extra_structural_re is not None:
        cleaned = extra_structural_re.sub(" ", cleaned)
    if expand_compact_liq:
        cleaned = _COMPACT_LIQ_PREFIX_RE.sub(" ", cleaned)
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


def _phase_has_trade(phase: Mapping[str, Any]) -> bool:
    if "has_trade" in phase:
        return bool(phase["has_trade"])
    return phase.get("volume_m") is not None


def _phase_has_liq(phase: Mapping[str, Any]) -> bool:
    if "has_liq" in phase:
        return bool(phase["has_liq"])
    return phase.get("short_liq_k") is not None or phase.get("long_liq_k") is not None


def _phase_has_book(phase: Mapping[str, Any]) -> bool:
    if "has_book" in phase:
        return bool(phase["has_book"])
    return (
        phase.get("bid_depth_10bps_k") is not None
        or phase.get("ask_depth_10bps_k") is not None
        or phase.get("obi_10bps_avg") is not None
    )


def _phase_has_basis(phase: Mapping[str, Any]) -> bool:
    if "has_basis" in phase:
        return bool(phase["has_basis"])
    b = phase.get("basis_bps") or {}
    return isinstance(b, Mapping) and any(
        b.get(k) is not None for k in ("start", "end", "mean", "min", "max")
    )


def _phase_has_tpos(phase: Mapping[str, Any]) -> bool:
    if "has_top_position_ls" in phase:
        return bool(phase["has_top_position_ls"])
    tp = phase.get("top_position_ls") or {}
    return any(tp.get(k) is not None for k in ("start", "end", "min", "max"))


def _phase_has_acc(phase: Mapping[str, Any]) -> bool:
    if "has_account_ls" in phase:
        return bool(phase["has_account_ls"])
    acc = phase.get("account_ls") or {}
    return any(acc.get(k) is not None for k in ("start", "end", "min", "max"))


def _phase_has_tacc(phase: Mapping[str, Any]) -> bool:
    if "has_top_account_ls" in phase:
        return bool(phase["has_top_account_ls"])
    ta = phase.get("top_account_ls") or {}
    return any(ta.get(k) is not None for k in ("start", "end", "min", "max"))


def _lint_tags_against_pack(
    pack: Mapping[str, Any],
    tags: Mapping[str, Any],
) -> list[dict[str, str]]:
    """Deterministic tag sanity lint against OKX pack availability and metrics."""
    faults: list[dict[str, str]] = []
    agg = pack.get("aggregates") or {}
    s2t = agg.get("start_to_top") or {}
    t2e = agg.get("top_to_end") or agg.get("top_to_latest") or {}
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
    s2t_has_trade = (
        bool(s2t["has_trade"])
        if "has_trade" in s2t
        else (s2t.get("delta_sum_m") is not None)
    )
    t2e_has_liq = (
        bool(t2e["has_liq"])
        if "has_liq" in t2e
        else (t2e.get("long_liq_k") is not None)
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
    cp = tags.get("crowd_pattern")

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

    # thin_book_spike requires has_book (explicitly allowed on LOW_BASE)
    if "thin_book_spike" in rise_tags and not rise_has_book:
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": "上涨段无盘口深度数据，禁止选用 thin_book_spike",
            }
        )

    s2t_delta = s2t.get("delta_sum_m")
    if "active_chase_buy" in rise_tags and (
        not s2t_has_trade or s2t_delta is None or float(s2t_delta) <= 0.0
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.rise_driver",
                "detail": (
                    f"起涨→见顶无成交数据或主动净买 delta={s2t_delta} <= 0，"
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
        if not t2e_has_liq:
            faults.append(
                {
                    "category": "tags_mismatch",
                    "location": "tags.fall_driver",
                    "detail": f"下跌段无爆仓数据，禁止选用 {t}",
                }
            )
        elif t == "long_liq_cascade":
            fall_share = (
                float(t2e["long_liq_vol_pct"])
                if t2e.get("long_liq_vol_pct") is not None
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

    # Crowd pattern directional gates (start -> top precomputed changes)
    has_acc = bool(gaps.get("has_account_ls"))
    has_tpos = bool(gaps.get("has_top_position_ls"))
    acc_chg = s2t.get("account_ls_chg_pct")
    tpos_chg = s2t.get("tpos_chg_pct")
    crowd_diverge = bool(s2t.get("crowd_diverge"))

    if not has_acc and not has_tpos and cp != "data_insufficient":
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": (
                    "全部账户多空比与大户持仓比均缺失，"
                    "crowd_pattern 必须为 data_insufficient"
                ),
            }
        )
    if cp == "whale_retail_diverge" and not crowd_diverge:
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": (
                    "起涨→见顶 crowd_diverge=False"
                    f"（account_ls_chg_pct={acc_chg}%, tpos_chg_pct={tpos_chg}%），"
                    "禁止选用 whale_retail_diverge（请改用 no_clear_crowd_signal）"
                ),
            }
        )
    elif cp == "retail_contrarian" and (
        acc_chg is None or float(acc_chg) > -CROWD_CHG_THRESHOLD_PCT
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": (
                    f"起涨→见顶 account_ls_chg_pct={acc_chg}% 未达到 <= -10%，"
                    "禁止选用 retail_contrarian（请改用 no_clear_crowd_signal）"
                ),
            }
        )
    elif cp == "retail_fomo_chase" and (
        acc_chg is None or float(acc_chg) < CROWD_CHG_THRESHOLD_PCT
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": (
                    f"起涨→见顶 account_ls_chg_pct={acc_chg}% 未达到 >= +10%，"
                    "禁止选用 retail_fomo_chase（请改用 no_clear_crowd_signal）"
                ),
            }
        )
    elif cp == "broad_consensus_long" and (
        acc_chg is None
        or tpos_chg is None
        or float(acc_chg) < CROWD_CHG_THRESHOLD_PCT
        or float(tpos_chg) < CROWD_CHG_THRESHOLD_PCT
    ):
        faults.append(
            {
                "category": "tags_mismatch",
                "location": "tags.crowd_pattern",
                "detail": (
                    f"起涨→见顶 account_ls_chg_pct={acc_chg}%, "
                    f"tpos_chg_pct={tpos_chg}% 未同时达到 >= +10%，"
                    "禁止选用 broad_consensus_long（请改用 no_clear_crowd_signal）"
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
            for k in ("label", "driver"):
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
    if report.get("post_end_state"):
        text_entries.append(("post_end_state", str(report["post_end_state"])))
    for idx, h in enumerate(report.get("hypotheses") or ()):
        if h:
            text_entries.append((f"hypotheses[{idx}]", str(h)))
    if isinstance(report.get("timeline"), list):
        for idx, item in enumerate(report["timeline"]):
            if isinstance(item, str) and item.strip():
                text_entries.append((f"timeline[{idx}]", item))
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
        "post_end_state",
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
    elif len(report["one_liner"].strip()) > MAX_ONE_LINER_CHARS:
        faults.append(
            {
                "category": "too_long",
                "location": "one_liner",
                "detail": (
                    f"one_liner 过长（{len(report['one_liner'].strip())} 字 "
                    f"> {MAX_ONE_LINER_CHARS} 字上限）"
                ),
            }
        )
    if (
        not isinstance(report["post_end_state"], str)
        or not report["post_end_state"].strip()
    ):
        faults.append(
            {
                "category": "other",
                "location": "post_end_state",
                "detail": "post_end_state 不能为空",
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
            if not isinstance(p_rep.get("label"), str) or not p_rep["label"].strip():
                faults.append(
                    {
                        "category": "other",
                        "location": f"{p_pack['id']}.label",
                        "detail": "阶段 label 不能为空",
                    }
                )
            if not isinstance(p_rep.get("driver"), str) or not p_rep["driver"].strip():
                faults.append(
                    {
                        "category": "other",
                        "location": f"{p_pack['id']}.driver",
                        "detail": "阶段 driver 不能为空（可写「数据不足以判断」）",
                    }
                )
            elif len(p_rep["driver"].strip()) > MAX_PHASE_DRIVER_CHARS:
                faults.append(
                    {
                        "category": "too_long",
                        "location": f"{p_pack['id']}.driver",
                        "detail": (
                            f"driver 过长（{len(p_rep['driver'].strip())} 字 "
                            f"> {MAX_PHASE_DRIVER_CHARS} 字上限，须精简至 ≤2 句短句）"
                        ),
                    }
                )
            for ev_idx, ev in enumerate(p_rep.get("evidence") or ()):
                if not isinstance(ev, Mapping):
                    continue
                ev_ref = str(ev.get("ref") or "")
                field_tail = ev_ref.rsplit(".", 1)[-1]
                if p_pack.get("trade_partial") and (
                    field_tail in _PARTIAL_TRADE_EVIDENCE_FIELDS
                ):
                    faults.append(
                        {
                            "category": "missing_metric_claim",
                            "location": f"{p_pack['id']}.evidence[{ev_idx}]",
                            "detail": (
                                "该阶段 trade_partial=True"
                                f"（成交覆盖 {p_pack.get('trade_coverage_pct')}%"
                                " < 80%），"
                                f"禁止在 evidence 引用 {field_tail}"
                            ),
                        }
                    )
                if p_pack.get("oi_partial") and ev_ref.endswith("oi_coin.chg_pct"):
                    faults.append(
                        {
                            "category": "missing_metric_claim",
                            "location": f"{p_pack['id']}.evidence[{ev_idx}]",
                            "detail": (
                                "该阶段 oi_partial=True"
                                f"（持仓覆盖 {p_pack.get('oi_coverage_pct')}%"
                                " < 80%），"
                                "禁止在 evidence 引用 oi_coin.chg_pct"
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

    # Hypotheses count & external/spot gate
    hyps = report.get("hypotheses")
    if not isinstance(hyps, list):
        faults.append(
            {
                "category": "other",
                "location": "hypotheses",
                "detail": "hypotheses 必须是数组（默认为 []）",
            }
        )
    else:
        if len(hyps) > MAX_HYPOTHESES:
            faults.append(
                {
                    "category": "hypothesis_overclaim",
                    "location": "hypotheses",
                    "detail": (
                        f"hypotheses 最多 {MAX_HYPOTHESES} 条"
                        f"（默认为 []，实际 {len(hyps)} 条）"
                    ),
                }
            )
        rise_tags_set = (
            set(tags.get("rise_driver") or ()) if isinstance(tags, Mapping) else set()
        )
        fall_tags_set = (
            set(tags.get("fall_driver") or ()) if isinstance(tags, Mapping) else set()
        )
        for idx, hyp in enumerate(hyps):
            h_txt = str(hyp or "")
            if not _EXTERNAL_HYPOTHESIS_RE.search(h_txt):
                continue
            has_fall_cue = bool(_FALL_SIDE_HYP_RE.search(h_txt))
            has_rise_cue = bool(_RISE_SIDE_HYP_RE.search(h_txt))
            if has_fall_cue and not has_rise_cue:
                allowed = "perp_flow_unexplained" in fall_tags_set
                need_field = "fall_driver"
            elif has_rise_cue and not has_fall_cue:
                allowed = "perp_flow_unexplained" in rise_tags_set
                need_field = "rise_driver"
            else:
                allowed = (
                    "perp_flow_unexplained" in rise_tags_set
                    or "perp_flow_unexplained" in fall_tags_set
                )
                need_field = "rise_driver 或 fall_driver"
            if not allowed:
                faults.append(
                    {
                        "category": "hypothesis_overclaim",
                        "location": f"hypotheses[{idx}]",
                        "detail": (
                            "涉及现货/外部/跨所/其他交易所的推测，"
                            f"仅当 {need_field} 包含 perp_flow_unexplained 时允许"
                        ),
                    }
                )

    # Timeline section (Doc 55 Part B): <= 6 bullets, each <= 120 chars
    tl_moments = list(((pack.get("timeline") or {}).get("moments")) or ())
    has_timeline = bool(tl_moments)
    if "timeline" not in report:
        if has_timeline:
            faults.append(
                {
                    "category": "other",
                    "location": "timeline",
                    "detail": "数据包包含逐分钟时间线，缺少必填字段 timeline",
                }
            )
    else:
        rep_tl = report.get("timeline")
        if not isinstance(rep_tl, list):
            faults.append(
                {
                    "category": "other",
                    "location": "timeline",
                    "detail": "timeline 必须是字符串数组",
                }
            )
        else:
            if has_timeline and not rep_tl:
                faults.append(
                    {
                        "category": "other",
                        "location": "timeline",
                        "detail": "数据包包含逐分钟时间线，timeline 不能为空（1–6 条）",
                    }
                )
            elif not has_timeline and rep_tl:
                faults.append(
                    {
                        "category": "other",
                        "location": "timeline",
                        "detail": "数据包无逐分钟时间线，timeline 必须为空数组 []",
                    }
                )
            if len(rep_tl) > MAX_TIMELINE_BULLETS:
                faults.append(
                    {
                        "category": "too_long",
                        "location": "timeline",
                        "detail": (
                            f"timeline 最多 {MAX_TIMELINE_BULLETS} 条"
                            f"（实际 {len(rep_tl)} 条）"
                        ),
                    }
                )
            for idx, item in enumerate(rep_tl):
                if not isinstance(item, str) or not item.strip():
                    faults.append(
                        {
                            "category": "other",
                            "location": f"timeline[{idx}]",
                            "detail": "timeline 条目必须是非空字符串",
                        }
                    )
                elif len(item.strip()) > MAX_TIMELINE_BULLET_CHARS:
                    faults.append(
                        {
                            "category": "too_long",
                            "location": f"timeline[{idx}]",
                            "detail": (
                                f"timeline[{idx}] 过长（{len(item.strip())} 字 "
                                f"> {MAX_TIMELINE_BULLET_CHARS} 字上限）"
                            ),
                        }
                    )

    # OKX data quality & gap disclosures (P1-2: no_*, no_*_before:*, partial_*:*)
    dq = set(pack.get("data_quality") or ())
    gaps_note = str(report.get("data_gaps_note") or "")

    def _has_gap_tag(name: str) -> bool:
        return f"no_{name}" in dq or any(
            x.startswith(f"no_{name}_before:") or x.startswith(f"partial_{name}:")
            for x in dq
        )

    has_trade_gap = _has_gap_tag("trade")
    has_liq_gap = _has_gap_tag("liq")
    has_book_gap = _has_gap_tag("book")
    has_basis_gap = _has_gap_tag("basis")
    has_acc_gap = _has_gap_tag("account_ls")
    has_tpos_gap = _has_gap_tag("top_position_ls")
    has_tacc_gap = _has_gap_tag("tacc")

    if has_trade_gap and not any(
        tok in gaps_note for tok in ("成交", "主动买卖", "delta")
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记成交/主动买卖缺失，但 data_gaps_note 未披露",
            }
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
    if has_basis_gap and "基差" not in gaps_note and "basis" not in gaps_note.lower():
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记基差缺失，但 data_gaps_note 未披露基差缺失",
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
                "detail": "数据包标记全部账户多空比缺失，但 data_gaps_note 未披露",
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
        has_tacc_gap
        and "大户账户" not in gaps_note
        and "top_account" not in gaps_note.lower()
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包标记 no_tacc，但 data_gaps_note 未披露大户账户人数比",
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
    gaps_meta = pack.get("data_gaps") or {}
    if (
        "collector_downtime_1112_1114" in dq
        or gaps_meta.get("collector_downtime_overlap")
    ) and not any(tok in gaps_note for tok in ("停机", "11-12")):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": (
                    "周期窗口重叠 11-12 17:35 至 11-14 11:35（北京时间）采集停机，"
                    "但 data_gaps_note 未披露"
                ),
            }
        )
    if (
        any(p.get("trade_partial") and _phase_has_trade(p) for p in pack_phases)
        and not has_trade_gap
        and not any(
            tok in gaps_note
            for tok in ("成交", "主动买卖", "覆盖", "缺口", "缺失", "停机")
        )
    ):
        faults.append(
            {
                "category": "other",
                "location": "data_gaps_note",
                "detail": "数据包存在成交低覆盖阶段（<80%），但 data_gaps_note 未披露",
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
    timeline_nums = _collect_timeline_numbers(pack)
    timeline_avail = _timeline_metric_availability(pack)
    pack_by_id = {str(p["id"]): p for p in pack_phases}
    gaps = pack.get("data_gaps") or {}
    agg_map = pack.get("aggregates") or {}
    s2t_agg = agg_map.get("start_to_top") or {}
    t2e_agg = agg_map.get("top_to_end") or {}
    win_meta = pack.get("window") or {}
    c_start_bj = str(win_meta.get("cycle_start_bj") or "")
    c_end_bj = str(win_meta.get("cycle_end_bj") or "")
    cycle_phases = [
        p
        for p in pack_phases
        if (not c_start_bj or str(p.get("end_bj") or "") >= c_start_bj)
        and (not c_end_bj or str(p.get("start_bj") or "") <= c_end_bj)
    ] or list(pack_phases)
    partial_trade_cycle = bool(
        s2t_agg.get("trade_partial")
        or t2e_agg.get("trade_partial")
        or any(bool(p.get("trade_partial")) for p in cycle_phases)
    )
    partial_oi_cycle = bool(
        s2t_agg.get("oi_partial")
        or t2e_agg.get("oi_partial")
        or any(bool(p.get("oi_partial")) for p in cycle_phases)
    )
    partial_trade_ids = [
        str(p["id"]) for p in pack_phases if bool(p.get("trade_partial"))
    ]
    book_phases = [p for p in pack_phases if _phase_has_book(p)]
    all_book_low_base = bool(book_phases) and all(
        bool(p.get("book_low_base")) for p in book_phases
    )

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
            is_tl_loc = loc.startswith("timeline[")
            phase_id = loc.split(".", 1)[0]
            p_pack = None if is_tl_loc else pack_by_id.get(phase_id)
            if is_tl_loc:
                loc_has_trade = timeline_avail["has_trade"]
                loc_has_liq = timeline_avail["has_liq"]
                loc_has_book = timeline_avail["has_book"]
                loc_has_basis = timeline_avail["has_basis"]
                loc_has_tpos = timeline_avail["has_tpos"]
                loc_has_acc = timeline_avail["has_acc"]
                loc_has_tacc = timeline_avail["has_tacc"]
            else:
                loc_has_trade = (
                    _phase_has_trade(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_trade", True))
                )
                loc_has_liq = (
                    _phase_has_liq(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_liq"))
                )
                loc_has_book = (
                    _phase_has_book(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_book"))
                )
                loc_has_basis = (
                    _phase_has_basis(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_basis", True))
                )
                loc_has_tpos = (
                    _phase_has_tpos(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_top_position_ls"))
                )
                loc_has_acc = (
                    _phase_has_acc(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_account_ls"))
                )
                loc_has_tacc = (
                    _phase_has_tacc(p_pack)
                    if p_pack is not None
                    else bool(gaps.get("has_top_account_ls"))
                )
            if not loc_has_trade and _has_metric_number_claim(
                txt,
                _TRADE_NUM_RE,
                ("无成交", "缺成交", "无主动买卖", "缺主动买卖", "无delta", "缺delta"),
            ):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            "该阶段无成交/主动买卖数据，不得引用成交或 delta 数值"
                        ),
                    }
                )
            if p_pack is not None and p_pack.get("trade_partial"):
                ratio_hits = _find_trade_ratio_violations(txt)
                if ratio_hits:
                    cov = p_pack.get("trade_coverage_pct")
                    faults.append(
                        {
                            "category": "missing_metric_claim",
                            "location": loc,
                            "detail": (
                                f"该阶段 trade_partial=True（成交覆盖 {cov}% < 80%），"
                                f"禁止引用 {'/'.join(ratio_hits)}"
                            ),
                        }
                    )
            if (
                p_pack is not None
                and p_pack.get("oi_partial")
                and _has_oi_chg_pct_claim(txt)
            ):
                ocov = p_pack.get("oi_coverage_pct")
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            f"该阶段 oi_partial=True（持仓覆盖 {ocov}% < 80%），"
                            "禁止引用持仓变化%"
                        ),
                    }
                )
            if loc == "one_liner":
                ol_hits = _find_trade_ratio_violations(txt)
                refs_partial_phase = any(
                    re.search(rf"\b{re.escape(pid)}\b", txt)
                    for pid in partial_trade_ids
                )
                pre_phase_partial = bool(
                    pack_phases
                    and pack_phases[0].get("trade_partial")
                    and "成交倍数" in ol_hits
                )
                if ol_hits and (
                    partial_trade_cycle or refs_partial_phase or pre_phase_partial
                ):
                    faults.append(
                        {
                            "category": "missing_metric_claim",
                            "location": "one_liner",
                            "detail": (
                                "周期包含成交低覆盖阶段（trade_partial），"
                                f"one_liner 禁止引用 {'/'.join(ol_hits)}"
                            ),
                        }
                    )
                if partial_oi_cycle and _has_oi_chg_pct_claim(txt):
                    faults.append(
                        {
                            "category": "missing_metric_claim",
                            "location": "one_liner",
                            "detail": (
                                "周期包含持仓低覆盖阶段（oi_partial），"
                                "one_liner 禁止引用持仓变化%"
                            ),
                        }
                    )
            if not loc_has_liq and _has_metric_number_claim(
                txt, _LIQ_NUM_RE, ("无爆仓", "缺爆仓", "无强平")
            ):
                faults.append(
                    {
                        "category": "liq_overclaim",
                        "location": loc,
                        "detail": "该阶段无爆仓数据，不得引用爆仓数值",
                    }
                )
            loc_liq_lb_strong = (
                timeline_avail["liq_lb_strong"]
                if is_tl_loc
                else (
                    bool(p_pack.get("liq_lower_bound_strong"))
                    if p_pack is not None
                    else bool(gaps.get("liq_lower_bound_strong"))
                )
            )
            if loc_liq_lb_strong:
                for deny in _NO_LIQ_DENIAL_PHRASES:
                    if deny in txt:
                        faults.append(
                            {
                                "category": "liq_overclaim",
                                "location": loc,
                                "detail": f"12-06 前爆仓为强下限，禁止断定「{deny}」",
                            }
                        )
            if not loc_has_book and _has_metric_number_claim(
                txt, _BOOK_NUM_RE, ("无盘口", "缺盘口")
            ):
                faults.append(
                    {
                        "category": "book_overclaim",
                        "location": loc,
                        "detail": "该阶段无盘口深度数据，不得引用盘口深度数值",
                    }
                )
            loc_book_low_base = (
                bool(p_pack.get("book_low_base"))
                if p_pack is not None
                else all_book_low_base
            )
            if loc_book_low_base and _BOOK_DEPTH_CHG_PCT_RE.search(txt):
                faults.append(
                    {
                        "category": "book_overclaim",
                        "location": loc,
                        "detail": (
                            "该阶段盘口基数 < $1,000（LOW_BASE），不得引用深度变化%"
                        ),
                    }
                )
            if not loc_has_basis and _has_metric_number_claim(
                txt, _BASIS_NUM_RE, ("无基差", "缺基差")
            ):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": "该阶段无基差数据，不得引用基差数值",
                    }
                )
            if not loc_has_tpos and _has_metric_number_claim(
                txt, _TPOS_NUM_RE, ("无大户持仓", "缺大户持仓")
            ):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            "该阶段无大户持仓比数据，不得编造或引用大户持仓比数值"
                        ),
                    }
                )
            if not loc_has_acc and _has_metric_number_claim(
                txt,
                _ACC_NUM_RE,
                ("无账户多空", "缺账户多空", "无全部账户", "缺全部账户"),
            ):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": "该阶段无全部账户多空比数据，不得编造或引用该数值",
                    }
                )
            if not loc_has_tacc and _has_metric_number_claim(
                txt, _TACC_NUM_RE, ("无大户账户", "缺大户账户")
            ):
                faults.append(
                    {
                        "category": "missing_metric_claim",
                        "location": loc,
                        "detail": (
                            "该阶段无大户账户人数多空比数据，不得编造或引用该数值"
                        ),
                    }
                )
            if loc.startswith("timeline["):
                unmatched_tl = _extract_unmatched_numbers(
                    txt,
                    timeline_nums,
                    extra_structural_re=_TIMELINE_STRUCTURAL_RE,
                    expand_compact_liq=True,
                )
                if unmatched_tl:
                    faults.append(
                        {
                            "category": "number_mismatch",
                            "location": loc,
                            "detail": (
                                "以下数字未在逐分钟时间线区块中找到对应值："
                                + ", ".join(unmatched_tl[:6])
                            ),
                        }
                    )
            elif not loc.endswith(".metric"):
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
    """Return non-blocking audit cues for lead Claude in ``--list-written``."""
    if not isinstance(report, Mapping):
        return []
    warnings: list[str] = []
    entries = _collect_text_entries(report)
    combined = "\n".join(txt for _, txt in entries)
    pack_by_id = {str(p["id"]): p for p in (pack.get("phases") or ())}

    for phrase in _CLICHE_WARNING_PHRASES:
        locs = [loc for loc, txt in entries if phrase in txt]
        if locs:
            warnings.append(
                f"套话提醒：出现「{phrase}」（{', '.join(locs[:3])}），请核查是否空话"
            )

    # Warn on 「获利盘回吐」 when phase OI did not drop (§4.4)
    for ph in report.get("phases") or ():
        if not isinstance(ph, Mapping):
            continue
        pid = str(ph.get("id") or "")
        drv = str(ph.get("driver") or "")
        p_pack = pack_by_id.get(pid)
        if "获利盘回吐" in drv and p_pack is not None:
            oic_chg = (p_pack.get("oi_coin") or {}).get("chg_pct")
            if oic_chg is None or float(oic_chg) >= 0.0:
                warnings.append(
                    f"过度归因：{pid} 写「获利盘回吐」但 oi_coin 未下降 ({oic_chg}%)"
                )

    # §2.6: cycle_high_exceeds_top not mentioned
    win = pack.get("window") or {}
    if win.get("cycle_high_exceeds_top") and win.get("cycle_max_high") is not None:
        max_hi_s = str(win["cycle_max_high"])
        if max_hi_s not in combined:
            warnings.append(
                f"遗漏插针高点：周期最高小时价 {max_hi_s}"
                f"（{win.get('cycle_max_high_at')}）高于记录顶价但正文未提及"
            )

    # §2.6: major single-hour OI swing or top liq hour not mentioned
    me = pack.get("major_events") or {}
    swings = me.get("oi_coin_swings_gt10pct") or []
    if swings:
        top_sw = swings[0]
        at_bj = str(top_sw.get("at_bj") or "")
        chg_s = str(abs(float(top_sw.get("chg_pct") or 0)))
        if at_bj and at_bj not in combined and chg_s not in combined:
            warnings.append(
                f"遗漏关键事件：最大单小时持仓(币)变动 "
                f"{at_bj} ({top_sw.get('chg_pct'):+.1f}%) 未在正文提及"
            )
    top_sliq = (me.get("top_short_liq_hours") or [])[:1]
    if top_sliq:
        e = top_sliq[0]
        if (
            str(e.get("short_liq_k")) not in combined
            and str(e.get("at_bj")) not in combined
        ):
            warnings.append(
                f"遗漏爆仓峰值：最大单小时空爆 {e['at_bj']} "
                f"{e['short_liq_k']}k 未在正文提及"
            )
    top_lliq = (me.get("top_long_liq_hours") or [])[:1]
    if top_lliq:
        e = top_lliq[0]
        if (
            str(e.get("long_liq_k")) not in combined
            and str(e.get("at_bj")) not in combined
        ):
            warnings.append(
                f"遗漏爆仓峰值：最大单小时多爆 {e['at_bj']} "
                f"{e['long_liq_k']}k 未在正文提及"
            )

    # §2.6: cohort reviewed_count < 10 while anomalies cites percentiles
    reviewed_n = int((pack.get("library_comparison") or {}).get("reviewed_count") or 0)
    if reviewed_n < 10:
        for anom in report.get("anomalies") or ():
            if not isinstance(anom, Mapping):
                continue
            summ = str(anom.get("summary") or "")
            if any(tok in summ for tok in ("分位", "最极端", "排第", "前 ")):
                warnings.append(
                    f"样本偏小：已审核样本仅 {reviewed_n} 个（<10），"
                    "anomalies 不宜过度强调分位"
                )
                break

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
    post = (pack.get("aggregates") or {}).get("post_end_state") or {}
    end_bj = post.get("as_of_bj") or (pack.get("window") or {}).get("end_bj") or ""
    lines: list[str] = [
        f"# {pack['coin']} 周期深度报告 · 周期 {pack['cycle_id']} · 已结束",
        "时间均为北京时间（UTC+8）。数字全部由程序从 OKX 特征表算出；"
        "持仓量一律按「币的个数」（oi_coin = oi_usd ÷ 价格）计，不用美元金额。",
        "",
        "## 一句话",
        str(report.get("one_liner") or "").strip(),
    ]

    pack_by_id = {p["id"]: p for p in pack.get("phases") or ()}
    lines.extend(["", "## 逐段走势"])
    for ph in report.get("phases") or ():
        pid = ph.get("id")
        p_pack = pack_by_id.get(pid)
        px_cell = _format_phase_price_cell(p_pack) if p_pack else "—"
        oi_cell = _format_phase_oi_cell(p_pack) if p_pack else "—"
        label = str(ph.get("label") or "").strip()
        time_cell = f"{ph.get('start_bj', '')}–{ph.get('end_bj', '')}"
        driver = str(ph.get("driver") or "").strip()
        lines.append(
            f"- **{pid} {label}**（{time_cell}）｜价 {px_cell}｜持仓 {oi_cell}"
        )
        lines.append(f"  {driver}")

    tl_bullets = [
        str(b).strip()
        for b in (report.get("timeline") or ())
        if isinstance(b, str) and b.strip()
    ]
    if tl_bullets:
        lines.extend(["", "## 逐分钟时间线：谁先动、谁跟进"])
        for bullet in tl_bullets:
            lines.append(f"- {bullet}")

    anomalies = report.get("anomalies") or []
    if anomalies:
        reviewed_n = (pack.get("library_comparison") or {}).get("reviewed_count", 0)
        lines.extend(["", f"## 和特征库 {reviewed_n} 个已审核周期比，哪里反常"])
        for item in anomalies:
            lines.append(f"- **{item.get('metric', '')}**：{item.get('summary', '')}")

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

    post_heading = f"## 结束后状态（截至 {end_bj}）" if end_bj else "## 结束后状态"
    lines.extend(["", post_heading, str(report.get("post_end_state") or "").strip()])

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
                "（必须逐条落实，但正文与数据缺口不得提及改稿过程）\n" + clean
            )
    if prior_faults:
        fault_lines = ["## 代码校验未通过的问题（请逐条修正，正文不得提及校验过程）"]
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
    (
        coalesce(r.rewrite_count, 0) > 0
        OR (r.lead_note IS NOT NULL AND btrim(r.lead_note) <> '')
    ) AS is_rewrite,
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
    is_rewrite DESC,
    is_lint_retry DESC,
    is_rich_era DESC,
    c.trigger_at DESC,
    c.id DESC
LIMIT $3
"""

PASSED_REGEN_SQL = """
SELECT
    c.id,
    c.symbol,
    c.direction,
    c.status,
    c.start_at,
    c.start_price,
    coalesce(c.top_at, c.extreme_at) AS top_at,
    coalesce(c.extreme_at, c.top_at) AS extreme_at,
    coalesce(c.top_price, c.extreme_price) AS top_price,
    coalesce(c.extreme_price, c.top_price) AS extreme_price,
    c.end_at,
    c.end_reason,
    c.low_price,
    c.rise_pct,
    c.fall_pct,
    r.id AS report_id,
    r.version AS report_version
FROM okxlib.library_cycle_reports r
JOIN okxlib.library_cycles c ON c.id = r.cycle_id
WHERE r.status = 'passed'
  AND c.direction = 'up'
  AND c.status = 'complete'
  AND c.end_at IS NOT NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND ($1::bigint[] IS NULL OR r.cycle_id = ANY($1::bigint[]))
ORDER BY r.cycle_id ASC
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
    r.attempts,
    r.lead_note,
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
        # Fetch cohort metrics ONCE outside the advisory lock (P1-3)
        cohort_rows = await fetch_library_cohort_metrics(conn)
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                ELIGIBLE_EXPORT_SQL,
                now_utc,
                target_ids,
                int(limit),
                OKX_TOP_POS_LS_1M_START,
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
                    pack = await build_okx_report_pack(
                        conn, cycle, library_cohort=cohort_rows, now=now_utc
                    )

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

                claim_token = f"okxrep-{cid}-{uuid4().hex[:12]}"

                await conn.execute(
                    """
                    INSERT INTO okxlib.library_cycle_reports (
                        cycle_id, version, status, mode, claim_token, pack,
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
                        claim_token = EXCLUDED.claim_token,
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
                    claim_token,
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
                        "task_id": claim_token,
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

                stored_token = row["claim_token"]
                if not stored_token or str(item_task_id or "") != str(stored_token):
                    skipped += 1
                    continue

                pack = _decode_json(row["pack"]) or {}
                attempts = int(row["attempts"] or 0)
                faults = lint_report(pack, resp)

                if faults:
                    next_attempts = attempts + 1
                    new_status = (
                        "failed" if next_attempts >= MAX_REPORT_ATTEMPTS else "pending"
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
                        "    claim_token = NULL, next_at = $4, audit = $5::jsonb, "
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
                        "    claim_token = NULL, attempts = 0, updated_at = $6 "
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
    """Return ``written`` reports with ``pack_summary`` for lead Claude audit."""
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    async with _acquire(db) as conn:
        rows = await conn.fetch(LIST_WRITTEN_SQL, target_ids)

    items: list[dict[str, Any]] = []
    for r in rows:
        pack = _decode_json(r["pack"]) or {}
        audit = _decode_json(r["audit"]) or {}
        warnings = audit.get("warnings")
        if not isinstance(warnings, list):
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
                "pack_summary": build_pack_summary(pack),
                "writer_model": r["writer_model"],
                "rewrite_count": int(r["rewrite_count"] or 0),
                "attempts": int(r["attempts"] or 0),
                "lead_note": r["lead_note"],
                "updated_at": _iso(r["updated_at"]),
            }
        )
    return items


async def show_report_pack(db: Any, cycle_id: int) -> dict[str, Any] | None:
    """Return stored pack (or freshly built pack) for a single cycle."""
    async with _acquire(db) as conn:
        row = await conn.fetchrow(
            "SELECT pack FROM okxlib.library_cycle_reports WHERE cycle_id = $1",
            int(cycle_id),
        )
        if row is not None and row["pack"] is not None:
            pack = _decode_json(row["pack"])
            if isinstance(pack, Mapping):
                return dict(pack)
        cycle = await conn.fetchrow(
            "SELECT * FROM okxlib.library_cycles WHERE id = $1",
            int(cycle_id),
        )
        if cycle is None:
            return None
        return await build_okx_report_pack(conn, dict(cycle))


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
                    claim_token = NULL,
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
    """Flag ``written``/``passed`` reports back to ``pending`` (§3.5).

    Increments ``rewrite_count``, resets ``attempts = 0``, clears prior lint
    errors and ``claimed_until``/``claim_token``, and stores ``lead_note``.
    """
    ids = [int(cid) for cid in cycle_ids]
    clean_note = sanitize_lead_note(note)
    if not clean_note:
        raise ValueError("--note is required and must be non-empty")
    if not ids:
        return {"flagged": [], "skipped": [], "note": clean_note}
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    flagged_iso = now_utc.isoformat()
    audit_payload = json.dumps(
        {
            "stage": "lead_flag",
            "verdict": "fail",
            "faults": [],
            "lead_verdict": "flag",
            "lead_note": clean_note,
            "flagged_at": flagged_iso,
        },
        ensure_ascii=False,
    )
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
                    claim_token = NULL,
                    next_at = $3,
                    audit = $4::jsonb,
                    updated_at = $3
                WHERE cycle_id = ANY($1::bigint[])
                  AND status IN ('written', 'passed', 'failed')
                RETURNING cycle_id
                """,
                ids,
                clean_note,
                now_utc,
                audit_payload,
            )
    flagged_set = {int(r["cycle_id"]) for r in rows}
    return {
        "flagged": [cid for cid in ids if cid in flagged_set],
        "skipped": [cid for cid in ids if cid not in flagged_set],
        "note": clean_note,
    }


async def regenerate_passed_reports(
    db: Any,
    cycle_ids: Sequence[int] | None = None,
    *,
    dry_run: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Rebuild v5 packs (with 1m timeline) for passed cycles and re-queue them."""
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    requeued: list[int] = []
    details: list[dict[str, Any]] = []

    async with _acquire(db) as conn:
        cohort_rows = await fetch_library_cohort_metrics(conn)
        rows = await conn.fetch(PASSED_REGEN_SQL, target_ids)
        for row in rows:
            cycle = dict(row)
            cid = int(cycle["id"])
            # Build v5 pack outside any write lock or open transaction (P0-3).
            pack = await build_okx_report_pack(
                conn, cycle, library_cohort=cohort_rows, now=now_utc
            )
            tl_text = format_timeline_for_prompt(pack.get("timeline"))
            tl_tokens = round(len(tl_text) / TIMELINE_CHARS_PER_TOKEN)
            tl_count = int((pack.get("timeline") or {}).get("count") or 0)
            if not dry_run:
                async with conn.transaction():
                    await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                    updated = await conn.fetchrow(
                        """
                        UPDATE okxlib.library_cycle_reports
                        SET status = 'pending',
                            version = version + 1,
                            pack = $2::jsonb,
                            prompt_version = $3,
                            attempts = 0,
                            rewrite_count = 0,
                            claimed_until = NULL,
                            claim_token = NULL,
                            audit = NULL,
                            lead_note = NULL,
                            auditor_model = NULL,
                            next_at = $4,
                            last_cycle_start_at = $5,
                            last_cycle_extreme_at = $6,
                            last_cycle_end_at = $7,
                            last_cycle_extreme_price = $8,
                            last_cycle_low_price = $9,
                            last_cycle_status = $10,
                            updated_at = $4
                        WHERE cycle_id = $1
                          AND status = 'passed'
                        RETURNING cycle_id
                        """,
                        cid,
                        json.dumps(pack, allow_nan=False),
                        REPORT_PROMPT_VERSION,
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
                    )
                if updated is None:
                    continue
            requeued.append(cid)
            details.append(
                {
                    "cycle_id": cid,
                    "symbol": str(cycle["symbol"]),
                    "pack_version": int(pack.get("pack_version") or PACK_VERSION),
                    "timeline_moments": tl_count,
                    "timeline_tokens_est": tl_tokens,
                }
            )

    requeued_set = set(requeued)
    skipped = (
        [cid for cid in target_ids if cid not in requeued_set]
        if target_ids is not None
        else []
    )
    return {
        "requeued": requeued,
        "skipped": skipped,
        "dry_run": bool(dry_run),
        "details": details,
    }


async def retry_failed_reports(
    db: Any,
    cycle_ids: Sequence[int] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Reset ``failed`` reports back to ``pending`` with ``attempts = 0`` (P1-5)."""
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    now_utc = _as_utc(now) if now is not None else datetime.now(UTC)
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            rows = await conn.fetch(
                """
                UPDATE okxlib.library_cycle_reports
                SET status = 'pending',
                    attempts = 0,
                    claimed_until = NULL,
                    claim_token = NULL,
                    next_at = $2,
                    audit = NULL,
                    updated_at = $2
                WHERE status = 'failed'
                  AND ($1::bigint[] IS NULL OR cycle_id = ANY($1::bigint[]))
                RETURNING cycle_id
                """,
                target_ids,
                now_utc,
            )
    retried_set = {int(r["cycle_id"]) for r in rows}
    if target_ids is None:
        return {"retried": sorted(retried_set), "skipped": []}
    return {
        "retried": [cid for cid in target_ids if cid in retried_set],
        "skipped": [cid for cid in target_ids if cid not in retried_set],
    }


async def release_report_claims(
    db: Any,
    cycle_ids: Sequence[int] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Release running/claimed rows back to ``pending`` without changing attempts."""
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
                    claim_token = NULL,
                    updated_at = $2
                WHERE ($1::bigint[] IS NULL OR cycle_id = ANY($1::bigint[]))
                  AND (status = 'running' OR claimed_until IS NOT NULL)
                RETURNING cycle_id
                """,
                target_ids,
                now_utc,
            )
    released = [int(r["cycle_id"]) for r in rows]
    return {"released": released}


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
        help="claim up to N eligible okxlib cycles and print JSON list to stdout",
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
        "--show-pack",
        type=int,
        default=None,
        metavar="ID",
        help="print formatted pack for cycle ID to stdout for lead inspection",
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
        "--retry-failed",
        default=None,
        metavar="IDS",
        help="comma-separated cycle IDs (or 'all') to reset failed -> pending",
    )
    parser.add_argument(
        "--regen-passed",
        default=None,
        metavar="IDS",
        help=(
            "comma-separated passed cycle IDs (or 'all'; prefer small batches) "
            "to rebuild v5 packs and re-queue as pending"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="preview --regen-passed without mutating okxlib.library_cycle_reports",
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
            args.show_pack is not None,
            args.approve is not None,
            args.flag is not None,
            args.retry_failed is not None,
            args.regen_passed is not None,
            args.release is not None,
            args.status,
        )
    )
    if actions != 1:
        sys.stderr.write(
            "Specify exactly one action: --export, --apply-responses, "
            "--list-written, --show-pack, --approve, --flag, "
            "--retry-failed, --regen-passed, --release, or --status\n"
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
        if args.show_pack is not None:
            pack = await show_report_pack(pool, args.show_pack)
            if pack is None:
                sys.stderr.write(f"cycle {args.show_pack} not found\n")
                return 1
            print(format_pack_for_prompt(pack))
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
        if args.retry_failed is not None:
            rf_ids = (
                None
                if args.retry_failed.strip().lower() == "all"
                else parse_cycle_ids(args.retry_failed)
            )
            res = await retry_failed_reports(pool, cycle_ids=rf_ids)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if args.regen_passed is not None:
            rg_ids = (
                None
                if args.regen_passed.strip().lower() == "all"
                else parse_cycle_ids(args.regen_passed)
            )
            res = await regenerate_passed_reports(
                pool, cycle_ids=rg_ids, dry_run=bool(args.dry_run)
            )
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
