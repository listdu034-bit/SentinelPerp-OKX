"""Deterministic data pack builder for OKX v3 deep per-cycle reports.

Reads ``public.market_features_1m`` and ``public.feature_hourly`` strictly
read-only and compares against reviewed ``okxlib.library_cycles`` rows.
Encodes OKX-specific data rules (Review §§1, 4):
- OI in coin count (``oi_coin = oi_usd / close``); never use ``oi_usd``.
- Strict status-column filtering on ``market_features_1m`` (``trade_status``,
  ``oi_status``, ``funding_status``, ``basis_status``, ``obi_10bps_status``,
  ``account_ls_status``, ``top_account_ls_status``, ``top_position_ls_status``,
  ``liq_status``); uncollected trade hours emit ``NULL``, never ``0.0``;
  ``ZERO`` book depth minutes (``0.0``) are retained so thin books are unbiased.
- Liquidations from 2026-11-05 UTC; OKX WS rate-limited -> always lower bound;
  phases before ``LIQ_LATE_FIX_UTC`` (2026-12-06 00:00 UTC) flagged
  ``liq_lower_bound_strong``.
- Book ``obi_10bps`` / ``bid_depth_10bps_usd`` / ``ask_depth_10bps_usd`` from
  2026-11-08 12:33 UTC; depth % change vs pre-start marked ``LOW_BASE`` and
  suppressed when base depth < $1,000.
- ``account_ls_ratio`` = 全部账户多空比 (from ~11-08); ``top_account_ls_ratio``
  = 大户账户人数多空比 (from ~11-08); ``top_position_ls_ratio`` coalesces 1m
  live with pre-12-13 ``feature_hourly.top_position_ls_last`` seed and records
  source (``1m`` / ``hourly_seed`` / ``mixed`` / ``missing``).
- OKX funding rate stored as decimal (``0.0001`` = ``0.01%``); historical
  settlement interval is unrecorded (default 8h, hot coins may be 4h/2h/1h);
  neutral ~0.01%/8h.
- Max 8 contiguous phases with precomputed ratios (``vol_vs_pre_x``,
  ``delta_vol_pct``, ``oi_coin.chg_pct``, ``short_liq_vol_pct``,
  ``long_liq_vol_pct``, ``depth_chg_vs_pre_pct``, ``basis_bps`` start/end/mean).
- Complete-cycle ``post_end_state`` (「结束后状态（截至 end）」) in Beijing time.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

from backend.features.hourly import HOUR
from backend.library.okx_atoms import MINUTE_COLUMNS, compute_atoms

UTC = timezone.utc
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

# OKX data availability & quality cutoffs (UTC)
OKX_LIQ_START = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
LIQ_LATE_FIX_UTC = datetime(2026, 12, 6, 0, 0, tzinfo=UTC)
OKX_LIQ_LATE_CUTOFF = LIQ_LATE_FIX_UTC
OKX_BOOK_START = datetime(2026, 11, 8, 12, 33, tzinfo=UTC)
OKX_TOP_POS_LS_1M_START = datetime(2026, 12, 13, 3, 1, tzinfo=UTC)
OKX_TOP_POS_LS_START = OKX_TOP_POS_LS_1M_START
OKX_DOWNTIME_START_UTC = datetime(2026, 11, 12, 9, 35, tzinfo=UTC)
OKX_DOWNTIME_END_UTC = datetime(2026, 11, 14, 3, 36, tzinfo=UTC)
OKX_DOWNTIME_NOTE_BJ = "11-12 17:35 至 11-14 11:35（北京时间）采集停机，期间数据缺失"

LOW_BASE_DEPTH_USD = 1000.0
OKX_NEUTRAL_FUNDING_PCT = 0.01
MIN_COVERAGE_PCT = 80.0

WINDOW_PAD_HOURS = 48
PRIOR_7D_HOURS = 7 * 24
PHASE_ZIGZAG_THRESHOLD = 0.08
OI_FLIP_MIN_PCT = 0.05
BIG_HOUR_MOVE_PCT = 0.15
MAJOR_OI_SWING_PCT = 10.0
MAX_PHASES = 8
CROWD_CHG_THRESHOLD_PCT = 10.0
PACK_VERSION = 5

# Part B (doc 55): per-cycle 1m timeline around key atom moments
MINUTE = timedelta(minutes=1)
TIMELINE_MIN_MOMENTS = 12
TIMELINE_MAX_MOMENTS = 16
TIMELINE_MERGE_SECONDS = 10 * 60
TIMELINE_FINE_PAD_MIN = 5
TIMELINE_COARSE_PAD_MIN = 15
TIMELINE_TOKEN_BUDGET = 8000
TIMELINE_CHARS_PER_TOKEN = 1.6
TIMELINE_MAX_CHARS = int(TIMELINE_TOKEN_BUDGET * TIMELINE_CHARS_PER_TOKEN)
TIMELINE_MAX_SAME_ATOM_PER_PHASE = 1
TIMELINE_MAX_SAME_ATOM_BACKFILL = 2
TIMELINE_PHASE_QUOTAS: tuple[tuple[str, int, int], ...] = (
    ("pre_start", 2, 2),
    ("rise", 5, 6),
    ("top", 3, 4),
    ("fall", 3, 4),
)
TIMELINE_PHASE_LABELS_ZH: dict[str, str] = {
    "pre_start": "起涨前",
    "rise": "上涨",
    "top": "见顶",
    "fall": "下跌",
}
TIMELINE_COLUMNS: tuple[str, ...] = (
    "t",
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
)

PACK_FACTS: tuple[str, ...] = (
    "OKX 资金费率历史结算周期未记录（默认 8h，热门币可缩短至 4h/2h/1h），"
    "中性基准约 0.01%/8h（合约贴近指数），不是最低档（费率可转负）。",
    "持仓量一律按币的个数（oi_coin = oi_usd / price_close）计量，"
    "绝不用美元金额（oi_usd）解释开平仓。",
    "持仓量下降同时平掉一份多单和一份空单，不能单独断定为多头平仓，"
    "必须结合主动净买（delta）、基差（basis）和大户持仓比一起判断。",
    "account_ls 是全部账户多空比（不是仅散户）；top_account_ls 是大户账户"
    "人数多空比；account_ls < 1 且 top_position_ls > 1 仅说明平均每户多单量"
    "大于空单量，不代表杠杆更高；缺失字段必须写缺失，绝不编造。",
    "爆仓数据自 2026-11-05 起采集，因 OKX WebSocket 限频推送，一律仅为下限；"
    "2026-12-06 00:00 UTC 前约 11% 爆仓延迟到达，相关阶段标为 "
    "liq_lower_bound_strong（强下限），绝不可据此断言无强平冲击。",
    "盘口 10bps 深度与 OBI 自 2026-11-08 12:33 UTC 起采集，此前无盘口数据；"
    "基数深度 < $1,000 时标为 LOW_BASE，深度变化%已置空且无意义，禁止引用。",
    "基差为标记价对指数价基差（bps）；系统无现货数据，"
    "绝不得在正文断定现货主导或现货推动（仅可在推测区标注假设）。",
    "所有时间均为北京时间（Asia/Shanghai，UTC+8）。",
)

HOURLY_1M_AGG_SQL = """
WITH agg AS (
    SELECT
        date_trunc('hour', time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS hour,
        (array_agg(coalesce(price_open, price_close) ORDER BY time ASC) FILTER (
            WHERE coalesce(price_open, price_close) > 0
              AND coalesce(price_open, price_close) < 'Infinity'
        ))[1] AS open,
        max(coalesce(price_high, price_close)) FILTER (
            WHERE coalesce(price_high, price_close) > 0
              AND coalesce(price_high, price_close) < 'Infinity'
        ) AS high,
        min(coalesce(price_low, price_close)) FILTER (
            WHERE coalesce(price_low, price_close) > 0
              AND coalesce(price_low, price_close) < 'Infinity'
        ) AS low,
        (array_agg(price_close ORDER BY time DESC) FILTER (
            WHERE price_close > 0 AND price_close < 'Infinity'
        ))[1] AS close,
        count(*) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
        )::int AS trade_minutes,
        sum(volume_usd) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
        ) AS volume_usd,
        sum(
            CASE
                WHEN buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
                     AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
                     AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity'
                    THEN buy_volume_usd - sell_volume_usd
                WHEN delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity'
                    THEN delta_usd
                ELSE NULL
            END
        ) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
        ) AS delta_usd,
        sum(volume_usd) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
              AND (
                  (buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
                   AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
                   AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity')
                  OR (delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity')
              )
        ) AS delta_paired_volume_usd,
        count(*) FILTER (
            WHERE oi_status = 'VALID'
              AND oi_usd > 0 AND oi_usd < 'Infinity'
              AND price_close > 0 AND price_close < 'Infinity'
        )::int AS oi_minutes,
        (array_agg(oi_usd / price_close ORDER BY time DESC) FILTER (
            WHERE oi_status = 'VALID'
              AND oi_usd > 0 AND oi_usd < 'Infinity'
              AND price_close > 0 AND price_close < 'Infinity'
        ))[1] AS oi_coin,
        (array_agg(funding_rate ORDER BY time DESC) FILTER (
            WHERE funding_status = 'VALID'
              AND funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
        ))[1] AS funding_rate,
        (array_agg(account_ls_ratio ORDER BY time DESC) FILTER (
            WHERE account_ls_status = 'VALID'
              AND account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
        ))[1] AS account_ls,
        (array_agg(top_position_ls_ratio ORDER BY time DESC) FILTER (
            WHERE top_position_ls_status = 'VALID'
              AND top_position_ls_ratio > 0
              AND top_position_ls_ratio < 'Infinity'
        ))[1] AS top_position_ls_1m,
        (array_agg(top_account_ls_ratio ORDER BY time DESC) FILTER (
            WHERE top_account_ls_status = 'VALID'
              AND top_account_ls_ratio > 0
              AND top_account_ls_ratio < 'Infinity'
        ))[1] AS top_account_ls,
        CASE
            WHEN count(*) FILTER (
                WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
                  AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
            ) > 0
            THEN coalesce(
                sum(long_liq_usd) FILTER (
                    WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
                      AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
                      AND long_liq_usd >= 0 AND long_liq_usd < 'Infinity'
                ),
                0.0
            )
            ELSE NULL
        END AS long_liq_usd,
        CASE
            WHEN count(*) FILTER (
                WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
                  AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
            ) > 0
            THEN coalesce(
                sum(short_liq_usd) FILTER (
                    WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
                      AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
                      AND short_liq_usd >= 0 AND short_liq_usd < 'Infinity'
                ),
                0.0
            )
            ELSE NULL
        END AS short_liq_usd,
        count(*) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
              AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
        )::int AS liq_minutes,
        sum(long_liq_usd) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
              AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
              AND trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
              AND long_liq_usd >= 0 AND long_liq_usd < 'Infinity'
        ) AS liq_paired_long_liq_usd,
        sum(short_liq_usd) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
              AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
              AND trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
              AND short_liq_usd >= 0 AND short_liq_usd < 'Infinity'
        ) AS liq_paired_short_liq_usd,
        sum(volume_usd) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
              AND liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
              AND trade_status IN ('VALID', 'ZERO')
              AND volume_usd >= 0 AND volume_usd < 'Infinity'
        ) AS liq_paired_volume_usd,
        count(*) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-08 12:33:00+00'
              AND obi_10bps_status IN ('VALID', 'ZERO')
        )::int AS book_minutes,
        avg(bid_depth_10bps_usd) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-08 12:33:00+00'
              AND obi_10bps_status IN ('VALID', 'ZERO')
              AND bid_depth_10bps_usd >= 0
              AND bid_depth_10bps_usd < 'Infinity'
        ) AS bid_depth_10bps_usd,
        avg(ask_depth_10bps_usd) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-08 12:33:00+00'
              AND obi_10bps_status IN ('VALID', 'ZERO')
              AND ask_depth_10bps_usd >= 0
              AND ask_depth_10bps_usd < 'Infinity'
        ) AS ask_depth_10bps_usd,
        avg(obi_10bps) FILTER (
            WHERE time >= TIMESTAMPTZ '2026-11-08 12:33:00+00'
              AND obi_10bps_status = 'VALID'
              AND obi_10bps IS NOT NULL AND abs(obi_10bps) < 'Infinity'
        ) AS obi_10bps,
        avg(avg_trade_size_usd) FILTER (
            WHERE trade_status IN ('VALID', 'ZERO')
              AND avg_trade_size_usd > 0 AND avg_trade_size_usd < 'Infinity'
        ) AS avg_trade_size_usd,
        avg(basis_mark_index_bps) FILTER (
            WHERE basis_status = 'VALID'
              AND basis_mark_index_bps IS NOT NULL
              AND abs(basis_mark_index_bps) < 'Infinity'
        ) AS basis_bps,
        count(*)::int AS minutes
    FROM public.market_features_1m
    WHERE symbol = $1
      AND time >= $2::timestamptz
      AND time < $3::timestamptz
    GROUP BY 1
)
SELECT
    a.hour,
    a.open,
    a.high,
    a.low,
    a.close,
    a.trade_minutes,
    a.volume_usd,
    a.delta_usd,
    a.delta_paired_volume_usd,
    a.oi_minutes,
    a.oi_coin,
    a.funding_rate,
    a.account_ls,
    coalesce(
        a.top_position_ls_1m,
        CASE
            WHEN fh.top_position_ls_last > 0
             AND fh.top_position_ls_last < 'Infinity'
            THEN fh.top_position_ls_last
            ELSE NULL
        END
    ) AS top_position_ls,
    CASE
        WHEN a.top_position_ls_1m IS NOT NULL THEN '1m'
        WHEN fh.top_position_ls_last > 0
         AND fh.top_position_ls_last < 'Infinity'
            THEN 'hourly_seed'
        ELSE NULL
    END AS top_position_ls_source,
    a.top_account_ls,
    a.long_liq_usd,
    a.short_liq_usd,
    a.liq_minutes,
    a.liq_paired_long_liq_usd,
    a.liq_paired_short_liq_usd,
    a.liq_paired_volume_usd,
    a.book_minutes,
    a.bid_depth_10bps_usd,
    a.ask_depth_10bps_usd,
    a.obi_10bps,
    a.avg_trade_size_usd,
    a.basis_bps,
    a.minutes
FROM agg a
LEFT JOIN public.feature_hourly fh
    ON fh.symbol = $1 AND fh.hour = a.hour
ORDER BY a.hour ASC
"""

HOURLY_FALLBACK_SQL = """
SELECT
    hour,
    open,
    high,
    low,
    close,
    coalesce(trade_minutes, 0)::int AS trade_minutes,
    CASE
        WHEN coalesce(trade_minutes, 0) > 0 THEN volume_usd
        ELSE NULL
    END AS volume_usd,
    CASE
        WHEN coalesce(trade_minutes, 0) > 0 THEN delta_usd
        ELSE NULL
    END AS delta_usd,
    CASE
        WHEN coalesce(trade_minutes, 0) > 0 AND delta_usd IS NOT NULL THEN volume_usd
        ELSE NULL
    END AS delta_paired_volume_usd,
    coalesce(oi_minutes, 0)::int AS oi_minutes,
    CASE
        WHEN oi_usd > 0 AND oi_usd < 'Infinity'
         AND close > 0 AND close < 'Infinity'
        THEN oi_usd / close
        ELSE NULL
    END AS oi_coin,
    coalesce(funding_last, funding_avg) AS funding_rate,
    CASE
        WHEN account_ls_last > 0 AND account_ls_last < 'Infinity'
        THEN account_ls_last
        ELSE NULL
    END AS account_ls,
    CASE
        WHEN top_position_ls_last > 0 AND top_position_ls_last < 'Infinity'
        THEN top_position_ls_last
        ELSE NULL
    END AS top_position_ls,
    CASE
        WHEN top_position_ls_last > 0 AND top_position_ls_last < 'Infinity'
        THEN 'hourly_seed'
        ELSE NULL
    END AS top_position_ls_source,
    CASE
        WHEN top_account_ls_last > 0 AND top_account_ls_last < 'Infinity'
        THEN top_account_ls_last
        ELSE NULL
    END AS top_account_ls,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN long_liq_usd
        ELSE NULL
    END AS long_liq_usd,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN short_liq_usd
        ELSE NULL
    END AS short_liq_usd,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN coalesce(trade_minutes, 60)::int
        ELSE 0
    END AS liq_minutes,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN long_liq_usd
        ELSE NULL
    END AS liq_paired_long_liq_usd,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN short_liq_usd
        ELSE NULL
    END AS liq_paired_short_liq_usd,
    CASE
        WHEN hour >= TIMESTAMPTZ '2026-11-05 00:00:00+00'
         AND coalesce(trade_minutes, 0) > 0
        THEN volume_usd
        ELSE NULL
    END AS liq_paired_volume_usd,
    CASE
        WHEN hour + INTERVAL '1 hour' > TIMESTAMPTZ '2026-11-08 12:33:00+00'
        THEN coalesce(obi_minutes, 0)::int
        ELSE 0
    END AS book_minutes,
    NULL::float8 AS bid_depth_10bps_usd,
    NULL::float8 AS ask_depth_10bps_usd,
    CASE
        WHEN hour + INTERVAL '1 hour' > TIMESTAMPTZ '2026-11-08 12:33:00+00'
         AND coalesce(obi_minutes, 0) > 0
        THEN obi_10bps_avg
        ELSE NULL
    END AS obi_10bps,
    NULL::float8 AS avg_trade_size_usd,
    CASE
        WHEN coalesce(basis_minutes, 0) > 0 THEN basis_avg
        ELSE NULL
    END AS basis_bps,
    coalesce(minutes, 0)::int AS minutes
FROM public.feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz
  AND hour < $3::timestamptz
ORDER BY hour ASC
"""

PRIOR_7D_VOL_SQL = """
SELECT volume_usd
FROM public.feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz
  AND hour < $3::timestamptz
  AND coalesce(trade_minutes, 0) > 0
  AND volume_usd IS NOT NULL
  AND volume_usd >= 0
  AND volume_usd < 'Infinity'
"""

LIBRARY_COHORT_METRICS_SQL = """
WITH reviewed AS (
    SELECT c.id, c.symbol, c.start_at, c.extreme_at, c.end_at
    FROM okxlib.library_cycles c
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND coalesce(c.end_reason, '') <> 'unverified'
      AND EXISTS (
          SELECT 1 FROM okxlib.library_cycle_reviews r
          WHERE r.cycle_id = c.id
            AND r.applied IS TRUE
            AND (
                r.verdict IN ('keep', 'adjust')
                OR (r.verdict = 'merge_next' AND (r.new_bounds->>'end_at') IS NOT NULL)
            )
      )
)
SELECT
    r.id,
    pre.oi_coin_pre,
    pre.vol_7d_mean,
    pre.acc_start,
    span.peak_oi_coin,
    span.min_acc,
    span.min_tpos,
    span.peak_vol,
    span.max_fr_pct
FROM reviewed r
LEFT JOIN LATERAL (
    SELECT
        (array_agg(fh.oi_usd / fh.close ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ))[1] AS oi_coin_pre,
        avg(fh.volume_usd) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '7 days'
              AND coalesce(fh.trade_minutes, 0) > 0
              AND fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS vol_7d_mean,
        (array_agg(fh.account_ls_last ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour <= r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ))[1] AS acc_start
    FROM public.feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at - interval '7 days'
      AND fh.hour <= r.start_at
) pre ON true
LEFT JOIN LATERAL (
    SELECT
        max(fh.oi_usd / fh.close) FILTER (
            WHERE fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ) AS peak_oi_coin,
        min(fh.account_ls_last) FILTER (
            WHERE fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ) AS min_acc,
        min(fh.top_position_ls_last) FILTER (
            WHERE fh.top_position_ls_last > 0 AND fh.top_position_ls_last < 'Infinity'
        ) AS min_tpos,
        max(fh.volume_usd) FILTER (
            WHERE coalesce(fh.trade_minutes, 0) > 0
              AND fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS peak_vol,
        max(coalesce(fh.funding_last, fh.funding_avg) * 100.0) FILTER (
            WHERE coalesce(fh.funding_last, fh.funding_avg) IS NOT NULL
              AND abs(coalesce(fh.funding_last, fh.funding_avg)) < 'Infinity'
        ) AS max_fr_pct
    FROM public.feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at
      AND fh.hour <= r.end_at
) span ON true
"""


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def fmt_bj(ts: datetime | str, *, end_of_hour: bool = False) -> str:
    local = _as_utc(ts).astimezone(SHANGHAI_TZ)
    return local.strftime("%m-%d %H:59" if end_of_hour else "%m-%d %H:00")


def fmt_bj_min(ts: datetime | str) -> str:
    return _as_utc(ts).astimezone(SHANGHAI_TZ).strftime("%m-%d %H:%M")


def fmt_bj_hm(ts: datetime | str) -> str:
    return _as_utc(ts).astimezone(SHANGHAI_TZ).strftime("%H:%M")


def _minute_timeline_sql() -> str:
    cols = ", ".join(MINUTE_COLUMNS)
    return (
        f"SELECT {cols} FROM public.market_features_1m "
        "WHERE symbol = $1 AND is_final = TRUE "
        "AND time >= $2 AND time <= $3 "
        "ORDER BY time ASC"
    )


def _minute_floor(ts: datetime | str) -> datetime:
    return _as_utc(ts).replace(second=0, microsecond=0)


def _extract_minute_row(
    raw: Mapping[str, Any],
    *,
    oi_div: float,
    price_digits: int,
) -> dict[str, Any] | None:
    raw_time = raw.get("time")
    if raw_time is None:
        return None
    t = _minute_floor(raw_time)
    if OKX_DOWNTIME_START_UTC <= t < OKX_DOWNTIME_END_UTC:
        return None
    t_end = t + MINUTE
    raw_px = _finite_pos(raw.get("price_close"))
    px = round(raw_px, price_digits) if raw_px is not None else None

    trade_status = str(raw.get("trade_status") or "")
    if trade_status == "VALID":
        vol_usd = _finite_nonneg(raw.get("volume_usd"))
        delta_usd = _finite(raw.get("delta_usd"))
    elif trade_status == "ZERO":
        v_raw = _finite_nonneg(raw.get("volume_usd"))
        d_raw = _finite(raw.get("delta_usd"))
        vol_usd = v_raw if v_raw is not None else 0.0
        delta_usd = d_raw if d_raw is not None else 0.0
    else:
        vol_usd = None
        delta_usd = None
    vol_k = round(vol_usd / 1e3, 1) if vol_usd is not None else None
    if vol_usd is not None and vol_usd > 0 and delta_usd is not None:
        d_pct: float | None = round(delta_usd / vol_usd * 100.0, 1)
    elif vol_usd == 0.0 and delta_usd is not None:
        d_pct = 0.0
    else:
        d_pct = None

    oi_time_raw = raw.get("oi_time")
    oi_time = _as_utc(oi_time_raw) if oi_time_raw is not None else None
    oi_ok = str(raw.get("oi_status") or "") == "VALID" and (
        oi_time is None or oi_time <= t_end
    )
    raw_oi_usd = _finite_pos(raw.get("oi_usd")) if oi_ok else None
    if raw_oi_usd is not None and raw_px is not None:
        oi_c: float | None = round((raw_oi_usd / raw_px) / oi_div, 2)
    else:
        oi_c = None

    acc_time_raw = raw.get("account_ls_time")
    acc_time = _as_utc(acc_time_raw) if acc_time_raw is not None else None
    acc_ok = (
        str(raw.get("account_ls_status") or "") == "VALID"
        and (acc_time is None or acc_time <= t_end)
    )
    acc = _round_opt(_finite_pos(raw.get("account_ls_ratio")), 3) if acc_ok else None

    tpos_time_raw = raw.get("top_position_ls_time")
    tpos_time = _as_utc(tpos_time_raw) if tpos_time_raw is not None else None
    tpos_ok = (
        t >= OKX_TOP_POS_LS_1M_START
        and str(raw.get("top_position_ls_status") or "") == "VALID"
        and (tpos_time is None or tpos_time <= t_end)
    )
    tpos = (
        _round_opt(_finite_pos(raw.get("top_position_ls_ratio")), 3)
        if tpos_ok
        else None
    )

    fr_time_raw = raw.get("funding_time")
    fr_time = _as_utc(fr_time_raw) if fr_time_raw is not None else None
    fr_ok = (
        str(raw.get("funding_status") or "") == "VALID"
        and (fr_time is None or fr_time <= t_end)
    )
    fr_raw = _finite(raw.get("funding_rate")) if fr_ok else None
    fr_bp = round(fr_raw * 1e4, 2) if fr_raw is not None else None

    bas_ok = str(raw.get("basis_status") or "") == "VALID"
    bas_bp = _round_opt(_finite(raw.get("basis_mark_index_bps")), 1) if bas_ok else None

    book_time_raw = raw.get("book_time")
    book_time = _as_utc(book_time_raw) if book_time_raw is not None else None
    obi_ok = (
        t >= OKX_BOOK_START
        and str(raw.get("obi_10bps_status") or "") == "VALID"
        and (book_time is None or book_time <= t_end)
    )
    obi = _round_opt(_finite(raw.get("obi_10bps")), 2) if obi_ok else None

    liq_ok = t >= OKX_LIQ_START and str(raw.get("liq_status") or "") in (
        "OBSERVED",
        "NONE_OBSERVED",
    )
    if liq_ok:
        lliq_usd: float | None = _finite_nonneg(raw.get("long_liq_usd")) or 0.0
        sliq_usd: float | None = _finite_nonneg(raw.get("short_liq_usd")) or 0.0
        lliq_k: float | None = round(lliq_usd / 1e3, 1)
        sliq_k: float | None = round(sliq_usd / 1e3, 1)
        liq_k: float | None = round((lliq_usd + sliq_usd) / 1e3, 1)
    else:
        lliq_usd = None
        sliq_usd = None
        lliq_k = None
        sliq_k = None
        liq_k = None

    return {
        "t_utc": t,
        "t": fmt_bj_hm(t),
        "px": px,
        "vol_usd": vol_usd,
        "delta_usd": delta_usd,
        "vol_k": vol_k,
        "d_pct": d_pct,
        "oi_c": oi_c,
        "acc": acc,
        "acc_time": acc_time if acc is not None else None,
        "tpos": tpos,
        "tpos_time": tpos_time if tpos is not None else None,
        "fr_bp": fr_bp,
        "bas_bp": bas_bp,
        "obi": obi,
        "lliq_usd": lliq_usd,
        "sliq_usd": sliq_usd,
        "lliq_k": lliq_k,
        "sliq_k": sliq_k,
        "liq_k": liq_k,
        "liq_ok": liq_ok,
    }


def _summarize_minute_span(
    span_rows: Sequence[Mapping[str, Any]],
    *,
    label: str,
    prev_acc_time: datetime | None,
    prev_tpos_time: datetime | None,
) -> tuple[dict[str, Any] | None, datetime | None, datetime | None]:
    if not span_rows:
        return None, prev_acc_time, prev_tpos_time

    px = next((r["px"] for r in reversed(span_rows) if r["px"] is not None), None)
    oi_c = next((r["oi_c"] for r in reversed(span_rows) if r["oi_c"] is not None), None)
    fr_bp = next(
        (r["fr_bp"] for r in reversed(span_rows) if r["fr_bp"] is not None), None
    )

    vols = [r["vol_usd"] for r in span_rows if r["vol_usd"] is not None]
    vol_k = round(sum(vols) / 1e3, 1) if vols else None
    paired = [
        (r["vol_usd"], r["delta_usd"])
        for r in span_rows
        if r["vol_usd"] is not None and r["delta_usd"] is not None
    ]
    if paired:
        p_vol = sum(v for v, _ in paired)
        p_delta = sum(d for _, d in paired)
        d_pct: float | None = round(p_delta / p_vol * 100.0, 1) if p_vol > 0 else 0.0
    else:
        d_pct = None

    acc_row = next((r for r in reversed(span_rows) if r["acc"] is not None), None)
    last_acc_time = prev_acc_time
    if acc_row is not None:
        a_time = acc_row["acc_time"]
        if a_time is not None and prev_acc_time is not None and a_time == prev_acc_time:
            acc: float | None = None
        else:
            acc = acc_row["acc"]
            if a_time is not None:
                last_acc_time = a_time
    else:
        acc = None

    tpos_row = next((r for r in reversed(span_rows) if r["tpos"] is not None), None)
    last_tpos_time = prev_tpos_time
    if tpos_row is not None:
        tp_time = tpos_row["tpos_time"]
        if (
            tp_time is not None
            and prev_tpos_time is not None
            and tp_time == prev_tpos_time
        ):
            tpos: float | None = None
        else:
            tpos = tpos_row["tpos"]
            if tp_time is not None:
                last_tpos_time = tp_time
    else:
        tpos = None

    bas_vals = [r["bas_bp"] for r in span_rows if r["bas_bp"] is not None]
    bas_bp = round(sum(bas_vals) / len(bas_vals), 1) if bas_vals else None
    obi_vals = [r["obi"] for r in span_rows if r["obi"] is not None]
    obi = round(sum(obi_vals) / len(obi_vals), 2) if obi_vals else None

    liq_rows = [r for r in span_rows if r["liq_ok"]]
    if liq_rows:
        lliq_sum = sum(float(r["lliq_usd"] or 0.0) for r in liq_rows)
        sliq_sum = sum(float(r["sliq_usd"] or 0.0) for r in liq_rows)
        lliq_k: float | None = round(lliq_sum / 1e3, 1)
        sliq_k: float | None = round(sliq_sum / 1e3, 1)
        liq_k: float | None = round((lliq_sum + sliq_sum) / 1e3, 1)
    else:
        lliq_k = None
        sliq_k = None
        liq_k = None

    summary = {
        "t": label,
        "px": px,
        "vol_k": vol_k,
        "d_pct": d_pct,
        "oi_c": oi_c,
        "acc": acc,
        "tpos": tpos,
        "fr_bp": fr_bp,
        "bas_bp": bas_bp,
        "obi": obi,
        "liq_k": liq_k,
        "sliq_k": sliq_k,
        "lliq_k": lliq_k,
    }
    return summary, last_acc_time, last_tpos_time


def _atom_field(atom: Any, key: str) -> Any:
    if isinstance(atom, Mapping):
        return atom[key]
    return getattr(atom, key)


def select_timeline_moments(
    atoms: Sequence[Any],
    *,
    start_at: datetime,
    top_at: datetime,
    end_at: datetime,
    max_moments: int = TIMELINE_MAX_MOMENTS,
    merge_seconds: int = TIMELINE_MERGE_SECONDS,
) -> list[dict[str, Any]]:
    """Select 12-16 phase-stratified key atom moments merged within 10 min."""
    win_start = start_at - timedelta(hours=WINDOW_PAD_HOURS)
    win_end = end_at
    if win_end < win_start:
        return []

    rise_dur = max(timedelta(0), top_at - start_at)
    fall_dur = max(timedelta(0), win_end - top_at)
    top_pre = (
        min(timedelta(hours=1), rise_dur / 4)
        if rise_dur >= timedelta(minutes=30)
        else rise_dur / 2
    )
    top_post = (
        min(timedelta(hours=1), fall_dur / 4)
        if fall_dur >= timedelta(minutes=30)
        else fall_dur / 2
    )
    top_win_start = top_at - top_pre
    top_win_end = top_at + top_post

    by_phase: dict[str, list[dict[str, Any]]] = {
        phase: [] for phase, _, _ in TIMELINE_PHASE_QUOTAS
    }
    for atom in atoms:
        t = _minute_floor(_atom_field(atom, "t"))
        if t < win_start or t > win_end:
            continue
        strength = _finite(_atom_field(atom, "strength"))
        if strength is None:
            continue
        name = str(_atom_field(atom, "name"))
        family = str(_atom_field(atom, "family"))
        direction = int(_atom_field(atom, "direction"))
        if t < start_at:
            phase = "pre_start"
        elif t < top_win_start:
            phase = "rise"
        elif t <= top_win_end:
            phase = "top"
        else:
            phase = "fall"
        by_phase[phase].append(
            {
                "t": t,
                "name": name,
                "family": family,
                "direction": direction,
                "strength": float(strength),
                "phase": phase,
            }
        )

    # Greedy NMS merge within 10 minutes per phase bucket (strongest atom wins).
    clusters_by_phase: dict[str, list[dict[str, Any]]] = {}
    for phase, items in by_phase.items():
        items.sort(key=lambda x: (-x["strength"], x["t"], x["name"]))
        clusters: list[dict[str, Any]] = []
        for item in items:
            merged = False
            for cl in clusters:
                if abs((item["t"] - cl["t"]).total_seconds()) <= merge_seconds:
                    if item["name"] not in cl["atoms"]:
                        cl["atoms"].append(item["name"])
                    merged = True
                    break
            if not merged:
                clusters.append(
                    {
                        "t": item["t"],
                        "phase": phase,
                        "strength": item["strength"],
                        "primary_atom": item["name"],
                        "family": item["family"],
                        "direction": item["direction"],
                        "atoms": [item["name"]],
                    }
                )
        clusters_by_phase[phase] = clusters

    selected: list[dict[str, Any]] = []
    phase_counts = {phase: 0 for phase, _, _ in TIMELINE_PHASE_QUOTAS}
    atom_phase_counts: dict[tuple[str, str], int] = {}

    def _far_enough(cand_t: datetime) -> bool:
        return all(
            abs((cand_t - chosen["t"]).total_seconds()) > merge_seconds
            for chosen in selected
        )

    def _within_atom_cap(cl: Mapping[str, Any], *, backfill: bool = False) -> bool:
        key = (str(cl["phase"]), str(cl["primary_atom"]))
        cur = atom_phase_counts.get(key, 0)
        if not backfill or str(cl.get("family")) == "funding":
            return cur < TIMELINE_MAX_SAME_ATOM_PER_PHASE
        return cur < TIMELINE_MAX_SAME_ATOM_BACKFILL

    def _record_pick(cl: dict[str, Any]) -> None:
        selected.append(cl)
        phase_counts[cl["phase"]] += 1
        key = (str(cl["phase"]), str(cl["primary_atom"]))
        atom_phase_counts[key] = atom_phase_counts.get(key, 0) + 1

    def _pick_phase(phase: str, limit: int) -> None:
        for cl in clusters_by_phase.get(phase, ()):
            if len(selected) >= max_moments or phase_counts[phase] >= limit:
                break
            if cl in selected or not _far_enough(cl["t"]) or not _within_atom_cap(cl):
                continue
            _record_pick(cl)

    # Pass 1: base quotas (2 pre_start, 5 rise, 3 top, 3 fall -> 13)
    for phase, base_q, _ in TIMELINE_PHASE_QUOTAS:
        _pick_phase(phase, base_q)

    # Pass 2: cap top-up (rise -> 6, top -> 4, fall -> 4 -> up to 16)
    for phase, _, max_q in TIMELINE_PHASE_QUOTAS:
        _pick_phase(phase, max_q)

    # Pass 3: backfill remaining slots from strongest non-overlapping clusters
    if len(selected) < max_moments:
        remaining = [
            cl
            for clusters in clusters_by_phase.values()
            for cl in clusters
            if cl not in selected
        ]
        remaining.sort(key=lambda x: (-x["strength"], x["t"], x["primary_atom"]))
        for cl in remaining:
            if len(selected) >= max_moments:
                break
            if _far_enough(cl["t"]) and _within_atom_cap(cl, backfill=True):
                _record_pick(cl)

    selected.sort(key=lambda x: x["t"])
    return selected


def build_timeline_block(
    cycle: Mapping[str, Any],
    minute_rows: Sequence[Mapping[str, Any]] | None,
    *,
    oi_unit: str,
    oi_div: float,
    price_digits: int,
    atoms: Sequence[Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Build Doc 55 Part B per-cycle 1m timeline block around key atom moments."""
    empty_block: dict[str, Any] = {
        "columns": list(TIMELINE_COLUMNS),
        "oi_coin_unit": oi_unit,
        "count": 0,
        "phase_counts": {p: 0 for p, _, _ in TIMELINE_PHASE_QUOTAS},
        "moments": [],
    }
    if not minute_rows:
        return empty_block

    valid_raw = [r for r in minute_rows if isinstance(r, Mapping) and r.get("time")]
    if not valid_raw:
        return empty_block

    as_of = _as_utc(now) if now is not None else datetime.now(UTC)
    symbol = str(cycle["symbol"])
    start_at = _as_utc(cycle["start_at"])
    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = (
        min(as_of, _as_utc(cycle["end_at"]))
        if cycle.get("end_at") is not None
        else as_of
    )

    atom_list = (
        list(atoms)
        if atoms is not None
        else list(compute_atoms(symbol, valid_raw))
    )
    chosen = select_timeline_moments(
        atom_list,
        start_at=start_at,
        top_at=top_at,
        end_at=end_at,
    )
    if not chosen:
        return empty_block

    by_min: dict[datetime, dict[str, Any]] = {}
    for raw in valid_raw:
        ext = _extract_minute_row(raw, oi_div=oi_div, price_digits=price_digits)
        if ext is not None:
            by_min[ext["t_utc"]] = ext

    moments: list[dict[str, Any]] = []
    phase_counts = {p: 0 for p, _, _ in TIMELINE_PHASE_QUOTAS}
    for idx, cl in enumerate(chosen, start=1):
        t0 = cl["t"]
        pre_span = [
            by_min[t0 + timedelta(minutes=m)]
            for m in range(-TIMELINE_COARSE_PAD_MIN, -TIMELINE_FINE_PAD_MIN)
            if (t0 + timedelta(minutes=m)) in by_min
        ]
        fine_span = [
            by_min[t0 + timedelta(minutes=m)]
            for m in range(-TIMELINE_FINE_PAD_MIN, TIMELINE_FINE_PAD_MIN + 1)
            if (t0 + timedelta(minutes=m)) in by_min
        ]
        post_span = [
            by_min[t0 + timedelta(minutes=m)]
            for m in range(TIMELINE_FINE_PAD_MIN + 1, TIMELINE_COARSE_PAD_MIN + 1)
            if (t0 + timedelta(minutes=m)) in by_min
        ]
        if not fine_span and not pre_span and not post_span:
            continue

        pre_summary, last_acc_t, last_tpos_t = _summarize_minute_span(
            pre_span,
            label="-15..-6",
            prev_acc_time=None,
            prev_tpos_time=None,
        )
        fine_rows: list[dict[str, Any]] = []
        for r in fine_span:
            acc_val = r["acc"]
            a_time = r["acc_time"]
            if acc_val is not None:
                if (
                    a_time is not None
                    and last_acc_t is not None
                    and a_time == last_acc_t
                ):
                    acc_val = None
                elif a_time is not None:
                    last_acc_t = a_time

            tpos_val = r["tpos"]
            tp_time = r["tpos_time"]
            if tpos_val is not None:
                if (
                    tp_time is not None
                    and last_tpos_t is not None
                    and tp_time == last_tpos_t
                ):
                    tpos_val = None
                elif tp_time is not None:
                    last_tpos_t = tp_time

            fine_rows.append(
                {
                    "t": r["t"],
                    "px": r["px"],
                    "vol_k": r["vol_k"],
                    "d_pct": r["d_pct"],
                    "oi_c": r["oi_c"],
                    "acc": acc_val,
                    "tpos": tpos_val,
                    "fr_bp": r["fr_bp"],
                    "bas_bp": r["bas_bp"],
                    "obi": r["obi"],
                    "liq_k": r["liq_k"],
                    "sliq_k": r["sliq_k"],
                    "lliq_k": r["lliq_k"],
                }
            )

        post_summary, _, _ = _summarize_minute_span(
            post_span,
            label="+6..+15",
            prev_acc_time=last_acc_t,
            prev_tpos_time=last_tpos_t,
        )

        has_pre1206_liq = any(
            r["liq_ok"] and r["t_utc"] < LIQ_LATE_FIX_UTC
            for r in (*pre_span, *fine_span, *post_span)
        )
        phase_counts[cl["phase"]] = phase_counts.get(cl["phase"], 0) + 1
        moments.append(
            {
                "id": f"M{idx}",
                "phase": cl["phase"],
                "t_bj": fmt_bj_min(t0),
                "t_utc": t0.isoformat(),
                "atoms": cl["atoms"][:4],
                "strength": round(float(cl["strength"]), 3),
                "liq_lower_bound_strong": has_pre1206_liq,
                "pre_summary": pre_summary,
                "rows": fine_rows,
                "post_summary": post_summary,
            }
        )

    # Trim lowest-strength moments here so pack['timeline'] matches rendered prompt 1:1
    if len(moments) > 1:
        while (
            len(moments) > 1
            and len(_render_timeline_items(moments, oi_unit)) > TIMELINE_MAX_CHARS
        ):
            weakest = min(moments, key=lambda m: float(m.get("strength") or 0.0))
            moments.remove(weakest)
        for new_idx, m in enumerate(moments, start=1):
            m["id"] = f"M{new_idx}"
        phase_counts = {p: 0 for p, _, _ in TIMELINE_PHASE_QUOTAS}
        for m in moments:
            phase_counts[m["phase"]] = phase_counts.get(m["phase"], 0) + 1

    return {
        "columns": list(TIMELINE_COLUMNS),
        "oi_coin_unit": oi_unit,
        "count": len(moments),
        "phase_counts": phase_counts,
        "moments": moments,
    }


def _finite(val: Any) -> float | None:
    if val is None:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _finite_pos(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num > 0 else None


def _finite_nonneg(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num >= 0 else None


def _round_opt(val: float | None, digits: int) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    return round(val, digits)


def _price_digits(price: float) -> int:
    if price >= 1000:
        return 1
    if price >= 10:
        return 3
    if price >= 1:
        return 4
    if price >= 0.01:
        return 5
    if price >= 0.0001:
        return 7
    return 9


def _choose_oi_unit(oi_values: Sequence[float]) -> tuple[str, float]:
    if not oi_values:
        return "M", 1e6
    med = median(oi_values)
    if med >= 1e5:
        return "M", 1e6
    if med >= 1e3:
        return "K", 1e3
    return "", 1.0


def _fmt_depth_k(usd_val: float | None) -> float | None:
    if usd_val is None or not math.isfinite(usd_val):
        return None
    k = usd_val / 1e3
    return round(k, 2) if k < 1.0 else round(k, 1)


def _normalize_hourly_rows(
    rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Normalize hourly rows while enforcing OKX data availability & status rules."""
    out: list[dict[str, Any]] = []
    for raw in rows:
        close = _finite_pos(raw.get("close"))
        if close is None:
            continue
        hour = _as_utc(raw["hour"])
        hour_end = hour + HOUR
        o = _finite_pos(raw.get("open")) or close
        hi = _finite_pos(raw.get("high")) or max(o, close)
        lo = _finite_pos(raw.get("low")) or min(o, close)
        hi = max(hi, o, close)
        lo = min(lo, o, close)

        oic = _finite_pos(raw.get("oi_coin"))
        if oic is None:
            oi_usd = _finite_pos(raw.get("oi_usd"))
            if oi_usd is not None:
                oic = oi_usd / close

        fr = _finite(raw.get("funding_rate"))
        fr_pct = fr * 100.0 if fr is not None else _finite(raw.get("funding_pct"))

        raw_vol = _finite_nonneg(raw.get("volume_usd"))
        raw_delta = _finite(raw.get("delta_usd"))
        row_minutes = (
            max(0, int(raw["minutes"]))
            if "minutes" in raw and raw["minutes"] is not None
            else 60
        )
        if "trade_minutes" in raw and raw["trade_minutes"] is not None:
            trade_mins = max(0, int(raw["trade_minutes"]))
        else:
            trade_mins = 60 if (raw_vol is not None or raw_delta is not None) else 0
        if trade_mins <= 0:
            vol_usd = None
            delta_usd = None
            delta_paired_vol = None
        else:
            vol_usd = raw_vol
            delta_usd = raw_delta
            raw_dpv = _finite_nonneg(raw.get("delta_paired_volume_usd"))
            if raw_dpv is not None:
                delta_paired_vol = raw_dpv
            elif delta_usd is not None and vol_usd is not None:
                delta_paired_vol = vol_usd
            else:
                delta_paired_vol = None

        if "oi_minutes" in raw and raw["oi_minutes"] is not None:
            oi_mins = max(0, int(raw["oi_minutes"]))
        else:
            oi_mins = 60 if oic is not None else 0

        acc_ls = _finite_pos(raw.get("account_ls"))
        tacc = _finite_pos(raw.get("top_account_ls"))
        tpos_ls = _finite_pos(raw.get("top_position_ls"))
        tpos_src = raw.get("top_position_ls_source")
        if tpos_ls is not None and not tpos_src:
            tpos_src = "1m" if hour_end > OKX_TOP_POS_LS_1M_START else "hourly_seed"
        elif tpos_ls is None:
            tpos_src = None

        if hour >= OKX_LIQ_START:
            long_liq = _finite_nonneg(raw.get("long_liq_usd"))
            short_liq = _finite_nonneg(raw.get("short_liq_usd"))
            liq_mins = int(raw.get("liq_minutes") or 0)
            if liq_mins == 0 and (
                (long_liq is not None and long_liq > 0)
                or (short_liq is not None and short_liq > 0)
            ):
                liq_mins = 1
            if liq_mins > 0:
                long_liq = 0.0 if long_liq is None else long_liq
                short_liq = 0.0 if short_liq is None else short_liq
                raw_lpv = _finite_nonneg(raw.get("liq_paired_volume_usd"))
                if raw_lpv is not None:
                    liq_paired_vol = raw_lpv if trade_mins > 0 else None
                    liq_paired_long = (
                        _finite_nonneg(raw.get("liq_paired_long_liq_usd")) or 0.0
                        if liq_paired_vol is not None
                        else None
                    )
                    liq_paired_short = (
                        _finite_nonneg(raw.get("liq_paired_short_liq_usd")) or 0.0
                        if liq_paired_vol is not None
                        else None
                    )
                elif trade_mins > 0 and vol_usd is not None:
                    liq_paired_vol = vol_usd
                    liq_paired_long = long_liq
                    liq_paired_short = short_liq
                else:
                    liq_paired_vol = None
                    liq_paired_long = None
                    liq_paired_short = None
            else:
                long_liq = None
                short_liq = None
                liq_paired_vol = None
                liq_paired_long = None
                liq_paired_short = None
        else:
            long_liq = None
            short_liq = None
            liq_mins = 0
            liq_paired_vol = None
            liq_paired_long = None
            liq_paired_short = None

        if hour_end > OKX_BOOK_START:
            # Retain genuine ZERO depth (0.0) so thin-book spikes are unbiased
            bid_depth = _finite_nonneg(raw.get("bid_depth_10bps_usd"))
            ask_depth = _finite_nonneg(raw.get("ask_depth_10bps_usd"))
            obi_val = _finite(raw.get("obi_10bps"))
            if "book_minutes" in raw and raw["book_minutes"] is not None:
                book_mins = max(0, int(raw["book_minutes"]))
            elif "obi_minutes" in raw and raw["obi_minutes"] is not None:
                book_mins = max(0, int(raw["obi_minutes"]))
            else:
                has_b = (
                    bid_depth is not None
                    or ask_depth is not None
                    or obi_val is not None
                )
                book_mins = 60 if has_b else 0
        else:
            bid_depth = None
            ask_depth = None
            obi_val = None
            book_mins = 0

        out.append(
            {
                "hour": hour,
                "bj": fmt_bj(hour),
                "open": o,
                "high": hi,
                "low": lo,
                "close": close,
                "minutes": row_minutes,
                "trade_minutes": trade_mins,
                "volume_usd": vol_usd,
                "delta_usd": delta_usd,
                "delta_paired_volume_usd": delta_paired_vol,
                "oi_minutes": oi_mins,
                "oi_coin": oic,
                "funding_pct": fr_pct,
                "account_ls": acc_ls,
                "top_position_ls": tpos_ls,
                "top_position_ls_source": tpos_src,
                "top_account_ls": tacc,
                "long_liq_usd": long_liq,
                "short_liq_usd": short_liq,
                "liq_minutes": liq_mins,
                "liq_paired_long_liq_usd": liq_paired_long,
                "liq_paired_short_liq_usd": liq_paired_short,
                "liq_paired_volume_usd": liq_paired_vol,
                "liq_before_1206": hour < LIQ_LATE_FIX_UTC,
                "book_minutes": book_mins,
                "bid_depth_10bps_usd": bid_depth,
                "ask_depth_10bps_usd": ask_depth,
                "obi_10bps": obi_val,
                "avg_trade_size_usd": _finite_pos(raw.get("avg_trade_size_usd")),
                "basis_bps": _finite(raw.get("basis_bps")),
            }
        )
    out.sort(key=lambda r: r["hour"])
    return out


def _zigzag_close_indices(
    rows: Sequence[Mapping[str, Any]],
    start_idx: int,
    *,
    threshold: float = PHASE_ZIGZAG_THRESHOLD,
) -> list[int]:
    n = len(rows)
    if start_idx >= n - 1:
        return []
    pivots: list[int] = []
    mode: str | None = None
    hi_idx = lo_idx = start_idx
    hi_p = lo_p = float(rows[start_idx]["close"])
    for idx in range(start_idx + 1, n):
        c = float(rows[idx]["close"])
        if c > hi_p:
            hi_idx, hi_p = idx, c
        if c < lo_p:
            lo_idx, lo_p = idx, c
        if (
            mode in (None, "up")
            and c <= hi_p * (1.0 - threshold)
            and (mode == "up" or hi_p >= lo_p * (1.0 + threshold))
        ):
            if mode is None and lo_idx < hi_idx:
                pivots.append(lo_idx)
            pivots.append(hi_idx)
            mode = "down"
            lo_idx, lo_p = idx, c
        elif (
            mode in (None, "down")
            and c >= lo_p * (1.0 + threshold)
            and (mode == "down" or lo_p <= hi_p * (1.0 - threshold))
        ):
            if mode is None and hi_idx < lo_idx:
                pivots.append(hi_idx)
            pivots.append(lo_idx)
            mode = "up"
            hi_idx, hi_p = idx, c
    return pivots


def _oi_flip_split_index(
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    *,
    min_pct: float = OI_FLIP_MIN_PCT,
) -> int | None:
    if b - a + 1 < 4:
        return None
    prev_oic = (
        rows[a - 1]["oi_coin"] if a > 0 and rows[a - 1]["oi_coin"] is not None else None
    )
    if prev_oic is None:
        prev_oic = rows[a]["oi_coin"]
    end_oic = rows[b]["oi_coin"]
    if prev_oic is None or end_oic is None or prev_oic <= 0:
        return None

    interior = [
        (idx, float(rows[idx]["oi_coin"]))
        for idx in range(a, b)
        if rows[idx]["oi_coin"] is not None and float(rows[idx]["oi_coin"]) > 0
    ]
    if not interior:
        return None

    min_idx, min_val = min(interior, key=lambda pair: pair[1])
    trough_score = 0.0
    if (
        (min_val / prev_oic - 1.0) <= -min_pct
        and (end_oic / min_val - 1.0) >= min_pct
        and a <= min_idx < b
    ):
        trough_score = abs(min_val / prev_oic - 1.0) + abs(end_oic / min_val - 1.0)

    max_idx, max_val = max(interior, key=lambda pair: pair[1])
    peak_score = 0.0
    if (
        (max_val / prev_oic - 1.0) >= min_pct
        and (end_oic / max_val - 1.0) <= -min_pct
        and a <= max_idx < b
    ):
        peak_score = abs(max_val / prev_oic - 1.0) + abs(end_oic / max_val - 1.0)

    if trough_score <= 0 and peak_score <= 0:
        return None
    return min_idx if trough_score >= peak_score else max_idx


def split_contiguous_phases(
    rows: Sequence[Mapping[str, Any]],
    cycle: Mapping[str, Any],
    *,
    zigzag_threshold: float = PHASE_ZIGZAG_THRESHOLD,
    max_phases: int = MAX_PHASES,
) -> list[tuple[int, int]]:
    """Partition hourly rows into <= max_phases (default 8) contiguous spans."""
    n = len(rows)
    if n == 0:
        return []
    if n == 1:
        return [(0, 0)]

    start_at = _as_utc(cycle["start_at"])
    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    def _nearest_idx(target: datetime) -> int:
        return min(
            range(n),
            key=lambda i: abs((rows[i]["hour"] - target).total_seconds()),
        )

    start_idx = next((i for i, r in enumerate(rows) if r["hour"] >= start_at), 0)
    top_idx = _nearest_idx(top_at)
    end_idx = _nearest_idx(end_at) if end_at is not None else None

    # Core structural anchors never merged away
    anchor_ends: set[int] = set()
    oi_flip_ends: set[int] = set()
    ends: set[int] = {n - 1}
    if start_idx > 0:
        ends.add(start_idx - 1)
        anchor_ends.add(start_idx - 1)
    if top_idx < n - 1:
        ends.add(top_idx)
        anchor_ends.add(top_idx)
    if end_idx is not None and end_idx < n - 1:
        ends.add(end_idx)
        anchor_ends.add(end_idx)

    for pidx in _zigzag_close_indices(rows, start_idx, threshold=zigzag_threshold):
        if start_idx <= pidx < n - 1:
            ends.add(pidx)

    for idx in range(max(1, start_idx), n):
        prev_c = float(rows[idx - 1]["close"])
        cur_c = float(rows[idx]["close"])
        if prev_c > 0 and abs(cur_c / prev_c - 1.0) >= BIG_HOUR_MOVE_PCT:
            if idx - 1 >= start_idx:
                ends.add(idx - 1)
            if idx < n - 1:
                ends.add(idx)

    def _to_spans(end_set: set[int]) -> list[tuple[int, int]]:
        ordered = sorted(e for e in end_set if 0 <= e < n)
        if not ordered or ordered[-1] != n - 1:
            ordered.append(n - 1)
        spans: list[tuple[int, int]] = []
        cur_start = 0
        for e in ordered:
            if e < cur_start:
                continue
            spans.append((cur_start, e))
            cur_start = e + 1
        return spans

    spans = _to_spans(ends)
    split_spans: list[tuple[int, int]] = []
    for a, b in spans:
        if a < start_idx:
            split_spans.append((a, b))
            continue
        split_at = _oi_flip_split_index(rows, a, b)
        if split_at is not None:
            split_spans.append((a, split_at))
            split_spans.append((split_at + 1, b))
            oi_flip_ends.add(split_at)
        else:
            split_spans.append((a, b))

    def _merge_lowest_cost(protected: set[int]) -> bool:
        best_idx = None
        best_cost = float("inf")
        for idx in range(len(split_spans) - 1):
            a1, b1 = split_spans[idx]
            _, b2 = split_spans[idx + 1]
            if b1 in protected:
                continue
            c_lo = min(float(rows[i]["close"]) for i in range(a1, b2 + 1))
            c_hi = max(float(rows[i]["close"]) for i in range(a1, b2 + 1))
            amp = (c_hi / c_lo - 1.0) if c_lo > 0 else 0.0
            cost = amp + (b2 - a1 + 1) * 0.002
            if cost < best_cost:
                best_cost = cost
                best_idx = idx
        if best_idx is None:
            return False
        a1, _ = split_spans[best_idx]
        _, b2 = split_spans[best_idx + 1]
        split_spans[best_idx : best_idx + 2] = [(a1, b2)]
        return True

    # First merge non-anchor, non-OI-flip micro-phases; if still > max_phases,
    # merge weakest OI-flip splits while preserving structural anchors.
    while len(split_spans) > max_phases:
        if not _merge_lowest_cost(anchor_ends | oi_flip_ends):
            if not _merge_lowest_cost(anchor_ends):
                break

    return split_spans


def _span_coverage(
    seg: Sequence[Mapping[str, Any]],
    *,
    span_hours: int | None = None,
) -> tuple[int, float, float, float]:
    """Return (phase_minutes, trade_cov_pct, oi_cov_pct, book_cov_pct)."""
    if not seg:
        return 0, 0.0, 0.0, 0.0
    wall_hours = max(
        len(seg),
        int((seg[-1]["hour"] - seg[0]["hour"]).total_seconds() // 3600) + 1,
        span_hours or 0,
    )
    phase_minutes = max(
        wall_hours * 60,
        sum(int(r.get("minutes") or 0) for r in seg),
    )
    if phase_minutes <= 0:
        return 0, 0.0, 0.0, 0.0
    trade_mins = sum(int(r.get("trade_minutes") or 0) for r in seg)
    oi_mins = sum(int(r.get("oi_minutes") or 0) for r in seg)
    book_mins = sum(int(r.get("book_minutes") or 0) for r in seg)
    return (
        phase_minutes,
        round(min(100.0, trade_mins / phase_minutes * 100.0), 1),
        round(min(100.0, oi_mins / phase_minutes * 100.0), 1),
        round(min(100.0, book_mins / phase_minutes * 100.0), 1),
    )


def _summarize_phase(
    phase_id: str,
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    *,
    oi_unit: str,
    oi_div: float,
    price_digits: int,
    pre_vol_per_h_usd: float | None,
    pre_bid_usd: float | None,
    pre_ask_usd: float | None,
    pre_total_depth_usd: float | None,
) -> dict[str, Any]:
    """Compute exact metrics and precomputed ratios for contiguous rows[a..b]."""
    seg = rows[a : b + 1]
    prev = rows[a - 1] if a > 0 else None
    _, trade_cov_pct, oi_cov_pct, book_cov_pct = _span_coverage(seg)
    trade_partial = trade_cov_pct < MIN_COVERAGE_PCT
    oi_partial = oi_cov_pct < MIN_COVERAGE_PCT

    px_start = float(prev["close"]) if prev is not None else float(seg[0]["open"])
    px_end = float(seg[-1]["close"])
    px_chg = (px_end / px_start - 1.0) * 100.0 if px_start > 0 else 0.0
    hi_row = max(seg, key=lambda r: float(r["high"]))
    lo_row = min(seg, key=lambda r: float(r["low"]))

    oic_vals = [(r["bj"], float(r["oi_coin"])) for r in seg if r["oi_coin"] is not None]
    prev_oic = (
        float(prev["oi_coin"])
        if prev is not None and prev["oi_coin"] is not None
        else (oic_vals[0][1] if oic_vals else None)
    )
    end_oic = oic_vals[-1][1] if oic_vals else None
    oic_chg = (
        (end_oic / prev_oic - 1.0) * 100.0
        if not oi_partial
        and prev_oic is not None
        and end_oic is not None
        and prev_oic > 0
        else None
    )
    oic_max = max(oic_vals, key=lambda x: x[1]) if oic_vals else None
    oic_min = min(oic_vals, key=lambda x: x[1]) if oic_vals else None

    # Trade metrics: NULL when trade_minutes == 0 (never fabricate 0.0)
    trade_rows = [
        r for r in seg if r["trade_minutes"] > 0 and r["volume_usd"] is not None
    ]
    has_trade = bool(trade_rows)
    if has_trade:
        vol_sum_usd = sum(float(r["volume_usd"]) for r in trade_rows)
        vol_sum_m = round(vol_sum_usd / 1e6, 2)
        vol_per_h_usd = vol_sum_usd / len(trade_rows)
        vol_per_h_m = round(vol_per_h_usd / 1e6, 2)
        vol_max_row = max(trade_rows, key=lambda r: float(r["volume_usd"]))
        vol_max_m = round(float(vol_max_row["volume_usd"]) / 1e6, 2)
        vol_max_at = vol_max_row["bj"]
        delta_rows = [r for r in trade_rows if r["delta_usd"] is not None]
        delta_sum_usd = (
            sum(float(r["delta_usd"]) for r in delta_rows) if delta_rows else None
        )
        delta_sum_m = (
            round(delta_sum_usd / 1e6, 2) if delta_sum_usd is not None else None
        )
        delta_paired_vol = sum(
            float(r["delta_paired_volume_usd"])
            for r in delta_rows
            if r["delta_paired_volume_usd"] is not None
        )
        delta_vol_pct = (
            round(delta_sum_usd / delta_paired_vol * 100.0, 1)
            if not trade_partial and delta_sum_usd is not None and delta_paired_vol > 0
            else None
        )
        vol_vs_pre_x = (
            round(vol_per_h_usd / pre_vol_per_h_usd, 2)
            if not trade_partial
            and pre_vol_per_h_usd is not None
            and pre_vol_per_h_usd > 0
            else None
        )
    else:
        vol_sum_m = None
        vol_per_h_m = None
        vol_max_m = None
        vol_max_at = None
        delta_sum_m = None
        delta_vol_pct = None
        vol_vs_pre_x = None

    fr_vals = [
        (r["bj"], float(r["funding_pct"])) for r in seg if r["funding_pct"] is not None
    ]
    prev_fr = (
        float(prev["funding_pct"])
        if prev is not None and prev["funding_pct"] is not None
        else (fr_vals[0][1] if fr_vals else None)
    )
    end_fr = fr_vals[-1][1] if fr_vals else None
    fr_max = max(fr_vals, key=lambda x: x[1]) if fr_vals else None
    fr_min = min(fr_vals, key=lambda x: x[1]) if fr_vals else None

    acc_vals = [
        (r["bj"], float(r["account_ls"])) for r in seg if r["account_ls"] is not None
    ]
    prev_acc = (
        float(prev["account_ls"])
        if prev is not None and prev["account_ls"] is not None
        else (acc_vals[0][1] if acc_vals else None)
    )
    end_acc = acc_vals[-1][1] if acc_vals else None
    acc_min = min(acc_vals, key=lambda x: x[1]) if acc_vals else None
    acc_max = max(acc_vals, key=lambda x: x[1]) if acc_vals else None

    tpos_vals = [
        (r["bj"], float(r["top_position_ls"]))
        for r in seg
        if r["top_position_ls"] is not None
    ]
    prev_tpos = (
        float(prev["top_position_ls"])
        if prev is not None and prev["top_position_ls"] is not None
        else (tpos_vals[0][1] if tpos_vals else None)
    )
    end_tpos = tpos_vals[-1][1] if tpos_vals else None
    tpos_min = min(tpos_vals, key=lambda x: x[1]) if tpos_vals else None
    tpos_max = max(tpos_vals, key=lambda x: x[1]) if tpos_vals else None
    tpos_srcs = {
        str(r["top_position_ls_source"])
        for r in seg
        if r["top_position_ls"] is not None and r.get("top_position_ls_source")
    }
    if not tpos_srcs:
        tpos_source = "missing"
    elif len(tpos_srcs) == 1:
        tpos_source = next(iter(tpos_srcs))
    else:
        tpos_source = "mixed"

    tacc_vals = [
        (r["bj"], float(r["top_account_ls"]))
        for r in seg
        if r["top_account_ls"] is not None
    ]
    prev_tacc = (
        float(prev["top_account_ls"])
        if prev is not None and prev["top_account_ls"] is not None
        else (tacc_vals[0][1] if tacc_vals else None)
    )
    end_tacc = tacc_vals[-1][1] if tacc_vals else None
    tacc_min = min(tacc_vals, key=lambda x: x[1]) if tacc_vals else None
    tacc_max = max(tacc_vals, key=lambda x: x[1]) if tacc_vals else None

    ats_vals = [
        float(r["avg_trade_size_usd"])
        for r in seg
        if r["avg_trade_size_usd"] is not None
    ]
    basis_vals = [float(r["basis_bps"]) for r in seg if r["basis_bps"] is not None]
    prev_basis = (
        float(prev["basis_bps"])
        if prev is not None and prev["basis_bps"] is not None
        else (basis_vals[0] if basis_vals else None)
    )

    liq_rows = [r for r in seg if r["liq_minutes"] > 0]
    has_liq = bool(liq_rows)
    if has_liq:
        lliq_usd = sum(float(r["long_liq_usd"] or 0.0) for r in liq_rows)
        sliq_usd = sum(float(r["short_liq_usd"] or 0.0) for r in liq_rows)
        paired_liq_rows = [
            r
            for r in liq_rows
            if r["trade_minutes"] > 0 and r["liq_paired_volume_usd"] is not None
        ]
        paired_liq_vol = sum(float(r["liq_paired_volume_usd"]) for r in paired_liq_rows)
        paired_lliq = sum(
            float(r["liq_paired_long_liq_usd"] or 0.0) for r in paired_liq_rows
        )
        paired_sliq = sum(
            float(r["liq_paired_short_liq_usd"] or 0.0) for r in paired_liq_rows
        )
        max_s = max(liq_rows, key=lambda r: float(r["short_liq_usd"] or 0.0))
        max_l = max(liq_rows, key=lambda r: float(r["long_liq_usd"] or 0.0))
        long_liq_k = round(lliq_usd / 1e3, 1)
        short_liq_k = round(sliq_usd / 1e3, 1)
        long_liq_vol_pct = (
            round(paired_lliq / paired_liq_vol * 100.0, 2)
            if not trade_partial and paired_liq_vol > 0
            else None
        )
        short_liq_vol_pct = (
            round(paired_sliq / paired_liq_vol * 100.0, 2)
            if not trade_partial and paired_liq_vol > 0
            else None
        )
        max_short_liq_k = round(float(max_s["short_liq_usd"] or 0.0) / 1e3, 1)
        max_short_liq_at = max_s["bj"]
        max_long_liq_k = round(float(max_l["long_liq_usd"] or 0.0) / 1e3, 1)
        max_long_liq_at = max_l["bj"]
        liq_lb_strong = any(bool(r.get("liq_before_1206")) for r in liq_rows)
    else:
        long_liq_k = None
        short_liq_k = None
        long_liq_vol_pct = None
        short_liq_vol_pct = None
        max_short_liq_k = None
        max_short_liq_at = None
        max_long_liq_k = None
        max_long_liq_at = None
        liq_lb_strong = False

    bids = [
        float(r["bid_depth_10bps_usd"])
        for r in seg
        if r["bid_depth_10bps_usd"] is not None
    ]
    asks = [
        float(r["ask_depth_10bps_usd"])
        for r in seg
        if r["ask_depth_10bps_usd"] is not None
    ]
    obis = [float(r["obi_10bps"]) for r in seg if r["obi_10bps"] is not None]
    avg_bid_usd = (sum(bids) / len(bids)) if bids else None
    avg_ask_usd = (sum(asks) / len(asks)) if asks else None
    avg_total_usd = (
        avg_bid_usd + avg_ask_usd
        if avg_bid_usd is not None and avg_ask_usd is not None
        else None
    )
    has_book = bool(bids or asks or obis)

    # Depth % change vs pre-start base depth; suppress & mark LOW_BASE if base < $1,000
    bid_chg: float | None = None
    ask_chg: float | None = None
    total_chg: float | None = None
    bid_low = False
    ask_low = False
    total_low = False

    if avg_bid_usd is not None:
        if pre_bid_usd is not None:
            if pre_bid_usd < LOW_BASE_DEPTH_USD:
                bid_low = True
            else:
                bid_chg = round((avg_bid_usd / pre_bid_usd - 1.0) * 100.0, 1)
        elif avg_bid_usd < LOW_BASE_DEPTH_USD:
            bid_low = True

    if avg_ask_usd is not None:
        if pre_ask_usd is not None:
            if pre_ask_usd < LOW_BASE_DEPTH_USD:
                ask_low = True
            else:
                ask_chg = round((avg_ask_usd / pre_ask_usd - 1.0) * 100.0, 1)
        elif avg_ask_usd < LOW_BASE_DEPTH_USD:
            ask_low = True

    if avg_total_usd is not None:
        if pre_total_depth_usd is not None:
            if pre_total_depth_usd < LOW_BASE_DEPTH_USD:
                total_low = True
            else:
                total_chg = round(
                    (avg_total_usd / pre_total_depth_usd - 1.0) * 100.0, 1
                )
        elif avg_total_usd < LOW_BASE_DEPTH_USD:
            total_low = True

    book_low_base = bool(bid_low or ask_low or total_low)
    if book_low_base:
        # Suppress derived depth % when base is below $1,000
        if bid_low:
            bid_chg = None
        if ask_low:
            ask_chg = None
        if total_low or (bid_low and ask_low):
            total_chg = None

    return {
        "id": phase_id,
        "start_utc": seg[0]["hour"].isoformat(),
        "end_utc": seg[-1]["hour"].isoformat(),
        "start_bj": fmt_bj(seg[0]["hour"], end_of_hour=False),
        "end_bj": fmt_bj(seg[-1]["hour"], end_of_hour=True),
        "hours": len(seg),
        "trade_coverage_pct": trade_cov_pct,
        "oi_coverage_pct": oi_cov_pct,
        "book_coverage_pct": book_cov_pct,
        "trade_partial": trade_partial,
        "oi_partial": oi_partial,
        "has_trade": has_trade,
        "has_liq": has_liq,
        "has_book": has_book,
        "has_basis": bool(basis_vals),
        "has_account_ls": bool(acc_vals),
        "has_top_position_ls": bool(tpos_vals),
        "top_position_ls_source": tpos_source,
        "has_top_account_ls": bool(tacc_vals),
        "price": {
            "start": round(px_start, price_digits),
            "end": round(px_end, price_digits),
            "chg_pct": round(px_chg, 1),
            "high": round(float(hi_row["high"]), price_digits),
            "high_at": hi_row["bj"],
            "low": round(float(lo_row["low"]), price_digits),
            "low_at": lo_row["bj"],
        },
        "oi_coin": {
            "unit": oi_unit,
            "start": _round_opt(prev_oic / oi_div if prev_oic is not None else None, 2),
            "end": _round_opt(end_oic / oi_div if end_oic is not None else None, 2),
            "chg_pct": _round_opt(oic_chg, 1),
            "max": _round_opt(oic_max[1] / oi_div if oic_max else None, 2),
            "max_at": oic_max[0] if oic_max else None,
            "min": _round_opt(oic_min[1] / oi_div if oic_min else None, 2),
            "min_at": oic_min[0] if oic_min else None,
        },
        "volume_m": vol_sum_m,
        "volume_per_h_m": vol_per_h_m,
        "vol_vs_pre_x": vol_vs_pre_x,
        "volume_max_m": vol_max_m,
        "volume_max_at": vol_max_at,
        "delta_m": delta_sum_m,
        "delta_vol_pct": delta_vol_pct,
        "funding_pct": {
            "start": _round_opt(prev_fr, 4),
            "end": _round_opt(end_fr, 4),
            "max": _round_opt(fr_max[1] if fr_max else None, 4),
            "max_at": fr_max[0] if fr_max else None,
            "min": _round_opt(fr_min[1] if fr_min else None, 4),
            "min_at": fr_min[0] if fr_min else None,
        },
        "account_ls": {
            "start": _round_opt(prev_acc, 3),
            "end": _round_opt(end_acc, 3),
            "min": _round_opt(acc_min[1] if acc_min else None, 3),
            "min_at": acc_min[0] if acc_min else None,
            "max": _round_opt(acc_max[1] if acc_max else None, 3),
            "max_at": acc_max[0] if acc_max else None,
        },
        "top_position_ls": {
            "start": _round_opt(prev_tpos, 3),
            "end": _round_opt(end_tpos, 3),
            "min": _round_opt(tpos_min[1] if tpos_min else None, 3),
            "min_at": tpos_min[0] if tpos_min else None,
            "max": _round_opt(tpos_max[1] if tpos_max else None, 3),
            "max_at": tpos_max[0] if tpos_max else None,
            "source": tpos_source,
        },
        "top_account_ls": {
            "start": _round_opt(prev_tacc, 3),
            "end": _round_opt(end_tacc, 3),
            "min": _round_opt(tacc_min[1] if tacc_min else None, 3),
            "max": _round_opt(tacc_max[1] if tacc_max else None, 3),
        },
        "avg_trade_size_usd": _round_opt(
            sum(ats_vals) / len(ats_vals) if ats_vals else None, 1
        ),
        "basis_bps": {
            "start": _round_opt(prev_basis, 1),
            "end": _round_opt(basis_vals[-1] if basis_vals else None, 1),
            "mean": _round_opt(
                sum(basis_vals) / len(basis_vals) if basis_vals else None, 1
            ),
            "min": _round_opt(min(basis_vals) if basis_vals else None, 1),
            "max": _round_opt(max(basis_vals) if basis_vals else None, 1),
        },
        "long_liq_k": long_liq_k,
        "short_liq_k": short_liq_k,
        "long_liq_vol_pct": long_liq_vol_pct,
        "short_liq_vol_pct": short_liq_vol_pct,
        "max_short_liq_k": max_short_liq_k,
        "max_short_liq_at": max_short_liq_at,
        "max_long_liq_k": max_long_liq_k,
        "max_long_liq_at": max_long_liq_at,
        "liq_lower_bound_strong": liq_lb_strong,
        "obi_10bps_avg": _round_opt(sum(obis) / len(obis) if obis else None, 3),
        "bid_depth_10bps_k": _fmt_depth_k(avg_bid_usd),
        "ask_depth_10bps_k": _fmt_depth_k(avg_ask_usd),
        "depth_chg_vs_pre_pct": total_chg,
        "bid_depth_chg_vs_pre_pct": bid_chg,
        "ask_depth_chg_vs_pre_pct": ask_chg,
        "book_low_base": book_low_base,
    }


def _rank_metric(
    value: float | None,
    cohort_values: Sequence[float],
    *,
    higher_is_more_extreme: bool,
) -> dict[str, Any]:
    valid_r = [
        round(float(v), 4)
        for v in cohort_values
        if v is not None and math.isfinite(float(v))
    ]
    if value is None or not math.isfinite(value) or not valid_r:
        return {
            "value": _round_opt(value, 4),
            "cohort_n": len(valid_r),
            "median": _round_opt(median(valid_r) if valid_r else None, 4),
            "more_extreme_count": None,
            "percentile": None,
        }
    val_r = round(float(value), 4)
    if higher_is_more_extreme:
        more_extreme = sum(1 for v in valid_r if v > val_r)
        less_extreme = sum(1 for v in valid_r if v < val_r)
    else:
        more_extreme = sum(1 for v in valid_r if v < val_r)
        less_extreme = sum(1 for v in valid_r if v > val_r)
    eq = sum(1 for v in valid_r if v == val_r)
    pct = (less_extreme + 0.5 * eq) / len(valid_r) * 100.0
    return {
        "value": val_r,
        "cohort_n": len(valid_r),
        "median": round(median(valid_r), 4),
        "more_extreme_count": more_extreme,
        "percentile": round(pct, 1),
    }


def _plain_metric_label(metric_key: str, entry: Mapping[str, Any]) -> str:
    val = entry.get("value")
    med = entry.get("median")
    if metric_key == "peak_oi_coin_vs_pre_start":
        if val is None:
            return "峰值持仓(币)相对起涨前倍数：无"
        med_s = f"（库中位 {med:.2f} 倍）" if med is not None else ""
        return f"峰值持仓(币)达到起涨前的 {val:.2f} 倍{med_s}"
    if metric_key == "min_account_ls_vs_start":
        if val is None:
            return "最低全部账户多空比相对起点：无"
        pct = round(val * 100.0)
        med_s = f"（库中位 {round(med * 100.0)}%）" if med is not None else ""
        return f"最低全部账户多空比只有起点的 {pct}%{med_s}"
    if metric_key == "min_top_position_ls":
        if val is None:
            return "最低大户持仓比：无"
        med_s = f"（库中位 {med:.3f}）" if med is not None else ""
        return f"最低大户持仓比 {val:.3f}{med_s}"
    if metric_key == "peak_volume_vs_prior_7d_mean":
        if val is None:
            return "峰值小时成交相对前7日均值：无"
        med_s = f"（库中位 {med:.1f} 倍）" if med is not None else ""
        return f"峰值小时成交达到前7日均值的 {val:.1f} 倍{med_s}"
    if metric_key == "max_funding_pct":
        if val is None:
            return "周期最高资金费率：无"
        med_s = f"（库中位 {med:.4f}%）" if med is not None else ""
        return f"周期最高资金费率 {val:.4f}%{med_s}"
    return metric_key


def _compute_library_comparison(
    cycle_metrics: Mapping[str, float | None],
    cohort_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    oi_ratios: list[float] = []
    acc_ratios: list[float] = []
    min_tpos_vals: list[float] = []
    vol_ratios: list[float] = []
    max_fr_vals: list[float] = []

    for row in cohort_rows:
        oi_pre = _finite_pos(row.get("oi_coin_pre"))
        oi_peak = _finite_pos(row.get("peak_oi_coin"))
        if oi_pre and oi_peak:
            oi_ratios.append(oi_peak / oi_pre)
        acc_s = _finite_pos(row.get("acc_start"))
        acc_m = _finite_pos(row.get("min_acc"))
        if acc_s and acc_m:
            acc_ratios.append(acc_m / acc_s)
        tpos_m = _finite_pos(row.get("min_tpos"))
        if tpos_m is not None:
            min_tpos_vals.append(tpos_m)
        vol_base = _finite_pos(row.get("vol_7d_mean"))
        vol_peak = _finite_pos(row.get("peak_vol"))
        if vol_base and vol_peak:
            vol_ratios.append(vol_peak / vol_base)
        fr_max = _finite(row.get("max_fr_pct"))
        if fr_max is not None:
            max_fr_vals.append(fr_max)

    specs = (
        ("peak_oi_coin_vs_pre_start", oi_ratios, True),
        ("min_account_ls_vs_start", acc_ratios, False),
        ("min_top_position_ls", min_tpos_vals, False),
        ("peak_volume_vs_prior_7d_mean", vol_ratios, True),
        ("max_funding_pct", max_fr_vals, True),
    )
    out: dict[str, Any] = {"reviewed_count": len(cohort_rows)}
    for key, cohort_vals, higher in specs:
        entry = _rank_metric(
            cycle_metrics.get(key),
            cohort_vals,
            higher_is_more_extreme=higher,
        )
        if key == "min_account_ls_vs_start" and entry["value"] is not None:
            entry["pct_of_start"] = round(float(entry["value"]) * 100.0, 1)
            if entry["median"] is not None:
                entry["median_pct_of_start"] = round(float(entry["median"]) * 100.0, 1)
        entry["plain_label"] = _plain_metric_label(key, entry)
        out[key] = entry
    return out


def _collect_major_events(
    rows: Sequence[Mapping[str, Any]],
    *,
    oi_div: float,
    oi_unit: str,
) -> dict[str, Any]:
    oi_swings: list[dict[str, Any]] = []
    for idx in range(1, len(rows)):
        prev_oic = rows[idx - 1]["oi_coin"]
        cur_oic = rows[idx]["oi_coin"]
        if prev_oic is not None and cur_oic is not None and prev_oic > 0:
            chg = (float(cur_oic) / float(prev_oic) - 1.0) * 100.0
            if abs(chg) >= MAJOR_OI_SWING_PCT:
                oi_swings.append(
                    {
                        "at_bj": rows[idx]["bj"],
                        "oi_coin_before": round(float(prev_oic) / oi_div, 2),
                        "oi_coin_after": round(float(cur_oic) / oi_div, 2),
                        "chg_pct": round(chg, 1),
                        "unit": oi_unit,
                    }
                )
    oi_swings.sort(key=lambda e: abs(e["chg_pct"]), reverse=True)

    sliq_hours = [
        {
            "at_bj": r["bj"],
            "short_liq_k": round(float(r["short_liq_usd"]) / 1e3, 1),
            "liq_lower_bound_strong": bool(r.get("liq_before_1206")),
        }
        for r in rows
        if r["liq_minutes"] > 0
        and r["short_liq_usd"] is not None
        and float(r["short_liq_usd"]) > 0
    ]
    sliq_hours.sort(key=lambda e: e["short_liq_k"], reverse=True)

    lliq_hours = [
        {
            "at_bj": r["bj"],
            "long_liq_k": round(float(r["long_liq_usd"]) / 1e3, 1),
            "liq_lower_bound_strong": bool(r.get("liq_before_1206")),
        }
        for r in rows
        if r["liq_minutes"] > 0
        and r["long_liq_usd"] is not None
        and float(r["long_liq_usd"]) > 0
    ]
    lliq_hours.sort(key=lambda e: e["long_liq_k"], reverse=True)

    return {
        "oi_coin_swings_gt10pct": oi_swings[:8],
        "top_short_liq_hours": sliq_hours[:5],
        "top_long_liq_hours": lliq_hours[:5],
    }


def build_okx_report_pack_from_rows(
    cycle: Mapping[str, Any],
    raw_hourly_rows: Sequence[Mapping[str, Any]],
    *,
    prior_7d_vols: Sequence[float] = (),
    library_cohort: Sequence[Mapping[str, Any]] = (),
    has_1m: bool = True,
    now: datetime | None = None,
    minute_rows: Sequence[Mapping[str, Any]] | None = None,
    atoms: Sequence[Any] | None = None,
) -> dict[str, Any]:
    """Build complete deterministic OKX report data pack from hourly rows."""
    as_of = _as_utc(now) if now is not None else datetime.now(UTC)
    rows = _normalize_hourly_rows(raw_hourly_rows)
    start_at = _as_utc(cycle["start_at"])
    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    cycle_rows = [
        r
        for r in rows
        if r["hour"] >= start_at and (end_at is None or r["hour"] <= end_at)
    ] or rows

    trade_present = [
        r for r in cycle_rows if r["trade_minutes"] > 0 and r["volume_usd"] is not None
    ]
    liq_present = [r for r in cycle_rows if r["liq_minutes"] > 0]
    book_present = [
        r
        for r in cycle_rows
        if r["bid_depth_10bps_usd"] is not None
        or r["ask_depth_10bps_usd"] is not None
        or r["obi_10bps"] is not None
    ]
    basis_present = [r for r in cycle_rows if r["basis_bps"] is not None]
    acc_present = [r for r in cycle_rows if r["account_ls"] is not None]
    tacc_present = [r for r in cycle_rows if r["top_account_ls"] is not None]
    tpos_present = [r for r in cycle_rows if r["top_position_ls"] is not None]
    tpos_srcs = {
        str(r["top_position_ls_source"])
        for r in tpos_present
        if r.get("top_position_ls_source")
    }
    if not tpos_srcs:
        tpos_source = "missing"
    elif len(tpos_srcs) == 1:
        tpos_source = next(iter(tpos_srcs))
    else:
        tpos_source = "mixed"

    def _classify_gap(
        present_cycle: Sequence[Mapping[str, Any]],
        name: str,
    ) -> tuple[str | None, bool, int, str | None]:
        """Distinguish absent, leading-gap, and material interior gaps (P1-2)."""
        total_h = len(cycle_rows)
        if not present_cycle:
            return f"no_{name}", False, total_h, None
        first_cycle_h = cycle_rows[0]["hour"]
        first_present_h = present_cycle[0]["hour"]
        first_bj = str(present_cycle[0]["bj"])
        missing_h = max(0, total_h - len(present_cycle))
        if first_present_h > first_cycle_h:
            return f"no_{name}_before:{first_bj}", True, missing_h, first_bj
        is_material = missing_h > 0 and (
            missing_h >= 3 or (total_h > 0 and missing_h / total_h >= 0.05)
        )
        if is_material:
            return f"partial_{name}:{missing_h}h", True, missing_h, first_bj
        return None, False, missing_h, first_bj

    trade_tag, trade_partial, trade_missing_h, trade_first_bj = _classify_gap(
        trade_present, "trade"
    )
    liq_tag, liq_partial, liq_missing_h, liq_first_bj = _classify_gap(
        liq_present, "liq"
    )
    book_tag, book_partial, book_missing_h, book_first_bj = _classify_gap(
        book_present, "book"
    )
    basis_tag, basis_partial, basis_missing_h, basis_first_bj = _classify_gap(
        basis_present, "basis"
    )
    acc_tag, acc_partial, acc_missing_h, acc_first_bj = _classify_gap(
        acc_present, "account_ls"
    )
    tpos_tag, tpos_partial, tpos_missing_h, tpos_first_bj = _classify_gap(
        tpos_present, "top_position_ls"
    )
    tacc_tag, tacc_partial, tacc_missing_h, _ = _classify_gap(tacc_present, "tacc")
    liq_strong_lb = any(bool(r.get("liq_before_1206")) for r in liq_present)

    data_quality: list[str] = ["full_1m" if has_1m else "hourly_only"]
    for tag in (trade_tag, liq_tag):
        if tag:
            data_quality.append(tag)
    if liq_present and liq_strong_lb:
        data_quality.append("liq_lower_bound_strong")
    for tag in (book_tag, basis_tag, acc_tag, tpos_tag, tacc_tag):
        if tag:
            data_quality.append(tag)

    pre_rows = [r for r in rows if r["hour"] < start_at]
    pre_ref = pre_rows[-1] if pre_rows else (rows[0] if rows else None)
    start_row = next((r for r in rows if r["hour"] >= start_at), pre_ref)
    top_rows = [r for r in rows if start_at <= r["hour"] <= top_at]
    post_top_rows = [
        r
        for r in rows
        if r["hour"] > top_at and (end_at is None or r["hour"] <= end_at)
    ]
    latest_row = rows[-1] if rows else None

    vol_7d_vals = [float(v) for v in prior_7d_vols if v is not None and v >= 0]
    vol_7d_mean_usd = (sum(vol_7d_vals) / len(vol_7d_vals)) if vol_7d_vals else None
    vol_7d_mean_m = (vol_7d_mean_usd / 1e6) if vol_7d_mean_usd is not None else None
    vol_7d_med_m = (median(vol_7d_vals) / 1e6) if vol_7d_vals else None
    _, pre_trade_cov_pct, _, _ = _span_coverage(pre_rows)
    pre_48_vols = [
        float(r["volume_usd"])
        for r in pre_rows
        if r["trade_minutes"] > 0 and r["volume_usd"] is not None
    ]
    pre_48_mean_usd = (
        (sum(pre_48_vols) / len(pre_48_vols))
        if pre_48_vols and pre_trade_cov_pct >= MIN_COVERAGE_PCT
        else None
    )
    pre_48_med_m = (median(pre_48_vols) / 1e6) if pre_48_vols else None
    pre_vol_base_usd = (
        pre_48_mean_usd if pre_48_mean_usd is not None else vol_7d_mean_usd
    )

    pre_bids = [
        float(r["bid_depth_10bps_usd"])
        for r in pre_rows
        if r["bid_depth_10bps_usd"] is not None
    ]
    pre_asks = [
        float(r["ask_depth_10bps_usd"])
        for r in pre_rows
        if r["ask_depth_10bps_usd"] is not None
    ]
    pre_bid_usd = (sum(pre_bids) / len(pre_bids)) if pre_bids else None
    pre_ask_usd = (sum(pre_asks) / len(pre_asks)) if pre_asks else None
    pre_total_depth_usd = (
        pre_bid_usd + pre_ask_usd
        if pre_bid_usd is not None and pre_ask_usd is not None
        else None
    )

    oic_all = [float(r["oi_coin"]) for r in rows if r["oi_coin"] is not None]
    oi_unit, oi_div = _choose_oi_unit(oic_all)
    ref_price = float(cycle.get("start_price") or (rows[0]["close"] if rows else 1.0))
    p_digits = _price_digits(ref_price)

    spans = split_contiguous_phases(rows, cycle, max_phases=MAX_PHASES)
    phases: list[dict[str, Any]] = []
    for idx, (a, b) in enumerate(spans, start=1):
        # For P1 (pre-start itself), don't compare against pre-start; only check
        # whether its own depth is < $1,000 (LOW_BASE).
        is_pre_phase = rows[b]["hour"] < start_at
        ph = _summarize_phase(
            f"P{idx}",
            rows,
            a,
            b,
            oi_unit=oi_unit,
            oi_div=oi_div,
            price_digits=p_digits,
            pre_vol_per_h_usd=None if is_pre_phase else pre_vol_base_usd,
            pre_bid_usd=None if is_pre_phase else pre_bid_usd,
            pre_ask_usd=None if is_pre_phase else pre_ask_usd,
            pre_total_depth_usd=None if is_pre_phase else pre_total_depth_usd,
        )
        phases.append(ph)

    has_low_base_book = any(bool(p.get("book_low_base")) for p in phases)
    if has_low_base_book:
        data_quality.append("book_low_base")

    low_coverage_phases = [
        {
            "id": p["id"],
            "start_bj": p["start_bj"],
            "end_bj": p["end_bj"],
            "trade_coverage_pct": p["trade_coverage_pct"],
            "oi_coverage_pct": p["oi_coverage_pct"],
            "book_coverage_pct": p["book_coverage_pct"],
            "trade_partial": p["trade_partial"],
            "oi_partial": p["oi_partial"],
        }
        for p in phases
        if p["trade_coverage_pct"] < MIN_COVERAGE_PCT
        or p["oi_coverage_pct"] < MIN_COVERAGE_PCT
        or p["book_coverage_pct"] < MIN_COVERAGE_PCT
    ]
    trade_partial_phases = [p["id"] for p in phases if p["trade_partial"]]
    oi_partial_phases = [p["id"] for p in phases if p["oi_partial"]]
    if any(p["trade_partial"] and p["has_trade"] for p in phases):
        data_quality.append(
            "trade_partial_phases:"
            + ",".join(p["id"] for p in phases if p["trade_partial"] and p["has_trade"])
        )
    if oi_partial_phases:
        data_quality.append("oi_partial_phases:" + ",".join(oi_partial_phases))

    span_start_utc = min(rows[0]["hour"], start_at) if rows else start_at
    span_end_utc = (
        max(rows[-1]["hour"] + HOUR, (end_at or top_at) + HOUR)
        if rows
        else (end_at or top_at) + HOUR
    )
    overlaps_downtime = (
        span_start_utc < OKX_DOWNTIME_END_UTC and span_end_utc > OKX_DOWNTIME_START_UTC
    )
    if overlaps_downtime:
        data_quality.append("collector_downtime_1112_1114")

    oi_pre = float(pre_ref["oi_coin"]) if pre_ref and pre_ref["oi_coin"] else None
    px_pre = float(pre_ref["close"]) if pre_ref else None
    acc_pre = (
        float(pre_ref["account_ls"])
        if pre_ref and pre_ref["account_ls"] is not None
        else (
            float(start_row["account_ls"])
            if start_row and start_row["account_ls"] is not None
            else None
        )
    )
    tpos_pre = (
        float(pre_ref["top_position_ls"])
        if pre_ref and pre_ref["top_position_ls"] is not None
        else None
    )

    fallback_top = (
        max(float(r["high"]) for r in top_rows)
        if top_rows
        else (float(rows[0]["close"]) if rows else 1.0)
    )
    top_price = float(
        cycle.get("top_price") or cycle.get("extreme_price") or fallback_top
    )
    start_price = float(cycle["start_price"])
    top_oics = [float(r["oi_coin"]) for r in top_rows if r["oi_coin"] is not None]
    cycle_oics = [float(r["oi_coin"]) for r in cycle_rows if r["oi_coin"] is not None]
    peak_oic_cycle = max(cycle_oics) if cycle_oics else None
    top_oic_end = top_oics[-1] if top_oics else None
    cycle_accs = [
        float(r["account_ls"]) for r in cycle_rows if r["account_ls"] is not None
    ]
    cycle_tpos = [
        float(r["top_position_ls"])
        for r in cycle_rows
        if r["top_position_ls"] is not None
    ]
    cycle_frs = [
        float(r["funding_pct"]) for r in cycle_rows if r["funding_pct"] is not None
    ]
    peak_vol_usd = max(
        (float(r["volume_usd"]) for r in trade_present),
        default=None,
    )

    s2t_span_h = max(1, int((top_at - start_at).total_seconds() // 3600) + 1)
    _, s2t_trade_cov, s2t_oi_cov, s2t_book_cov = _span_coverage(
        top_rows, span_hours=s2t_span_h
    )
    s2t_trade_partial = s2t_trade_cov < MIN_COVERAGE_PCT
    s2t_oi_partial = s2t_oi_cov < MIN_COVERAGE_PCT
    top_trade_rows = [
        r for r in top_rows if r["trade_minutes"] > 0 and r["volume_usd"] is not None
    ]
    top_liq_rows = [r for r in top_rows if r["liq_minutes"] > 0]
    top_book_rows = [
        r
        for r in top_rows
        if r["bid_depth_10bps_usd"] is not None
        or r["ask_depth_10bps_usd"] is not None
        or r["obi_10bps"] is not None
    ]
    s2t_vol_usd = (
        sum(float(r["volume_usd"]) for r in top_trade_rows) if top_trade_rows else None
    )
    s2t_delta_rows = [r for r in top_trade_rows if r["delta_usd"] is not None]
    s2t_delta_usd = (
        sum(float(r["delta_usd"]) for r in s2t_delta_rows) if s2t_delta_rows else None
    )
    s2t_delta_paired_vol = sum(
        float(r["delta_paired_volume_usd"])
        for r in s2t_delta_rows
        if r["delta_paired_volume_usd"] is not None
    )
    top_accs = [float(r["account_ls"]) for r in top_rows if r["account_ls"] is not None]
    top_tpos = [
        float(r["top_position_ls"])
        for r in top_rows
        if r["top_position_ls"] is not None
    ]
    acc_s2t_start = (
        acc_pre if acc_pre is not None else (top_accs[0] if top_accs else None)
    )
    acc_s2t_top = top_accs[-1] if top_accs else None
    account_ls_chg_pct = _round_opt(
        (acc_s2t_top / acc_s2t_start - 1.0) * 100.0
        if acc_s2t_start is not None and acc_s2t_top is not None and acc_s2t_start > 0
        else None,
        1,
    )
    tpos_s2t_start = (
        tpos_pre if tpos_pre is not None else (top_tpos[0] if top_tpos else None)
    )
    tpos_s2t_top = top_tpos[-1] if top_tpos else None
    tpos_chg_pct = _round_opt(
        (tpos_s2t_top / tpos_s2t_start - 1.0) * 100.0
        if tpos_s2t_start and tpos_s2t_start > 0 and tpos_s2t_top is not None
        else None,
        1,
    )
    crowd_diverge = bool(
        account_ls_chg_pct is not None
        and tpos_chg_pct is not None
        and (
            (
                account_ls_chg_pct >= CROWD_CHG_THRESHOLD_PCT
                and tpos_chg_pct <= -CROWD_CHG_THRESHOLD_PCT
            )
            or (
                account_ls_chg_pct <= -CROWD_CHG_THRESHOLD_PCT
                and tpos_chg_pct >= CROWD_CHG_THRESHOLD_PCT
            )
        )
    )
    start_to_top: dict[str, Any] = {
        "start_bj": fmt_bj(start_at),
        "top_bj": fmt_bj(top_at),
        "price_start": round(start_price, p_digits),
        "price_top": round(top_price, p_digits),
        "price_chg_pct": (
            round((top_price / start_price - 1.0) * 100.0, 1)
            if start_price > 0
            else None
        ),
        "oi_coin_start": _round_opt(oi_pre / oi_div if oi_pre else None, 2),
        "oi_coin_top": _round_opt(top_oic_end / oi_div if top_oic_end else None, 2),
        "oi_coin_chg_pct": _round_opt(
            (top_oic_end / oi_pre - 1.0) * 100.0
            if not s2t_oi_partial and oi_pre and top_oic_end
            else None,
            1,
        ),
        "oi_coin_peak_ratio": _round_opt(
            peak_oic_cycle / oi_pre if oi_pre and peak_oic_cycle else None, 2
        ),
        "account_ls_start": _round_opt(acc_s2t_start, 3),
        "account_ls_top": _round_opt(acc_s2t_top, 3),
        "account_ls_chg_pct": account_ls_chg_pct,
        "tpos_start": _round_opt(tpos_s2t_start, 3),
        "tpos_top": _round_opt(tpos_s2t_top, 3),
        "tpos_chg_pct": tpos_chg_pct,
        "crowd_diverge": crowd_diverge,
        "trade_coverage_pct": s2t_trade_cov,
        "oi_coverage_pct": s2t_oi_cov,
        "book_coverage_pct": s2t_book_cov,
        "trade_partial": s2t_trade_partial,
        "oi_partial": s2t_oi_partial,
        "has_trade": bool(top_trade_rows),
        "vol_sum_m": round(s2t_vol_usd / 1e6, 2) if s2t_vol_usd is not None else None,
        "delta_sum_m": (
            round(s2t_delta_usd / 1e6, 2) if s2t_delta_usd is not None else None
        ),
        "delta_vol_pct": (
            round(s2t_delta_usd / s2t_delta_paired_vol * 100.0, 1)
            if not s2t_trade_partial
            and s2t_delta_usd is not None
            and s2t_delta_paired_vol > 0
            else None
        ),
        "has_liq": bool(top_liq_rows),
        "has_book": bool(top_book_rows),
    }
    if top_liq_rows:
        s2t_sliq = sum(float(r["short_liq_usd"] or 0.0) for r in top_liq_rows)
        s2t_lliq = sum(float(r["long_liq_usd"] or 0.0) for r in top_liq_rows)
        s2t_paired = [
            r
            for r in top_liq_rows
            if r["trade_minutes"] > 0 and r["liq_paired_volume_usd"] is not None
        ]
        s2t_pvol = sum(float(r["liq_paired_volume_usd"]) for r in s2t_paired)
        s2t_psliq = sum(float(r["liq_paired_short_liq_usd"] or 0.0) for r in s2t_paired)
        s2t_plliq = sum(float(r["liq_paired_long_liq_usd"] or 0.0) for r in s2t_paired)
        start_to_top["short_liq_k"] = round(s2t_sliq / 1e3, 1)
        start_to_top["long_liq_k"] = round(s2t_lliq / 1e3, 1)
        start_to_top["short_liq_vol_pct"] = (
            round(s2t_psliq / s2t_pvol * 100.0, 2)
            if not s2t_trade_partial and s2t_pvol > 0
            else None
        )
        start_to_top["long_liq_vol_pct"] = (
            round(s2t_plliq / s2t_pvol * 100.0, 2)
            if not s2t_trade_partial and s2t_pvol > 0
            else None
        )
        start_to_top["liq_lower_bound_strong"] = any(
            bool(r.get("liq_before_1206")) for r in top_liq_rows
        )
    else:
        start_to_top["short_liq_k"] = None
        start_to_top["long_liq_k"] = None
        start_to_top["short_liq_vol_pct"] = None
        start_to_top["long_liq_vol_pct"] = None
        start_to_top["liq_lower_bound_strong"] = False

    post_top_oic_end = (
        next(
            (
                float(r["oi_coin"])
                for r in reversed(post_top_rows)
                if r["oi_coin"] is not None
            ),
            None,
        )
        if post_top_rows
        else None
    )
    post_top_px_end = float(post_top_rows[-1]["close"]) if post_top_rows else None
    t2e_span_h = (
        max(1, int((end_at - top_at).total_seconds() // 3600))
        if end_at is not None and end_at > top_at
        else None
    )
    _, t2e_trade_cov, t2e_oi_cov, t2e_book_cov = _span_coverage(
        post_top_rows, span_hours=t2e_span_h
    )
    t2e_trade_partial = bool(post_top_rows) and t2e_trade_cov < MIN_COVERAGE_PCT
    t2e_oi_partial = bool(post_top_rows) and t2e_oi_cov < MIN_COVERAGE_PCT
    post_trade_rows = [
        r
        for r in post_top_rows
        if r["trade_minutes"] > 0 and r["volume_usd"] is not None
    ]
    post_liq_rows = [r for r in post_top_rows if r["liq_minutes"] > 0]
    post_book_rows = [
        r
        for r in post_top_rows
        if r["bid_depth_10bps_usd"] is not None
        or r["ask_depth_10bps_usd"] is not None
        or r["obi_10bps"] is not None
    ]
    t2l_vol_usd = (
        sum(float(r["volume_usd"]) for r in post_trade_rows)
        if post_trade_rows
        else None
    )
    t2l_delta_rows = [r for r in post_trade_rows if r["delta_usd"] is not None]
    t2l_delta_usd = (
        sum(float(r["delta_usd"]) for r in t2l_delta_rows) if t2l_delta_rows else None
    )
    t2l_delta_paired_vol = sum(
        float(r["delta_paired_volume_usd"])
        for r in t2l_delta_rows
        if r["delta_paired_volume_usd"] is not None
    )
    top_to_end: dict[str, Any] = {
        "top_bj": fmt_bj(top_at),
        "end_bj": (
            fmt_bj(post_top_rows[-1]["hour"], end_of_hour=True)
            if post_top_rows
            else None
        ),
        "price_top": round(top_price, p_digits),
        "price_end": (
            round(post_top_px_end, p_digits) if post_top_px_end is not None else None
        ),
        "price_chg_pct": _round_opt(
            (post_top_px_end / top_price - 1.0) * 100.0
            if post_top_px_end is not None and top_price > 0
            else None,
            1,
        ),
        "oi_coin_top": _round_opt(top_oic_end / oi_div if top_oic_end else None, 2),
        "oi_coin_end": _round_opt(
            post_top_oic_end / oi_div if post_top_oic_end else None, 2
        ),
        "oi_coin_chg_pct": _round_opt(
            (post_top_oic_end / top_oic_end - 1.0) * 100.0
            if not t2e_oi_partial and top_oic_end and post_top_oic_end
            else None,
            1,
        ),
        "trade_coverage_pct": t2e_trade_cov,
        "oi_coverage_pct": t2e_oi_cov,
        "book_coverage_pct": t2e_book_cov,
        "trade_partial": t2e_trade_partial,
        "oi_partial": t2e_oi_partial,
        "has_trade": bool(post_trade_rows),
        "vol_sum_m": round(t2l_vol_usd / 1e6, 2) if t2l_vol_usd is not None else None,
        "delta_sum_m": (
            round(t2l_delta_usd / 1e6, 2) if t2l_delta_usd is not None else None
        ),
        "delta_vol_pct": (
            round(t2l_delta_usd / t2l_delta_paired_vol * 100.0, 1)
            if not t2e_trade_partial
            and t2l_delta_usd is not None
            and t2l_delta_paired_vol > 0
            else None
        ),
        "has_liq": bool(post_liq_rows),
        "has_book": bool(post_book_rows),
    }
    if post_liq_rows:
        t2l_sliq = sum(float(r["short_liq_usd"] or 0.0) for r in post_liq_rows)
        t2l_lliq = sum(float(r["long_liq_usd"] or 0.0) for r in post_liq_rows)
        t2l_paired = [
            r
            for r in post_liq_rows
            if r["trade_minutes"] > 0 and r["liq_paired_volume_usd"] is not None
        ]
        t2l_pvol = sum(float(r["liq_paired_volume_usd"]) for r in t2l_paired)
        t2l_psliq = sum(float(r["liq_paired_short_liq_usd"] or 0.0) for r in t2l_paired)
        t2l_plliq = sum(float(r["liq_paired_long_liq_usd"] or 0.0) for r in t2l_paired)
        top_to_end["short_liq_k"] = round(t2l_sliq / 1e3, 1)
        top_to_end["long_liq_k"] = round(t2l_lliq / 1e3, 1)
        top_to_end["short_liq_vol_pct"] = (
            round(t2l_psliq / t2l_pvol * 100.0, 2)
            if not t2e_trade_partial and t2l_pvol > 0
            else None
        )
        top_to_end["long_liq_vol_pct"] = (
            round(t2l_plliq / t2l_pvol * 100.0, 2)
            if not t2e_trade_partial and t2l_pvol > 0
            else None
        )
        top_to_end["liq_lower_bound_strong"] = any(
            bool(r.get("liq_before_1206")) for r in post_liq_rows
        )
    else:
        top_to_end["short_liq_k"] = None
        top_to_end["long_liq_k"] = None
        top_to_end["short_liq_vol_pct"] = None
        top_to_end["long_liq_vol_pct"] = None
        top_to_end["liq_lower_bound_strong"] = False

    latest_oic = (
        float(latest_row["oi_coin"])
        if latest_row and latest_row["oi_coin"] is not None
        else None
    )
    latest_px = float(latest_row["close"]) if latest_row else None
    post_end_state: dict[str, Any] = {
        "as_of_bj": (
            fmt_bj(latest_row["hour"], end_of_hour=True)
            if latest_row
            else fmt_bj(as_of)
        ),
        "price": round(latest_px, p_digits) if latest_px is not None else None,
        "vs_start_pct": _round_opt(
            (latest_px / start_price - 1.0) * 100.0
            if latest_px is not None and start_price > 0
            else None,
            1,
        ),
        "vs_top_pct": _round_opt(
            (latest_px / top_price - 1.0) * 100.0
            if latest_px is not None and top_price > 0
            else None,
            1,
        ),
        "oi_coin": _round_opt(latest_oic / oi_div if latest_oic else None, 2),
        "oi_coin_unit": oi_unit,
        "oi_coin_vs_pre_start_pct": _round_opt(
            (latest_oic / oi_pre - 1.0) * 100.0 if latest_oic and oi_pre else None, 1
        ),
        "funding_pct": _round_opt(latest_row["funding_pct"] if latest_row else None, 4),
        "account_ls": _round_opt(latest_row["account_ls"] if latest_row else None, 3),
        "top_position_ls": _round_opt(
            latest_row["top_position_ls"] if latest_row else None, 3
        ),
        "top_account_ls": _round_opt(
            latest_row["top_account_ls"] if latest_row else None, 3
        ),
        "basis_bps": _round_opt(latest_row["basis_bps"] if latest_row else None, 1),
    }

    own_lib_metrics = {
        "peak_oi_coin_vs_pre_start": (
            peak_oic_cycle / oi_pre if oi_pre and peak_oic_cycle else None
        ),
        "min_account_ls_vs_start": (
            min(cycle_accs) / acc_pre if acc_pre and cycle_accs else None
        ),
        "min_top_position_ls": min(cycle_tpos) if cycle_tpos else None,
        "peak_volume_vs_prior_7d_mean": (
            peak_vol_usd / vol_7d_mean_usd
            if peak_vol_usd is not None and vol_7d_mean_usd and vol_7d_mean_usd > 0
            else None
        ),
        "max_funding_pct": max(cycle_frs) if cycle_frs else None,
    }
    library_comparison = _compute_library_comparison(own_lib_metrics, library_cohort)
    major_events = _collect_major_events(rows, oi_div=oi_div, oi_unit=oi_unit)

    hourly_compact: list[dict[str, Any]] = []
    for r in rows:
        hourly_compact.append(
            {
                "bj": r["bj"],
                "o": round(float(r["open"]), p_digits),
                "h": round(float(r["high"]), p_digits),
                "l": round(float(r["low"]), p_digits),
                "c": round(float(r["close"]), p_digits),
                "vol_m": (
                    round(float(r["volume_usd"]) / 1e6, 2)
                    if r["volume_usd"] is not None
                    else None
                ),
                "delta_m": (
                    round(float(r["delta_usd"]) / 1e6, 2)
                    if r["delta_usd"] is not None
                    else None
                ),
                "oi_coin": _round_opt(
                    float(r["oi_coin"]) / oi_div if r["oi_coin"] is not None else None,
                    2,
                ),
                "fr_pct": _round_opt(r["funding_pct"], 4),
                "acc": _round_opt(r["account_ls"], 3),
                "tpos": _round_opt(r["top_position_ls"], 3),
                "tacc": _round_opt(r["top_account_ls"], 3),
                "ats": _round_opt(r["avg_trade_size_usd"], 1),
                "basis": _round_opt(r["basis_bps"], 1),
                "lliq_k": (
                    round(float(r["long_liq_usd"] or 0.0) / 1e3, 1)
                    if r["liq_minutes"] > 0
                    else None
                ),
                "sliq_k": (
                    round(float(r["short_liq_usd"] or 0.0) / 1e3, 1)
                    if r["liq_minutes"] > 0
                    else None
                ),
                "bid10_k": _fmt_depth_k(r["bid_depth_10bps_usd"]),
                "ask10_k": _fmt_depth_k(r["ask_depth_10bps_usd"]),
                "obi10": _round_opt(r["obi_10bps"], 3),
            }
        )

    max_hi_row = max(cycle_rows, key=lambda r: float(r["high"])) if cycle_rows else None
    cycle_max_high = (
        round(float(max_hi_row["high"]), p_digits) if max_hi_row is not None else None
    )
    cycle_max_high_at = max_hi_row["bj"] if max_hi_row is not None else None

    timeline = build_timeline_block(
        cycle,
        minute_rows,
        oi_unit=oi_unit,
        oi_div=oi_div,
        price_digits=p_digits,
        atoms=atoms,
        now=as_of,
    )

    return {
        "pack_version": PACK_VERSION,
        "exchange": "okx",
        "cycle_id": int(cycle["id"]),
        "symbol": str(cycle["symbol"]),
        "coin": str(cycle["symbol"]).removesuffix("-USDT-SWAP"),
        "status": str(cycle["status"]),
        "mode": "full",
        "timezone": "Asia/Shanghai",
        "generated_at_bj": fmt_bj(as_of),
        "funding_interval_note": "unrecorded_historically_default_8h",
        "neutral_funding_pct": OKX_NEUTRAL_FUNDING_PCT,
        "oi_coin_unit": oi_unit,
        "window": {
            "start_bj": rows[0]["bj"] if rows else fmt_bj(start_at),
            "end_bj": (
                fmt_bj(rows[-1]["hour"], end_of_hour=True) if rows else fmt_bj(as_of)
            ),
            "hours": len(rows),
            "cycle_start_bj": fmt_bj(start_at),
            "cycle_top_bj": fmt_bj(top_at),
            "cycle_end_bj": fmt_bj(end_at) if end_at is not None else None,
            "cycle_max_high": cycle_max_high,
            "cycle_max_high_at": cycle_max_high_at,
            "cycle_high_exceeds_top": bool(
                cycle_max_high is not None
                and top_price > 0
                and cycle_max_high > top_price * 1.005
            ),
        },
        "data_quality": data_quality,
        "data_gaps": {
            "has_1m": has_1m,
            "has_trade": bool(trade_present),
            "trade_partial": trade_partial,
            "trade_missing_hours": trade_missing_h,
            "trade_first_at_bj": trade_first_bj,
            "has_liq": bool(liq_present),
            "liq_first_at_bj": liq_first_bj,
            "liq_partial": liq_partial,
            "liq_missing_hours": liq_missing_h,
            "liq_lower_bound_strong": liq_strong_lb,
            "liq_start_utc": OKX_LIQ_START.isoformat(),
            "liq_late_fix_utc": LIQ_LATE_FIX_UTC.isoformat(),
            "has_book": bool(book_present),
            "book_first_at_bj": book_first_bj,
            "book_partial": book_partial,
            "book_missing_hours": book_missing_h,
            "book_start_utc": OKX_BOOK_START.isoformat(),
            "has_low_base_book": has_low_base_book,
            "has_basis": bool(basis_present),
            "basis_partial": basis_partial,
            "basis_missing_hours": basis_missing_h,
            "basis_first_at_bj": basis_first_bj,
            "has_account_ls": bool(acc_present),
            "account_ls_first_at_bj": acc_first_bj,
            "account_ls_partial": acc_partial,
            "account_ls_missing_hours": acc_missing_h,
            "has_top_position_ls": bool(tpos_present),
            "top_position_ls_source": tpos_source,
            "top_position_ls_first_at_bj": tpos_first_bj,
            "top_position_ls_partial": tpos_partial,
            "top_position_ls_missing_hours": tpos_missing_h,
            "top_position_ls_1m_start_utc": OKX_TOP_POS_LS_1M_START.isoformat(),
            "has_top_account_ls": bool(tacc_present),
            "top_account_ls_partial": tacc_partial,
            "top_account_ls_missing_hours": tacc_missing_h,
            "low_coverage_phases": low_coverage_phases,
            "trade_partial_phases": trade_partial_phases,
            "oi_partial_phases": oi_partial_phases,
            "collector_downtime_overlap": overlaps_downtime,
            "collector_downtime_note": (
                OKX_DOWNTIME_NOTE_BJ if overlaps_downtime else None
            ),
        },
        "facts": list(PACK_FACTS),
        "aggregates": {
            "pre_start_base": {
                "vol_7d_mean_m": _round_opt(vol_7d_mean_m, 2),
                "vol_7d_median_m": _round_opt(vol_7d_med_m, 2),
                "pre_48h_vol_mean_m": _round_opt(
                    pre_48_mean_usd / 1e6 if pre_48_mean_usd is not None else None, 2
                ),
                "pre_48h_vol_median_m": _round_opt(pre_48_med_m, 2),
                "price_pre_start": (
                    round(px_pre, p_digits) if px_pre is not None else None
                ),
                "oi_coin_pre_start": _round_opt(
                    oi_pre / oi_div if oi_pre is not None else None, 2
                ),
                "account_ls_pre_start": _round_opt(acc_pre, 3),
                "top_position_ls_pre_start": _round_opt(tpos_pre, 3),
                "bid_depth_10bps_pre_k": _fmt_depth_k(pre_bid_usd),
                "ask_depth_10bps_pre_k": _fmt_depth_k(pre_ask_usd),
            },
            "start_to_top": start_to_top,
            "top_to_end": top_to_end,
            "post_end_state": post_end_state,
        },
        "phases": phases,
        "major_events": major_events,
        "library_comparison": library_comparison,
        "timeline": timeline,
        "hourly": hourly_compact,
    }


async def fetch_library_cohort_metrics(conn: Any) -> list[dict[str, Any]]:
    """Fetch reviewed OKX v3 cohort metrics once per batch (P1-3)."""
    return [dict(r) for r in await conn.fetch(LIBRARY_COHORT_METRICS_SQL)]


async def build_okx_report_pack(
    conn: Any,
    cycle: Mapping[str, Any],
    *,
    library_cohort: Sequence[Mapping[str, Any]] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Query public.market_features_1m (+ per-hour hourly fallback & cohort)."""
    as_of = _as_utc(now) if now is not None else datetime.now(UTC)
    symbol = str(cycle["symbol"])
    start_at = _as_utc(cycle["start_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    win_start = start_at - timedelta(hours=WINDOW_PAD_HOURS)
    win_end_raw = (
        min(as_of, end_at + timedelta(hours=WINDOW_PAD_HOURS))
        if end_at is not None
        else as_of
    )
    win_end = win_end_raw.replace(minute=0, second=0, microsecond=0) + HOUR
    expected_hours = max(1, int((win_end - win_start).total_seconds() // 3600))

    rows_1m = [
        dict(r) for r in await conn.fetch(HOURLY_1M_AGG_SQL, symbol, win_start, win_end)
    ]
    if not rows_1m:
        raw_rows = [
            dict(r)
            for r in await conn.fetch(HOURLY_FALLBACK_SQL, symbol, win_start, win_end)
        ]
        has_1m = False
    elif len(rows_1m) < expected_hours:
        # Per-hour fallback fill when 1m retention trims older hours (Nit 4)
        by_hour = {_as_utc(r["hour"]): r for r in rows_1m}
        rows_fh = await conn.fetch(HOURLY_FALLBACK_SQL, symbol, win_start, win_end)
        for r in rows_fh:
            h = _as_utc(r["hour"])
            if h not in by_hour:
                by_hour[h] = dict(r)
        raw_rows = [by_hour[h] for h in sorted(by_hour)]
        has_1m = True
    else:
        raw_rows = rows_1m
        has_1m = True

    prior_vols = [
        float(r["volume_usd"])
        for r in await conn.fetch(
            PRIOR_7D_VOL_SQL,
            symbol,
            start_at - timedelta(hours=PRIOR_7D_HOURS),
            start_at,
        )
    ]
    cohort_rows = (
        list(library_cohort)
        if library_cohort is not None
        else await fetch_library_cohort_metrics(conn)
    )

    minute_rows: list[dict[str, Any]] = []
    if has_1m:
        tl_fetch_start = start_at - timedelta(hours=PRIOR_7D_HOURS + WINDOW_PAD_HOURS)
        tl_end_anchor = min(as_of, end_at) if end_at is not None else as_of
        tl_fetch_end = min(
            as_of, tl_end_anchor + timedelta(minutes=TIMELINE_COARSE_PAD_MIN)
        )
        minute_rows = [
            dict(r)
            for r in await conn.fetch(
                _minute_timeline_sql(), symbol, tl_fetch_start, tl_fetch_end
            )
        ]

    return build_okx_report_pack_from_rows(
        cycle,
        raw_rows,
        prior_7d_vols=prior_vols,
        library_cohort=cohort_rows,
        has_1m=has_1m,
        now=as_of,
        minute_rows=minute_rows,
    )


def build_pack_summary(pack: Mapping[str, Any] | None) -> dict[str, Any]:
    """Build compact pack summary for lead Claude audit in --list-written."""
    if not isinstance(pack, Mapping):
        return {}
    agg = pack.get("aggregates") or {}
    return {
        "window": pack.get("window"),
        "data_quality": pack.get("data_quality") or [],
        "data_gaps": pack.get("data_gaps") or {},
        "start_to_top": agg.get("start_to_top"),
        "top_to_end": agg.get("top_to_end"),
        "post_end_state": agg.get("post_end_state"),
        "phases": [
            {
                "id": p.get("id"),
                "start_bj": p.get("start_bj"),
                "end_bj": p.get("end_bj"),
                "hours": p.get("hours"),
                "trade_coverage_pct": p.get("trade_coverage_pct"),
                "oi_coverage_pct": p.get("oi_coverage_pct"),
                "book_coverage_pct": p.get("book_coverage_pct"),
                "trade_partial": p.get("trade_partial"),
                "oi_partial": p.get("oi_partial"),
                "price": p.get("price"),
                "oi_coin": p.get("oi_coin"),
                "volume_m": p.get("volume_m"),
                "vol_vs_pre_x": p.get("vol_vs_pre_x"),
                "delta_m": p.get("delta_m"),
                "delta_vol_pct": p.get("delta_vol_pct"),
                "short_liq_k": p.get("short_liq_k"),
                "short_liq_vol_pct": p.get("short_liq_vol_pct"),
                "long_liq_k": p.get("long_liq_k"),
                "long_liq_vol_pct": p.get("long_liq_vol_pct"),
                "liq_lower_bound_strong": p.get("liq_lower_bound_strong"),
                "obi_10bps_avg": p.get("obi_10bps_avg"),
                "bid_depth_10bps_k": p.get("bid_depth_10bps_k"),
                "ask_depth_10bps_k": p.get("ask_depth_10bps_k"),
                "depth_chg_vs_pre_pct": p.get("depth_chg_vs_pre_pct"),
                "book_low_base": p.get("book_low_base"),
                "funding_pct": p.get("funding_pct"),
                "basis_bps": p.get("basis_bps"),
                "account_ls": p.get("account_ls"),
                "top_position_ls": p.get("top_position_ls"),
                "top_account_ls": p.get("top_account_ls"),
            }
            for p in (pack.get("phases") or ())
        ],
        "major_events": pack.get("major_events") or {},
        "timeline_count": int((pack.get("timeline") or {}).get("count") or 0),
        "reviewed_count": (pack.get("library_comparison") or {}).get("reviewed_count"),
    }


def _compact_tl_num(val: Any, *, signed: bool = False) -> str:
    if val is None:
        return "-"
    num = float(val)
    if not math.isfinite(num):
        return "-"
    if num == 0.0:
        return "0"
    if num.is_integer():
        return f"{int(num):+d}" if signed else f"{int(num)}"
    text = f"{num:+.10f}" if signed else f"{num:.10f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _fmt_tl_liq(row: Mapping[str, Any]) -> str:
    if row.get("liq_k") is None:
        return "-"
    s = float(row.get("sliq_k") or 0.0)
    l_val = float(row.get("lliq_k") or 0.0)
    if s > 0 and l_val > 0:
        return f"S{_compact_tl_num(s)}/L{_compact_tl_num(l_val)}"
    if s > 0:
        return f"S{_compact_tl_num(s)}"
    if l_val > 0:
        return f"L{_compact_tl_num(l_val)}"
    return "0"


def _fmt_tl_row(row: Mapping[str, Any]) -> str:
    return "|".join(
        (
            str(row.get("t") or "-"),
            _compact_tl_num(row.get("px")),
            _compact_tl_num(row.get("vol_k")),
            _compact_tl_num(row.get("d_pct"), signed=True),
            _compact_tl_num(row.get("oi_c")),
            _compact_tl_num(row.get("acc")),
            _compact_tl_num(row.get("tpos")),
            _compact_tl_num(row.get("fr_bp")),
            _compact_tl_num(row.get("bas_bp")),
            _compact_tl_num(row.get("obi"), signed=True),
            _fmt_tl_liq(row),
        )
    )


def _render_timeline_items(
    items: Sequence[Mapping[str, Any]],
    unit: str,
) -> str:
    header = [
        f"## 逐分钟时间线（关键时刻 ±15 分钟，共 {len(items)} 个）",
        (
            f"列：t|px|vol_k|d_pct|oi_c({unit or '个'})|acc|tpos|"
            "fr_bp|bas_bp|obi|liq_k(S空/L多,$k下限;5m未变印-)"
        ),
    ]
    blocks: list[str] = list(header)
    for m in items:
        phase_key = str(m.get("phase"))
        phase_zh = TIMELINE_PHASE_LABELS_ZH.get(phase_key, phase_key)
        atoms_s = ",".join(str(a) for a in (m.get("atoms") or ())[:3])
        lb = " [liq_lower_bound_strong]" if m.get("liq_lower_bound_strong") else ""
        blocks.append(f"### {m['id']} [{phase_zh}] {m['t_bj']} ({atoms_s}){lb}")
        pre = m.get("pre_summary")
        if isinstance(pre, Mapping):
            blocks.append(_fmt_tl_row(pre))
        for r in m.get("rows") or ():
            blocks.append(_fmt_tl_row(r))
        post = m.get("post_summary")
        if isinstance(post, Mapping):
            blocks.append(_fmt_tl_row(post))
    return "\n".join(blocks)


def format_timeline_for_prompt(
    timeline: Mapping[str, Any] | None,
    *,
    max_chars: int = TIMELINE_MAX_CHARS,
) -> str:
    """Format Doc 55 Part B 1m timeline block compactly within <=8k tokens."""
    if not isinstance(timeline, Mapping):
        return ""
    moments = list(timeline.get("moments") or ())
    if not moments:
        return ""
    unit = str(timeline.get("oi_coin_unit") or "")

    rendered = _render_timeline_items(moments, unit)
    if len(rendered) <= max_chars:
        return rendered

    # Safety trim when caller supplies a tighter max_chars than TIMELINE_MAX_CHARS.
    ranked = list(moments)
    while len(ranked) > 1 and len(rendered) > max_chars:
        weakest = min(ranked, key=lambda m: float(m.get("strength") or 0.0))
        ranked.remove(weakest)
        rendered = _render_timeline_items(ranked, unit)
    return rendered


def _fmt_num(val: Any, suffix: str = "") -> str:
    if val is None:
        return "无"
    return f"{val}{suffix}"


def _fmt_signed(val: Any, suffix: str = "") -> str:
    if val is None:
        return "无"
    return f"{float(val):+}{suffix}"


def format_pack_for_prompt(pack: Mapping[str, Any]) -> str:
    """Render deterministic OKX pack JSON into compact readable text for prompts."""
    lines: list[str] = []
    unit = pack.get("oi_coin_unit", "M")
    neutral_fr = pack.get("neutral_funding_pct", OKX_NEUTRAL_FUNDING_PCT)
    win = pack["window"]
    gaps = pack["data_gaps"]

    lines.append(
        f"# OKX 周期数据包：{pack['coin']}（{pack['symbol']}）· 周期 {pack['cycle_id']}"
        f" · 状态={pack['status']}"
    )
    lines.append(
        f"时间范围（北京时间）：{win['start_bj']} → {win['end_bj']}"
        f"（共 {win['hours']} 小时）；起涨 {win['cycle_start_bj']}，"
        f"见顶 {win['cycle_top_bj']}"
        + (f"，结束 {win['cycle_end_bj']}" if win.get("cycle_end_bj") else "（进行中）")
    )
    lines.append(
        f"资金费率：中性基准 ~{neutral_fr}%/8h"
        "（历史结算周期未记录，热门币可为4h/2h/1h）；"
        f"持仓量单位：币数（{unit or '个'}）；"
        f"data_quality={','.join(pack['data_quality'])}"
    )

    dq = set(pack.get("data_quality") or ())

    def _gap_desc(name: str, label: str) -> str | None:
        if f"no_{name}" in dq:
            return f"无{label}"
        for tag in dq:
            if tag.startswith(f"no_{name}_before:"):
                when = tag.split(":", 1)[1]
                return f"{when} 前无{label}"
            if tag.startswith(f"partial_{name}:"):
                hrs = tag.split(":", 1)[1]
                return f"部分时段缺失{label}（缺 {hrs}）"
        return None

    gap_parts: list[str] = []
    if not gaps.get("has_1m"):
        gap_parts.append("仅小时线数据（无 1 分钟特征）")
    for name, label in (
        ("trade", "主动买卖/成交额数据"),
        ("liq", "爆仓数据"),
    ):
        desc = _gap_desc(name, label)
        if desc:
            gap_parts.append(desc)
    if gaps.get("liq_lower_bound_strong"):
        gap_parts.append(
            "2026-12-06 00:00 UTC 前约 11% 爆仓延迟到达"
            "（liq_lower_bound_strong 强下限）"
        )
    book_desc = _gap_desc("book", "盘口深度与 OBI 数据")
    if book_desc:
        gap_parts.append(book_desc)
    if gaps.get("has_low_base_book"):
        gap_parts.append("部分阶段盘口基数 < $1,000（LOW_BASE，深度变化%无意义）")
    for name, label in (
        ("basis", "基差数据"),
        ("account_ls", "全部账户多空比（account_ls）"),
        ("top_position_ls", "大户持仓比（top_position_ls）"),
    ):
        desc = _gap_desc(name, label)
        if desc:
            gap_parts.append(desc)
    tpos_src = gaps.get("top_position_ls_source", "missing")
    if gaps.get("has_top_position_ls"):
        if tpos_src == "hourly_seed":
            gap_parts.append("大户持仓比来自小时级历史补种（hourly_seed）")
        elif tpos_src == "mixed":
            gap_parts.append("大户持仓比前段为小时级补种、12-13 后为 1 分钟实时")
    tacc_desc = _gap_desc("tacc", "大户账户人数多空比（top_account_ls）")
    if tacc_desc:
        gap_parts.append(tacc_desc)
    low_cov = gaps.get("low_coverage_phases") or []
    if low_cov:
        cov_items: list[str] = []
        for entry in low_cov:
            bits: list[str] = []
            tc = entry.get("trade_coverage_pct")
            oc = entry.get("oi_coverage_pct")
            bc = entry.get("book_coverage_pct")
            if tc is not None and float(tc) < MIN_COVERAGE_PCT:
                bits.append(f"成交 {tc}%")
            if oc is not None and float(oc) < MIN_COVERAGE_PCT:
                bits.append(f"持仓 {oc}%")
            if bc is not None and float(bc) < MIN_COVERAGE_PCT:
                bits.append(f"盘口 {bc}%")
            if bits:
                cov_items.append(f"{entry['id']}({', '.join(bits)})")
        if cov_items:
            gap_parts.append("低覆盖阶段（<80%）：" + "、".join(cov_items))
    gap_parts.append("无现货数据和新闻")

    if win.get("cycle_high_exceeds_top"):
        lines.append(
            f"注意：周期内最高小时插针价 {win['cycle_max_high']}"
            f"（{win['cycle_max_high_at']}）高于记录的见顶价 "
            f"{pack['aggregates']['start_to_top']['price_top']}，报告必须说明。"
        )
    lines.append("数据缺口：" + "；".join(gap_parts))
    if gaps.get("collector_downtime_overlap"):
        dt_note = gaps.get("collector_downtime_note") or OKX_DOWNTIME_NOTE_BJ
        lines.append(f"采集停机说明：{dt_note}")

    lines.append("\n## 硬事实（必须遵守）")
    for fact in pack.get("facts", ()):
        lines.append(f"- {fact}")

    agg = pack["aggregates"]
    base = agg["pre_start_base"]
    s2t = agg["start_to_top"]
    t2e = agg["top_to_end"]
    post = agg["post_end_state"]
    lines.append("\n## 跨阶段汇总（一句话与结束后状态只能引用以下数值）")
    lines.append(
        f"- 起涨前基准：7日小时成交均值 {_fmt_num(base['vol_7d_mean_m'], 'M')}，"
        f"前48h均值 {_fmt_num(base['pre_48h_vol_mean_m'], 'M')}；"
        f"起涨前持仓 {_fmt_num(base['oi_coin_pre_start'], unit)}，"
        f"全部账户多空比 {_fmt_num(base['account_ls_pre_start'])}，"
        f"大户持仓比 {_fmt_num(base['top_position_ls_pre_start'])}，"
        f"盘口买/卖 {_fmt_num(base['bid_depth_10bps_pre_k'], 'k')}/"
        f"{_fmt_num(base['ask_depth_10bps_pre_k'], 'k')}"
    )

    if s2t.get("short_liq_k") is not None:
        lb_tag = (
            " [liq_lower_bound_strong]" if s2t.get("liq_lower_bound_strong") else ""
        )
        s2t_liq_note = (
            f"，空爆(下限) {s2t['short_liq_k']}k"
            f"（占成交 {_fmt_num(s2t.get('short_liq_vol_pct'), '%')}）"
            f" / 多爆(下限) {s2t['long_liq_k']}k"
            f"（占成交 {_fmt_num(s2t.get('long_liq_vol_pct'), '%')}）{lb_tag}"
        )
    else:
        s2t_liq_note = "，本段无爆仓数据"
    s2t_px_chg = _fmt_num(s2t["price_chg_pct"], "%")
    s2t_trade = (
        f"成交 {s2t['vol_sum_m']}M，主动净买 {_fmt_signed(s2t['delta_sum_m'], 'M')}"
        f"（占成交 {_fmt_signed(s2t['delta_vol_pct'], '%')}）"
        if s2t.get("has_trade")
        else "无成交/主动买卖数据"
    )
    s2t_partial_tag = (
        f" [trade_partial: 成交覆盖 {s2t.get('trade_coverage_pct')}% < 80%，"
        "占比已置空，禁止引用]"
        if s2t.get("trade_partial")
        else ""
    )
    lines.append(
        f"- 起涨→见顶（{s2t['start_bj']}→{s2t['top_bj']}）："
        f"价格 {s2t['price_start']}→{s2t['price_top']} ({s2t_px_chg})；"
        f"持仓(币) {_fmt_num(s2t['oi_coin_start'], unit)}→"
        f"{_fmt_num(s2t['oi_coin_top'], unit)} "
        f"({_fmt_num(s2t['oi_coin_chg_pct'], '%')}，"
        f"峰值倍数 {_fmt_num(s2t['oi_coin_peak_ratio'], 'x')})；"
        f"{s2t_trade}{s2t_liq_note}{s2t_partial_tag}；"
        f"人群变化：全部账户 {_fmt_signed(s2t.get('account_ls_chg_pct'), '%')}，"
        f"大户持仓 {_fmt_signed(s2t.get('tpos_chg_pct'), '%')}，"
        f"crowd_diverge={bool(s2t.get('crowd_diverge'))}"
    )

    if t2e.get("short_liq_k") is not None:
        lb_tag = (
            " [liq_lower_bound_strong]" if t2e.get("liq_lower_bound_strong") else ""
        )
        t2e_liq_note = (
            f"，空爆(下限) {t2e['short_liq_k']}k"
            f"（占成交 {_fmt_num(t2e.get('short_liq_vol_pct'), '%')}）"
            f" / 多爆(下限) {t2e['long_liq_k']}k"
            f"（占成交 {_fmt_num(t2e.get('long_liq_vol_pct'), '%')}）{lb_tag}"
        )
    else:
        t2e_liq_note = "，本段无爆仓数据"
    t2e_trade = (
        f"成交 {t2e['vol_sum_m']}M，主动净买 {_fmt_signed(t2e['delta_sum_m'], 'M')}"
        f"（占成交 {_fmt_signed(t2e['delta_vol_pct'], '%')}）"
        if t2e.get("has_trade")
        else "无成交/主动买卖数据"
    )
    t2e_partial_tag = (
        f" [trade_partial: 成交覆盖 {t2e.get('trade_coverage_pct')}% < 80%，"
        "占比已置空，禁止引用]"
        if t2e.get("trade_partial")
        else ""
    )
    lines.append(
        f"- 见顶→结束（{t2e['top_bj']}→{_fmt_num(t2e['end_bj'])}）："
        f"价格 {t2e['price_top']}→{_fmt_num(t2e['price_end'])} "
        f"({_fmt_num(t2e['price_chg_pct'], '%')})；"
        f"持仓(币) {_fmt_num(t2e['oi_coin_top'], unit)}→"
        f"{_fmt_num(t2e['oi_coin_end'], unit)} "
        f"({_fmt_num(t2e['oi_coin_chg_pct'], '%')})；"
        f"{t2e_trade}{t2e_liq_note}{t2e_partial_tag}"
    )

    lines.append(
        f"- 结束后状态（截至 {post['as_of_bj']}）：价格 {_fmt_num(post['price'])} "
        f"（比起涨 {_fmt_num(post['vs_start_pct'], '%')}，"
        f"比顶点 {_fmt_num(post['vs_top_pct'], '%')}）；"
        f"持仓(币) {_fmt_num(post['oi_coin'], unit)} "
        f"（比起涨前 {_fmt_num(post['oi_coin_vs_pre_start_pct'], '%')}）；"
        f"资金费 {_fmt_num(post['funding_pct'], '%')}；"
        f"全部账户多空比 {_fmt_num(post['account_ls'])}；"
        f"大户持仓比 {_fmt_num(post['top_position_ls'])}；"
        f"大户账户人数多空比 {_fmt_num(post['top_account_ls'])}；"
        f"基差 {_fmt_num(post['basis_bps'], 'bp')}"
    )

    lines.append("\n## 逐段汇总（时间严格连续，最多 8 段，逐段一一对应）")
    for ph in pack["phases"]:
        px = ph["price"]
        oi = ph["oi_coin"]
        fr = ph["funding_pct"]
        acc = ph["account_ls"]
        tpos = ph["top_position_ls"]
        tacc = ph["top_account_ls"]
        basis = ph["basis_bps"]
        cov_flags: list[str] = []
        if ph.get("trade_partial"):
            cov_flags.append(
                f"trade_partial({ph.get('trade_coverage_pct')}%<80%，"
                "禁引爆仓/delta占比及成交倍数)"
            )
        if ph.get("oi_partial"):
            cov_flags.append(
                f"oi_partial({ph.get('oi_coverage_pct')}%<80%，oi变化%置空)"
            )
        cov_suffix = (" [" + "; ".join(cov_flags) + "]") if cov_flags else ""
        lines.append(
            f"\n### {ph['id']} {ph['start_bj']}→{ph['end_bj']} "
            f"({ph['hours']}h){cov_suffix}"
        )
        lines.append(
            f"  px {px['start']}→{px['end']} ({px['chg_pct']:+.1f}%) "
            f"hi {px['high']}@{px['high_at']} lo {px['low']}@{px['low_at']}"
        )
        lines.append(
            f"  oi_coin {oi['start']}→{oi['end']}{oi['unit']} "
            f"({_fmt_num(oi['chg_pct'], '%')}) "
            f"max {_fmt_num(oi['max'])}@{_fmt_num(oi['max_at'])} "
            f"min {_fmt_num(oi['min'])}@{_fmt_num(oi['min_at'])}"
        )
        if ph.get("has_trade"):
            vol_line = (
                f"  vol {ph['volume_m']}M (avg {ph['volume_per_h_m']}M/h, "
                f"vs_pre {_fmt_num(ph['vol_vs_pre_x'], 'x')}, "
                f"max {ph['volume_max_m']}M@{ph['volume_max_at']}) "
                f"delta {_fmt_signed(ph['delta_m'], 'M')} "
                f"({_fmt_signed(ph['delta_vol_pct'], '%')} of vol)"
            )
        else:
            vol_line = "  无成交/主动买卖数据"
        if ph.get("has_liq"):
            ms_k = _fmt_num(ph.get("max_short_liq_k"), "k")
            ms_at = _fmt_num(ph.get("max_short_liq_at"))
            ml_k = _fmt_num(ph.get("max_long_liq_k"), "k")
            ml_at = _fmt_num(ph.get("max_long_liq_at"))
            l_pct = _fmt_num(ph.get("long_liq_vol_pct"), "%")
            s_pct = _fmt_num(ph.get("short_liq_vol_pct"), "%")
            lb_s = (
                " [liq_lower_bound_strong]" if ph.get("liq_lower_bound_strong") else ""
            )
            vol_line += (
                f" | lliq {ph['long_liq_k']}k({l_pct}) "
                f"sliq {ph['short_liq_k']}k({s_pct}) "
                f"(max s {ms_k}@{ms_at}, l {ml_k}@{ml_at}){lb_s}"
            )
        else:
            vol_line += " | 无爆仓数据"
        lines.append(vol_line)
        lines.append(
            f"  fr {_fmt_num(fr['start'])}→{_fmt_num(fr['end'])}% "
            f"(max {_fmt_num(fr['max'])}@{_fmt_num(fr['max_at'])}, "
            f"min {_fmt_num(fr['min'])}@{_fmt_num(fr['min_at'])}) | "
            f"acc(全部账户) {_fmt_num(acc['start'])}→{_fmt_num(acc['end'])} | "
            f"tpos(大户持仓,{tpos.get('source', 'missing')}) "
            f"{_fmt_num(tpos['start'])}→{_fmt_num(tpos['end'])} | "
            f"tacc(大户人数) {_fmt_num(tacc['start'])}→{_fmt_num(tacc['end'])}"
        )
        basis_s = (
            f"basis {basis['start']}→{basis['end']}bp (mean {basis['mean']}bp, "
            f"{basis['min']}..{basis['max']})"
            if ph.get("has_basis")
            else "无基差数据"
        )
        extra = f"  ats {_fmt_num(ph['avg_trade_size_usd'])} | {basis_s}"
        if ph.get("has_book"):
            extra += (
                f" | obi10 {_fmt_num(ph.get('obi_10bps_avg'))}"
                f" bid10 {_fmt_num(ph.get('bid_depth_10bps_k'), 'k')}"
                f" ask10 {_fmt_num(ph.get('ask_depth_10bps_k'), 'k')}"
            )
            if ph.get("book_low_base"):
                extra += " [LOW_BASE: 基数<$1,000，深度变化%无意义]"
            elif ph.get("depth_chg_vs_pre_pct") is not None:
                extra += (
                    f" depth_vs_pre {_fmt_signed(ph['depth_chg_vs_pre_pct'], '%')}"
                    f"(bid {_fmt_signed(ph['bid_depth_chg_vs_pre_pct'], '%')}, "
                    f"ask {_fmt_signed(ph['ask_depth_chg_vs_pre_pct'], '%')})"
                )
        else:
            extra += " | 无盘口深度数据"
        lines.append(extra)

    lc = pack["library_comparison"]
    reviewed_n = lc["reviewed_count"]
    lines.append(f"\n## 特征库对比（{reviewed_n} 个 OKX 已审核周期，币本位 oi_coin）")
    for metric_key in (
        "peak_oi_coin_vs_pre_start",
        "min_account_ls_vs_start",
        "min_top_position_ls",
        "peak_volume_vs_prior_7d_mean",
        "max_funding_pct",
    ):
        m = lc[metric_key]
        label = m.get("plain_label") or _plain_metric_label(metric_key, m)
        more_s = _fmt_num(m["more_extreme_count"])
        pct_s = _fmt_num(m["percentile"], "%")
        lines.append(
            f"- {label}（样本 {m['cohort_n']}，更极端 {more_s} 个，分位 {pct_s}）"
        )

    me = pack["major_events"]
    lines.append("\n## 关键单小时事件（不得遗漏）")
    swings = me.get("oi_coin_swings_gt10pct") or []
    if swings:
        swing_parts = [
            f"{e['at_bj']} {e['oi_coin_before']}→{e['oi_coin_after']}"
            f"{e['unit']} ({e['chg_pct']:+.1f}%)"
            for e in swings
        ]
        lines.append("- 持仓(币) 单小时变动 >10%：" + "；".join(swing_parts))
    s_top = me.get("top_short_liq_hours") or []
    l_top = me.get("top_long_liq_hours") or []
    if s_top:
        lines.append(
            "- 最大单小时空头爆仓（下限）："
            + "；".join(f"{e['at_bj']} {e['short_liq_k']}k" for e in s_top)
        )
    if l_top:
        lines.append(
            "- 最大单小时多头爆仓（下限）："
            + "；".join(f"{e['at_bj']} {e['long_liq_k']}k" for e in l_top)
        )

    tl_text = format_timeline_for_prompt(pack.get("timeline"))
    if tl_text:
        lines.append("\n" + tl_text)

    return "\n".join(lines)
