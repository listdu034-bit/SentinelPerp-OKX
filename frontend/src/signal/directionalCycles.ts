export type AnalysisStatus = 'pending' | 'running' | 'completed' | 'failed' | null;

export const cycleTypes = {
  squeeze: { label: '轧空型', rule: '拉升时散户多空比下降，且空头爆仓多于多头。' },
  new_money: { label: '新资金型', rule: '拉升时持仓量增加至少 20%，且未满足轧空型条件。' },
  other: { label: '其他', rule: '拉升数据未满足轧空型或新资金型条件，或数据缺失。' },
} as const;
export type CycleType = keyof typeof cycleTypes;

export const fallTypes = {
  f3_squeeze_bounce: {
    label: 'F3 逼空反抽',
    tone: 'warn',
    rule: '下跌途中出现 ≥ 15% 反抽，且反抽窗口内空头爆仓大于多头并伴随负费率或散户多空比回落。',
  },
  f1_waterfall: {
    label: 'F1 一泻到底',
    tone: 'down',
    rule: '跌幅 ≥ 30%、下跌用时 ≤ 24 小时且期间无 ≥ 8% 反抽。',
  },
  f2_stairstep: {
    label: 'F2 阶梯阴跌',
    tone: 'accent',
    rule: '跌幅 ≥ 25%，且下跌超过 24 小时或出现 ≥ 8% 非逼空反抽。',
  },
  f4_sideways: {
    label: 'F4 浅跌横盘',
    tone: 'muted',
    rule: '跌幅 < 25% 且下跌磨底 ≥ 48 小时。',
  },
  f5_other: {
    label: 'F5 快浅回调',
    tone: 'muted',
    rule: '未满足 F1–F4 条件的其余已完成下跌。',
  },
} as const;
export type FallType = keyof typeof fallTypes;
export type FallTypeBasis = 'full' | 'price_only';

export interface FallMetrics {
  bounces_ge8: number;
  squeeze_bounces: number | null;
  max_bounce_pct: number | null;
  leg1_depth_pct: number | null;
  leg1_hours: number | null;
  fall_funding_bps: number | null;
  oi_chg_pct: number | null;
  short_carry_pct: number | null;
}

export const riseTypeLabels = {
  s1_slow: 'S1 慢逼空',
  s2_rocket: 'S2 火箭拉升',
  s3_retail_long: 'S3 负费率·散户偏多',
  s4_build: 'S4 加仓拉升',
  s5_other: 'S5 普通上涨',
} as const;
export type RiseType = keyof typeof riseTypeLabels;

export const topTypeLabels = {
  t1_blowoff: 'T1 爆空尖顶',
  t2_post_short: 'T2 顶后空头拥挤',
  t3_platform: 'T3 平台派发',
  t4_long_crowd: 'T4 多头拥挤回落',
  t5_other: 'T5 其他/混合见顶',
} as const;
export type TopType = keyof typeof topTypeLabels;
export type STTypeSource = 'live' | 'hindsight';
export type STTypeBasis = 'full' | 'insufficient';

export function formatRiseTypeLabel(riseType: string | null | undefined): string | null {
  if (!riseType) return null;
  return Object.hasOwn(riseTypeLabels, riseType)
    ? riseTypeLabels[riseType as RiseType]
    : riseType;
}

export function formatTopTypeLabel(
  topType: string | null | undefined,
  clearReason?: string | null,
): string | null {
  if (!topType) return null;
  if (topType === 't3_platform' && clearReason === 'broke') return 'T3 平台破位';
  return Object.hasOwn(topTypeLabels, topType)
    ? topTypeLabels[topType as TopType]
    : topType;
}

interface FallStats {
  count: number;
  median_fall_pct: number | null;
  median_hours_down: number | null;
}

export interface CycleStats {
  total: number;
  median_rise_pct: number | null;
  median_fall_pct: number | null;
  median_hours_up: number | null;
  median_hours_down: number | null;
  round_trip_pct: number | null;
  by_rise: (FallStats & { bucket: '<50' | '50–100' | '>=100' })[];
  by_type: (FallStats & {
    type: CycleType;
    median_rise_pct: number | null;
    round_trip_pct: number | null;
  })[];
  open: { total: number; topped_over_72h: number };
  stale: number;
  as_of: string;
}

export interface Cycle {
  id: number;
  symbol: string;
  status: 'complete';
  type: CycleType;
  start_at: string;
  top_at: string;
  low_at: string;
  rise_pct: number;
  fall_pct: number;
  hours_up: number;
  hours_down: number;
  fall_type?: FallType | null;
  fall_type_basis?: FallTypeBasis | null;
  fall_metrics?: FallMetrics | null;
  rise_type?: RiseType | string | null;
  rise_type_source?: STTypeSource | null;
  top_type?: TopType | string | null;
  top_type_source?: STTypeSource | null;
  top_clear_reason?: string | null;
  st_type_basis?: STTypeBasis | null;
  analysis_status: AnalysisStatus;
  has_legacy?: boolean;
}

export interface RuleHindsightStats {
  n: number;
  share_pct: number | null;
  median_rise_pct: number | null;
  median_fall_pct: number | null;
  median_hours_up: number | null;
  median_hours_down: number | null;
  round_trip_pct: number | null;
}

export interface RuleTypeEventsStats {
  total: number;
  pending: number;
  n_24h: number;
  mean_ret_24h: number | null;
  n_72h: number;
  mean_ret_72h: number | null;
  n_new_high_72h: number;
  new_high_72h_rate: number | null;
  sample_insufficient: boolean;
}

export interface RuleSlotX2Stats {
  n: number;
  pending: number;
  censored: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_excess: number | null;
  min_n: number;
  sample_insufficient: boolean;
  badge: string | null;
  review_date: string;
}

export interface RulePaperShortGroup {
  key: 't4' | 't2_e1a' | 't2_e1b';
  label: string;
  n: number;
  win_rate: number | null;
  mean_net: number | null;
  mean_excess: number | null;
  censored: number;
  skipped: number;
  pending: number;
  sample_insufficient: boolean;
  badge: string | null;
}

export interface RuleRocketStats {
  n: number;
  scored: number;
  mean_x1: number | null;
  mean_x2: number | null;
  mean_rand_x1: number | null;
  mean_rand_x2: number | null;
  win_share_x1: number | null;
}

export interface RuleForwardBlock {
  kind: 'none' | 'slot_x2' | 'rocket_fade' | 'type_event' | 'paper_short' | 'top_rejected_short';
  available: boolean;
  review_date: string | null;
  min_n: number;
  sample_insufficient: boolean;
  note: string | null;
  slot_x2?: RuleSlotX2Stats;
  rocket?: RuleRocketStats;
  paper_short?: RulePaperShortGroup[];
  type_events?: RuleTypeEventsStats;
}

export interface RuleCardData {
  key: string;
  code: string;
  label: string;
  condition: string;
  role_badge: string;
  role_tone: 'long' | 'paper' | 'exit' | 'excluded' | 'muted';
  role_detail: string;
  filter_param: 'rise_type' | 'top_type' | 'fall_type';
  filter_value: string;
  hindsight: RuleHindsightStats;
  forward: RuleForwardBlock;
}

export interface RuleSection {
  id: 'rise' | 'top' | 'fall';
  title: string;
  subtitle: string;
  filter_param: 'rise_type' | 'top_type' | 'fall_type';
  denominator: number;
  excluded_insufficient: number;
  rules: RuleCardData[];
}

export interface LibraryRulesResponse {
  as_of: string;
  banner: string;
  badges: {
    hindsight: string;
    forward: string;
    sample_insufficient: string;
  };
  denominators: {
    st_full: number;
    st_insufficient: number;
    st_unlabeled: number;
    fall_labeled: number;
    fall_unlabeled: number;
    excludes_majors: boolean;
    excluded_symbols: string[];
  };
  sections: RuleSection[];
}

export interface OpenCycle {
  id: number;
  symbol: string;
  start_at: string;
  start_price: number | null;
  trigger_at: string;
  extreme_at: string;
  extreme_price: number | null;
  running_high: number | null;
  current_price: number | null;
  price_at: string | null;
  rise_now_pct: number | null;
  drawdown_from_high_pct: number | null;
  hours_since_trigger: number | null;
  rise_type: RiseType | string | null;
  top_type: TopType | string | null;
  top_clear_reason: string | null;
  exit_signal: string | null;
  exit_signal_label: string | null;
  exit_signal_at: string | null;
  t3_platform_warning: boolean;
}

export interface OpenCyclesResponse {
  cycles: OpenCycle[];
  total: number;
  as_of: string | null;
}

export const phases = {
  pre: '蓄势', launch: '起爆', rise: '拉升', top: '见顶', fall: '下跌',
} as const;
export type Phase = keyof typeof phases;

export interface Hour {
  hour: string;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
  volume_usd: number | null;
  oi_usd: number | null;
  funding_bps: number | null;
  account_ls_last: number | null;
  top_position_ls_last: number | null;
  long_liq_usd: number | null;
  short_liq_usd: number | null;
}

export interface CycleDetail extends Cycle {
  segments: Record<Phase, [string, string]>;
  profile: Record<Phase, Record<string, number | null>> | null;
  hourly: Hour[];
  analysis_text: string | null;
  analysis_error: string | null;
  legacy_analysis: { summary?: string; phases?: Record<string, string> } | null;
}

export const number = (value: number | null | undefined, digits = 2) =>
  value == null ? '—' : value.toLocaleString('zh-CN', { maximumFractionDigits: digits });
export const percent = (value: number | null | undefined, digits = 1) =>
  value == null ? '—' : `${number(value, digits)}%`;
export const signedPercent = (value: number | null | undefined, digits = 1) =>
  value == null ? '—' : `${value > 0 ? '+' : ''}${number(value, digits)}%`;
export const ratioPercent = (value: number | null | undefined, digits = 0) =>
  value == null ? '—' : percent(value * 100, digits);
export const signedRatioPercent = (value: number | null | undefined, digits = 1) =>
  value == null ? '—' : signedPercent(value * 100, digits);
export function duration(hours: number | null) {
  if (hours == null) return '—';
  const whole = Math.round(hours);
  const days = Math.floor(whole / 24);
  const rest = whole % 24;
  return days ? `${days} 天${rest ? ` ${rest} 小时` : ''}` : `${rest} 小时`;
}
export const coin = (symbol: string) => symbol.split('-')[0];

export interface MatchCycle {
  id: number;
  symbol: string;
  top_at: string;
  type: CycleType;
  rise_pct: number | null;
  fall_pct: number | null;
  hours_up: number | null;
  hours_down: number | null;
  features: {
    volume_x_pre: number | null;
    oi_change_pct: number | null;
    retail_change: number | null;
    liquidation_log_ratio: number | null;
  };
}

export interface CycleMatch {
  hour: string;
  current: MatchCycle;
  matches: MatchCycle[];
  similar_median_fall_pct: number | null;
  similar_median_hours_down: number | null;
  bucket: {
    label: '<50' | '50–100' | '>=100';
    count: number;
    median_fall_pct: number | null;
    open_topped_over_72h: number;
  };
}

export const riseBucketLabels = { '<50': '<50%', '50–100': '50–100%', '>=100': '≥100%' } as const;
export const riseBucketOrder = ['<50', '50–100', '>=100'] as const;
export const cycleTypeOrder: CycleType[] = ['squeeze', 'new_money', 'other'];

export type V3ReviewVerdict = 'keep' | 'adjust' | 'merge_next' | 'reject' | 'invalid' | 'error' | null;
export type V3BarTf = '1m' | '15m' | '1h' | '1d';

export interface V3Cycle {
  id: number;
  symbol: string;
  kind: 'fast' | 'multi';
  status: 'complete' | 'open' | 'abandoned' | 'rejected' | 'superseded';
  start_at: string;
  start_price: number | null;
  trigger_at: string;
  top_at: string;
  top_price: number | null;
  low_at: string | null;
  low_price: number | null;
  end_at: string | null;
  end_reason: 'round_trip' | 'settled' | 'stale' | 'unverified' | null;
  rise_pct: number | null;
  fall_pct: number | null;
  hours_up: number | null;
  hours_down: number | null;
  type: CycleType;
  review_verdict: V3ReviewVerdict;
  review_error: string | null;
  review_reason: string | null;
  review_model: string | null;
  reviewed_at: string | null;
  user_flagged: boolean;
  user_feedback_note: string | null;
  window_start: string | null;
  window_end: string | null;
}

export interface V3CycleListResponse {
  cycles: V3Cycle[];
  limit: number;
  offset: number;
  total: number;
}

export interface V3CycleStats {
  total: number;
  median_rise_pct: number | null;
  median_fall_pct: number | null;
  median_hours_up: number | null;
  median_hours_down: number | null;
  round_trip_pct: number | null;
  by_rise: Record<string, number>;
  by_type: Record<string, number>;
  open: number;
  rejected: number;
  pending_review: number;
  as_of: string;
}

export interface V3OpenCycle {
  id: number;
  symbol: string;
  kind: 'fast' | 'multi';
  status: 'open';
  start_at: string;
  start_price: number | null;
  trigger_at: string;
  top_at: string;
  top_price: number | null;
  low_at: string | null;
  low_price: number | null;
  rise_pct: number | null;
  fall_pct: number | null;
  hours_up: number | null;
  hours_down: number | null;
  evaluated_at: string | null;
  prior_high_close: number | null;
  breakout_at: string | null;
  latest_hour: string | null;
  latest_close: number | null;
  drawdown_from_top_pct: number | null;
  hours_since_start: number | null;
  hours_since_top: number | null;
}

export interface V3OpenCyclesResponse {
  cycles: V3OpenCycle[];
  total: number;
  as_of: string;
}

export interface V3Hour {
  hour: string;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
  volume_usd: number | null;
  oi_usd: number | null;
  oi_coin?: number | null;
  funding_bps: number | null;
  basis_bps?: number | null;
  obi?: number | null;
  account_ls: number | null;
  top_account_ls?: number | null;
  top_position_ls: number | null;
  long_liq_usd: number | null;
  short_liq_usd: number | null;
}

export interface V3CycleDetail extends V3Cycle {
  evaluated_at: string | null;
  prior_high_close: number | null;
  breakout_at: string | null;
  segments: Record<Phase, [string, string]>;
  profile: Record<Phase, Record<string, number | null>> | null;
  hourly: V3Hour[];
}

export interface V3CycleBarsColumns {
  t: number[];
  o: (number | null)[];
  h: (number | null)[];
  l: (number | null)[];
  c: (number | null)[];
  volume_usd: (number | null)[];
  oi_usd: (number | null)[];
  funding_bps: (number | null)[];
  account_ls: (number | null)[];
  top_position_ls: (number | null)[];
  long_liq_usd: (number | null)[];
  short_liq_usd: (number | null)[];
  buy_volume_usd?: (number | null)[];
  sell_volume_usd?: (number | null)[];
  is_final?: boolean[];
}

export interface V3CycleBarsResponse {
  cycle_id: number;
  symbol: string;
  status: 'complete' | 'open';
  tf: V3BarTf;
  window_start: string;
  window_end: string;
  data_days: number;
  marks: {
    start_at: string | null;
    top_at: string | null;
    low_at: string | null;
  };
  count: number;
  bars: V3CycleBarsColumns;
}

export interface V3FeedbackResponse {
  id: number;
  cycle_id: number;
  user_flagged: boolean;
  note: string | null;
  updated: boolean;
}

export interface V3ReportEvidence {
  ref?: string;
  value?: string;
  label?: string;
}

export interface V3ReportPhase {
  id: string;
  label?: string;
  title?: string;
  start_bj?: string;
  end_bj?: string;
  driver?: string;
  narrative?: string;
  evidence?: (string | V3ReportEvidence)[];
}

export interface V3ReportAnomaly {
  metric?: string;
  summary?: string;
  text?: string;
}

export interface V3StructuredReport {
  one_liner?: string;
  phases?: V3ReportPhase[];
  timeline?: string[];
  anomalies?: (string | V3ReportAnomaly)[];
  hypotheses?: string[];
  post_end_state?: string;
  data_gaps_note?: string;
  tags?: Record<string, string | string[] | null | undefined>;
  tag_labels?: Record<string, string>;
}

export interface V3CycleReportResponse {
  status: 'passed';
  markdown: string | null;
  report?: V3StructuredReport | null;
  writer_model: string | null;
  updated_at: string | null;
}

export function hasStructuredReport(
  report: V3StructuredReport | null | undefined,
): report is V3StructuredReport {
  if (!report || typeof report !== 'object') return false;
  return Boolean(
    report.one_liner?.trim() ||
      (Array.isArray(report.phases) && report.phases.length > 0) ||
      (Array.isArray(report.timeline) && report.timeline.length > 0) ||
      (Array.isArray(report.anomalies) && report.anomalies.length > 0) ||
      (Array.isArray(report.hypotheses) && report.hypotheses.length > 0) ||
      report.post_end_state?.trim() ||
      report.data_gaps_note?.trim(),
  );
}

export interface ParsedReportSection {
  title: string;
  body: string;
}

export interface ParsedReportMarkdown {
  title: string | null;
  lead: string;
  sections: ParsedReportSection[];
}

export function parseReportMarkdown(markdown: string): ParsedReportMarkdown {
  const normalized = markdown.replace(/\r\n/g, '\n').trim();
  if (!normalized) {
    return { title: null, lead: '', sections: [] };
  }
  const lines = normalized.split('\n');
  let title: string | null = null;
  let startIndex = 0;
  if (lines[0].startsWith('# ')) {
    title = lines[0].slice(2).trim() || null;
    startIndex = 1;
  }

  const rest = lines.slice(startIndex);
  const hasH2 = rest.some(line => /^##\s+/.test(line));
  const headingPattern = hasH2 ? /^##\s+(.+)$/ : /^###\s+(.+)$/;

  const leadLines: string[] = [];
  const sections: ParsedReportSection[] = [];
  let current: { title: string; lines: string[] } | null = null;

  for (const line of rest) {
    const match = headingPattern.exec(line);
    if (match) {
      if (current) {
        sections.push({ title: current.title, body: current.lines.join('\n').trim() });
      }
      current = { title: match[1].trim(), lines: [] };
    } else if (current) {
      current.lines.push(line);
    } else {
      leadLines.push(line);
    }
  }
  if (current) {
    sections.push({ title: current.title, body: current.lines.join('\n').trim() });
  }

  const lead = leadLines.join('\n').trim();
  if (sections.length === 0 && lead) {
    return { title, lead: '', sections: [{ title: '复盘正文', body: lead }] };
  }
  return { title, lead, sections };
}

export function normalizeV3SymbolQuery(raw: string): string | undefined {
  const trimmed = raw.trim().toUpperCase().slice(0, 100);
  if (!trimmed) return undefined;
  return trimmed.includes('-') ? trimmed : `${trimmed}-USDT-SWAP`;
}

export function reviewStateMeta(verdict: V3ReviewVerdict): {
  label: string;
  tone: 'ok' | 'adjusted' | 'pending';
} {
  if (verdict === 'adjust') return { label: '已审核·已调整', tone: 'adjusted' };
  if (verdict === 'merge_next') return { label: '已审核·已合并', tone: 'adjusted' };
  if (verdict === 'keep') return { label: '已审核', tone: 'ok' };
  return { label: '待审核', tone: 'pending' };
}

export function v3BarsToSeries(payload: V3CycleBarsResponse | undefined): V3Hour[] {
  if (!payload || !payload.bars?.t?.length) return [];
  const { bars } = payload;
  return bars.t.map((epochSec, i) => ({
    hour: new Date(epochSec * 1000).toISOString(),
    open: bars.o[i] ?? null,
    high: bars.h[i] ?? null,
    low: bars.l[i] ?? null,
    close: bars.c[i] ?? null,
    volume_usd: bars.volume_usd[i] ?? null,
    oi_usd: bars.oi_usd[i] ?? null,
    funding_bps: bars.funding_bps[i] ?? null,
    account_ls: bars.account_ls[i] ?? null,
    top_position_ls: bars.top_position_ls[i] ?? null,
    long_liq_usd: bars.long_liq_usd[i] ?? null,
    short_liq_usd: bars.short_liq_usd[i] ?? null,
  }));
}

export function openRiseNowPct(row: V3OpenCycle): number | null {
  if (row.start_price && row.start_price > 0 && row.latest_close && row.latest_close > 0) {
    return (row.latest_close / row.start_price - 1) * 100;
  }
  return row.rise_pct;
}
