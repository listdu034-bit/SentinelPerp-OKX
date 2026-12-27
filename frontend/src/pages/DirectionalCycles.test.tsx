// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { LegacyCaseRedirect } from '../App';
import { m2Http } from '../m2';
import {
  phases,
  type V3Cycle,
  type V3CycleBarsResponse,
  type V3CycleDetail,
  type V3CycleStats,
  type V3OpenCycle,
} from '../signal/directionalCycles';
import DirectionalCycles from './DirectionalCycles';
import DirectionalCycleDetail from './DirectionalCycleDetail';

const cycle: V3Cycle = {
  id: 101,
  symbol: 'BICO-USDT-SWAP',
  kind: 'multi',
  status: 'complete',
  type: 'squeeze',
  start_at: '2026-12-04T00:00:00Z',
  start_price: 0.1,
  trigger_at: '2026-12-04T06:00:00Z',
  top_at: '2026-12-05T00:00:00Z',
  top_price: 0.216,
  low_at: '2026-12-13T00:00:00Z',
  low_price: 0.0864,
  end_at: '2026-12-13T00:00:00Z',
  end_reason: 'round_trip',
  rise_pct: 116,
  fall_pct: 60,
  hours_up: 24,
  hours_down: 192,
  review_verdict: 'adjust',
  review_error: 'start',
  review_reason: '起涨点前移 6 小时至真实放量启动位。',
  review_model: 'claude-opus-5-5',
  reviewed_at: '2026-12-16T08:00:00Z',
  user_flagged: false,
  user_feedback_note: null,
  window_start: '2026-12-04T00:00:00Z',
  window_end: '2026-12-13T00:00:00Z',
};

const pendingCycle: V3Cycle = {
  ...cycle,
  id: 102,
  symbol: 'SOL-USDT-SWAP',
  type: 'new_money',
  rise_pct: 74,
  fall_pct: 42,
  review_verdict: null,
  review_error: null,
  review_reason: null,
  review_model: null,
  reviewed_at: null,
  user_flagged: true,
  user_feedback_note: '顶点偏早',
};

const stats: V3CycleStats = {
  total: 12,
  median_rise_pct: 92,
  median_fall_pct: 47,
  median_hours_up: 31,
  median_hours_down: 52,
  round_trip_pct: 40,
  by_rise: { '<50': 3, '50–100': 6, '>=100': 3 },
  by_type: { squeeze: 5, new_money: 4, other: 3 },
  open: 4,
  rejected: 18,
  pending_review: 7,
  as_of: '2026-12-26T00:00:00Z',
};

let mock: MockAdapter;
let client: QueryClient;
beforeEach(() => {
  mock = new MockAdapter(m2Http);
  mock.onGet('/library/v3/cycles/stats').reply(200, stats);
  client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
});
afterEach(() => {
  cleanup();
  client.clear();
  mock.restore();
});

function Location() {
  const location = useLocation();
  return <output aria-label="位置">{location.pathname}{location.search}</output>;
}

function mount(path: string, element: React.ReactNode) {
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <Routes>
          <Route path="*" element={<>{element}<Location /></>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

it('loads v3 completed cycles, filters out rejected/superseded, and normalizes symbol search', async () => {
  const rejectedRow: V3Cycle = { ...cycle, id: 103, symbol: 'REJ-USDT-SWAP', status: 'rejected' };
  const supersededRow: V3Cycle = { ...cycle, id: 104, symbol: 'SUP-USDT-SWAP', status: 'superseded' };
  mock.onGet('/library/v3/cycles').reply(200, {
    cycles: [cycle, pendingCycle, rejectedRow, supersededRow],
    limit: 50,
    offset: 50,
    total: 120,
  });

  mount('/library?symbol=BICO&page=1', <DirectionalCycles />);
  const table = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(table).getByRole('link', { name: 'BICO' }).getAttribute('href')).toBe('/library/cycles/101');
  expect(within(table).getByText('116%')).toBeTruthy();
  expect(within(table).getByText('60%')).toBeTruthy();
  expect(within(table).getByText('已审核·已调整')).toBeTruthy();
  expect(within(table).getByText('待审核')).toBeTruthy();
  expect(within(table).getByText('已标判错')).toBeTruthy();
  // Defensive filter: rejected and superseded rows never appear in 已完成
  expect(within(table).queryByText('REJ')).toBeNull();
  expect(within(table).queryByText('SUP')).toBeNull();

  // Never calls legacy v2 endpoints
  expect(mock.history.get.filter(r => r.url === '/library/cycles')).toHaveLength(0);
  expect(mock.history.get.find(r => r.url === '/library/v3/cycles')?.params).toEqual({
    symbol: 'BICO-USDT-SWAP',
    limit: 50,
    offset: 50,
  });

  fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'SOL' } });
  await waitFor(() =>
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles').at(-1)?.params).toEqual({
      symbol: 'SOL-USDT-SWAP',
      limit: 50,
      offset: 0,
    }),
  );
});

it('renders v3 stats maps, filters by type and include_unreviewed, and resets paging', async () => {
  mock.onGet('/library/v3/cycles').reply(200, { cycles: [cycle], limit: 50, offset: 0, total: 120 });
  mount('/library?symbol=BICO&page=2', <DirectionalCycles />);

  const section = await screen.findByRole('region', { name: '全部已完成周期' });
  expect(within(section).getByText('40%')).toBeTruthy();
  const byRise = within(section).getByRole('table', { name: '按涨幅' });
  const byType = within(section).getByRole('table', { name: '按类型' });
  expect(within(byRise).getByRole('rowheader', { name: '50–100%' })).toBeTruthy();
  expect(within(byRise).getByText('50%')).toBeTruthy();
  expect(within(byType).getByRole('rowheader', { name: '轧空型' })).toBeTruthy();
  expect(within(section).getByRole('link', { name: '还在跟踪 4 个' }).getAttribute('href')).toBe('/library?tab=open');
  expect(within(section).getByText(/待审核 7 个 · 已排除 18 个/)).toBeTruthy();

  const table = await screen.findByRole('table', { name: '已完成周期' });
  expect(within(table).getByText('轧空型').title).toBe('拉升时散户多空比下降，且空头爆仓多于多头。');

  fireEvent.change(screen.getByRole('combobox', { name: '周期类型' }), { target: { value: 'squeeze' } });
  await waitFor(() => {
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles').at(-1)?.params).toEqual({
      symbol: 'BICO-USDT-SWAP',
      type: 'squeeze',
      limit: 50,
      offset: 0,
    });
    expect(screen.getByLabelText('位置').textContent).toBe('/library?symbol=BICO&type=squeeze');
  });

  fireEvent.click(screen.getByRole('checkbox', { name: '含待审核' }));
  await waitFor(() => {
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles').at(-1)?.params).toEqual({
      symbol: 'BICO-USDT-SWAP',
      type: 'squeeze',
      include_unreviewed: true,
      limit: 50,
      offset: 0,
    });
  });

  expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/stats')).toHaveLength(1);
});

it('switches to the v3 open tab, shows real v3 fields, and links rows to /library/cycles/:id', async () => {
  const openCycles: V3OpenCycle[] = [
    {
      id: 201,
      symbol: 'BLUR-USDT-SWAP',
      kind: 'multi',
      status: 'open',
      start_at: '2026-12-25T12:00:00Z',
      start_price: 0.1,
      trigger_at: '2026-12-26T02:00:00Z',
      top_at: '2026-12-26T06:00:00Z',
      top_price: 0.175,
      low_at: null,
      low_price: null,
      rise_pct: 75.0,
      fall_pct: null,
      hours_up: 18.0,
      hours_down: null,
      evaluated_at: '2026-12-26T08:00:00Z',
      prior_high_close: 0.14,
      breakout_at: '2026-12-26T03:00:00Z',
      latest_hour: '2026-12-26T08:00:00Z',
      latest_close: 0.168,
      drawdown_from_top_pct: 4.0,
      hours_since_start: 20.0,
      hours_since_top: 2.0,
    },
    {
      id: 202,
      symbol: 'BICO-USDT-SWAP',
      kind: 'fast',
      status: 'open',
      start_at: '2026-12-26T07:30:00Z',
      start_price: 0.2,
      trigger_at: '2026-12-26T07:45:00Z',
      top_at: '2026-12-26T07:50:00Z',
      top_price: 0.26,
      low_at: null,
      low_price: null,
      rise_pct: 30.0,
      fall_pct: null,
      hours_up: 0.3,
      hours_down: null,
      evaluated_at: '2026-12-26T08:00:00Z',
      prior_high_close: null,
      breakout_at: null,
      latest_hour: '2026-12-26T08:00:00Z',
      latest_close: 0.26,
      drawdown_from_top_pct: 0.0,
      hours_since_start: 0.5,
      hours_since_top: 0.2,
    },
  ];
  mock.onGet('/library/v3/cycles').reply(200, { cycles: [cycle], limit: 50, offset: 0, total: 1 });
  mock.onGet('/library/v3/cycles/open').reply(200, {
    cycles: openCycles,
    total: openCycles.length,
    as_of: '2026-12-26T08:00:00Z',
  });

  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });
  expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/open')).toHaveLength(0);

  fireEvent.click(screen.getByRole('tab', { name: '进行中' }));
  const openTable = await screen.findByRole('table', { name: '进行中周期' });
  expect(screen.getByLabelText('位置').textContent).toBe('/library?tab=open');
  expect(within(openTable).getByRole('link', { name: 'BLUR' }).getAttribute('href')).toBe('/library/cycles/201');
  expect(within(openTable).getByText('75%')).toBeTruthy();
  expect(within(openTable).getByText('+68%')).toBeTruthy();
  expect(within(openTable).getByText('-4%')).toBeTruthy();
  expect(within(openTable).getAllByText('<1 小时').length).toBeGreaterThanOrEqual(1);

  fireEvent.change(screen.getByRole('searchbox', { name: '搜索币种' }), { target: { value: 'BLUR' } });
  await waitFor(() =>
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/open').at(-1)?.params).toEqual({
      symbol: 'BLUR-USDT-SWAP',
    }),
  );

  fireEvent.click(screen.getByRole('tab', { name: '已完成' }));
  await screen.findByRole('table', { name: '已完成周期' });
  expect(screen.getByLabelText('位置').textContent).toBe('/library?symbol=BLUR');
});

it('renders static v3 rules tab without calling /cycles/rules', async () => {
  mock.onGet('/library/v3/cycles').reply(200, { cycles: [cycle], limit: 50, offset: 0, total: 1 });
  mount('/library', <DirectionalCycles />);
  await screen.findByRole('table', { name: '已完成周期' });

  fireEvent.click(screen.getByRole('tab', { name: '规则' }));
  expect(screen.getByLabelText('位置').textContent).toBe('/library?tab=rules');
  expect(screen.getByRole('heading', { name: 'v3 周期检测与 AI 审核规则' })).toBeTruthy();
  expect(screen.getByText(/涨幅≥20% 且回吐≥一半或走平/)).toBeTruthy();
  expect(screen.getByText(/顶点小时收盘创起涨前7天新高/)).toBeTruthy();
  expect(screen.getByText(/跌后48h内反弹归上一周期/)).toBeTruthy();
  expect(screen.getByText(/≤6小时急跌不拆分/)).toBeTruthy();
  expect(screen.getByText(/起涨\/顶\/结束不落在插针/)).toBeTruthy();
  expect(screen.getByText(/起涨点最多挪48小时（用户判错了可前移7天）/)).toBeTruthy();
  expect(screen.getByText(/结束点最多后移30天/)).toBeTruthy();
  expect(screen.getByText(/AI审核看顶点后30天走势/)).toBeTruthy();

  // Never calls legacy /library/cycles/rules
  expect(mock.history.get.filter(r => r.url?.includes('rules'))).toHaveLength(0);
});

const detail: V3CycleDetail = {
  ...cycle,
  evaluated_at: '2026-12-15T00:00:00Z',
  prior_high_close: 0.14,
  breakout_at: '2026-12-04T08:00:00Z',
  profile: null,
  hourly: [
    {
      hour: '2026-12-04T00:00:00Z',
      open: 0.1,
      high: 0.11,
      low: 0.098,
      close: 0.105,
      volume_usd: 100000,
      oi_usd: 1500000,
      funding_bps: -1.2,
      account_ls: 0.92,
      top_position_ls: 1.35,
      long_liq_usd: 1200,
      short_liq_usd: 9500,
    },
  ],
  segments: {
    pre: ['2026-12-03T00:00:00Z', cycle.start_at],
    launch: [cycle.start_at, cycle.trigger_at],
    rise: [cycle.trigger_at, cycle.top_at],
    top: [cycle.top_at, cycle.top_at],
    fall: [cycle.top_at, cycle.low_at!],
  },
};

const bars1h: V3CycleBarsResponse = {
  cycle_id: 101,
  symbol: 'BICO-USDT-SWAP',
  status: 'complete',
  tf: '1h',
  window_start: '2026-12-01T00:00:00Z',
  window_end: '2026-12-16T00:00:00Z',
  data_days: 15,
  marks: { start_at: cycle.start_at, top_at: cycle.top_at, low_at: cycle.low_at },
  count: 2,
  bars: {
    t: [1796342400, 1796346000],
    o: [0.1, 0.105],
    h: [0.11, 0.12],
    l: [0.098, 0.102],
    c: [0.105, 0.118],
    volume_usd: [100000, 180000],
    oi_usd: [1500000, 1750000],
    funding_bps: [-1.2, -2.5],
    account_ls: [0.92, 0.88],
    top_position_ls: [1.35, 1.42],
    long_liq_usd: [1200, 800],
    short_liq_usd: [9500, 14000],
  },
};

function mountDetail(id = '101') {
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[`/library/cycles/${id}`]}>
        <Routes>
          <Route path="/library/cycles/:id" element={<DirectionalCycleDetail />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

it('renders v3 detail, switches bars timeframe, hides old AI analysis, and submits 判错了 feedback', async () => {
  mock.onGet('/library/v3/cycles/101').reply(200, detail);
  mock.onGet('/library/v3/cycles/101/bars').reply(config => {
    const tf = (config.params?.tf ?? '1h') as V3CycleBarsResponse['tf'];
    return [200, { ...bars1h, tf }];
  });
  mock.onPost('/library/v3/cycles/101/feedback').reply(200, {
    id: 9,
    cycle_id: 101,
    user_flagged: true,
    note: '起涨点偏晚',
    updated: false,
  });

  mountDetail('101');
  await screen.findByRole('heading', { name: 'BICO：涨 116% → 跌 60%，9 天' });
  expect(screen.getByText('轧空型').title).toContain('散户多空比下降');
  expect(screen.getByText('已审核·已调整')).toBeTruthy();
  expect(screen.getByText('起涨点前移 6 小时至真实放量启动位。')).toBeTruthy();

  const table = screen.getByRole('table', { name: '阶段数据' });
  for (const name of Object.values(phases)) {
    expect(within(table).getByRole('rowheader', { name })).toBeTruthy();
  }

  // Legacy AI analysis section & regenerate button are hidden on v3 detail
  expect(screen.queryByRole('heading', { name: 'AI 分析' })).toBeNull();
  expect(screen.queryByRole('button', { name: '重新生成' })).toBeNull();

  // Bars endpoint loaded with default tf=1h and switches on click to 15m
  await waitFor(() =>
    expect(mock.history.get.find(r => r.url === '/library/v3/cycles/101/bars')?.params).toEqual({
      tf: '1h',
    }),
  );
  fireEvent.click(screen.getByRole('button', { name: '15m' }));
  await waitFor(() =>
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/101/bars').at(-1)?.params).toEqual({
      tf: '15m',
    }),
  );

  // Submit 判错了 feedback to POST /library/v3/cycles/101/feedback
  fireEvent.click(screen.getByRole('button', { name: '判错了' }));
  fireEvent.change(screen.getByRole('textbox', { name: '判错说明' }), {
    target: { value: '  起涨点偏晚  ' },
  });
  fireEvent.click(screen.getByRole('button', { name: '提交判错' }));

  await screen.findByText('已记录判错，将在下次复核中优先修正。');
  expect(mock.history.post).toHaveLength(1);
  expect(mock.history.post[0].url).toBe('/library/v3/cycles/101/feedback');
  expect(JSON.parse(mock.history.post[0].data)).toEqual({ note: '起涨点偏晚' });
});

it('renders open v3 cycle detail cleanly without 判错了 button', async () => {
  const openDetail: V3CycleDetail = {
    ...detail,
    id: 201,
    status: 'open',
    low_at: null,
    low_price: null,
    end_at: null,
    end_reason: null,
    fall_pct: null,
    hours_down: null,
    review_verdict: null,
    review_reason: null,
    review_model: null,
    reviewed_at: null,
  };
  mock.onGet('/library/v3/cycles/201').reply(200, openDetail);
  mock.onGet('/library/v3/cycles/201/bars').reply(200, {
    ...bars1h,
    cycle_id: 201,
    status: 'open',
    marks: { start_at: openDetail.start_at, top_at: openDetail.top_at, low_at: null },
  });

  mountDetail('201');
  await screen.findByRole('heading', { name: 'BICO：涨 116%（进行中）' });
  expect(screen.queryByRole('button', { name: '判错了' })).toBeNull();
  expect(screen.getByText('周期进行中，完成后进入 AI 审核。')).toBeTruthy();
  expect(screen.queryByRole('region', { name: '深度报告' })).toBeNull();
  expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/201/report')).toHaveLength(0);
});

it('renders structured collapsible 深度报告 from report JSON with array tags and supports markdown copy', async () => {
  mock.onGet('/library/v3/cycles/101').reply(200, detail);
  mock.onGet('/library/v3/cycles/101/bars').reply(200, bars1h);
  mock.onGet('/library/v3/cycles/101/report').reply(200, {
    status: 'passed',
    markdown: '# BICO 深度复盘\n\n放量逼空拉升 +116% 后高位回吐 60%。',
    report: {
      one_liner: '放量逼空拉升 +116% 后资金费转正、高位回吐 60%。',
      // Deliberately shuffled key order + real backend array/scalar/empty shapes
      tags: {
        crowd_pattern: 'whale_retail_diverge',
        fall_driver: ['long_unwind'],
        top_signal: [],
        rise_driver: ['short_squeeze', 'active_chase_buy'],
      },
      tag_labels: {
        short_squeeze: '空头挤压',
        active_chase_buy: '主动追买',
        long_unwind: '多头减仓',
        whale_retail_diverge: '大户与全市场背离',
      },
      phases: [
        {
          id: 'P1',
          label: '拉升阶段',
          start_bj: '12-10 08:00',
          end_bj: '12-13 08:00',
          driver: '主动买盘 delta +$320K 叠加空爆占成交 8%，oi_coin 同步抬升。',
          evidence: [{ label: 'delta', value: '+$320K' }, 'oi_coin +28%'],
        },
        {
          id: 'P2',
          label: '下跌阶段',
          start_bj: '12-13 08:00',
          end_bj: '12-19 08:00',
          driver: '多头主动减仓回吐 60%。',
          evidence: ['oi_coin -22%'],
        },
      ],
      timeline: [
        '12-10 08:15 主动净买先行放量（d_pct +44%），2 分钟后空爆 12.5k 跟进推升价格。',
        '12-13 08:04 盘口 OBI 转负至 -0.28，随后多爆 18.2k 引发 oi_coin 回落。',
      ],
      anomalies: [{ metric: 'short_liq_vol_pct', summary: '空头爆仓占比位于库内 92% 分位。' }],
      hypotheses: ['盘口变薄放大拉升斜率（待验证假设）。'],
      post_end_state: '截至 12-19 08:00，价格回到起涨区间附近，资金费回归 0.01%。',
      data_gaps_note: '12-06 前清算存在约 11% 延迟，作为强下界参考。',
    },
    writer_model: 'gemini (advisor-a agy)',
    updated_at: '2026-12-26T06:30:00Z',
  });

  mountDetail('101');
  const reportRegion = await screen.findByRole('region', { name: '深度报告' });
  expect(within(reportRegion).getByRole('heading', { name: '深度报告' })).toBeTruthy();
  expect(within(reportRegion).getByText(/gemini \(advisor-a agy\)/)).toBeTruthy();

  // Tags rendered in fixed semantic order; empty array top_signal omitted
  const tagsBox = within(reportRegion).getByLabelText('周期标签');
  const tagLabels = Array.from(tagsBox.querySelectorAll('.cycle-report-tag-k')).map(
    el => el.textContent,
  );
  expect(tagLabels).toEqual(['拉升驱动', '下跌驱动', '持仓结构']);
  expect(within(tagsBox).getByText('空头挤压、主动追买')).toBeTruthy();
  expect(within(tagsBox).getByText('多头减仓')).toBeTruthy();
  expect(within(tagsBox).getByText('大户与全市场背离')).toBeTruthy();
  expect(within(tagsBox).queryByText('见顶特征')).toBeNull();

  // Phase headings include phase id prefix
  expect(within(reportRegion).getByText('P1 拉升阶段')).toBeTruthy();
  expect(within(reportRegion).getByText('P2 下跌阶段')).toBeTruthy();
  expect(within(reportRegion).getByText(/放量逼空拉升 \+116%/)).toBeTruthy();
  expect(within(reportRegion).getByText(/oi_coin 同步抬升/)).toBeTruthy();
  expect(within(reportRegion).getByText('delta: +$320K')).toBeTruthy();
  expect(within(reportRegion).getByText(/逐分钟时间线：谁先动、谁跟进（2）/)).toBeTruthy();
  expect(within(reportRegion).getByText(/主动净买先行放量（d_pct \+44%）/)).toBeTruthy();
  expect(within(reportRegion).getByText(/空头爆仓占比位于库内 92% 分位/)).toBeTruthy();
  expect(within(reportRegion).getByText(/截至 12-19 08:00/)).toBeTruthy();
  expect(within(reportRegion).getByText(/12-06 前清算存在约 11% 延迟/)).toBeTruthy();

  // Collapse a single structured section
  const phasesToggle = within(reportRegion).getByRole('button', { name: /阶段拆解（2 段）/ });
  expect(phasesToggle.getAttribute('aria-expanded')).toBe('true');
  fireEvent.click(phasesToggle);
  expect(phasesToggle.getAttribute('aria-expanded')).toBe('false');
  expect(within(reportRegion).queryByText(/oi_coin 同步抬升/)).toBeNull();

  // Collapse timeline section independently
  const timelineToggle = within(reportRegion).getByRole('button', {
    name: /逐分钟时间线：谁先动、谁跟进（2）/,
  });
  expect(timelineToggle.getAttribute('aria-expanded')).toBe('true');
  fireEvent.click(timelineToggle);
  expect(timelineToggle.getAttribute('aria-expanded')).toBe('false');
  expect(within(reportRegion).queryByText(/主动净买先行放量/)).toBeNull();

  // Collapse all then expand all
  fireEvent.click(within(reportRegion).getByRole('button', { name: '全部收起' }));
  expect(within(reportRegion).queryByText(/12-06 前清算存在约 11% 延迟/)).toBeNull();
  fireEvent.click(within(reportRegion).getByRole('button', { name: '全部展开' }));
  expect(within(reportRegion).getByText(/oi_coin 同步抬升/)).toBeTruthy();
  expect(within(reportRegion).getByText(/12-06 前清算存在约 11% 延迟/)).toBeTruthy();

  // Copy Markdown button present
  const copyBtn = within(reportRegion).getByRole('button', { name: '复制 Markdown' });
  fireEvent.click(copyBtn);
  expect(within(reportRegion).getByRole('button', { name: '已复制 Markdown' })).toBeTruthy();
});

it('falls back to markdown sections when structured report JSON is absent', async () => {
  mock.onGet('/library/v3/cycles/101').reply(200, detail);
  mock.onGet('/library/v3/cycles/101/bars').reply(200, bars1h);
  mock.onGet('/library/v3/cycles/101/report').reply(200, {
    status: 'passed',
    markdown: '## 复盘摘要\n仅含 Markdown 回退正文。',
    report: null,
    writer_model: 'gemini (advisor-b agy)',
    updated_at: '2026-12-26T06:30:00Z',
  });

  mountDetail('101');
  const reportRegion = await screen.findByRole('region', { name: '深度报告' });
  expect(within(reportRegion).getByText('仅含 Markdown 回退正文。')).toBeTruthy();
});

it('renders nothing when /library/v3/cycles/{id}/report returns 404', async () => {
  mock.onGet('/library/v3/cycles/101').reply(200, detail);
  mock.onGet('/library/v3/cycles/101/bars').reply(200, bars1h);
  mock.onGet('/library/v3/cycles/101/report').reply(404, { detail: 'Report not found' });

  mountDetail('101');
  await screen.findByRole('heading', { name: 'BICO：涨 116% → 跌 60%，9 天' });
  await waitFor(() =>
    expect(mock.history.get.filter(r => r.url === '/library/v3/cycles/101/report')).toHaveLength(1),
  );
  expect(screen.queryByRole('region', { name: '深度报告' })).toBeNull();
  expect(screen.queryByRole('alert')).toBeNull();
});

const caseId = '6b56bc33-ca47-4d63-8123-1261d851dab5';
it.each([
  [`/library/cases/${caseId}`, 200, '/library/cycles/1'],
  [`/library/${caseId}`, 200, '/library/cycles/1'],
  [`/library/${caseId}`, 404, '/library'],
])('keeps legacy case redirect %s with status %i on old /by-case endpoint -> %s', async (old, status, next) => {
  mock.onGet(`/library/cycles/by-case/${caseId}`).reply(status, status === 200 ? { id: 1 } : {});
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[old]}>
        <Routes>
          <Route path="/library/:id" element={<LegacyCaseRedirect />} />
          <Route path="/library/cases/:id" element={<LegacyCaseRedirect />} />
          <Route path="/library/cycles/:id" element={<Location />} />
          <Route path="/library" element={<Location />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  await waitFor(() => expect(screen.getByLabelText('位置').textContent).toBe(next));
});
