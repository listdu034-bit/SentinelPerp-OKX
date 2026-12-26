import { useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router-dom';
import { libraryGet } from '../signal/library';
import { localMinute } from '../signal/data';
import {
  coin,
  cycleTypeOrder,
  cycleTypes,
  duration,
  normalizeV3SymbolQuery,
  number,
  openRiseNowPct,
  percent,
  reviewStateMeta,
  riseBucketLabels,
  riseBucketOrder,
  signedPercent,
  type CycleType,
  type V3Cycle,
  type V3CycleListResponse,
  type V3CycleStats,
  type V3OpenCycle,
  type V3OpenCyclesResponse,
} from '../signal/directionalCycles';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';
import '../signal/directionalCycles.css';

const limit = 50;
const headers = ['币种', '类型', '涨幅', '跌幅', '上涨用时', '下跌用时', '见顶时间', '审核状态'];
const openHeaders = ['币种', '最高涨幅', '起涨至今', '距高点', '起涨用时', '见顶至今', '触发时间'];
const cyclePath = (id: number) => `/library/cycles/${id}`;
const openDuration = (hours: number | null) =>
  hours == null ? '—' : hours > 0 && hours < 1 ? '<1 小时' : duration(hours);

const v3Rules: readonly { title: string; badge: string; body: string }[] = [
  {
    title: '触发与结束条件',
    badge: '周期定义',
    body: '涨幅≥20% 且回吐≥一半或走平（低点回吐过半并横盘 3 天结算，或收盘跌回起涨价）；见顶 30 天未回落记为放弃。',
  },
  {
    title: '7 天新高过滤（Rule 8）',
    badge: '反抽门槛',
    body: '顶点小时收盘创起涨前7天新高才计入有效上涨周期（新币不足 72 小时豁免），过滤大跌途中的死猫反弹。',
  },
  {
    title: '48 小时跌后尾段',
    badge: '防误拆',
    body: '跌后48h内反弹归上一周期，避免把刚砸盘后的即时反抽误拆成独立新周期。',
  },
  {
    title: '6 小时急跌不拆分',
    badge: '防误拆',
    body: '≤6小时急跌不拆分：短暂跌破起涨价不超过 6 小时后创出新高归为同一周期；超过 6 小时再创新高才拆分。',
  },
  {
    title: '插针过滤（Rule 5）',
    badge: '防插针',
    body: '起涨/顶/结束不落在插针（影线超实体 5% 视为插针），单根下影线不会提前结束周期。',
  },
  {
    title: '起涨点调整上限',
    badge: 'AI 边界约束',
    body: '起涨点最多挪48小时（用户判错了可前移7天），保证起涨锚点贴近真实启动位而非远期低点。',
  },
  {
    title: '结束点延展上限',
    badge: 'AI 边界约束',
    body: '结束点最多后移30天（且最晚不超过顶点后 30 天、不与后续周期重叠），完整覆盖慢阴跌底部。',
  },
  {
    title: '30 天全景 AI 审核',
    badge: '质量把关',
    body: 'AI审核看顶点后30天走势并结合起涨前 30 天背景，给出保留、调整、合并或排除；已排除与已替代周期不进入已完成列表。',
  },
];

export function CycleTypeTag({ type }: { type: CycleType }) {
  const meta = cycleTypes[type] ?? cycleTypes.other;
  return <span className="cycle-type-tag" title={meta.rule}>{meta.label}</span>;
}

export function ReviewStateTag({
  verdict,
  userFlagged,
  reason,
  feedbackNote,
}: {
  verdict: V3Cycle['review_verdict'];
  userFlagged?: boolean;
  reason?: string | null;
  feedbackNote?: string | null;
}) {
  const { label, tone } = reviewStateMeta(verdict);
  return (
    <span className="cycle-review-cell">
      <span className={`cycle-review-tag is-${tone}`} title={reason || undefined}>
        {label}
      </span>
      {userFlagged && (
        <span
          className="cycle-review-tag is-flagged"
          title={feedbackNote ? `判错说明：${feedbackNote}` : '用户已标记判错，等待优先复核'}
        >
          已标判错
        </span>
      )}
    </span>
  );
}

function StatsHeader({ columns }: { columns: (readonly [full: string, short?: string])[] }) {
  return (
    <thead>
      <tr>
        {columns.map(([full, short]) => (
          <th
            key={full}
            scope="col"
            title={short ? full : undefined}
            aria-label={short ? full : undefined}
          >
            {short ? (
              <>
                <span className="cycle-stat-label-full">{full}</span>
                <span className="cycle-stat-label-short">{short}</span>
              </>
            ) : (
              full
            )}
          </th>
        ))}
      </tr>
    </thead>
  );
}

function Stats({ data }: { data: V3CycleStats }) {
  const tiles = [
    ['已完成周期', number(data.total, 0), null],
    ['涨幅中位数', percent(data.median_rise_pct), data.median_hours_up],
    ['跌幅中位数', percent(data.median_fall_pct), data.median_hours_down],
    ['跌回起涨价', percent(data.round_trip_pct), null],
  ] as const;
  const share = (count: number) => (data.total > 0 ? percent((count / data.total) * 100, 1) : '—');
  return (
    <section className="cycle-stats" aria-labelledby="cycle-stats-heading">
      <h2 id="cycle-stats-heading">全部已完成周期</h2>
      <dl className="cycle-stats-tiles">
        {tiles.map(([label, value, hours]) => (
          <div className="sg-panel" key={label}>
            <dt>{label}</dt>
            <dd>
              <strong>{value}</strong>
              {hours != null && <span>（用时 {duration(hours)}）</span>}
            </dd>
          </div>
        ))}
      </dl>
      <div className="cycle-stats-tables">
        <div className="sg-panel lib-table">
          <table>
            <caption>按涨幅</caption>
            <StatsHeader columns={[['涨幅'], ['个数'], ['占比']]} />
            <tbody>
              {riseBucketOrder.map(bucket => {
                const count = data.by_rise?.[bucket] ?? 0;
                return (
                  <tr key={bucket}>
                    <th scope="row">{riseBucketLabels[bucket]}</th>
                    <td>{number(count, 0)}</td>
                    <td>{share(count)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <div className="sg-panel lib-table">
          <table>
            <caption>按类型</caption>
            <StatsHeader columns={[['类型'], ['个数'], ['占比']]} />
            <tbody>
              {cycleTypeOrder.map(type => {
                const count = data.by_type?.[type] ?? 0;
                return (
                  <tr key={type}>
                    <th scope="row">{cycleTypes[type].label}</th>
                    <td>{number(count, 0)}</td>
                    <td>{share(count)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
      <p className="cycle-tracking">
        <Link to="/library?tab=open">还在跟踪 {number(data.open, 0)} 个</Link>
        <span>
          （待审核 {number(data.pending_review, 0)} 个 · 已排除 {number(data.rejected, 0)} 个），未计入上面统计。
        </span>
      </p>
    </section>
  );
}

function V3RulesView() {
  return (
    <div className="cycle-rules-view">
      <div className="sg-panel cycle-rules-banner" role="status">
        <strong>OKX v3 特征库口径（okxlib 独立库）</strong>
        <span>所有已完成周期经防插针检测与 30 天全景 AI 审核，与实盘旧口径完全隔离。</span>
      </div>
      <section className="cycle-rules-section" aria-labelledby="v3-rules-heading">
        <header className="cycle-rules-section-head">
          <div>
            <h2 id="v3-rules-heading">v3 周期检测与 AI 审核规则</h2>
            <p className="cycle-rules-subtitle">周期边界均以去插针小时线为准，用户「判错了」反馈优先进入复核队列</p>
          </div>
        </header>
        <div className="cycle-rules-grid">
          {v3Rules.map(rule => (
            <article className="sg-panel cycle-rule-card" key={rule.title}>
              <div className="cycle-rule-layer is-def">
                <div className="cycle-rule-title-row">
                  <h3>{rule.title}</h3>
                  <span className="cycle-role-badge tone-paper">{rule.badge}</span>
                </div>
                <p className="cycle-rule-cond">{rule.body}</p>
              </div>
            </article>
          ))}
        </div>
      </section>
    </div>
  );
}

function openDrawdownText(row: V3OpenCycle): { text: string; isLoss: boolean } {
  const dd = row.drawdown_from_top_pct;
  if (dd == null) return { text: '—', isLoss: false };
  const signed = dd > 0 ? -dd : Math.abs(dd);
  return { text: signedPercent(signed), isLoss: dd > 0 };
}

export default function DirectionalCycles() {
  const [params, setParams] = useSearchParams();
  const rawTab = params.get('tab');
  const tab: 'complete' | 'open' | 'rules' =
    rawTab === 'open' ? 'open' : rawTab === 'rules' ? 'rules' : 'complete';
  const symbol = params.get('symbol') ?? '';
  const normalizedSymbol = normalizeV3SymbolQuery(symbol);
  const rawType = params.get('type');
  const type = rawType && Object.hasOwn(cycleTypes, rawType) ? (rawType as CycleType) : '';
  const includeUnreviewed = params.get('include_unreviewed') === '1';

  const stats = useQuery({
    queryKey: ['library', 'v3', 'cycles', 'stats'],
    queryFn: ({ signal }) => libraryGet<V3CycleStats>('/v3/cycles/stats', signal),
    enabled: tab === 'complete',
  });
  const page = Math.max(0, Number(params.get('page')) || 0);
  const query = useQuery({
    queryKey: ['library', 'v3', 'cycles', normalizedSymbol ?? '', type, includeUnreviewed, page],
    queryFn: ({ signal }) =>
      libraryGet<V3CycleListResponse>('/v3/cycles', signal, {
        ...(normalizedSymbol ? { symbol: normalizedSymbol } : {}),
        ...(type ? { type } : {}),
        ...(includeUnreviewed ? { include_unreviewed: true } : {}),
        offset: page * limit,
        limit,
      }),
    enabled: tab === 'complete',
  });
  const openQuery = useQuery({
    queryKey: ['library', 'v3', 'cycles', 'open', normalizedSymbol ?? ''],
    queryFn: ({ signal }) =>
      libraryGet<V3OpenCyclesResponse>('/v3/cycles/open', signal, {
        ...(normalizedSymbol ? { symbol: normalizedSymbol } : {}),
      }),
    enabled: tab === 'open',
    refetchInterval: tab === 'open' ? 30000 : false,
  });

  // Defensive client-side guard: rejected and superseded rows never appear in 已完成.
  const rows = (query.data?.cycles ?? []).filter(row => row.status === 'complete');
  const openRows = openQuery.data?.cycles ?? [];

  function changeTab(nextTab: 'complete' | 'open' | 'rules') {
    setParams(current => {
      const next = new URLSearchParams(current);
      if (nextTab === 'open' || nextTab === 'rules') {
        next.set('tab', nextTab);
        next.delete('type');
        next.delete('include_unreviewed');
      } else {
        next.delete('tab');
      }
      next.delete('page');
      return next;
    });
  }
  function changeFilters(name: 'symbol' | 'type' | 'include_unreviewed', value: string) {
    setParams(
      current => {
        const next = new URLSearchParams(current);
        if (value) next.set(name, value);
        else next.delete(name);
        next.delete('page');
        return next;
      },
      { replace: name === 'symbol' },
    );
  }
  function changePage(pageIndex: number) {
    setParams(current => {
      const next = new URLSearchParams(current);
      next.set('page', String(pageIndex));
      return next;
    });
  }

  return (
    <div className="sg lib-page directional-cycles">
      {tab === 'complete' &&
        (stats.data ? (
          <Stats data={stats.data} />
        ) : (
          stats.isError && <p role="status">周期统计暂时无法读取。</p>
        ))}
      <div className="cycle-page-search">
        <div className="lib-segment cycle-tabs" role="tablist" aria-label="周期状态">
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'complete'}
            onClick={() => changeTab('complete')}
          >
            已完成
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'open'}
            onClick={() => changeTab('open')}
          >
            进行中
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === 'rules'}
            onClick={() => changeTab('rules')}
          >
            规则
          </button>
        </div>
        {tab !== 'rules' && (
          <input
            className="sg-button"
            type="search"
            aria-label="搜索币种"
            placeholder="搜索币种（如 BICO）"
            value={symbol}
            maxLength={100}
            onChange={event => changeFilters('symbol', event.target.value)}
          />
        )}
        {tab === 'complete' && (
          <>
            <select
              className="sg-button"
              aria-label="周期类型"
              value={type}
              onChange={event => changeFilters('type', event.target.value)}
            >
              <option value="">全部</option>
              {Object.entries(cycleTypes).map(([key, item]) => (
                <option key={key} value={key}>
                  {item.label}
                </option>
              ))}
            </select>
            <label className="cycle-toggle-check">
              <input
                type="checkbox"
                checked={includeUnreviewed}
                onChange={event =>
                  changeFilters('include_unreviewed', event.target.checked ? '1' : '')
                }
              />
              <span>含待审核</span>
            </label>
            <p className="cycle-tracking">
              默认展示已通过 AI 审核的 v3 周期（已调整周期直接显示调整后边界）。
            </p>
          </>
        )}
        {tab === 'open' && (
          <p className="cycle-tracking">
            正在跟踪 {number(openQuery.data?.total ?? 0, 0)} 个上涨周期（每 30 秒自动刷新；点击币种查看周期详情）。
          </p>
        )}
      </div>

      {tab === 'rules' && <V3RulesView />}

      {tab === 'complete' && (
        <>
          {query.isPending && <p role="status">读取周期…</p>}
          {query.isError && <p role="alert">周期暂时无法读取。</p>}
          {query.isSuccess && !rows.length && <p>没有符合条件的周期。</p>}
          {!!rows.length && (
            <>
              <div className="sg-panel lib-table cycle-table-wrap">
                <table aria-label="已完成周期">
                  <thead>
                    <tr>
                      {headers.map(label => (
                        <th key={label}>{label}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map(row => (
                      <tr key={row.id}>
                        <th scope="row">
                          <Link to={cyclePath(row.id)}>{coin(row.symbol)}</Link>
                        </th>
                        <td>
                          <CycleTypeTag type={row.type} />
                        </td>
                        <td className="cycle-gain">{percent(row.rise_pct)}</td>
                        <td className="cycle-loss">{percent(row.fall_pct)}</td>
                        <td>{duration(row.hours_up)}</td>
                        <td>{duration(row.hours_down)}</td>
                        <td>{localMinute(row.top_at)}</td>
                        <td>
                          <ReviewStateTag
                            verdict={row.review_verdict}
                            userFlagged={row.user_flagged}
                            reason={row.review_reason}
                            feedbackNote={row.user_feedback_note}
                          />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <div className="cycle-cards">
                {rows.map(row => (
                  <Link className="sg-panel cycle-card" key={row.id} to={cyclePath(row.id)}>
                    <span>
                      <strong>{coin(row.symbol)}</strong>
                      <CycleTypeTag type={row.type} />
                      <span className="cycle-gain">涨 {percent(row.rise_pct)}</span>
                      <span className="cycle-loss">跌 {percent(row.fall_pct)}</span>
                    </span>
                    <span>
                      <time dateTime={row.top_at}>{localMinute(row.top_at)}</time>
                      <span>
                        {duration(row.hours_up)} ↑ · {duration(row.hours_down)} ↓
                      </span>
                      <ReviewStateTag
                        verdict={row.review_verdict}
                        userFlagged={row.user_flagged}
                        reason={row.review_reason}
                        feedbackNote={row.user_feedback_note}
                      />
                    </span>
                  </Link>
                ))}
              </div>
            </>
          )}
          {!!query.data && (page > 0 || query.data.total > limit) && (
            <nav className="cycle-pagination" aria-label="周期分页">
              <button
                className="sg-button"
                disabled={!page}
                onClick={() => changePage(page - 1)}
              >
                上一页
              </button>
              <span>
                {page + 1} / {Math.max(1, Math.ceil(query.data.total / limit))}
              </span>
              <button
                className="sg-button"
                disabled={(page + 1) * limit >= query.data.total}
                onClick={() => changePage(page + 1)}
              >
                下一页
              </button>
            </nav>
          )}
        </>
      )}

      {tab === 'open' && (
        <>
          {openQuery.isPending && <p role="status">读取进行中周期…</p>}
          {openQuery.isError && <p role="alert">进行中周期暂时无法读取。</p>}
          {openQuery.isSuccess && !openRows.length && <p>当前没有进行中的上涨周期。</p>}
          {!!openRows.length && (
            <>
              <div className="sg-panel lib-table cycle-table-wrap">
                <table aria-label="进行中周期">
                  <thead>
                    <tr>
                      {openHeaders.map(label => (
                        <th key={label}>{label}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {openRows.map(row => {
                      const riseNow = openRiseNowPct(row);
                      const dd = openDrawdownText(row);
                      return (
                        <tr key={row.id}>
                          <th scope="row">
                            <Link to={cyclePath(row.id)}>{coin(row.symbol)}</Link>
                          </th>
                          <td className="cycle-gain">{percent(row.rise_pct)}</td>
                          <td className={riseNow != null && riseNow < 0 ? 'cycle-loss' : 'cycle-gain'}>
                            {signedPercent(riseNow)}
                          </td>
                          <td className={dd.isLoss ? 'cycle-loss' : ''}>{dd.text}</td>
                          <td>{openDuration(row.hours_since_start)}</td>
                          <td>{openDuration(row.hours_since_top)}</td>
                          <td>
                            <time dateTime={row.trigger_at}>{localMinute(row.trigger_at)}</time>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
              <div className="cycle-cards">
                {openRows.map(row => {
                  const riseNow = openRiseNowPct(row);
                  const dd = openDrawdownText(row);
                  return (
                    <Link
                      className="sg-panel cycle-card cycle-open-card"
                      key={row.id}
                      to={cyclePath(row.id)}
                    >
                      <span>
                        <strong>{coin(row.symbol)}</strong>
                        <span className="cycle-gain">最高 {percent(row.rise_pct)}</span>
                        <span className={riseNow != null && riseNow < 0 ? 'cycle-loss' : 'cycle-gain'}>
                          至今 {signedPercent(riseNow)}
                        </span>
                        <span className={dd.isLoss ? 'cycle-loss' : ''}>距高 {dd.text}</span>
                      </span>
                      <span>
                        <span>起涨 {openDuration(row.hours_since_start)}</span>
                        <span>见顶 {openDuration(row.hours_since_top)}</span>
                        <time dateTime={row.trigger_at}>{localMinute(row.trigger_at)}</time>
                      </span>
                    </Link>
                  );
                })}
              </div>
            </>
          )}
        </>
      )}
    </div>
  );
}
