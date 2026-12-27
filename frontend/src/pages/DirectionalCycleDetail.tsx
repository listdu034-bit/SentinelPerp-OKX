import { Fragment, useState, type ReactNode } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { m2Http } from '../m2';
import CycleChart from '../signal/CycleChart';
import { CycleTypeTag, ReviewStateTag } from './DirectionalCycles';
import {
  coin,
  duration,
  hasStructuredReport,
  number,
  parseReportMarkdown,
  percent,
  phases,
  type Phase,
  type V3BarTf,
  type V3CycleBarsResponse,
  type V3CycleDetail,
  type V3CycleReportResponse,
  type V3FeedbackResponse,
  type V3ReportAnomaly,
  type V3ReportEvidence,
  type V3ReportPhase,
  type V3StructuredReport,
} from '../signal/directionalCycles';
import { libraryGet } from '../signal/library';
import { localMinute } from '../signal/data';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';
import '../signal/directionalCycles.css';

const phaseNames = Object.keys(phases) as Phase[];
const columns = [
  '阶段',
  '用时 (h)',
  '价格变化',
  '成交额 (USD/h)',
  '成交额 / 蓄势',
  'OI 变化',
  '资金费 (bps)',
  '基差 (bps)',
  '散户多空比',
  '大户持仓比',
  '多头强平 (USD)',
  '空头强平 (USD)',
  '买卖比',
  'OBI',
];

function renderInlineMarkdown(text: string): ReactNode[] {
  const tokens = text.split(/(\*\*[^*]+\*\*|`[^`]+`)/g);
  return tokens.map((token, idx) => {
    if (token.startsWith('**') && token.endsWith('**') && token.length > 4) {
      return <strong key={idx}>{token.slice(2, -2)}</strong>;
    }
    if (token.startsWith('`') && token.endsWith('`') && token.length > 2) {
      return <code key={idx}>{token.slice(1, -1)}</code>;
    }
    return <Fragment key={idx}>{token}</Fragment>;
  });
}

function renderMarkdownBlocks(body: string): ReactNode[] {
  const lines = body.split('\n');
  const nodes: ReactNode[] = [];
  let para: string[] = [];
  let listItems: string[] = [];
  let listOrdered = false;
  let quoteLines: string[] = [];
  let keyIdx = 0;

  const flushPara = () => {
    if (!para.length) return;
    nodes.push(
      <p key={`p-${keyIdx++}`}>{renderInlineMarkdown(para.join('\n'))}</p>,
    );
    para = [];
  };
  const flushList = () => {
    if (!listItems.length) return;
    const Tag = listOrdered ? 'ol' : 'ul';
    nodes.push(
      <Tag key={`l-${keyIdx++}`} className="cycle-report-list">
        {listItems.map((item, i) => (
          <li key={i}>{renderInlineMarkdown(item)}</li>
        ))}
      </Tag>,
    );
    listItems = [];
  };
  const flushQuote = () => {
    if (!quoteLines.length) return;
    nodes.push(
      <blockquote key={`q-${keyIdx++}`} className="cycle-report-quote">
        {renderInlineMarkdown(quoteLines.join('\n'))}
      </blockquote>,
    );
    quoteLines = [];
  };

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) {
      flushPara();
      flushList();
      flushQuote();
      continue;
    }
    const subMatch = /^#{3,4}\s+(.+)$/.exec(line);
    if (subMatch) {
      flushPara();
      flushList();
      flushQuote();
      nodes.push(
        <h4 key={`h-${keyIdx++}`} className="cycle-report-subheading">
          {renderInlineMarkdown(subMatch[1].trim())}
        </h4>,
      );
      continue;
    }
    const ulMatch = /^[-*]\s+(.+)$/.exec(line);
    if (ulMatch) {
      flushPara();
      flushQuote();
      if (listItems.length && listOrdered) flushList();
      listOrdered = false;
      listItems.push(ulMatch[1]);
      continue;
    }
    const olMatch = /^\d+\.\s+(.+)$/.exec(line);
    if (olMatch) {
      flushPara();
      flushQuote();
      if (listItems.length && !listOrdered) flushList();
      listOrdered = true;
      listItems.push(olMatch[1]);
      continue;
    }
    const qMatch = /^>\s?(.*)$/.exec(line);
    if (qMatch) {
      flushPara();
      flushList();
      quoteLines.push(qMatch[1]);
      continue;
    }
    flushList();
    flushQuote();
    para.push(line);
  }
  flushPara();
  flushList();
  flushQuote();
  return nodes;
}

const REPORT_TAG_ORDER = [
  'rise_driver',
  'top_signal',
  'fall_driver',
  'crowd_pattern',
] as const;

const REPORT_TAG_KEY_LABELS: Record<string, string> = {
  rise_driver: '拉升驱动',
  top_signal: '见顶特征',
  fall_driver: '下跌驱动',
  crowd_pattern: '持仓结构',
};

function normalizeReportTagCodes(value: unknown): string[] {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed ? [trimmed] : [];
  }
  if (Array.isArray(value)) {
    return value
      .filter((item): item is string => typeof item === 'string')
      .map(item => item.trim())
      .filter(Boolean);
  }
  return [];
}

function orderedReportTags(
  tags: Record<string, string | string[] | null | undefined> | undefined,
): Array<[string, string[]]> {
  if (!tags || typeof tags !== 'object') return [];
  const fixed = new Set<string>(REPORT_TAG_ORDER);
  const extraKeys = Object.keys(tags)
    .filter(k => !fixed.has(k))
    .sort();
  const orderedKeys = [...REPORT_TAG_ORDER, ...extraKeys];
  const entries: Array<[string, string[]]> = [];
  for (const key of orderedKeys) {
    if (!Object.hasOwn(tags, key)) continue;
    const codes = normalizeReportTagCodes(tags[key]);
    if (codes.length > 0) {
      entries.push([key, codes]);
    }
  }
  return entries;
}

function formatEvidenceItem(item: string | V3ReportEvidence): string {
  if (typeof item === 'string') return item;
  const head = item.label || item.ref || '';
  const val = item.value || '';
  if (head && val) return `${head}: ${val}`;
  return val || head;
}

function formatAnomalyItem(item: string | V3ReportAnomaly): {
  metric: string | null;
  text: string;
} {
  if (typeof item === 'string') return { metric: null, text: item };
  return {
    metric: item.metric?.trim() || null,
    text: (item.summary || item.text || '').trim(),
  };
}

function renderPhaseCard(phase: V3ReportPhase, index: number) {
  const idText = phase.id?.trim() || '';
  const labelText = phase.label?.trim() || phase.title?.trim() || '';
  const heading =
    idText && labelText
      ? labelText.startsWith(idText)
        ? labelText
        : `${idText} ${labelText}`
      : labelText || idText || `阶段 ${index + 1}`;
  const timeRange =
    phase.start_bj && phase.end_bj
      ? `${phase.start_bj} → ${phase.end_bj}`
      : phase.start_bj || phase.end_bj || null;
  const driverText = (phase.driver ?? phase.narrative ?? '').trim();
  const evidence = (phase.evidence ?? [])
    .map(formatEvidenceItem)
    .filter(text => text.length > 0);
  return (
    <div key={`${phase.id || 'phase'}-${index}`} className="cycle-report-phase">
      <div className="cycle-report-phase-head">
        <strong>{heading}</strong>
        {timeRange && <span className="cycle-report-phase-time">{timeRange}</span>}
      </div>
      {driverText && <p className="cycle-report-phase-driver">{driverText}</p>}
      {evidence.length > 0 && (
        <ul className="cycle-report-evidence">
          {evidence.map((ev, evIdx) => (
            <li key={evIdx}>{ev}</li>
          ))}
        </ul>
      )}
    </div>
  );
}

interface CollapsibleBlock {
  key: string;
  title: string;
  content: ReactNode;
}

function buildStructuredSections(structured: V3StructuredReport): CollapsibleBlock[] {
  const blocks: CollapsibleBlock[] = [];
  const phaseList = structured.phases ?? [];
  if (phaseList.length > 0) {
    blocks.push({
      key: 'phases',
      title: `阶段拆解（${phaseList.length} 段）`,
      content: (
        <div className="cycle-report-phases">
          {phaseList.map((phase, idx) => renderPhaseCard(phase, idx))}
        </div>
      ),
    });
  }
  const timelineList = (structured.timeline ?? [])
    .filter((item): item is string => typeof item === 'string')
    .map(item => item.trim())
    .filter(Boolean);
  if (timelineList.length > 0) {
    blocks.push({
      key: 'timeline',
      title: `逐分钟时间线：谁先动、谁跟进（${timelineList.length}）`,
      content: (
        <ul className="cycle-report-list">
          {timelineList.map((item, idx) => (
            <li key={idx}>{item}</li>
          ))}
        </ul>
      ),
    });
  }
  const anomalyList = (structured.anomalies ?? [])
    .map(formatAnomalyItem)
    .filter(item => item.text.length > 0);
  if (anomalyList.length > 0) {
    blocks.push({
      key: 'anomalies',
      title: `异常特征（${anomalyList.length}）`,
      content: (
        <ul className="cycle-report-list">
          {anomalyList.map((item, idx) => (
            <li key={idx}>
              {item.metric && <code>{item.metric}</code>}
              {item.metric ? ' ' : ''}
              {item.text}
            </li>
          ))}
        </ul>
      ),
    });
  }
  const hypotheses = (structured.hypotheses ?? [])
    .map(item => item.trim())
    .filter(Boolean);
  if (hypotheses.length > 0) {
    blocks.push({
      key: 'hypotheses',
      title: `待验证假设（${hypotheses.length}）`,
      content: (
        <ul className="cycle-report-list">
          {hypotheses.map((item, idx) => (
            <li key={idx}>{item}</li>
          ))}
        </ul>
      ),
    });
  }
  if (structured.post_end_state?.trim()) {
    blocks.push({
      key: 'post_end_state',
      title: '结束后状态',
      content: <p>{structured.post_end_state.trim()}</p>,
    });
  }
  if (structured.data_gaps_note?.trim()) {
    blocks.push({
      key: 'data_gaps_note',
      title: '数据缺口',
      content: <p>{structured.data_gaps_note.trim()}</p>,
    });
  }
  return blocks;
}

export function CycleReportPanel({ report }: { report: V3CycleReportResponse }) {
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({});
  const [copied, setCopied] = useState(false);

  const structured = hasStructuredReport(report.report) ? report.report : null;
  const fallbackMd =
    !structured && report.markdown?.trim()
      ? parseReportMarkdown(report.markdown)
      : null;

  const sections: CollapsibleBlock[] = structured
    ? buildStructuredSections(structured)
    : (fallbackMd?.sections ?? []).map((sec, idx) => ({
        key: `md-${idx}`,
        title: sec.title,
        content: renderMarkdownBlocks(sec.body),
      }));

  const leadNode: ReactNode = structured?.one_liner?.trim() ? (
    <p>{structured.one_liner.trim()}</p>
  ) : fallbackMd?.lead ? (
    renderMarkdownBlocks(fallbackMd.lead)
  ) : null;

  const tagEntries = orderedReportTags(structured?.tags);

  if (!leadNode && sections.length === 0 && tagEntries.length === 0) return null;

  const allCollapsed =
    sections.length > 0 && sections.every(sec => Boolean(collapsed[sec.key]));

  const toggleAll = () => {
    const next: Record<string, boolean> = {};
    sections.forEach(sec => {
      next[sec.key] = !allCollapsed;
    });
    setCollapsed(next);
  };

  const handleCopyMarkdown = () => {
    const text = report.markdown?.trim();
    if (!text) return;
    if (navigator.clipboard?.writeText) {
      void navigator.clipboard.writeText(text);
    }
    setCopied(true);
  };

  return (
    <section className="sg-panel cycle-panel cycle-report-panel" aria-label="深度报告">
      <div className="cycle-report-head">
        <div className="cycle-report-title-group">
          <h2>深度报告</h2>
          {fallbackMd?.title && (
            <span className="cycle-report-doc-title">{fallbackMd.title}</span>
          )}
        </div>
        <div className="cycle-report-head-right">
          <span className="cycle-report-meta">
            时间均为北京时间 · 持仓按币数（oi_coin）计
            {report.writer_model ? ` · ${report.writer_model}` : ''}
            {report.updated_at ? ` · ${localMinute(report.updated_at)}` : ''}
          </span>
          {report.markdown?.trim() && (
            <button
              className="sg-button cycle-report-all-btn"
              type="button"
              onClick={handleCopyMarkdown}
            >
              {copied ? '已复制 Markdown' : '复制 Markdown'}
            </button>
          )}
          {sections.length > 1 && (
            <button
              className="sg-button cycle-report-all-btn"
              type="button"
              onClick={toggleAll}
            >
              {allCollapsed ? '全部展开' : '全部收起'}
            </button>
          )}
        </div>
      </div>
      {tagEntries.length > 0 && (
        <div className="cycle-report-tags" aria-label="周期标签">
          {tagEntries.map(([tagKey, codes]) => (
            <span key={tagKey} className="cycle-report-tag">
              <span className="cycle-report-tag-k">
                {REPORT_TAG_KEY_LABELS[tagKey] ?? tagKey}
              </span>
              <strong>
                {codes.map(code => structured?.tag_labels?.[code] ?? code).join('、')}
              </strong>
            </span>
          ))}
        </div>
      )}
      {leadNode && <div className="cycle-report-lead">{leadNode}</div>}
      {sections.length > 0 && (
        <div className="cycle-report-sections">
          {sections.map(section => {
            const isOpen = !collapsed[section.key];
            const bodyId = `cycle-report-sec-${section.key}`;
            return (
              <article
                key={section.key}
                className={`cycle-report-section${isOpen ? ' is-open' : ''}`}
              >
                <button
                  type="button"
                  className="cycle-report-toggle"
                  aria-expanded={isOpen}
                  aria-controls={bodyId}
                  onClick={() =>
                    setCollapsed(prev => ({ ...prev, [section.key]: !prev[section.key] }))
                  }
                >
                  <span className="cycle-report-chevron" aria-hidden="true">
                    {isOpen ? '▾' : '▸'}
                  </span>
                  <span className="cycle-report-sec-title">{section.title}</span>
                </button>
                {isOpen && (
                  <div id={bodyId} className="cycle-report-body">
                    {section.content}
                  </div>
                )}
              </article>
            );
          })}
        </div>
      )}
    </section>
  );
}

export function CycleProfile({ cycle }: { cycle: V3CycleDetail }) {
  return (
    <section className="sg-panel cycle-panel">
      <h2>阶段数据</h2>
      <div className="lib-table cycle-matrix" tabIndex={0}>
        <table aria-label="阶段数据">
          <thead>
            <tr>
              {columns.map(label => (
                <th key={label}>{label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {phaseNames.map(phase => {
              const row = cycle.profile?.[phase];
              const values = [
                number(row?.hours),
                percent(row?.price_change_pct),
                number(row?.volume_per_hour, 0),
                number(row?.volume_x_pre),
                percent(row?.oi_change_pct),
                number(row?.funding_bps),
                number(row?.basis_bps),
                `${number(row?.retail_start)} → ${number(row?.retail_end)}`,
                `${number(row?.top_ls_start)} → ${number(row?.top_ls_end)}`,
                number(row?.long_liq_usd, 0),
                number(row?.short_liq_usd, 0),
                number(row?.buy_sell_ratio),
                number(row?.obi),
              ];
              return (
                <tr key={phase}>
                  <th scope="row">{phases[phase]}</th>
                  {values.map((value, index) => (
                    <td key={columns[index + 1]}>{value}</td>
                  ))}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export default function DirectionalCycleDetail() {
  const { id } = useParams();
  const encodedId = encodeURIComponent(id ?? '');
  const path = `/v3/cycles/${encodedId}`;
  const key = ['library', 'v3', 'cycle-document', id];
  const client = useQueryClient();
  const [tf, setTf] = useState<V3BarTf>('1h');
  const [feedbackOpen, setFeedbackOpen] = useState(false);
  const [note, setNote] = useState('');
  const [submittedMessage, setSubmittedMessage] = useState<string | null>(null);

  const query = useQuery({
    queryKey: key,
    queryFn: ({ signal }) => libraryGet<V3CycleDetail>(path, signal),
  });
  const barsQuery = useQuery({
    queryKey: ['library', 'v3', 'cycle-bars', id, tf],
    queryFn: ({ signal }) => libraryGet<V3CycleBarsResponse>(`${path}/bars`, signal, { tf }),
    enabled: Boolean(query.data),
  });
  const reportQuery = useQuery<V3CycleReportResponse | null>({
    queryKey: ['library', 'v3', 'cycle-report', id],
    queryFn: async ({ signal }) => {
      try {
        const data = await libraryGet<V3CycleReportResponse>(`${path}/report`, signal);
        if (!data || data.status !== 'passed') return null;
        return hasStructuredReport(data.report) || data.markdown?.trim() ? data : null;
      } catch (err) {
        const status = (err as { response?: { status?: number } })?.response?.status;
        if (status === 404) return null;
        throw err;
      }
    },
    enabled: query.data?.status === 'complete',
    retry: false,
  });
  const feedback = useMutation({
    mutationFn: (payload: { note: string | null }) =>
      m2Http.post<V3FeedbackResponse>(`/library${path}/feedback`, payload).then(res => res.data),
    onSuccess: data => {
      setFeedbackOpen(false);
      setSubmittedMessage(
        data.updated ? '已更新判错说明，将在下次复核中优先修正。' : '已记录判错，将在下次复核中优先修正。',
      );
      client.invalidateQueries({ queryKey: key });
      client.invalidateQueries({ queryKey: ['library', 'v3', 'cycles'] });
    },
  });

  const cycle = query.data;
  const totalHours =
    cycle && cycle.hours_up != null && cycle.hours_down != null
      ? cycle.hours_up + cycle.hours_down
      : cycle?.hours_up ?? null;
  const headline = cycle
    ? cycle.status === 'complete'
      ? `${coin(cycle.symbol)}：涨 ${percent(cycle.rise_pct, 0)} → 跌 ${percent(cycle.fall_pct, 0)}，${duration(totalHours)}`
      : `${coin(cycle.symbol)}：涨 ${percent(cycle.rise_pct, 0)}（进行中）`
    : '';

  const stamps: [string, string][] = cycle
    ? [
        ['起涨', cycle.start_at],
        ['见顶', cycle.top_at],
        ...(cycle.low_at ? [['跌完', cycle.low_at] as [string, string]] : []),
      ]
    : [];

  return (
    <div className="sg lib-page directional-cycles">
      <Link className="cycle-back" to="/library">
        ← 特征库
      </Link>
      {query.isPending ? (
        <p role="status">读取周期…</p>
      ) : query.isError || !cycle ? (
        <p role="alert">周期详情暂时无法读取。</p>
      ) : (
        <>
          <header className="cycle-document-heading">
            <div className="cycle-document-title">
              <h1>{headline}</h1>
              <CycleTypeTag type={cycle.type} />
              {cycle.status === 'complete' && (
                <ReviewStateTag
                  verdict={cycle.review_verdict}
                  userFlagged={cycle.user_flagged}
                  reason={cycle.review_reason}
                  feedbackNote={cycle.user_feedback_note}
                />
              )}
            </div>
            <section className="sg-panel cycle-review-strip" aria-label="审核与纠错">
              <div className="cycle-review-summary">
                <div className="cycle-review-meta">
                  {cycle.review_reason ? (
                    <p className="cycle-review-reason">{cycle.review_reason}</p>
                  ) : (
                    <p className="cycle-review-reason is-muted">
                      {cycle.status === 'open'
                        ? '周期进行中，完成后进入 AI 审核。'
                        : '暂无审核说明。'}
                    </p>
                  )}
                  {(cycle.review_model || cycle.reviewed_at) && (
                    <span className="cycle-review-sub">
                      {cycle.review_model ? `${cycle.review_model}` : ''}
                      {cycle.review_model && cycle.reviewed_at ? ' · ' : ''}
                      {cycle.reviewed_at ? `审核于 ${localMinute(cycle.reviewed_at)}` : ''}
                    </span>
                  )}
                  {cycle.user_flagged && cycle.user_feedback_note && (
                    <p className="cycle-feedback-saved">当前判错说明：{cycle.user_feedback_note}</p>
                  )}
                </div>
                {cycle.status === 'complete' && (
                  <button
                    className="sg-button"
                    type="button"
                    onClick={() => {
                      setNote(cycle.user_feedback_note ?? '');
                      setSubmittedMessage(null);
                      setFeedbackOpen(open => !open);
                    }}
                  >
                    {cycle.user_flagged ? '修改判错说明' : '判错了'}
                  </button>
                )}
              </div>
              {feedbackOpen && cycle.status === 'complete' && (
                <form
                  className="cycle-feedback-form"
                  onSubmit={event => {
                    event.preventDefault();
                    feedback.mutate({ note: note.trim() || null });
                  }}
                >
                  <input
                    className="sg-button cycle-feedback-input"
                    type="text"
                    aria-label="判错说明"
                    placeholder="可选：说明哪一点划错了（如起涨点/顶点/结束点，最多 300 字）"
                    maxLength={300}
                    value={note}
                    onChange={event => setNote(event.target.value)}
                  />
                  <button
                    className="sg-button"
                    type="submit"
                    disabled={feedback.isPending}
                  >
                    {feedback.isPending ? '提交中…' : '提交判错'}
                  </button>
                  <button
                    className="sg-button"
                    type="button"
                    disabled={feedback.isPending}
                    onClick={() => setFeedbackOpen(false)}
                  >
                    取消
                  </button>
                </form>
              )}
              {feedback.isError && <p role="alert">判错提交失败，请重试。</p>}
              {submittedMessage && <p role="status">{submittedMessage}</p>}
            </section>
            <dl>
              {stamps.map(([label, time]) => (
                <div key={label}>
                  <dt>{label}</dt>
                  <dd>
                    <time dateTime={time}>{localMinute(time)}</time>
                  </dd>
                </div>
              ))}
            </dl>
          </header>
          <CycleChart
            cycle={cycle}
            barsData={barsQuery.data}
            tf={tf}
            onTfChange={setTf}
            barsLoading={barsQuery.isPending}
          />
          {reportQuery.data && <CycleReportPanel key={id} report={reportQuery.data} />}
          <CycleProfile cycle={cycle} />
        </>
      )}
    </div>
  );
}
