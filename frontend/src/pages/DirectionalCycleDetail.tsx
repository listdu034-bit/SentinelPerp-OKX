import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { m2Http } from '../m2';
import CycleChart from '../signal/CycleChart';
import { CycleTypeTag, ReviewStateTag } from './DirectionalCycles';
import {
  coin,
  duration,
  number,
  percent,
  phases,
  type Phase,
  type V3BarTf,
  type V3CycleBarsResponse,
  type V3CycleDetail,
  type V3FeedbackResponse,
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
          <CycleProfile cycle={cycle} />
        </>
      )}
    </div>
  );
}
