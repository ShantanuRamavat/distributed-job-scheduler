import type { Attempt } from '../lib/api'
import { formatDuration, timelineBars } from '../lib/format'

const OUTCOME_TONE: Record<string, string> = {
  SUCCEEDED: 'good',
  FAILED: 'warn',
  TIMED_OUT: 'warn',
  LEASE_EXPIRED: 'bad',
  CANCELLED: 'muted',
  RELEASED: 'muted',
  RUNNING: 'info',
}

/** One bar per attempt on a shared time axis; gaps are backoff or crash-recovery time. */
export function AttemptTimeline({ attempts }: { attempts: Attempt[] }) {
  const { bars, spanMs } = timelineBars(attempts)
  if (bars.length === 0) return <p className="muted">No attempts yet.</p>
  return (
    <div className="timeline" aria-label="attempt timeline">
      {bars.map((b) => (
        <div className="timeline-row" key={b.attempt + '-' + b.startMs}>
          <div className="timeline-label">#{b.attempt}</div>
          <div className="timeline-track">
            <div
              className={`timeline-bar tone-${OUTCOME_TONE[b.outcome] ?? 'neutral'}`}
              style={{ left: `${b.left * 100}%`, width: `${b.width * 100}%` }}
              title={`${b.outcome} on ${b.workerId} — ${formatDuration(b.durationMs)}`}
            />
          </div>
          <div className="timeline-meta">
            <span className={`badge tone-${OUTCOME_TONE[b.outcome] ?? 'neutral'}`}>{b.outcome}</span>{' '}
            <span className="mono small">{b.workerId}</span> · +{formatDuration(b.startMs)} · {formatDuration(b.durationMs)}
          </div>
        </div>
      ))}
      <div className="timeline-axis small muted">span {formatDuration(spanMs)}</div>
    </div>
  )
}
