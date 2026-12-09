import type { Attempt, JobStatus } from './api'

export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(ms)) return '—'
  if (ms < 1000) return `${Math.round(ms)} ms`
  const s = ms / 1000
  if (s < 60) return `${s.toFixed(s < 10 ? 2 : 1)} s`
  const m = Math.floor(s / 60)
  const rem = Math.round(s - m * 60)
  if (m < 60) return `${m}m ${rem}s`
  const h = Math.floor(m / 60)
  return `${h}h ${m - h * 60}m`
}

export function timeAgo(iso: string | null | undefined, now: number = Date.now()): string {
  if (!iso) return '—'
  const diff = Math.max(0, now - new Date(iso).getTime())
  if (diff < 1000) return 'just now'
  return `${formatDuration(diff)} ago`
}

export function shortId(id: string): string {
  return id.slice(0, 8)
}

export const STATUS_TONE: Record<JobStatus, 'neutral' | 'info' | 'good' | 'warn' | 'bad' | 'muted'> = {
  QUEUED: 'neutral',
  RUNNING: 'info',
  SUCCEEDED: 'good',
  FAILED: 'warn',
  DEAD: 'bad',
  CANCELLED: 'muted',
}

export function heartbeatTone(ageSeconds: number, status: string): 'good' | 'warn' | 'bad' | 'muted' {
  if (status === 'STOPPED') return 'muted'
  if (status === 'LOST') return 'bad'
  if (ageSeconds < 10) return 'good'
  if (ageSeconds < 30) return 'warn'
  return 'bad'
}

export interface TimelineBar {
  attempt: number
  workerId: string
  outcome: string
  /** Offset from the first attempt's start, as a fraction of the whole span. */
  left: number
  width: number
  startMs: number
  durationMs: number
}

/**
 * Lays out attempts on one horizontal axis, from the first start to the last end (or now for an
 * attempt still running). Gaps between bars show backoff delays and crash-recovery time.
 */
export function timelineBars(attempts: Attempt[], now: number = Date.now()): { bars: TimelineBar[]; spanMs: number } {
  if (attempts.length === 0) return { bars: [], spanMs: 0 }
  const starts = attempts.map((a) => new Date(a.startedAt).getTime())
  const ends = attempts.map((a) => (a.endedAt ? new Date(a.endedAt).getTime() : now))
  const t0 = Math.min(...starts)
  const t1 = Math.max(...ends)
  const span = Math.max(1, t1 - t0)
  const bars = attempts.map((a, i) => ({
    attempt: a.attempt,
    workerId: a.workerId,
    outcome: a.outcome ?? 'RUNNING',
    left: (starts[i] - t0) / span,
    width: Math.max(0.005, (ends[i] - starts[i]) / span),
    startMs: starts[i] - t0,
    durationMs: ends[i] - starts[i],
  }))
  return { bars, spanMs: span }
}
