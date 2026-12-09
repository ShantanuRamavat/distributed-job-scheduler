import { describe, expect, it } from 'vitest'
import { formatDuration, heartbeatTone, timeAgo, timelineBars } from './format'
import { buildQuery, type Attempt } from './api'
import { appendSample } from './live'

describe('formatDuration', () => {
  it('formats across units', () => {
    expect(formatDuration(null)).toBe('—')
    expect(formatDuration(250)).toBe('250 ms')
    expect(formatDuration(1500)).toBe('1.50 s')
    expect(formatDuration(42_000)).toBe('42.0 s')
    expect(formatDuration(125_000)).toBe('2m 5s')
    expect(formatDuration(3_900_000)).toBe('1h 5m')
  })
})

describe('timeAgo', () => {
  it('is relative to now', () => {
    const now = Date.parse('2026-01-01T00:01:00Z')
    expect(timeAgo('2026-01-01T00:00:00Z', now)).toBe('1m 0s ago')
    expect(timeAgo(null, now)).toBe('—')
  })
})

describe('heartbeatTone', () => {
  it('flags stale heartbeats', () => {
    expect(heartbeatTone(2, 'UP')).toBe('good')
    expect(heartbeatTone(15, 'UP')).toBe('warn')
    expect(heartbeatTone(45, 'UP')).toBe('bad')
    expect(heartbeatTone(1, 'LOST')).toBe('bad')
    expect(heartbeatTone(1, 'STOPPED')).toBe('muted')
  })
})

const attempt = (n: number, start: string, end: string | null, outcome: string | null): Attempt => ({
  attempt: n, fencingToken: n, workerId: `w${n}`, startedAt: start, endedAt: end, durationMs: null, outcome, error: null,
})

describe('timelineBars', () => {
  it('lays attempts out on one axis with gaps for recovery time', () => {
    const { bars, spanMs } = timelineBars([
      attempt(1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:02Z', 'LEASE_EXPIRED'),
      attempt(2, '2026-01-01T00:00:06Z', '2026-01-01T00:00:10Z', 'SUCCEEDED'),
    ])
    expect(spanMs).toBe(10_000)
    expect(bars[0]).toMatchObject({ left: 0, width: 0.2, outcome: 'LEASE_EXPIRED' })
    expect(bars[1]).toMatchObject({ left: 0.6, width: 0.4, startMs: 6000, durationMs: 4000 })
  })

  it('treats an open attempt as running until now', () => {
    const now = Date.parse('2026-01-01T00:00:05Z')
    const { bars } = timelineBars([attempt(1, '2026-01-01T00:00:00Z', null, null)], now)
    expect(bars[0]).toMatchObject({ outcome: 'RUNNING', width: 1, durationMs: 5000 })
  })

  it('handles no attempts', () => {
    expect(timelineBars([]).bars).toEqual([])
  })
})

describe('buildQuery', () => {
  it('skips empty values', () => {
    expect(buildQuery({ status: 'DEAD', type: '', page: 0, size: undefined })).toBe('?status=DEAD&page=0')
    expect(buildQuery({})).toBe('')
  })
})

describe('appendSample', () => {
  it('keeps a bounded window', () => {
    let s = [] as ReturnType<typeof appendSample>
    for (let i = 0; i < 10; i++) s = appendSample(s, { t: i, HIGH: 0, NORMAL: 0, LOW: 0, running: 0, perMinute: 0 }, 4)
    expect(s.map((x) => x.t)).toEqual([6, 7, 8, 9])
  })
})
