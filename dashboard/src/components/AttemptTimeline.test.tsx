import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { AttemptTimeline } from './AttemptTimeline'

describe('AttemptTimeline', () => {
  it('renders one row per attempt with outcome and worker', () => {
    render(
      <AttemptTimeline
        attempts={[
          { attempt: 1, fencingToken: 1, workerId: 'worker-a', startedAt: '2026-01-01T00:00:00Z', endedAt: '2026-01-01T00:00:01Z', durationMs: 1000, outcome: 'LEASE_EXPIRED', error: 'lease expired' },
          { attempt: 2, fencingToken: 3, workerId: 'worker-b', startedAt: '2026-01-01T00:00:12Z', endedAt: '2026-01-01T00:00:13Z', durationMs: 1000, outcome: 'SUCCEEDED', error: null },
        ]}
      />,
    )
    expect(screen.getByText('LEASE_EXPIRED')).toBeInTheDocument()
    expect(screen.getByText('SUCCEEDED')).toBeInTheDocument()
    expect(screen.getByText('worker-b')).toBeInTheDocument()
    expect(screen.getByText('#2')).toBeInTheDocument()
  })

  it('shows an empty state', () => {
    render(<AttemptTimeline attempts={[]} />)
    expect(screen.getByText('No attempts yet.')).toBeInTheDocument()
  })
})
