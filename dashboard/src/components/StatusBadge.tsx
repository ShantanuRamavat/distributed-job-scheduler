import type { JobStatus } from '../lib/api'
import { STATUS_TONE } from '../lib/format'

export function StatusBadge({ status }: { status: JobStatus }) {
  return <span className={`badge tone-${STATUS_TONE[status]}`}>{status}</span>
}

export function Pill({ tone, children }: { tone: string; children: React.ReactNode }) {
  return <span className={`badge tone-${tone}`}>{children}</span>
}
