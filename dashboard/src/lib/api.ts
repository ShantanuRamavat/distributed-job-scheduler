export type JobStatus = 'QUEUED' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'DEAD' | 'CANCELLED'
export type Priority = 'HIGH' | 'NORMAL' | 'LOW'

export const JOB_STATUSES: JobStatus[] = ['QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'DEAD', 'CANCELLED']
export const PRIORITIES: Priority[] = ['HIGH', 'NORMAL', 'LOW']

export interface Job {
  id: string
  type: string
  payload: unknown
  priority: Priority
  status: JobStatus
  attempts: number
  maxAttempts: number
  timeoutSeconds: number
  leaseOwner: string | null
  leaseExpiresAt: string | null
  fencingToken: number
  cancelRequested: boolean
  idempotencyKey: string | null
  lastError: string | null
  runAfter: string
  createdAt: string
  updatedAt: string
  finishedAt: string | null
}

export interface Attempt {
  attempt: number
  fencingToken: number
  workerId: string
  startedAt: string
  endedAt: string | null
  durationMs: number | null
  outcome: string | null
  error: string | null
}

export interface JobDetail {
  job: Job
  attempts: Attempt[]
  result: { fencingToken: number; output: unknown; createdAt: string } | null
}

export interface Page<T> {
  content: T[]
  page: number
  size: number
  totalElements: number
  totalPages: number
}

export interface Worker {
  id: string
  host: string
  jobTypes: string[]
  concurrency: number
  runningJobs: number
  status: 'UP' | 'DRAINING' | 'STOPPED' | 'LOST'
  startedAt: string
  lastHeartbeat: string
  heartbeatAgeSeconds: number
}

export interface MinuteBucket {
  minute: string
  succeeded: number
  failedAttempts: number
  dead: number
}

export interface Stats {
  at: string
  counts: Record<JobStatus, number>
  queueDepth: Record<Priority, number>
  succeededLastMinute: number
  deadLastMinute: number
  workersUp: number
  workersLost: number
  kafkaLag: Record<string, number>
  throughput: MinuteBucket[]
}

export interface Tick {
  stats: Stats
  changedJobIds: string[]
  moreChanged: boolean
}

export interface Problem {
  title?: string
  detail?: string
  status?: number
  errors?: Record<string, string>
}

export const API_BASE = '/api'

export class ApiError extends Error {
  readonly status: number
  readonly problem: Problem
  constructor(status: number, problem: Problem) {
    super(problem.detail ?? problem.title ?? `HTTP ${status}`)
    this.status = status
    this.problem = problem
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(API_BASE + path, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  })
  if (!res.ok) {
    let problem: Problem = {}
    try {
      problem = await res.json()
    } catch {
      /* not JSON */
    }
    throw new ApiError(res.status, problem)
  }
  return res.json() as Promise<T>
}

export interface JobFilter {
  status?: JobStatus | ''
  type?: string
  page?: number
  size?: number
}

export function buildQuery(params: Record<string, string | number | undefined | null>): string {
  const q = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== '') q.set(k, String(v))
  }
  const s = q.toString()
  return s ? `?${s}` : ''
}

export interface SubmitJob {
  type: string
  payload: unknown
  priority: Priority
  maxAttempts?: number
  timeoutSeconds?: number
}

export const api = {
  jobs: (f: JobFilter) => request<Page<Job>>('/jobs' + buildQuery({ status: f.status, type: f.type, page: f.page, size: f.size })),
  job: (id: string) => request<JobDetail>(`/jobs/${id}`),
  deadLetters: (page: number) => request<Page<Job>>('/dlq' + buildQuery({ page, size: 25 })),
  workers: () => request<Worker[]>('/workers'),
  stats: () => request<Stats>('/stats'),
  cancel: (id: string) => request<{ result: string }>(`/jobs/${id}/cancel`, { method: 'POST' }),
  replay: (id: string) => request<{ result: string }>(`/dlq/${id}/replay`, { method: 'POST' }),
  submit: (job: SubmitJob, idempotencyKey?: string) =>
    request<Job>('/jobs', {
      method: 'POST',
      body: JSON.stringify(job),
      headers: idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : {},
    }),
}
