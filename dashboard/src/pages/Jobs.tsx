import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api, ApiError, JOB_STATUSES, PRIORITIES, type JobStatus, type Priority } from '../lib/api'
import { shortId, timeAgo } from '../lib/format'
import { StatusBadge } from '../components/StatusBadge'
import { Pager } from '../components/Pager'

export function Jobs() {
  const [params, setParams] = useSearchParams()
  const status = (params.get('status') ?? '') as JobStatus | ''
  const type = params.get('type') ?? ''
  const page = Number(params.get('page') ?? 0)

  const update = (next: Record<string, string>) => {
    const p = new URLSearchParams(params)
    for (const [k, v] of Object.entries(next)) {
      if (v) p.set(k, v)
      else p.delete(k)
    }
    if (!('page' in next)) p.delete('page')
    setParams(p)
  }

  const { data, isLoading, error } = useQuery({
    queryKey: ['jobs', status, type, page],
    queryFn: () => api.jobs({ status, type, page, size: 25 }),
    placeholderData: keepPreviousData,
  })

  return (
    <div className="stack">
      <SubmitForm />
      <section className="panel">
        <div className="toolbar">
          <h2>Jobs</h2>
          <select value={status} onChange={(e) => update({ status: e.target.value })} aria-label="status filter">
            <option value="">All statuses</option>
            {JOB_STATUSES.map((s) => (
              <option key={s}>{s}</option>
            ))}
          </select>
          <input placeholder="type" defaultValue={type} aria-label="type filter"
            onKeyDown={(e) => e.key === 'Enter' && update({ type: (e.target as HTMLInputElement).value.trim() })} />
          <span className="small muted">{data ? `${data.totalElements.toLocaleString()} jobs` : ''}</span>
        </div>
        {error && <p className="error">{(error as Error).message}</p>}
        {isLoading ? (
          <p className="muted">Loading…</p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>ID</th>
                <th>Type</th>
                <th>Priority</th>
                <th>Status</th>
                <th>Attempts</th>
                <th>Worker</th>
                <th>Created</th>
                <th>Last error</th>
              </tr>
            </thead>
            <tbody>
              {data?.content.map((j) => (
                <tr key={j.id}>
                  <td className="mono"><Link to={`/jobs/${j.id}`}>{shortId(j.id)}</Link></td>
                  <td>{j.type}</td>
                  <td>{j.priority}</td>
                  <td><StatusBadge status={j.status} /></td>
                  <td>{j.attempts}/{j.maxAttempts}</td>
                  <td className="mono small">{j.leaseOwner ?? ''}</td>
                  <td className="small">{timeAgo(j.createdAt)}</td>
                  <td className="small truncate" title={j.lastError ?? ''}>{j.lastError ?? ''}</td>
                </tr>
              ))}
              {data?.content.length === 0 && (
                <tr><td colSpan={8} className="muted">No jobs match.</td></tr>
              )}
            </tbody>
          </table>
        )}
        {data && <Pager page={data.page} totalPages={data.totalPages} onPage={(p) => update({ page: String(p) })} />}
      </section>
    </div>
  )
}

const EXAMPLES: Record<string, string> = {
  sleep: '{ "durationMs": 2000, "failRate": 0.2 }',
  'image-resize': '{ "width": 2048, "height": 2048, "targetWidth": 256, "targetHeight": 256, "seed": 1 }',
  'ml-eval': '{ "dataset": "arith", "shard": 0, "examples": [ { "prompt": "What is 2+2? Answer with a number.", "expected": "4" } ] }',
}

function SubmitForm() {
  const client = useQueryClient()
  const [type, setType] = useState('sleep')
  const [payload, setPayload] = useState(EXAMPLES.sleep)
  const [priority, setPriority] = useState<Priority>('NORMAL')
  const [count, setCount] = useState(1)
  const [message, setMessage] = useState<string | null>(null)

  const submit = useMutation({
    mutationFn: async () => {
      const parsed = JSON.parse(payload)
      for (let i = 0; i < count; i++) await api.submit({ type, payload: parsed, priority })
      return count
    },
    onSuccess: (n) => {
      setMessage(`Submitted ${n} job${n > 1 ? 's' : ''}.`)
      client.invalidateQueries({ queryKey: ['jobs'] })
    },
    onError: (e) => setMessage(e instanceof ApiError ? `${e.message} ${JSON.stringify(e.problem.errors ?? '')}` : String(e)),
  })

  return (
    <section className="panel">
      <h2>Submit jobs</h2>
      <div className="form-row">
        <label>Type
          <select value={type} onChange={(e) => { setType(e.target.value); setPayload(EXAMPLES[e.target.value] ?? '{}') }}>
            {Object.keys(EXAMPLES).map((t) => <option key={t}>{t}</option>)}
          </select>
        </label>
        <label>Priority
          <select value={priority} onChange={(e) => setPriority(e.target.value as Priority)}>
            {PRIORITIES.map((p) => <option key={p}>{p}</option>)}
          </select>
        </label>
        <label>Count
          <input type="number" min={1} max={500} value={count} onChange={(e) => setCount(Math.max(1, Math.min(500, Number(e.target.value))))} />
        </label>
        <label className="grow">Payload (JSON)
          <input className="mono" value={payload} onChange={(e) => setPayload(e.target.value)} />
        </label>
        <button className="primary" disabled={submit.isPending} onClick={() => submit.mutate()}>
          {submit.isPending ? 'Submitting…' : 'Submit'}
        </button>
      </div>
      {message && <p className="small">{message}</p>}
    </section>
  )
}
