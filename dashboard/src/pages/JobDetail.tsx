import { Link, useParams } from 'react-router-dom'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '../lib/api'
import { formatDuration, timeAgo } from '../lib/format'
import { StatusBadge } from '../components/StatusBadge'
import { AttemptTimeline } from '../components/AttemptTimeline'

export function JobDetail() {
  const { id = '' } = useParams()
  const client = useQueryClient()
  const { data, error, isLoading } = useQuery({
    queryKey: ['job', id],
    queryFn: () => api.job(id),
    refetchInterval: (q) => (q.state.data?.job.status === 'RUNNING' ? 2000 : false),
  })
  const refresh = () => client.invalidateQueries({ queryKey: ['job', id] })
  const cancel = useMutation({ mutationFn: () => api.cancel(id), onSettled: refresh })
  const replay = useMutation({ mutationFn: () => api.replay(id), onSettled: refresh })

  if (isLoading) return <p className="muted">Loading…</p>
  if (error || !data) return <p className="error">{(error as Error)?.message ?? 'Not found'}</p>
  const { job, attempts, result } = data
  const canCancel = ['QUEUED', 'FAILED', 'RUNNING'].includes(job.status) && !job.cancelRequested

  return (
    <div className="stack">
      <p><Link to="/jobs">← Jobs</Link></p>
      <section className="panel">
        <div className="toolbar">
          <h2 className="mono">{job.id}</h2>
          <StatusBadge status={job.status} />
          {job.cancelRequested && job.status === 'RUNNING' && <span className="small muted">cancel requested…</span>}
          <span className="grow" />
          {canCancel && <button onClick={() => cancel.mutate()} disabled={cancel.isPending}>Cancel</button>}
          {job.status === 'DEAD' && <button className="primary" onClick={() => replay.mutate()} disabled={replay.isPending}>Replay</button>}
        </div>
        {(cancel.error || replay.error) && <p className="error">{((cancel.error ?? replay.error) as Error).message}</p>}
        <dl className="fields">
          <dt>Type</dt><dd>{job.type}</dd>
          <dt>Priority</dt><dd>{job.priority}</dd>
          <dt>Attempts</dt><dd>{job.attempts} / {job.maxAttempts}</dd>
          <dt>Fencing token</dt><dd className="mono">{job.fencingToken}</dd>
          <dt>Lease</dt><dd className="mono small">{job.leaseOwner ? `${job.leaseOwner} until ${new Date(job.leaseExpiresAt!).toLocaleTimeString()}` : '—'}</dd>
          <dt>Timeout</dt><dd>{formatDuration(job.timeoutSeconds * 1000)}</dd>
          <dt>Created</dt><dd>{new Date(job.createdAt).toLocaleString()} ({timeAgo(job.createdAt)})</dd>
          <dt>Run after</dt><dd>{new Date(job.runAfter).toLocaleString()}</dd>
          <dt>Finished</dt><dd>{job.finishedAt ? new Date(job.finishedAt).toLocaleString() : '—'}</dd>
          <dt>Idempotency key</dt><dd className="mono small">{job.idempotencyKey ?? '—'}</dd>
          {job.lastError && (<><dt>Last error</dt><dd className="error">{job.lastError}</dd></>)}
        </dl>
      </section>
      <section className="panel">
        <h2>Attempt timeline</h2>
        <AttemptTimeline attempts={attempts} />
      </section>
      <div className="grid-2">
        <section className="panel">
          <h2>Payload</h2>
          <pre>{JSON.stringify(job.payload, null, 2)}</pre>
        </section>
        <section className="panel">
          <h2>Result {result && <span className="small muted">(token {result.fencingToken})</span>}</h2>
          {result ? <pre>{JSON.stringify(result.output, null, 2)}</pre> : <p className="muted">No result.</p>}
        </section>
      </div>
    </div>
  )
}
