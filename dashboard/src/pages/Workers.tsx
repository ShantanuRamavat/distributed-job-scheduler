import { useQuery } from '@tanstack/react-query'
import { api } from '../lib/api'
import { heartbeatTone, timeAgo } from '../lib/format'
import { Pill } from '../components/StatusBadge'

export function Workers() {
  const { data, error } = useQuery({ queryKey: ['workers'], queryFn: api.workers, refetchInterval: 2000 })
  return (
    <section className="panel">
      <h2>Workers</h2>
      {error && <p className="error">{(error as Error).message}</p>}
      <table>
        <thead>
          <tr>
            <th>Worker</th>
            <th>Status</th>
            <th>Heartbeat age</th>
            <th>Running</th>
            <th>Handlers</th>
            <th>Started</th>
          </tr>
        </thead>
        <tbody>
          {data?.map((w) => (
            <tr key={w.id} className={w.status === 'UP' ? '' : 'dim'}>
              <td className="mono">{w.id}</td>
              <td><Pill tone={w.status === 'UP' ? 'good' : w.status === 'LOST' ? 'bad' : 'muted'}>{w.status}</Pill></td>
              <td><Pill tone={heartbeatTone(w.heartbeatAgeSeconds, w.status)}>{w.heartbeatAgeSeconds.toFixed(1)} s</Pill></td>
              <td>
                <div className="meter" title={`${w.runningJobs} of ${w.concurrency}`}>
                  <div style={{ width: `${(100 * w.runningJobs) / Math.max(1, w.concurrency)}%` }} />
                </div>
                <span className="small">{w.runningJobs}/{w.concurrency}</span>
              </td>
              <td className="small">{w.jobTypes.join(', ')}</td>
              <td className="small">{timeAgo(w.startedAt)}</td>
            </tr>
          ))}
          {data?.length === 0 && <tr><td colSpan={6} className="muted">No workers have registered.</td></tr>}
        </tbody>
      </table>
    </section>
  )
}
