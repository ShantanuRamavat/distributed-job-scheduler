import { useState } from 'react'
import { Link } from 'react-router-dom'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '../lib/api'
import { shortId, timeAgo } from '../lib/format'
import { Pager } from '../components/Pager'

export function DeadLetters() {
  const [page, setPage] = useState(0)
  const client = useQueryClient()
  const { data, error } = useQuery({ queryKey: ['dlq', page], queryFn: () => api.deadLetters(page) })
  const replay = useMutation({
    mutationFn: (id: string) => api.replay(id),
    onSuccess: () => {
      client.invalidateQueries({ queryKey: ['dlq'] })
      client.invalidateQueries({ queryKey: ['jobs'] })
    },
  })

  return (
    <section className="panel">
      <div className="toolbar">
        <h2>Dead-letter queue</h2>
        <span className="small muted">{data ? `${data.totalElements.toLocaleString()} jobs` : ''}</span>
      </div>
      {error && <p className="error">{(error as Error).message}</p>}
      {replay.error && <p className="error">{(replay.error as Error).message}</p>}
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>Type</th>
            <th>Attempts</th>
            <th>Last error</th>
            <th>Died</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {data?.content.map((j) => (
            <tr key={j.id}>
              <td className="mono"><Link to={`/jobs/${j.id}`}>{shortId(j.id)}</Link></td>
              <td>{j.type}</td>
              <td>{j.attempts}/{j.maxAttempts}</td>
              <td className="small truncate" title={j.lastError ?? ''}>{j.lastError}</td>
              <td className="small">{timeAgo(j.finishedAt)}</td>
              <td>
                <button className="primary" disabled={replay.isPending && replay.variables === j.id} onClick={() => replay.mutate(j.id)}>
                  Replay
                </button>
              </td>
            </tr>
          ))}
          {data?.content.length === 0 && <tr><td colSpan={6} className="muted">The dead-letter queue is empty.</td></tr>}
        </tbody>
      </table>
      {data && <Pager page={data.page} totalPages={data.totalPages} onPage={setPage} />}
    </section>
  )
}
