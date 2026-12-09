import { useQuery } from '@tanstack/react-query'
import { Area, AreaChart, Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { api, JOB_STATUSES, PRIORITIES } from '../lib/api'
import { useLiveState } from '../lib/live'
import { StatusBadge } from '../components/StatusBadge'

const PRIORITY_COLOR = { HIGH: '#dc2626', NORMAL: '#2563eb', LOW: '#64748b' } as const
const clock = (t: number) => new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })

export function Overview() {
  const { data: stats } = useQuery({ queryKey: ['stats'], queryFn: api.stats, refetchInterval: 10_000 })
  const { samples } = useLiveState()

  if (!stats) return <p className="muted">Loading…</p>
  const waiting = PRIORITIES.reduce((n, p) => n + (stats.queueDepth[p] ?? 0), 0)
  const throughput = stats.throughput.map((b) => ({
    minute: new Date(b.minute).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }),
    succeeded: b.succeeded,
    'failed attempts': b.failedAttempts,
    dead: b.dead,
  }))

  return (
    <div className="stack">
      <div className="cards">
        <Card label="Waiting" value={waiting} hint="QUEUED + FAILED (backoff)" />
        <Card label="Running" value={stats.counts.RUNNING} />
        <Card label="Succeeded / min" value={stats.succeededLastMinute} />
        <Card label="Dead letters" value={stats.counts.DEAD} tone={stats.counts.DEAD > 0 ? 'bad' : undefined} />
        <Card label="Workers up" value={stats.workersUp} hint={stats.workersLost ? `${stats.workersLost} lost recently` : undefined} />
      </div>

      <section className="panel">
        <h2>Jobs by status</h2>
        <div className="status-row">
          {JOB_STATUSES.map((s) => (
            <div key={s} className="status-cell">
              <StatusBadge status={s} />
              <strong>{stats.counts[s]?.toLocaleString() ?? 0}</strong>
            </div>
          ))}
        </div>
      </section>

      <div className="grid-2">
        <section className="panel">
          <h2>Queue depth (live)</h2>
          <ResponsiveContainer width="100%" height={240}>
            <AreaChart data={samples}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--grid)" />
              <XAxis dataKey="t" tickFormatter={clock} minTickGap={40} fontSize={11} />
              <YAxis allowDecimals={false} fontSize={11} />
              <Tooltip labelFormatter={(t) => clock(Number(t))} />
              <Legend />
              {PRIORITIES.map((p) => (
                <Area key={p} type="monotone" dataKey={p} stackId="1" stroke={PRIORITY_COLOR[p]} fill={PRIORITY_COLOR[p]} fillOpacity={0.25} isAnimationActive={false} />
              ))}
            </AreaChart>
          </ResponsiveContainer>
        </section>
        <section className="panel">
          <h2>Throughput per minute (last 30 min)</h2>
          <ResponsiveContainer width="100%" height={240}>
            <BarChart data={throughput}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--grid)" />
              <XAxis dataKey="minute" minTickGap={20} fontSize={11} />
              <YAxis allowDecimals={false} fontSize={11} />
              <Tooltip />
              <Legend />
              <Bar dataKey="succeeded" stackId="a" fill="#16a34a" isAnimationActive={false} />
              <Bar dataKey="dead" stackId="a" fill="#dc2626" isAnimationActive={false} />
              <Bar dataKey="failed attempts" fill="#f59e0b" isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
        </section>
      </div>

      <section className="panel">
        <h2>Kafka consumer lag</h2>
        <div className="status-row">
          {Object.entries(stats.kafkaLag)
            .sort()
            .map(([topic, lag]) => (
              <div key={topic} className="status-cell">
                <span className="mono small">{topic}</span>
                <strong>{lag < 0 ? 'n/a' : lag.toLocaleString()}</strong>
              </div>
            ))}
        </div>
      </section>
    </div>
  )
}

function Card({ label, value, hint, tone }: { label: string; value: number; hint?: string; tone?: string }) {
  return (
    <div className={`card ${tone ? `card-${tone}` : ''}`}>
      <div className="card-label">{label}</div>
      <div className="card-value">{value.toLocaleString()}</div>
      {hint && <div className="small muted">{hint}</div>}
    </div>
  )
}
