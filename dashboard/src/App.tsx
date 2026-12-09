import { NavLink, Route, Routes } from 'react-router-dom'
import { useQueryClient } from '@tanstack/react-query'
import { useLiveEvents, useLiveState } from './lib/live'
import { Overview } from './pages/Overview'
import { Jobs } from './pages/Jobs'
import { JobDetail } from './pages/JobDetail'
import { Workers } from './pages/Workers'
import { DeadLetters } from './pages/DeadLetters'

export default function App() {
  const client = useQueryClient()
  useLiveEvents(client)
  const { connected } = useLiveState()

  return (
    <div className="app">
      <header>
        <div className="brand">Job Scheduler</div>
        <nav>
          <NavLink to="/" end>Overview</NavLink>
          <NavLink to="/jobs">Jobs</NavLink>
          <NavLink to="/workers">Workers</NavLink>
          <NavLink to="/dlq">Dead letters</NavLink>
        </nav>
        <div className={`live ${connected ? 'on' : 'off'}`} title="Server-Sent Events connection">
          <span className="dot" /> {connected ? 'live' : 'offline'}
        </div>
      </header>
      <main>
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route path="/jobs" element={<Jobs />} />
          <Route path="/jobs/:id" element={<JobDetail />} />
          <Route path="/workers" element={<Workers />} />
          <Route path="/dlq" element={<DeadLetters />} />
        </Routes>
      </main>
    </div>
  )
}
