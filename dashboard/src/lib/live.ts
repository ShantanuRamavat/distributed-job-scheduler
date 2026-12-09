import { useEffect, useSyncExternalStore } from 'react'
import type { QueryClient } from '@tanstack/react-query'
import { API_BASE, type Priority, type Tick } from './api'

/** One point of the live charts, sampled from each SSE tick. */
export interface Sample {
  t: number
  HIGH: number
  NORMAL: number
  LOW: number
  running: number
  perMinute: number
}

const MAX_SAMPLES = 300 // five minutes at one tick per second

type State = { connected: boolean; samples: Sample[] }
let state: State = { connected: false, samples: [] }
const listeners = new Set<() => void>()

function set(next: Partial<State>) {
  state = { ...state, ...next }
  listeners.forEach((l) => l())
}

export function sampleFromTick(tick: Tick, t: number = Date.now()): Sample {
  const depth = tick.stats.queueDepth
  const get = (p: Priority) => depth[p] ?? 0
  return {
    t,
    HIGH: get('HIGH'),
    NORMAL: get('NORMAL'),
    LOW: get('LOW'),
    running: tick.stats.counts.RUNNING ?? 0,
    perMinute: tick.stats.succeededLastMinute,
  }
}

export function appendSample(samples: Sample[], s: Sample, max = MAX_SAMPLES): Sample[] {
  const next = samples.length >= max ? samples.slice(samples.length - max + 1) : samples.slice()
  next.push(s)
  return next
}

/**
 * Subscribes to the API's Server-Sent Events. Each tick updates the cached stats, refreshes job
 * lists when any job changed, and refreshes the detail view of any changed job that is on screen.
 */
export function useLiveEvents(client: QueryClient) {
  useEffect(() => {
    const source = new EventSource(`${API_BASE}/events`)
    source.onopen = () => set({ connected: true })
    source.onerror = () => set({ connected: false })
    source.addEventListener('tick', (e) => {
      const tick = JSON.parse((e as MessageEvent).data) as Tick
      client.setQueryData(['stats'], tick.stats)
      set({ connected: true, samples: appendSample(state.samples, sampleFromTick(tick)) })
      if (tick.changedJobIds.length > 0) {
        client.invalidateQueries({ queryKey: ['jobs'] })
        client.invalidateQueries({ queryKey: ['dlq'] })
        for (const id of tick.changedJobIds) {
          if (client.getQueryData(['job', id])) client.invalidateQueries({ queryKey: ['job', id] })
        }
      }
    })
    return () => source.close()
  }, [client])
}

export function useLiveState(): State {
  return useSyncExternalStore(
    (l) => {
      listeners.add(l)
      return () => listeners.delete(l)
    },
    () => state,
  )
}
