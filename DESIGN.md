# Design

## Goals

- Every submitted job ends in exactly one terminal state, with **exactly one recorded result** for a
  successful job, even when workers are killed mid-job, Kafka restarts, or messages are delivered twice.
- Side effects that must not repeat (the chaos test's ledger row) happen **once per job**.
- A crashed worker's jobs are recovered automatically, in a bounded and measurable time.
- Retries with backoff, a dead-letter queue with replay, priorities, cancellation, per-job timeouts.
- Everything is observable: metrics, structured logs with job id and attempt, a live dashboard.

## Non-goals

- Exactly-once *execution*. A handler can run more than once (a worker can die after the work but
  before the commit). The guarantee is about recorded results and ledgered side effects.
- Arbitrary external side effects (sending an email) being exactly-once. Those need an idempotency
  key on the external system; the handler gets a stable job id and fencing token to use as one.
- Routing by job type to specialised worker pools. Every worker registers every handler.
- Multi-region, cross-datacenter operation, or more than one PostgreSQL primary.
- Sub-second recovery after a hard crash. Recovery is bounded by the lease length (seconds).

## Architecture

```
client ──POST /jobs──▶ API ──one transaction──▶ PostgreSQL (jobs + outbox)
                                                    │
                             outbox relay ◀─────────┘   (SKIP LOCKED, in the API process)
                                  │
                                  ▼
                 Kafka: jobs.high / jobs.normal / jobs.low   (the hint: "job X may be ready")
                                  │
                                  ▼
          worker: weighted poll ─▶ conditional UPDATE claim ─▶ run handler on bounded pool
                     ▲                    (fencing token +1, lease)      │
                     │                                                   ▼
                     └── heartbeat every 3 s extends lease ──── fenced complete / fail / cancel
                                                    ▲
                 reaper (in the API): expired leases ─▶ re-queue or dead-letter
```

**PostgreSQL is the source of truth; Kafka only delivers work.** A Kafka message carries nothing but
a job id. The decision "may this worker run this job now?" is always a conditional `UPDATE` on the
`jobs` row, so duplicate, late or lost messages can't break correctness. They can only cost latency.

## Key decisions

| Decision | Chosen | Rejected, and why |
|---|---|---|
| Where job state lives | PostgreSQL row per job, every transition a conditional `UPDATE` | Kafka offsets as state: offsets say "delivered", not "done"; Kafka transactions give exactly-once *within Kafka* but not for a result written to a database. |
| Getting work into Kafka | Transactional outbox: job row and outbox row in one transaction, relay publishes | Write to DB then send to Kafka: if the send fails after commit the job is never dispatched; send first and the DB write can fail, leaving a phantom message. |
| Preventing a stale worker from writing | Fencing token incremented on every claim, checked by every write (`WHERE fencing_token = ? AND status = 'RUNNING'`) | Leases alone: a worker paused by GC or a network partition wakes up after its lease expired and someone else claimed the job, and still believes it owns it. Timestamps can't fix that; a monotonically increasing token checked at the storage layer can. |
| Making results unique | `job_results.job_id` primary key + result written in the same transaction as the fenced status change | Deduplicate after the fact: by then a duplicate side effect has already happened. |
| Exactly-once side effects | Handlers buffer side effects (`ctx.recordSideEffect`); they commit in the fenced completion transaction | Write side effects during the handler: a killed worker leaves them behind, and the retry writes them again. |
| Delayed retries | `run_after` on the job and `available_at` on the outbox row; the relay only publishes due rows | Kafka has no per-message delay; retry topics per delay tier add topics and ordering issues. |
| Lost deliveries | Reaper re-dispatches due jobs nobody claimed for 2 min (if no outbox row is pending). Not shorter: with a deep backlog every waiting job looks "unclaimed", and re-publishing them all floods the topics with duplicates | Trusting Kafka delivery: a message can be consumed and committed by a worker that dies before claiming, or skipped during a rebalance. |
| Priorities | One topic per priority, one consumer group per topic, smooth weighted round-robin 6:3:1 for which topic to poll first, falling through to the others | A single topic with a priority field: Kafka can't reorder within a partition, so a backlog of low jobs blocks high ones. Strict priority: starves LOW forever under load. |
| Offsets | Manual commit after the claim, one record per poll, poll only with a free slot | Auto-commit: a message could be committed before it's claimed. Large poll batches: records wait in memory while their partition is "consumed". |
| Leader election for relay/reaper | None: `FOR UPDATE SKIP LOCKED`, so any number of API replicas can run them | ZooKeeper/etcd leases: another system to run, and still needs fencing. |
| Retry backoff | Exponential with *equal jitter* (half fixed, half random), capped | Full jitter can retry instantly; no jitter synchronises a burst of failures into retry storms. |

## Failure modes

| Failure | What happens | Bound |
|---|---|---|
| Worker SIGKILLed mid-job | Heartbeats stop; the lease expires; the reaper sets the job back to `QUEUED`, bumps the token, closes the attempt as `LEASE_EXPIRED`, writes an outbox row. Another worker claims it. | lease (10–15 s) + reaper interval (2 s) + dispatch |
| Worker paused (GC, VM freeze) past its lease, then resumes | Its heartbeat returns `LOST` and its complete/fail are rejected by the token check. It stops the handler and writes nothing. If the database is unreachable the worker stops itself once its lease must have expired. | – |
| Worker dies after commit, before Kafka offset commit | The message is redelivered; the claim fails (job is `SUCCEEDED`); the message is skipped. | – |
| Worker dies after consuming, before claim | Offset not committed: redelivered after the consumer group rebalances (session timeout 10 s). | session timeout |
| Kafka down or restarting | Submits still succeed (they only touch PostgreSQL). The relay's transaction rolls back and retries every 200 ms. Workers reconnect. | until Kafka is back |
| Message lost or skipped | Reaper re-dispatch after 2 min of a due job sitting unclaimed. Rare: offsets are committed only after the claim. | 2 min |
| Duplicate message | Claim is conditional; the duplicate is counted as `claims{result=missed}` and dropped. | – |
| API crashes mid-submit | The transaction either committed (job + outbox) or didn't. The client retries with the same `Idempotency-Key` and gets the same job. | – |
| Same Idempotency-Key, different body | `422` problem response naming the existing job. | – |
| Handler throws | `FAILED` with `run_after = now + backoff`; after `max_attempts` → `DEAD` with the last error. `NonRetryableJobException` goes straight to `DEAD`. | backoff cap 5 min |
| Handler hangs | Per-job timeout interrupts it; counted as a failed attempt (`TIMED_OUT`). | `timeoutSeconds` |
| Poison job that crashes the worker | Every crash costs an attempt (attempts increment at claim); after `max_attempts` the reaper dead-letters it instead of re-queueing. | `max_attempts` × lease |
| Graceful shutdown (SIGTERM) | Poller stops first; running jobs get 20 s to finish; the rest are *released* (back to `QUEUED`, token bumped, attempt not charged). | shutdown grace |
| Cancel a running job | `cancel_requested` is set; the worker sees it on the next heartbeat, interrupts the handler and marks it `CANCELLED`. If the worker died, the reaper cancels instead of re-queueing. | heartbeat interval |
| PostgreSQL down | Nothing progresses (it is the source of truth); workers stop their jobs once leases can't be renewed. Single point of failure by design; use a managed HA PostgreSQL. | – |

## What breaks first at 10× and 100×

Measured locally with 5 workers × 8 slots (see README). Extrapolating, in order:

1. **Worker slots** (10×): add workers. Partitions cap useful consumers per topic at 6, so raise
   `scheduler.topic-partitions` (topics must be recreated or expanded) before going past 6 workers.
2. **DB connections** (10×): each worker holds a Hikari pool of 12. 50 workers = 600 connections.
   Put PgBouncer (transaction pooling) in front, shrink pools, and batch heartbeats into one
   `UPDATE … FROM unnest(ids, tokens)` per worker per tick instead of one statement per job.
3. **Stats queries** (10×): `GROUP BY status` over the whole `jobs` table every second. Replace with
   counters maintained by the transitions (or a materialised summary refreshed every few seconds),
   and archive finished jobs to a partitioned history table.
4. **The reaper and outbox scans** (100×): both use partial indexes and `LIMIT … SKIP LOCKED`, so
   they stay O(batch), but the `jobs` table bloats with updates. Partition `jobs` by `created_at`,
   tune autovacuum, delete published outbox rows (already done hourly).
5. **Single PostgreSQL primary** (100×): every claim, heartbeat and completion is a write to one
   database. Shard jobs by id hash across several databases (each with its own outbox relay and
   topics), or move to a distributed SQL store with the same conditional-update semantics.
6. **Dashboard event volume** (100×): the SSE tick already batches to one message per second with at
   most 200 changed ids; at 100× send only aggregates.
