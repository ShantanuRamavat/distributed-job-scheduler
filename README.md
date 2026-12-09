# Fault-Tolerant Distributed Job Scheduler

[![CI](https://github.com/ShantanuRamavat/distributed-job-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/ShantanuRamavat/distributed-job-scheduler/actions/workflows/ci.yml)
[![Nightly chaos test](https://github.com/ShantanuRamavat/distributed-job-scheduler/actions/workflows/chaos.yml/badge.svg)](https://github.com/ShantanuRamavat/distributed-job-scheduler/actions/workflows/chaos.yml)

**A job scheduler that runs long tasks on a pool of workers and records exactly one result per job, even when workers are SIGKILLed mid-job.** Java 21 · Spring Boot 3 · Kafka (KRaft) · PostgreSQL 16 · React + TypeScript.

![Dashboard during the chaos test](docs/chaos-dashboard.gif)

## Results

**Chaos test** ([chaos/chaos_test.py](chaos/chaos_test.py)): 10,000 jobs (100–2,000 ms each, 20% HIGH /
60% NORMAL / 20% LOW priority, 5% of attempts throw to exercise retries) on 5 workers with 8 slots each.
A random worker gets `SIGKILL` whenever at least 4 of the 5 are running, and the Kafka broker restarts once mid-run.

| Jobs | Worker SIGKILLs | Kafka restart | Lost | Duplicated | Succeeded | Dead-lettered | Kill → lease reclaimed (mean / max) | Throughput |
|---:|---:|:---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 37 | yes | **0** | **0** | 10,000 | 0 | 11.3 s / 12.9 s | 481 jobs/min |

- **Lost** counts jobs that never reached a final state, succeeded without a result, or are missing their
  side-effect row. **Duplicated** counts side effects applied twice, or a result stored for a job that didn't succeed.
  Every job writes one row to a side-effect ledger in its fenced transaction, so a double execution can't hide.
- **Reclaim** is bounded by the 10 s lease plus the 2 s reaper tick. 10,633 attempts ran for 10,000 jobs:
  93 attempts were cut off by a kill and the rest were retries of the injected failures.
- A reclaimed job goes to the back of its priority topic. Its next attempt therefore waited behind the backlog:
  238 s on average from kill to restart, which includes about 4.5 minutes when nothing ran while the
  restarted broker recovered its logs.
  On this machine a replacement worker JVM takes 1–2 minutes to start, so many later kills hit workers that were still booting.
  That is why throughput is lower than in the load test below.

**Throughput vs. worker count** (no kills, no injected failures, 3,000 jobs of 1.05 s on average, 8 slots per worker):

| Workers | Jobs/min |
|---:|---:|
| 1 | 387 |
| 3 | 1,156 |
| 5 | 1,323 |

Throughput scales almost linearly up to 3 workers. At 5 workers, every container (PostgreSQL, Kafka, the API,
the workers and the monitoring stack) competes for the same laptop CPU and hard disk.

**Hardware.** One laptop: Ryzen 7 4800H (8 cores / 16 threads), 15.4 GB RAM, Docker Desktop on WSL 2
(VM with 16 CPUs / 7.4 GB), Docker disk on a 5,400 rpm hard drive.

**Disclosure.** These runs used PostgreSQL with `synchronous_commit=off` (the `--async-commit` flag). On this hard drive,
a commit that waits for fsync took 1.2–2.3 s under load. The test kills workers and Kafka, never PostgreSQL,
so asynchronous commit cannot lose acknowledged writes here. It could if PostgreSQL itself crashed. The compose
default stays `synchronous_commit=on`.

Raw reports are in [chaos/results/](chaos/results/) (`run1-10k.json` is an earlier run, also with 0 lost and 0 duplicated,
on a build with a poller bug that has since been fixed). To reproduce:

```bash
python chaos/chaos_test.py --jobs 10000 --workers 5 --kill-interval 5 --max-kills 50 --kafka-restart --async-commit
python chaos/chaos_test.py --jobs 3000 --workers 3 --max-kills 0 --fail-rate 0 --async-commit
```

## How it works

![Architecture](docs/architecture.svg)

PostgreSQL is the source of truth for job state; Kafka only delivers work. Every state change is a
conditional `UPDATE` on the job's row, so a lost, duplicated or late Kafka message can only cost
latency, never correctness.

1. **Submit**: `POST /jobs` with an `Idempotency-Key` header writes the job row and an outbox row in
   **one transaction**. Repeating the request returns the same job.
2. **Publish**: an outbox relay publishes committed rows to `jobs.high`, `jobs.normal` or `jobs.low`.
   No dual write: if Kafka is down, rows wait and are retried.
3. **Claim**: a worker claims the job with an `UPDATE … WHERE status IN ('QUEUED','FAILED') OR lease expired`,
   which sets a lease and increments the **fencing token**. Twenty threads racing for one job: exactly one wins (tested).
4. **Heartbeat**: the worker extends the lease every few seconds and picks up cancel requests.
5. **Complete**: the result, any side effects and the status change commit together, and only if the
   worker's fencing token is still current. A "zombie" worker that lost its lease can't overwrite a newer attempt.
6. **Recover**: a reaper re-queues jobs whose lease expired, or dead-letters them after `max_attempts`.

Also: retries with exponential backoff and jitter (delayed through the outbox), a dead-letter queue
with one-click replay, weighted priority polling (6:3:1, no starvation), cancellation, per-job
timeouts, and graceful shutdown that releases unfinished jobs without charging an attempt.

The design, the alternatives I rejected, and every failure mode are in **[DESIGN.md](DESIGN.md)**.

## Quick start

Needs Docker with Compose v2. The first build downloads Gradle and npm dependencies.

```bash
docker compose up -d --build
```

| | URL |
|---|---|
| Dashboard | http://localhost:3100 |
| API + OpenAPI docs | http://localhost:8088/swagger-ui.html |
| Grafana (dashboard committed as JSON) | http://localhost:3101 |
| Prometheus | http://localhost:9091 |

Host ports can be changed in `.env` (see [.env.example](.env.example)).

```bash
# Submit a job (safe to retry: same key, same job)
curl -X POST localhost:8088/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"type":"sleep","priority":"HIGH","payload":{"durationMs":2000,"failRate":0.3}}'

curl localhost:8088/jobs/<id>          # status, attempt history, result
curl -X POST localhost:8088/jobs/<id>/cancel
curl -X POST localhost:8088/dlq/<id>/replay
docker compose up -d --scale worker=5  # more workers; Kafka spreads partitions across them
```

## API

| Method | Path | |
|---|---|---|
| `POST` | `/jobs` | Submit. `Idempotency-Key` header; `201` new, `200` + `Idempotent-Replayed: true` on repeat, `422` if the key is reused with a different body |
| `GET` | `/jobs?status=&type=&page=&size=` | Paged list, newest first |
| `GET` | `/jobs/{id}` | Job with its attempts (worker, fencing token, outcome, error) and result |
| `POST` | `/jobs/{id}/cancel` | Queued: cancelled now. Running: the worker stops on its next heartbeat (`202`) |
| `GET` | `/dlq` | Dead-lettered jobs |
| `POST` | `/dlq/{id}/replay` | Back to the queue with a fresh attempt budget |
| `GET` | `/workers` | Live worker registry with heartbeat age |
| `GET` | `/stats` | Counts per status, queue depth per priority, throughput per minute, Kafka lag |
| `GET` | `/events` | Server-Sent Events: one `tick` per second with stats and changed job ids |

Errors are RFC 7807 `application/problem+json`. Validation uses Bean Validation.

## Job handlers

Workers route jobs to `JobHandler` beans by type:

| Type | What it does |
|---|---|
| `sleep` | Test handler: `durationMs`, `failRate`, `failUntilAttempt`, `nonRetryable`, `ledger` |
| `image-resize` | CPU-bound: renders a deterministic image and downsizes it with progressive bilinear halving |
| `ml-eval` | Scores a dataset shard against an OpenAI-compatible LLM gateway (my Project A gateway). Set `ML_GATEWAY_URL` (e.g. `http://host.docker.internal:8080`) and `ML_GATEWAY_API_KEY` |

A handler buffers exactly-once side effects with `ctx.recordSideEffect(...)`; they commit in the same
fenced transaction as the result. Throw `NonRetryableJobException` to skip retries.

## Testing

```bash
./gradlew test                        # unit + Testcontainers integration tests (needs Docker)
cd dashboard && npm ci && npm test    # Vitest
python chaos/chaos_test.py --help     # chaos test
```

- **Unit**: backoff bounds, the state machine, weighted priority schedule (no starvation), handlers.
- **Concurrency**: 20 threads race to claim one job, and exactly one wins; 10 concurrent submits with one idempotency key create one job.
- **Fencing**: a zombie's heartbeat, complete, fail and release are all rejected after its lease is taken over.
- **Integration** (real PostgreSQL + Kafka via Testcontainers): full submit → outbox → Kafka → claim →
  result path, retries to success, retries to the dead-letter queue, crashed-worker recovery by the reaper,
  cancellation of a running job, per-job timeout, RFC 7807 errors, Prometheus metrics.
- **Chaos**: see [Results](#results); also runs nightly in CI (fails the build on any lost or duplicated job).

## Observability

- Micrometer → Prometheus: `scheduler_jobs_submitted_total`, `scheduler_jobs_completed_total{outcome}`,
  `scheduler_job_duration_seconds` (histogram), `scheduler_jobs_retries_total`,
  `scheduler_reaper_recoveries_total`, `scheduler_dlq_size`, `scheduler_queue_depth{priority}`,
  `scheduler_kafka_lag{topic}`, `scheduler_claims_total{result}`, `scheduler_worker_inflight`.
- Grafana dashboard provisioned from [deploy/grafana/dashboards/job-scheduler.json](deploy/grafana/dashboards/job-scheduler.json).
- Structured JSON logs (ECS) with `jobId` and `attempt` on every line a job writes.

## Project layout

```
core/        job store (all conditional SQL), outbox relay, reaper, backoff, Flyway migrations
api/         Spring Boot REST API, SSE, stats, Kafka lag; runs the relay and reaper
worker/      Spring Boot worker: priority poller, bounded runner, heartbeats, handlers
dashboard/   Vite + React + TypeScript + TanStack Query + Recharts
chaos/       chaos test (Python, standard library only)
deploy/      Prometheus, Grafana, Kubernetes manifests (+ KEDA ScaledObject, stretch)
```

## Kubernetes

`kubectl apply -k deploy/k8s` (images are pulled from `ghcr.io/shantanuramavat`). Workers get a termination grace
period longer than their shutdown grace so jobs finish or are released. `keda-scaledobject.yaml`
scales workers on Kafka consumer lag (requires KEDA).

## Use of AI tools

I used an AI coding assistant to help write code and documentation. Every guarantee claimed here is
checked by tests I can rerun: the concurrency and fencing tests, the Testcontainers integration tests,
and the chaos test, whose numbers above come from a real run on the hardware listed.
