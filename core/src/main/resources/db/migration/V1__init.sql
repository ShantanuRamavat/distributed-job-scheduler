-- Source of truth for every job. Kafka only carries "job X is ready" hints;
-- every state change is a conditional UPDATE on this table.

CREATE TABLE jobs (
    id                UUID PRIMARY KEY,
    type              VARCHAR(64)  NOT NULL,
    payload           JSONB        NOT NULL DEFAULT '{}'::jsonb,
    priority          VARCHAR(8)   NOT NULL CHECK (priority IN ('HIGH', 'NORMAL', 'LOW')),
    status            VARCHAR(16)  NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'DEAD', 'CANCELLED')),
    attempts          INT          NOT NULL DEFAULT 0,
    max_attempts      INT          NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 100),
    timeout_seconds   INT          NOT NULL DEFAULT 300 CHECK (timeout_seconds > 0),
    lease_owner       VARCHAR(128),
    lease_expires_at  TIMESTAMPTZ,
    fencing_token     BIGINT       NOT NULL DEFAULT 0,
    cancel_requested  BOOLEAN      NOT NULL DEFAULT FALSE,
    idempotency_key   VARCHAR(255) UNIQUE,
    request_hash      VARCHAR(64),
    last_error        TEXT,
    run_after         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ
);

CREATE INDEX idx_jobs_status_created ON jobs (status, created_at DESC);
CREATE INDEX idx_jobs_type_created   ON jobs (type, created_at DESC);
CREATE INDEX idx_jobs_created        ON jobs (created_at DESC);
CREATE INDEX idx_jobs_updated        ON jobs (updated_at);
CREATE INDEX idx_jobs_finished       ON jobs (finished_at) WHERE finished_at IS NOT NULL;
-- Reaper: expired leases.
CREATE INDEX idx_jobs_running_lease  ON jobs (lease_expires_at) WHERE status = 'RUNNING';
-- Reaper: runnable jobs that nobody picked up.
CREATE INDEX idx_jobs_waiting        ON jobs (run_after) WHERE status IN ('QUEUED', 'FAILED');

CREATE TABLE job_attempts (
    id             BIGSERIAL PRIMARY KEY,
    job_id         UUID         NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt        INT          NOT NULL,
    fencing_token  BIGINT       NOT NULL,
    worker_id      VARCHAR(128) NOT NULL,
    started_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    ended_at       TIMESTAMPTZ,
    outcome        VARCHAR(16),   -- SUCCEEDED, FAILED, TIMED_OUT, CANCELLED, LEASE_EXPIRED, RELEASED
    error          TEXT,
    UNIQUE (job_id, fencing_token)
);
CREATE INDEX idx_attempts_job ON job_attempts (job_id, attempt);
CREATE INDEX idx_attempts_open ON job_attempts (worker_id) WHERE ended_at IS NULL;

-- The UNIQUE key on job_id makes a second result for the same job impossible,
-- and the fencing token records which attempt produced it.
CREATE TABLE job_results (
    job_id         UUID        PRIMARY KEY REFERENCES jobs (id) ON DELETE CASCADE,
    fencing_token  BIGINT      NOT NULL,
    output         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same transaction as the job change,
-- published to Kafka by the relay. available_at implements delayed retries.
CREATE TABLE outbox (
    id            BIGSERIAL PRIMARY KEY,
    job_id        UUID        NOT NULL,
    topic         VARCHAR(64) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    available_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_outbox_pending ON outbox (available_at, id) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_job_pending ON outbox (job_id) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_published ON outbox (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE workers (
    id              VARCHAR(128) PRIMARY KEY,
    host            VARCHAR(255) NOT NULL,
    job_types       TEXT         NOT NULL,
    concurrency     INT          NOT NULL,
    running_jobs    INT          NOT NULL DEFAULT 0,
    status          VARCHAR(16)  NOT NULL CHECK (status IN ('UP', 'DRAINING', 'STOPPED', 'LOST')),
    started_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_heartbeat  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Side effects a handler asks for are written in the same fenced transaction
-- as the result, so they happen exactly once per job. The chaos test checks it.
-- Deliberately no unique key: a duplicate here would be a real bug, not a constraint error.
CREATE TABLE side_effect_ledger (
    id             BIGSERIAL PRIMARY KEY,
    job_id         UUID        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    fencing_token  BIGINT      NOT NULL,
    kind           VARCHAR(64) NOT NULL,
    data           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_ledger_job ON side_effect_ledger (job_id);
