package com.jobscheduler.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Every job state change in the system goes through this class, as a conditional UPDATE
 * on the jobs table. The conditions are the whole correctness story:
 * <ul>
 *   <li>claim only succeeds if the job is waiting and due, or RUNNING with an expired lease;
 *       it increments the fencing token.</li>
 *   <li>heartbeat, complete, fail, release and cancel only succeed if the caller's fencing
 *       token is still the job's current token and the job is still RUNNING. A worker that
 *       lost its lease (paused, partitioned, reaped) can never write over a newer attempt.</li>
 * </ul>
 */
public class JobStore {

    public enum HeartbeatResult { OK, CANCEL_REQUESTED, LOST }

    public enum FailOutcome { RETRY_SCHEDULED, DEAD, FENCED }

    public enum CancelResult { CANCELLED, CANCEL_REQUESTED, ALREADY_FINISHED, NOT_FOUND }

    public enum ReplayResult { REPLAYED, NOT_DEAD, NOT_FOUND }

    public record RecoveredJob(UUID jobId, JobStatus newStatus, String previousOwner, long previousToken) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final Backoff backoff;

    public JobStore(JdbcTemplate jdbc, TransactionTemplate tx, Backoff backoff) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.backoff = backoff;
    }

    // ------------------------------------------------------------------ submit

    /** Writes the job row and its outbox row in one transaction (no dual write to Kafka). */
    public SubmitResult submit(NewJob job) {
        String payload = Json.write(job.payload());
        String hash = requestHash(job);
        Instant runAfter = job.runAfter() == null ? null : job.runAfter();
        return tx.execute(status -> {
            UUID id = UUID.randomUUID();
            List<UUID> inserted = jdbc.query("""
                            INSERT INTO jobs (id, type, payload, priority, status, max_attempts, timeout_seconds,
                                              idempotency_key, request_hash, run_after)
                            VALUES (?, ?, ?::jsonb, ?, 'QUEUED', ?, ?, ?, ?, COALESCE(?, now()))
                            ON CONFLICT (idempotency_key) DO NOTHING
                            RETURNING id
                            """,
                    (rs, i) -> rs.getObject(1, UUID.class),
                    id, job.type(), payload, job.priority().name(), job.maxAttempts(), job.timeoutSeconds(),
                    job.idempotencyKey(), hash, runAfter == null ? null : Timestamp.from(runAfter));
            if (!inserted.isEmpty()) {
                jdbc.update("""
                        INSERT INTO outbox (job_id, topic, available_at)
                        SELECT id, ?, run_after FROM jobs WHERE id = ?
                        """, job.priority().topic(), id);
                return new SubmitResult(id, true);
            }
            Map<String, Object> existing = jdbc.queryForMap(
                    "SELECT id, request_hash FROM jobs WHERE idempotency_key = ?", job.idempotencyKey());
            UUID existingId = (UUID) existing.get("id");
            if (!hash.equals(existing.get("request_hash"))) {
                throw new IdempotencyConflictException(job.idempotencyKey(), existingId);
            }
            return new SubmitResult(existingId, false);
        });
    }

    static String requestHash(NewJob job) {
        ObjectNode node = Json.MAPPER.createObjectNode();
        node.put("type", job.type());
        node.set("payload", Json.canonical(job.payload()));
        node.put("priority", job.priority().name());
        node.put("maxAttempts", job.maxAttempts());
        node.put("timeoutSeconds", job.timeoutSeconds());
        return Json.sha256(Json.write(Json.canonical(node)));
    }

    // ------------------------------------------------------------------ worker side

    /**
     * Claims the job for {@code workerId}. Succeeds for at most one caller per fencing token:
     * the UPDATE's WHERE clause is re-checked under the row lock, so racing workers serialize
     * and all but one see zero rows.
     */
    public Optional<ClaimedJob> claim(UUID jobId, String workerId, Duration lease) {
        return tx.execute(status -> {
            List<ClaimedJob> rows = jdbc.query("""
                            UPDATE jobs
                               SET status = 'RUNNING',
                                   attempts = attempts + 1,
                                   fencing_token = fencing_token + 1,
                                   lease_owner = ?,
                                   lease_expires_at = now() + (? * interval '1 millisecond'),
                                   updated_at = now()
                             WHERE id = ?
                               AND NOT cancel_requested
                               AND attempts < max_attempts
                               AND ((status IN ('QUEUED', 'FAILED') AND run_after <= now())
                                    OR (status = 'RUNNING' AND lease_expires_at < now()))
                            RETURNING id, type, payload::text, priority, attempts, max_attempts, fencing_token, timeout_seconds
                            """,
                    (rs, i) -> new ClaimedJob(
                            rs.getObject(1, UUID.class),
                            rs.getString(2),
                            Json.read(rs.getString(3)),
                            Priority.valueOf(rs.getString(4)),
                            rs.getInt(5),
                            rs.getInt(6),
                            rs.getLong(7),
                            rs.getInt(8),
                            workerId),
                    workerId, lease.toMillis(), jobId);
            if (rows.isEmpty()) {
                return Optional.empty();
            }
            ClaimedJob job = rows.get(0);
            // A lease stolen directly by claim (before the reaper saw it) closes the old attempt here.
            jdbc.update("""
                    UPDATE job_attempts SET ended_at = now(), outcome = 'LEASE_EXPIRED', error = 'lease expired'
                     WHERE job_id = ? AND ended_at IS NULL AND fencing_token < ?
                    """, job.id(), job.fencingToken());
            jdbc.update("""
                    INSERT INTO job_attempts (job_id, attempt, fencing_token, worker_id)
                    VALUES (?, ?, ?, ?)
                    """, job.id(), job.attempt(), job.fencingToken(), workerId);
            return Optional.of(job);
        });
    }

    /** Extends the lease. LOST means another attempt owns the job now: stop and write nothing. */
    public HeartbeatResult heartbeat(UUID jobId, long fencingToken, Duration lease) {
        List<Boolean> rows = jdbc.query("""
                        UPDATE jobs SET lease_expires_at = now() + (? * interval '1 millisecond')
                         WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                        RETURNING cancel_requested
                        """,
                (rs, i) -> rs.getBoolean(1), lease.toMillis(), jobId, fencingToken);
        if (rows.isEmpty()) {
            return HeartbeatResult.LOST;
        }
        return rows.get(0) ? HeartbeatResult.CANCEL_REQUESTED : HeartbeatResult.OK;
    }

    /**
     * Records the result and side effects, fenced. Returns false (and writes nothing) if the
     * caller's token is stale. Because the job row, the result row and the ledger rows commit
     * together, a result exists exactly when the job is SUCCEEDED.
     */
    public boolean complete(ClaimedJob job, JsonNode output, List<SideEffect> sideEffects) {
        Boolean ok = tx.execute(status -> {
            int updated = jdbc.update("""
                    UPDATE jobs SET status = 'SUCCEEDED', lease_owner = NULL, lease_expires_at = NULL,
                                    last_error = NULL, finished_at = now(), updated_at = now()
                     WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                    """, job.id(), job.fencingToken());
            if (updated == 0) {
                return false;
            }
            jdbc.update("INSERT INTO job_results (job_id, fencing_token, output) VALUES (?, ?, ?::jsonb)",
                    job.id(), job.fencingToken(), Json.write(output));
            for (SideEffect effect : sideEffects) {
                jdbc.update("""
                        INSERT INTO side_effect_ledger (job_id, fencing_token, kind, data) VALUES (?, ?, ?, ?::jsonb)
                        """, job.id(), job.fencingToken(), effect.kind(), Json.write(effect.data()));
            }
            closeAttempt(job, "SUCCEEDED", null);
            return true;
        });
        return Boolean.TRUE.equals(ok);
    }

    /**
     * Records a failed attempt. Retryable failures with attempts left go to FAILED with a
     * backoff run_after and a delayed outbox row; otherwise the job goes to DEAD (the DLQ).
     */
    public FailOutcome fail(ClaimedJob job, String error, boolean retryable, String attemptOutcome) {
        String message = truncate(error);
        boolean retry = retryable && job.attempt() < job.maxAttempts();
        Duration delay = retry ? backoff.delay(job.attempt()) : Duration.ZERO;
        FailOutcome outcome = tx.execute(status -> {
            int updated;
            if (retry) {
                updated = jdbc.update("""
                        UPDATE jobs SET status = 'FAILED', lease_owner = NULL, lease_expires_at = NULL,
                                        last_error = ?, run_after = now() + (? * interval '1 millisecond'),
                                        updated_at = now()
                         WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                        """, message, delay.toMillis(), job.id(), job.fencingToken());
            } else {
                updated = jdbc.update("""
                        UPDATE jobs SET status = 'DEAD', lease_owner = NULL, lease_expires_at = NULL,
                                        last_error = ?, finished_at = now(), updated_at = now()
                         WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                        """, message, job.id(), job.fencingToken());
            }
            if (updated == 0) {
                return FailOutcome.FENCED;
            }
            if (retry) {
                jdbc.update("""
                        INSERT INTO outbox (job_id, topic, available_at)
                        SELECT id, ?, run_after FROM jobs WHERE id = ?
                        """, job.priority().topic(), job.id());
            }
            closeAttempt(job, attemptOutcome, message);
            return retry ? FailOutcome.RETRY_SCHEDULED : FailOutcome.DEAD;
        });
        return outcome;
    }

    /** The worker saw cancel_requested on a heartbeat and stopped the handler. */
    public boolean markCancelled(ClaimedJob job) {
        Boolean ok = tx.execute(status -> {
            int updated = jdbc.update("""
                    UPDATE jobs SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL,
                                    finished_at = now(), updated_at = now()
                     WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                    """, job.id(), job.fencingToken());
            if (updated == 0) {
                return false;
            }
            closeAttempt(job, "CANCELLED", "cancelled by request");
            return true;
        });
        return Boolean.TRUE.equals(ok);
    }

    /**
     * Graceful shutdown: hand the job back without charging an attempt. Bumps the token so the
     * released attempt can never write, and re-publishes through the outbox.
     */
    public boolean release(ClaimedJob job, String reason) {
        Boolean ok = tx.execute(status -> {
            int updated = jdbc.update("""
                    UPDATE jobs SET status = 'QUEUED', attempts = GREATEST(attempts - 1, 0),
                                    fencing_token = fencing_token + 1,
                                    lease_owner = NULL, lease_expires_at = NULL, run_after = now(), updated_at = now()
                     WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'
                    """, job.id(), job.fencingToken());
            if (updated == 0) {
                return false;
            }
            jdbc.update("INSERT INTO outbox (job_id, topic) VALUES (?, ?)", job.id(), job.priority().topic());
            closeAttempt(job, "RELEASED", reason);
            return true;
        });
        return Boolean.TRUE.equals(ok);
    }

    private void closeAttempt(ClaimedJob job, String outcome, String error) {
        jdbc.update("""
                UPDATE job_attempts SET ended_at = now(), outcome = ?, error = ?
                 WHERE job_id = ? AND fencing_token = ? AND ended_at IS NULL
                """, outcome, error, job.id(), job.fencingToken());
    }

    // ------------------------------------------------------------------ API side

    public CancelResult cancel(UUID jobId) {
        return tx.execute(status -> {
            List<String> current = jdbc.query("SELECT status FROM jobs WHERE id = ? FOR UPDATE",
                    (rs, i) -> rs.getString(1), jobId);
            if (current.isEmpty()) {
                return CancelResult.NOT_FOUND;
            }
            JobStatus s = JobStatus.valueOf(current.get(0));
            if (s.isWaiting()) {
                jdbc.update("""
                        UPDATE jobs SET status = 'CANCELLED', fencing_token = fencing_token + 1,
                                        cancel_requested = TRUE, finished_at = now(), updated_at = now()
                         WHERE id = ?
                        """, jobId);
                return CancelResult.CANCELLED;
            }
            if (s == JobStatus.RUNNING) {
                // The owning worker sees this on its next heartbeat and stops cleanly.
                jdbc.update("UPDATE jobs SET cancel_requested = TRUE, updated_at = now() WHERE id = ?", jobId);
                return CancelResult.CANCEL_REQUESTED;
            }
            return CancelResult.ALREADY_FINISHED;
        });
    }

    /** Moves a dead-lettered job back to the queue with a fresh attempt budget. */
    public ReplayResult replay(UUID jobId) {
        return tx.execute(status -> {
            List<String> current = jdbc.query("SELECT status FROM jobs WHERE id = ? FOR UPDATE",
                    (rs, i) -> rs.getString(1), jobId);
            if (current.isEmpty()) {
                return ReplayResult.NOT_FOUND;
            }
            if (JobStatus.valueOf(current.get(0)) != JobStatus.DEAD) {
                return ReplayResult.NOT_DEAD;
            }
            jdbc.update("""
                    UPDATE jobs SET status = 'QUEUED', attempts = 0, cancel_requested = FALSE,
                                    run_after = now(), finished_at = NULL, updated_at = now()
                     WHERE id = ?
                    """, jobId);
            jdbc.update("""
                    INSERT INTO outbox (job_id, topic) SELECT id, CASE priority
                        WHEN 'HIGH' THEN 'jobs.high' WHEN 'LOW' THEN 'jobs.low' ELSE 'jobs.normal' END
                    FROM jobs WHERE id = ?
                    """, jobId);
            return ReplayResult.REPLAYED;
        });
    }

    // ------------------------------------------------------------------ reaper side

    /**
     * Finds RUNNING jobs whose lease has expired and takes them back: to QUEUED (with an
     * immediate outbox row), or DEAD if the attempt budget is spent, or CANCELLED if a cancel
     * was pending. SKIP LOCKED lets several API replicas run the reaper safely.
     */
    public List<RecoveredJob> recoverExpiredLeases(int batchSize) {
        return tx.execute(status -> {
            List<Map<String, Object>> expired = jdbc.queryForList("""
                    SELECT id, attempts, max_attempts, cancel_requested, lease_owner, fencing_token, priority
                      FROM jobs
                     WHERE status = 'RUNNING' AND lease_expires_at < now()
                     ORDER BY lease_expires_at
                     LIMIT ?
                       FOR UPDATE SKIP LOCKED
                    """, batchSize);
            List<RecoveredJob> recovered = new ArrayList<>(expired.size());
            for (Map<String, Object> row : expired) {
                UUID id = (UUID) row.get("id");
                int attempts = ((Number) row.get("attempts")).intValue();
                int max = ((Number) row.get("max_attempts")).intValue();
                boolean cancel = (Boolean) row.get("cancel_requested");
                String owner = (String) row.get("lease_owner");
                long token = ((Number) row.get("fencing_token")).longValue();
                Priority priority = Priority.valueOf((String) row.get("priority"));
                String reason = "lease expired (worker " + owner + " stopped heartbeating)";

                JobStatus next = cancel ? JobStatus.CANCELLED
                        : attempts >= max ? JobStatus.DEAD : JobStatus.QUEUED;
                jdbc.update("""
                        UPDATE jobs SET status = ?, fencing_token = fencing_token + 1,
                                        lease_owner = NULL, lease_expires_at = NULL, run_after = now(),
                                        last_error = ?, updated_at = now(),
                                        finished_at = CASE WHEN ? THEN now() ELSE NULL END
                         WHERE id = ?
                        """, next.name(), next == JobStatus.DEAD ? reason + "; max attempts reached" : reason,
                        next.isTerminal(), id);
                jdbc.update("""
                        UPDATE job_attempts SET ended_at = now(), outcome = 'LEASE_EXPIRED', error = ?
                         WHERE job_id = ? AND fencing_token = ? AND ended_at IS NULL
                        """, reason, id, token);
                if (next == JobStatus.QUEUED) {
                    jdbc.update("INSERT INTO outbox (job_id, topic) VALUES (?, ?)", id, priority.topic());
                }
                recovered.add(new RecoveredJob(id, next, owner, token));
            }
            return recovered;
        });
    }

    /**
     * Safety net for lost deliveries: a due job that nobody claimed for {@code staleAfter} and
     * has no unpublished outbox row gets a new one. Duplicate messages are harmless because
     * claim is conditional.
     */
    public int redispatchStale(Duration staleAfter, int batchSize) {
        Integer count = tx.execute(status -> {
            List<Map<String, Object>> stale = jdbc.queryForList("""
                    SELECT j.id, j.priority FROM jobs j
                     WHERE j.status IN ('QUEUED', 'FAILED')
                       AND j.run_after <= now() - (? * interval '1 millisecond')
                       AND j.updated_at <= now() - (? * interval '1 millisecond')
                       AND NOT j.cancel_requested
                       AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.job_id = j.id AND o.published_at IS NULL)
                     ORDER BY j.run_after
                     LIMIT ?
                       FOR UPDATE OF j SKIP LOCKED
                    """, staleAfter.toMillis(), staleAfter.toMillis(), batchSize);
            for (Map<String, Object> row : stale) {
                UUID id = (UUID) row.get("id");
                jdbc.update("UPDATE jobs SET updated_at = now() WHERE id = ?", id);
                jdbc.update("INSERT INTO outbox (job_id, topic) VALUES (?, ?)",
                        id, Priority.valueOf((String) row.get("priority")).topic());
            }
            return stale.size();
        });
        return count == null ? 0 : count;
    }

    public int markLostWorkers(Duration timeout) {
        return jdbc.update("""
                UPDATE workers SET status = 'LOST'
                 WHERE status IN ('UP', 'DRAINING') AND last_heartbeat < now() - (? * interval '1 millisecond')
                """, timeout.toMillis());
    }

    public int purgePublishedOutbox(Duration retention) {
        return jdbc.update("DELETE FROM outbox WHERE published_at < now() - (? * interval '1 millisecond')",
                retention.toMillis());
    }

    // ------------------------------------------------------------------ worker registry

    public void upsertWorker(String id, String host, List<String> jobTypes, int concurrency, int running, String status) {
        jdbc.update("""
                INSERT INTO workers (id, host, job_types, concurrency, running_jobs, status, started_at, last_heartbeat)
                VALUES (?, ?, ?, ?, ?, ?, now(), now())
                ON CONFLICT (id) DO UPDATE SET running_jobs = EXCLUDED.running_jobs, status = EXCLUDED.status,
                                               last_heartbeat = now()
                """, id, host, String.join(",", jobTypes), concurrency, running, status);
    }

    private static String truncate(String s) {
        if (s == null) {
            return "unknown error";
        }
        return s.length() > 4000 ? s.substring(0, 4000) : s;
    }
}
