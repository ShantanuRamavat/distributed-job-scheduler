package com.jobscheduler.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobStoreIT {

    private static JdbcTemplate jdbc;
    private static JobStore store;
    private static final Duration LEASE = Duration.ofSeconds(30);

    @BeforeAll
    static void setUp() {
        jdbc = PostgresTestSupport.jdbc();
        store = PostgresTestSupport.store(jdbc);
    }

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE jobs, outbox, workers CASCADE");
    }

    private static NewJob job(String key) {
        ObjectNode payload = Json.MAPPER.createObjectNode().put("n", 1);
        return new NewJob("sleep", payload, Priority.NORMAL, 3, 60, null, key);
    }

    private String status(UUID id) {
        return jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id);
    }

    private void expireLease(UUID id) {
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = ?", id);
    }

    @Test
    void submitWritesJobAndOutboxRowTogether() {
        SubmitResult r = store.submit(job(null));
        assertThat(r.created()).isTrue();
        assertThat(status(r.jobId())).isEqualTo("QUEUED");
        assertThat(jdbc.queryForObject("SELECT topic FROM outbox WHERE job_id = ?", String.class, r.jobId()))
                .isEqualTo("jobs.normal");
    }

    @Test
    void sameIdempotencyKeyReturnsSameJob() {
        SubmitResult first = store.submit(job("key-1"));
        SubmitResult second = store.submit(job("key-1"));
        assertThat(second.created()).isFalse();
        assertThat(second.jobId()).isEqualTo(first.jobId());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox", Integer.class)).isEqualTo(1);
    }

    @Test
    void reusedKeyWithDifferentBodyIsRejected() {
        store.submit(job("key-2"));
        NewJob other = new NewJob("sleep", Json.MAPPER.createObjectNode().put("n", 2), Priority.NORMAL, 3, 60, null, "key-2");
        assertThatThrownBy(() -> store.submit(other)).isInstanceOf(IdempotencyConflictException.class);
    }

    @Test
    void concurrentSubmitsWithSameKeyCreateOneJob() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<Future<SubmitResult>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            futures.add(pool.submit(() -> store.submit(job("race-key"))));
        }
        UUID id = null;
        for (Future<SubmitResult> f : futures) {
            UUID got = f.get().jobId();
            if (id == null) id = got;
            assertThat(got).isEqualTo(id);
        }
        pool.shutdown();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isEqualTo(1);
    }

    @Test
    void twentyThreadsRaceToClaimExactlyOneWins() throws Exception {
        UUID id = store.submit(job(null)).jobId();
        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Optional<ClaimedJob>>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            String worker = "worker-" + i;
            futures.add(pool.submit(() -> {
                start.await();
                return store.claim(id, worker, LEASE);
            }));
        }
        start.countDown();
        int winners = 0;
        for (Future<Optional<ClaimedJob>> f : futures) {
            if (f.get().isPresent()) winners++;
        }
        pool.shutdown();
        assertThat(winners).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT attempts FROM jobs WHERE id = ?", Integer.class, id)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_attempts WHERE job_id = ?", Integer.class, id)).isEqualTo(1);
    }

    @Test
    void claimRespectsRunAfter() {
        NewJob later = new NewJob("sleep", Json.MAPPER.createObjectNode(), Priority.LOW, 3, 60,
                Instant.now().plusSeconds(3600), null);
        UUID id = store.submit(later).jobId();
        assertThat(store.claim(id, "w", LEASE)).isEmpty();
    }

    @Test
    void liveLeaseCannotBeStolen() {
        UUID id = store.submit(job(null)).jobId();
        assertThat(store.claim(id, "a", LEASE)).isPresent();
        assertThat(store.claim(id, "b", LEASE)).isEmpty();
    }

    @Test
    void zombieWorkerCannotOverwriteNewerAttempt() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob zombie = store.claim(id, "zombie", LEASE).orElseThrow();

        // The zombie pauses (GC, network partition); its lease expires and another worker claims.
        expireLease(id);
        ClaimedJob fresh = store.claim(id, "fresh", LEASE).orElseThrow();
        assertThat(fresh.fencingToken()).isGreaterThan(zombie.fencingToken());

        // The zombie wakes up and tries every kind of write. All are fenced off.
        assertThat(store.heartbeat(id, zombie.fencingToken(), LEASE)).isEqualTo(JobStore.HeartbeatResult.LOST);
        assertThat(store.complete(zombie, Json.MAPPER.createObjectNode().put("by", "zombie"),
                List.of(new SideEffect("ledger", Json.MAPPER.createObjectNode())))).isFalse();
        assertThat(store.fail(zombie, "boom", true, "FAILED")).isEqualTo(JobStore.FailOutcome.FENCED);
        assertThat(store.release(zombie, "shutdown")).isFalse();

        assertThat(store.complete(fresh, Json.MAPPER.createObjectNode().put("by", "fresh"),
                List.of(new SideEffect("ledger", Json.MAPPER.createObjectNode())))).isTrue();
        assertThat(jdbc.queryForObject("SELECT output->>'by' FROM job_results WHERE job_id = ?", String.class, id)).isEqualTo("fresh");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM side_effect_ledger WHERE job_id = ?", Integer.class, id)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT outcome FROM job_attempts WHERE job_id = ? AND worker_id = 'zombie'", String.class, id))
                .isEqualTo("LEASE_EXPIRED");
    }

    @Test
    void zombieIsFencedAfterReaperRequeue() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob zombie = store.claim(id, "zombie", LEASE).orElseThrow();
        expireLease(id);
        List<JobStore.RecoveredJob> recovered = store.recoverExpiredLeases(100);
        assertThat(recovered).extracting(JobStore.RecoveredJob::newStatus).containsExactly(JobStatus.QUEUED);
        assertThat(status(id)).isEqualTo("QUEUED");
        // Even before anyone re-claims, the old token is dead.
        assertThat(store.complete(zombie, Json.MAPPER.createObjectNode(), List.of())).isFalse();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_results", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox WHERE job_id = ?", Integer.class, id)).isEqualTo(2);
    }

    @Test
    void secondCompleteIsRejected() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob c = store.claim(id, "w", LEASE).orElseThrow();
        assertThat(store.complete(c, Json.MAPPER.createObjectNode(), List.of())).isTrue();
        assertThat(store.complete(c, Json.MAPPER.createObjectNode(), List.of())).isFalse();
        assertThat(status(id)).isEqualTo("SUCCEEDED");
    }

    @Test
    void retryableFailureSchedulesBackoffThenDeadLettersAfterMaxAttempts() {
        UUID id = store.submit(job(null)).jobId();   // max_attempts = 3
        for (int attempt = 1; attempt <= 3; attempt++) {
            jdbc.update("UPDATE jobs SET run_after = now() WHERE id = ?", id);
            ClaimedJob c = store.claim(id, "w", LEASE).orElseThrow();
            assertThat(c.attempt()).isEqualTo(attempt);
            JobStore.FailOutcome outcome = store.fail(c, "boom " + attempt, true, "FAILED");
            if (attempt < 3) {
                assertThat(outcome).isEqualTo(JobStore.FailOutcome.RETRY_SCHEDULED);
                assertThat(status(id)).isEqualTo("FAILED");
                assertThat(jdbc.queryForObject("SELECT run_after > now() FROM jobs WHERE id = ?", Boolean.class, id)).isTrue();
                assertThat(store.claim(id, "w", LEASE)).as("not due yet").isEmpty();
            } else {
                assertThat(outcome).isEqualTo(JobStore.FailOutcome.DEAD);
            }
        }
        assertThat(status(id)).isEqualTo("DEAD");
        assertThat(jdbc.queryForObject("SELECT last_error FROM jobs WHERE id = ?", String.class, id)).isEqualTo("boom 3");
        // One initial outbox row plus one delayed row per scheduled retry.
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox WHERE job_id = ?", Integer.class, id)).isEqualTo(3);
    }

    @Test
    void nonRetryableFailureGoesStraightToDead() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob c = store.claim(id, "w", LEASE).orElseThrow();
        assertThat(store.fail(c, "bad input", false, "FAILED")).isEqualTo(JobStore.FailOutcome.DEAD);
    }

    @Test
    void reaperDeadLettersWhenAttemptsAreSpent() {
        NewJob once = new NewJob("sleep", Json.MAPPER.createObjectNode(), Priority.HIGH, 1, 60, null, null);
        UUID id = store.submit(once).jobId();
        store.claim(id, "w", LEASE).orElseThrow();
        expireLease(id);
        assertThat(store.recoverExpiredLeases(100)).extracting(JobStore.RecoveredJob::newStatus).containsExactly(JobStatus.DEAD);
        assertThat(jdbc.queryForObject("SELECT last_error FROM jobs WHERE id = ?", String.class, id)).contains("lease expired");
    }

    @Test
    void replayResetsDeadJob() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob c = store.claim(id, "w", LEASE).orElseThrow();
        store.fail(c, "bad", false, "FAILED");
        assertThat(store.replay(id)).isEqualTo(JobStore.ReplayResult.REPLAYED);
        assertThat(status(id)).isEqualTo("QUEUED");
        assertThat(store.claim(id, "w", LEASE)).get().extracting(ClaimedJob::attempt).isEqualTo(1);
        assertThat(store.replay(id)).isEqualTo(JobStore.ReplayResult.NOT_DEAD);
        assertThat(store.replay(UUID.randomUUID())).isEqualTo(JobStore.ReplayResult.NOT_FOUND);
    }

    @Test
    void cancelQueuedAndRunning() {
        UUID queued = store.submit(job(null)).jobId();
        assertThat(store.cancel(queued)).isEqualTo(JobStore.CancelResult.CANCELLED);
        assertThat(store.claim(queued, "w", LEASE)).isEmpty();

        UUID running = store.submit(job(null)).jobId();
        ClaimedJob c = store.claim(running, "w", LEASE).orElseThrow();
        assertThat(store.cancel(running)).isEqualTo(JobStore.CancelResult.CANCEL_REQUESTED);
        assertThat(store.heartbeat(running, c.fencingToken(), LEASE)).isEqualTo(JobStore.HeartbeatResult.CANCEL_REQUESTED);
        assertThat(store.markCancelled(c)).isTrue();
        assertThat(status(running)).isEqualTo("CANCELLED");
        assertThat(store.cancel(running)).isEqualTo(JobStore.CancelResult.ALREADY_FINISHED);
    }

    @Test
    void releaseDoesNotChargeAnAttempt() {
        UUID id = store.submit(job(null)).jobId();
        ClaimedJob c = store.claim(id, "w", LEASE).orElseThrow();
        assertThat(store.release(c, "shutdown")).isTrue();
        assertThat(status(id)).isEqualTo("QUEUED");
        assertThat(jdbc.queryForObject("SELECT attempts FROM jobs WHERE id = ?", Integer.class, id)).isZero();
        assertThat(store.complete(c, Json.MAPPER.createObjectNode(), List.of())).isFalse();
    }

    @Test
    void staleQueuedJobIsRedispatchedOnce() {
        UUID id = store.submit(job(null)).jobId();
        jdbc.update("UPDATE outbox SET published_at = now()");
        jdbc.update("UPDATE jobs SET run_after = now() - interval '1 minute', updated_at = now() - interval '1 minute' WHERE id = ?", id);
        assertThat(store.redispatchStale(Duration.ofSeconds(30), 100)).isEqualTo(1);
        // A pending outbox row now exists, so it isn't dispatched again.
        assertThat(store.redispatchStale(Duration.ofSeconds(30), 100)).isZero();
    }
}
