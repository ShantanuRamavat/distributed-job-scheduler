package com.jobscheduler.worker.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.Json;
import com.jobscheduler.worker.WorkerProperties;
import com.jobscheduler.worker.handler.JobHandler;
import com.jobscheduler.worker.handler.NonRetryableJobException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Runs claimed jobs on a bounded pool and keeps their leases alive.
 *
 * <p>A single heartbeat thread extends every held lease every few seconds. If the database says
 * the lease is gone (another attempt owns the job), or heartbeats have failed for longer than the
 * lease itself, the job is stopped and nothing is written: the worker fences itself. The same loop
 * enforces per-job timeouts and picks up cancel requests.
 */
@Component
public class JobRunner implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobRunner.class);

    /** Why a running handler was interrupted. */
    enum StopReason { CANCELLED, TIMED_OUT, LEASE_LOST, SHUTDOWN }

    static final class InFlight {
        final ClaimedJob job;
        final JobContext context;
        final Instant startedAt = Instant.now();
        volatile Instant lastHeartbeat = Instant.now();
        volatile Thread thread;
        volatile StopReason stopReason;

        InFlight(ClaimedJob job) {
            this.job = job;
            this.context = new JobContext(job);
        }
    }

    private final JobStore store;
    private final WorkerProperties props;
    private final WorkerIdentity identity;
    private final Map<String, JobHandler> handlers;
    private final MeterRegistry registry;
    private final Map<java.util.UUID, InFlight> inFlight = new ConcurrentHashMap<>();
    private final ThreadPoolExecutor executor;
    private final ScheduledExecutorService heartbeats;
    private final Counter retries;
    private volatile boolean running;

    public JobRunner(JobStore store, WorkerProperties props, WorkerIdentity identity, List<JobHandler> handlers,
                     MeterRegistry registry) {
        this.store = store;
        this.props = props;
        this.identity = identity;
        this.handlers = handlers.stream().collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.registry = registry;
        AtomicInteger n = new AtomicInteger();
        this.executor = new ThreadPoolExecutor(props.concurrency(), props.concurrency(), 0, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), r -> {
            Thread t = new Thread(r, "job-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        this.heartbeats = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-heartbeat");
            t.setDaemon(true);
            return t;
        });
        this.retries = Counter.builder("scheduler.jobs.retries").description("Attempts that failed and were scheduled for retry").register(registry);
        Gauge.builder("scheduler.worker.inflight", inFlight, Map::size).description("Jobs held by this worker").register(registry);
        Gauge.builder("scheduler.worker.capacity", props, WorkerProperties::concurrency).register(registry);
    }

    public List<String> jobTypes() {
        return handlers.keySet().stream().sorted().toList();
    }

    public boolean hasHandler(String type) {
        return handlers.containsKey(type);
    }

    public int inFlightCount() {
        return inFlight.size();
    }

    /** Free slots right now. The poller only fetches when this is positive. */
    public int available() {
        return props.concurrency() - inFlight.size();
    }

    public void submit(ClaimedJob job) {
        InFlight f = new InFlight(job);
        inFlight.put(job.id(), f);
        executor.execute(() -> execute(f));
    }

    private void execute(InFlight f) {
        f.thread = Thread.currentThread();
        ClaimedJob job = f.job;
        MDC.put("jobId", job.id().toString());
        MDC.put("attempt", String.valueOf(job.attempt()));
        Timer.Sample sample = Timer.start(registry);
        String outcome;
        try {
            if (f.stopReason != null) {
                outcome = onStopped(f);
            } else {
                JobHandler handler = handlers.get(job.type());
                if (handler == null) {
                    throw new NonRetryableJobException("No handler registered for job type '" + job.type() + "'");
                }
                log.info("Starting {} job (attempt {}/{}, token {})", job.type(), job.attempt(), job.maxAttempts(), job.fencingToken());
                JsonNode output = handler.handle(f.context);
                if (f.stopReason != null) {
                    outcome = onStopped(f);
                } else if (store.complete(job, output == null ? Json.MAPPER.createObjectNode() : output, f.context.sideEffects())) {
                    outcome = "succeeded";
                    log.info("Job succeeded in {} ms", Duration.between(f.startedAt, Instant.now()).toMillis());
                } else {
                    outcome = "fenced";
                    log.warn("Result rejected: fencing token {} is stale, another attempt owns the job", job.fencingToken());
                }
            }
        } catch (Throwable t) {
            if (f.stopReason != null) {
                outcome = onStopped(f);
            } else {
                outcome = onFailure(f, t);
            }
        } finally {
            inFlight.remove(job.id());
            // Detach under the lock stop() takes: a stop() that comes later (e.g. a slow heartbeat
            // for this job returning LOST after it completed) must not interrupt whatever job this
            // pool thread runs next. An interrupt delivered before this point is cleared below.
            synchronized (f) {
                f.thread = null;
            }
            Thread.interrupted();
            MDC.clear();
        }
        sample.stop(Timer.builder("scheduler.job.duration")
                .description("Wall time of one attempt")
                .tag("type", job.type()).tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(registry));
        Counter.builder("scheduler.jobs.completed").description("Finished attempts by outcome")
                .tag("type", job.type()).tag("outcome", outcome).register(registry).increment();
    }

    private String onFailure(InFlight f, Throwable t) {
        boolean retryable = !(t instanceof NonRetryableJobException);
        String message = t.getClass().getSimpleName() + ": " + t.getMessage();
        return switch (store.fail(f.job, message, retryable, "FAILED")) {
            case RETRY_SCHEDULED -> {
                retries.increment();
                log.warn("Attempt failed, retry scheduled: {}", message);
                yield "retry";
            }
            case DEAD -> {
                Counter.builder("scheduler.jobs.dead_lettered").tag("source", "worker").register(registry).increment();
                log.error("Job dead-lettered: {}", message);
                yield "dead";
            }
            case FENCED -> {
                log.warn("Failure not recorded: fencing token {} is stale", f.job.fencingToken());
                yield "fenced";
            }
        };
    }

    private String onStopped(InFlight f) {
        return switch (f.stopReason) {
            case CANCELLED -> {
                store.markCancelled(f.job);
                log.info("Job cancelled");
                yield "cancelled";
            }
            case TIMED_OUT -> {
                var r = store.fail(f.job, "timed out after " + f.job.timeoutSeconds() + "s", true, "TIMED_OUT");
                log.warn("Job timed out -> {}", r);
                yield "timed_out";
            }
            case LEASE_LOST -> {
                log.warn("Lease lost; stopped without writing");
                yield "lease_lost";
            }
            case SHUTDOWN -> {
                store.release(f.job, "worker " + identity.id() + " shut down");
                log.info("Released job back to the queue on shutdown");
                yield "released";
            }
        };
    }

    void stop(InFlight f, StopReason reason) {
        synchronized (f) {
            if (f.stopReason != null) {
                return;
            }
            f.stopReason = reason;
            f.context.requestStop();
            Thread t = f.thread;
            if (t != null) {
                t.interrupt();
            }
        }
    }

    void heartbeatAll() {
        Instant now = Instant.now();
        for (InFlight f : inFlight.values()) {
            if (f.stopReason != null) {
                continue;
            }
            if (Duration.between(f.startedAt, now).getSeconds() >= f.job.timeoutSeconds()) {
                stop(f, StopReason.TIMED_OUT);
                continue;
            }
            try {
                switch (store.heartbeat(f.job.id(), f.job.fencingToken(), props.lease())) {
                    case OK -> f.lastHeartbeat = now;
                    case CANCEL_REQUESTED -> {
                        f.lastHeartbeat = now;
                        stop(f, StopReason.CANCELLED);
                    }
                    case LOST -> stop(f, StopReason.LEASE_LOST);
                }
            } catch (RuntimeException e) {
                // Can't reach the database. Once our lease must have expired, assume we lost it.
                if (Duration.between(f.lastHeartbeat, now).compareTo(props.lease()) > 0) {
                    log.warn("Heartbeats failing for longer than the lease; stopping job {}", f.job.id());
                    stop(f, StopReason.LEASE_LOST);
                }
            }
        }
    }

    @Override
    public void start() {
        long ms = props.heartbeatInterval().toMillis();
        heartbeats.scheduleWithFixedDelay(() -> {
            try {
                heartbeatAll();
            } catch (Throwable t) {
                log.error("Heartbeat loop error", t);
            }
        }, ms, ms, TimeUnit.MILLISECONDS);
        running = true;
    }

    /** Graceful shutdown: let jobs finish within the grace period, then release the rest. */
    @Override
    public void stop() {
        log.info("Draining {} in-flight jobs (grace {})", inFlight.size(), props.shutdownGrace());
        executor.shutdown();
        try {
            if (!executor.awaitTermination(props.shutdownGrace().toMillis(), TimeUnit.MILLISECONDS)) {
                inFlight.values().forEach(f -> stop(f, StopReason.SHUTDOWN));
                executor.awaitTermination(10, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        heartbeats.shutdownNow();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Stops after the poller (higher phase stops first). */
    @Override
    public int getPhase() {
        return 0;
    }
}
