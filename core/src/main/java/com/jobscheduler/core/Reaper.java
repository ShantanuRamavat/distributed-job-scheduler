package com.jobscheduler.core;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Duration;
import java.util.List;

/** Takes back jobs from dead workers and re-dispatches jobs whose delivery was lost. */
public class Reaper {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final JobStore store;
    private final Duration redispatchAfter;
    private final Duration workerTimeout;
    private final Counter recoveries;
    private final Counter deadLettered;
    private final Counter redispatched;

    public Reaper(JobStore store, Duration redispatchAfter, Duration workerTimeout, MeterRegistry registry) {
        this.store = store;
        this.redispatchAfter = redispatchAfter;
        this.workerTimeout = workerTimeout;
        this.recoveries = Counter.builder("scheduler.reaper.recoveries").description("Expired leases taken back by the reaper").register(registry);
        this.deadLettered = Counter.builder("scheduler.jobs.dead_lettered").tag("source", "reaper").description("Jobs moved to the dead-letter queue").register(registry);
        this.redispatched = Counter.builder("scheduler.reaper.redispatched").description("Stale queued jobs re-published").register(registry);
    }

    public void runOnce() {
        List<JobStore.RecoveredJob> recovered;
        do {
            recovered = store.recoverExpiredLeases(500);
            for (JobStore.RecoveredJob r : recovered) {
                MDC.put("jobId", r.jobId().toString());
                try {
                    log.info("Reaped expired lease from worker {} (token {}) -> {}", r.previousOwner(), r.previousToken(), r.newStatus());
                } finally {
                    MDC.remove("jobId");
                }
                recoveries.increment();
                if (r.newStatus() == JobStatus.DEAD) {
                    deadLettered.increment();
                }
            }
        } while (recovered.size() == 500);

        int n = store.redispatchStale(redispatchAfter, 1000);
        if (n > 0) {
            redispatched.increment(n);
            log.info("Re-dispatched {} stale waiting jobs", n);
        }
        int lost = store.markLostWorkers(workerTimeout);
        if (lost > 0) {
            log.info("Marked {} workers LOST", lost);
        }
    }
}
