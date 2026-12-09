package com.jobscheduler.worker.runtime;

import com.jobscheduler.core.JobStore;
import com.jobscheduler.worker.WorkerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Keeps this worker's row in the workers table fresh, for the dashboard and the reaper. */
@Component
public class WorkerRegistry implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistry.class);

    private final JobStore store;
    private final WorkerIdentity identity;
    private final JobRunner runner;
    private final WorkerProperties props;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "worker-registry");
        t.setDaemon(true);
        return t;
    });
    private volatile String status = "UP";
    private volatile boolean running;

    public WorkerRegistry(JobStore store, WorkerIdentity identity, JobRunner runner, WorkerProperties props) {
        this.store = store;
        this.identity = identity;
        this.runner = runner;
        this.props = props;
    }

    private void beat() {
        try {
            store.upsertWorker(identity.id(), identity.host(), runner.jobTypes(), props.concurrency(),
                    runner.inFlightCount(), status);
        } catch (RuntimeException e) {
            log.warn("Worker heartbeat failed: {}", e.getMessage());
        }
    }

    @Override
    public void start() {
        beat();
        long ms = props.heartbeatInterval().toMillis();
        timer.scheduleWithFixedDelay(this::beat, ms, ms, TimeUnit.MILLISECONDS);
        running = true;
        log.info("Worker {} up: concurrency={}, handlers={}", identity.id(), props.concurrency(), runner.jobTypes());
    }

    @Override
    public void stop() {
        timer.shutdownNow();
        status = "STOPPED";
        beat();
        running = false;
    }

    public void draining() {
        status = "DRAINING";
        beat();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Started first, stopped last. */
    @Override
    public int getPhase() {
        return -100;
    }
}
