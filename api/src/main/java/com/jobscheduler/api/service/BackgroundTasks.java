package com.jobscheduler.api.service;

import com.jobscheduler.api.config.SchedulerProperties;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.OutboxRelay;
import com.jobscheduler.core.Reaper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Runs the outbox relay and the reaper inside the API process. Both lock rows with
 * SKIP LOCKED, so running several API replicas is safe without leader election.
 */
@Component
public class BackgroundTasks {

    private static final Logger log = LoggerFactory.getLogger(BackgroundTasks.class);

    private final OutboxRelay relay;
    private final Reaper reaper;
    private final JobStore store;
    private final SchedulerProperties props;

    public BackgroundTasks(OutboxRelay relay, Reaper reaper, JobStore store, SchedulerProperties props) {
        this.relay = relay;
        this.reaper = reaper;
        this.store = store;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${scheduler.relay-interval:200ms}")
    public void relay() {
        if (!props.relayEnabled()) {
            return;
        }
        // Drain in batches so a burst of submits doesn't wait a tick per batch.
        int n;
        int rounds = 0;
        do {
            n = relay.publishBatch(props.relayBatchSize());
        } while (n == props.relayBatchSize() && ++rounds < 20);
    }

    @Scheduled(fixedDelayString = "${scheduler.reaper-interval:2s}", initialDelayString = "5s")
    public void reap() {
        if (!props.reaperEnabled()) {
            return;
        }
        try {
            reaper.runOnce();
        } catch (RuntimeException e) {
            log.warn("Reaper run failed: {}", e.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "5m", initialDelayString = "1m")
    public void purgeOutbox() {
        int n = store.purgePublishedOutbox(props.outboxRetention());
        if (n > 0) {
            log.info("Purged {} published outbox rows", n);
        }
    }
}
