package com.jobscheduler.worker.runtime;

import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.Priority;
import com.jobscheduler.worker.WorkerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Pulls job ids from the three priority topics and claims them in PostgreSQL.
 *
 * <p>One consumer per priority topic, each in its own consumer group, so partitions spread across
 * all running workers. The loop only fetches when the runner has a free slot, and picks which topic
 * to try first with a weighted round-robin (HIGH 6 : NORMAL 3 : LOW 1 by default), falling back to
 * the others when that topic is empty. Paused consumers are still polled so they stay in the group.
 *
 * <p>Offsets are committed after the claim. A message whose claim fails (already running, finished,
 * not yet due) is simply skipped: Kafka is only a hint, the database decides.
 */
@Component
public class KafkaJobPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KafkaJobPoller.class);

    private final KafkaProperties kafkaProperties;
    private final JobStore store;
    private final JobRunner runner;
    private final WorkerRegistry registry;
    private final WorkerIdentity identity;
    private final WorkerProperties props;
    private final PrioritySchedule schedule;
    private final Counter claimsWon;
    private final Counter claimsMissed;
    private final Map<Priority, Counter> received = new EnumMap<>(Priority.class);
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean running;
    private volatile Map<Priority, Consumer<String, String>> consumers;
    private Thread thread;

    public KafkaJobPoller(KafkaProperties kafkaProperties, JobStore store, JobRunner runner, WorkerRegistry registry,
                          WorkerIdentity identity, WorkerProperties props, MeterRegistry meters) {
        this.kafkaProperties = kafkaProperties;
        this.store = store;
        this.runner = runner;
        this.registry = registry;
        this.identity = identity;
        this.props = props;
        this.schedule = new PrioritySchedule(props.weightHigh(), props.weightNormal(), props.weightLow());
        this.claimsWon = Counter.builder("scheduler.claims").tag("result", "won").register(meters);
        this.claimsMissed = Counter.builder("scheduler.claims").tag("result", "missed")
                .description("Messages whose job was not claimable (duplicate delivery, already done, not due)").register(meters);
        for (Priority p : Priority.values()) {
            received.put(p, Counter.builder("scheduler.messages.received").tag("topic", p.topic()).register(meters));
        }
    }

    private Consumer<String, String> createConsumer(Priority p) {
        Map<String, Object> config = kafkaProperties.buildConsumerProperties(null);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, p.consumerGroup());
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, identity.id() + "-" + p.name().toLowerCase());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(config,
                new org.apache.kafka.common.serialization.StringDeserializer(),
                new org.apache.kafka.common.serialization.StringDeserializer()).createConsumer();
        consumer.subscribe(List.of(p.topic()));
        return consumer;
    }

    private void loop() {
        try {
            while (running) {
                try {
                    consume();
                } catch (Throwable t) {
                    if (running) {
                        log.error("Poller crashed; restarting in 2s", t);
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            }
        } finally {
            stopped.countDown();
        }
    }

    private void consume() {
        Map<Priority, Consumer<String, String>> cs = new EnumMap<>(Priority.class);
        try {
            for (Priority p : Priority.values()) {
                cs.put(p, createConsumer(p));
            }
            consumers = cs;
            while (running) {
                boolean capacity = runner.available() > 0;
                Priority first = schedule.next();
                boolean fetched = false;
                for (Priority p : PrioritySchedule.pollOrder(first)) {
                    Consumer<String, String> c = cs.get(p);
                    boolean want = running && capacity && !fetched;
                    if (want) {
                        if (!c.paused().isEmpty()) {
                            c.resume(c.paused());
                        }
                    } else {
                        c.pause(c.assignment());
                    }
                    ConsumerRecords<String, String> records = c.poll(Duration.ofMillis(want && p == first ? 100 : 10));
                    // Only a won claim uses up this turn. Duplicate or stale messages (already done,
                    // already running) are skipped, so a backlog of them can't starve lower topics.
                    if (!records.isEmpty() && handle(p, c, records) > 0) {
                        fetched = true;
                    }
                }
                if (!capacity) {
                    Thread.sleep(50);
                }
            }
        } catch (WakeupException | InterruptedException e) {
            running = false; // shutting down
        } finally {
            cs.values().forEach(c -> {
                try {
                    c.close(Duration.ofSeconds(5));
                } catch (Exception ignored) {
                    // best effort
                }
            });
        }
    }

    /** Claims what it can; returns how many jobs were claimed. */
    private int handle(Priority p, Consumer<String, String> consumer, ConsumerRecords<String, String> records)
            throws InterruptedException {
        int won = 0;
        for (ConsumerRecord<String, String> record : records) {
            received.get(p).increment();
            UUID jobId;
            try {
                jobId = UUID.fromString(record.value());
            } catch (IllegalArgumentException e) {
                log.warn("Skipping malformed message on {}: {}", p.topic(), record.value());
                continue;
            }
            try {
                Optional<ClaimedJob> claimed = store.claim(jobId, identity.id(), props.lease());
                if (claimed.isPresent()) {
                    claimsWon.increment();
                    runner.submit(claimed.get());
                    won++;
                } else {
                    claimsMissed.increment();
                }
            } catch (RuntimeException e) {
                // Database unavailable: rewind so this message is retried, and back off.
                log.warn("Claim failed for {}: {}; will retry", jobId, e.getMessage());
                consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
                Thread.sleep(1000);
                return won;
            }
        }
        try {
            consumer.commitSync(Duration.ofSeconds(5));
        } catch (RuntimeException e) {
            // A rebalance or broker blip: the message may be delivered again, and claim will reject it.
            log.debug("Offset commit failed: {}", e.getMessage());
        }
        return won;
    }

    @Override
    public void start() {
        if (!props.consumerEnabled()) {
            return;
        }
        running = true;
        thread = new Thread(this::loop, "kafka-poller");
        thread.start();
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        log.info("Stopping Kafka poller");
        registry.draining();
        running = false;
        try {
            if (!stopped.await(10, TimeUnit.SECONDS)) {
                Map<Priority, Consumer<String, String>> cs = consumers;
                if (cs != null) {
                    cs.values().forEach(Consumer::wakeup);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Stops before the runner, so no new jobs arrive while draining. */
    @Override
    public int getPhase() {
        return 100;
    }
}
