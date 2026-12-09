package com.jobscheduler.core;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Publishes committed outbox rows to Kafka and marks them published. Rows are locked with
 * SKIP LOCKED, so several relays can run side by side. If Kafka is down the transaction rolls
 * back and the rows are retried on the next tick: delivery is at-least-once, and claim is
 * idempotent, so a duplicate message is harmless.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final Counter published;
    private final Counter failures;

    public OutboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.published = Counter.builder("scheduler.outbox.published").description("Outbox rows published to Kafka").register(registry);
        this.failures = Counter.builder("scheduler.outbox.failures").description("Failed outbox publish batches").register(registry);
    }

    /** Publishes up to {@code limit} due rows. Returns how many were published. */
    public int publishBatch(int limit) {
        try {
            Integer n = tx.execute(status -> {
                List<Map<String, Object>> rows = jdbc.queryForList("""
                        SELECT id, job_id, topic FROM outbox
                         WHERE published_at IS NULL AND available_at <= now()
                         ORDER BY available_at, id
                         LIMIT ?
                           FOR UPDATE SKIP LOCKED
                        """, limit);
                if (rows.isEmpty()) {
                    return 0;
                }
                List<CompletableFuture<?>> sends = new ArrayList<>(rows.size());
                Long[] ids = new Long[rows.size()];
                for (int i = 0; i < rows.size(); i++) {
                    Map<String, Object> row = rows.get(i);
                    String jobId = ((UUID) row.get("job_id")).toString();
                    sends.add(kafka.send((String) row.get("topic"), jobId, jobId));
                    ids[i] = ((Number) row.get("id")).longValue();
                }
                try {
                    CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(15, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException("Kafka publish failed", e);
                }
                jdbc.update(con -> {
                    var ps = con.prepareStatement("UPDATE outbox SET published_at = now() WHERE id = ANY (?)");
                    ps.setArray(1, con.createArrayOf("bigint", ids));
                    return ps;
                });
                return rows.size();
            });
            int count = n == null ? 0 : n;
            published.increment(count);
            return count;
        } catch (RuntimeException e) {
            failures.increment();
            log.warn("Outbox publish failed, will retry: {}", e.getMessage());
            return 0;
        }
    }
}
