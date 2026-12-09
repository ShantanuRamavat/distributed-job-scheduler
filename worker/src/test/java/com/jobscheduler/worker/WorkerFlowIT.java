package com.jobscheduler.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.Json;
import com.jobscheduler.core.NewJob;
import com.jobscheduler.core.OutboxRelay;
import com.jobscheduler.core.Priority;
import com.jobscheduler.core.Reaper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Full path against real PostgreSQL and Kafka: submit -> outbox relay -> Kafka -> worker claim ->
 * handler -> fenced result. The relay and reaper normally live in the API; here the test runs them.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.flyway.enabled=true",
        "worker.concurrency=4",
        "worker.lease=3s",
        "worker.heartbeat-interval=500ms",
        "worker.shutdown-grace=2s",
        "worker.backoff-base=100ms",
        "worker.backoff-cap=500ms",
        "spring.kafka.consumer.properties.session.timeout.ms=6000",
        "spring.kafka.consumer.properties.heartbeat.interval.ms=1000"
})
class WorkerFlowIT {

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withStartupTimeout(java.time.Duration.ofMinutes(3));
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withStartupTimeout(java.time.Duration.ofMinutes(3));

    static {
        POSTGRES.start();
        KAFKA.start();
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(Arrays.stream(Priority.values()).map(p -> new NewTopic(p.topic(), 3, (short) 1)).toList())
                    .all().get(2, TimeUnit.MINUTES); // a freshly started broker can be slow on loaded CI hosts
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    static ScheduledExecutorService background;
    static final AtomicBoolean relayEnabled = new AtomicBoolean(true);

    @Autowired JobStore store;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;

    @BeforeEach
    void startBackground() {
        relayEnabled.set(true);
        if (background != null) {
            return;
        }
        KafkaTemplate<String, String> kafka = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)));
        OutboxRelay relay = new OutboxRelay(jdbc, tx, kafka, new SimpleMeterRegistry());
        Reaper reaper = new Reaper(store, Duration.ofSeconds(5), Duration.ofSeconds(10), new SimpleMeterRegistry());
        background = Executors.newScheduledThreadPool(2);
        background.scheduleWithFixedDelay(() -> {
            if (relayEnabled.get()) relay.publishBatch(100);
        }, 0, 100, TimeUnit.MILLISECONDS);
        background.scheduleWithFixedDelay(reaper::runOnce, 0, 500, TimeUnit.MILLISECONDS);
    }

    @AfterAll
    static void stopBackground() {
        if (background != null) background.shutdownNow();
    }

    private UUID submit(String type, String payload, Priority priority, int maxAttempts, int timeoutSeconds) {
        return store.submit(new NewJob(type, Json.read(payload), priority, maxAttempts, timeoutSeconds, null, null)).jobId();
    }

    private String status(UUID id) {
        return jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, id);
    }

    @Test
    void jobRunsToSuccessWithExactlyOneResultAndLedgerRow() {
        UUID id = submit("sleep", "{\"durationMs\": 50}", Priority.NORMAL, 3, 30);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("SUCCEEDED"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_results WHERE job_id = ?", Integer.class, id)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM side_effect_ledger WHERE job_id = ?", Integer.class, id)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT outcome FROM job_attempts WHERE job_id = ?", String.class, id)).isEqualTo("SUCCEEDED");
    }

    @Test
    void failingJobIsRetriedWithBackoffUntilItSucceeds() {
        UUID id = submit("sleep", "{\"durationMs\": 10, \"failUntilAttempt\": 3}", Priority.HIGH, 5, 30);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("SUCCEEDED"));
        assertThat(jdbc.queryForList("SELECT outcome FROM job_attempts WHERE job_id = ? ORDER BY attempt", String.class, id))
                .containsExactly("FAILED", "FAILED", "SUCCEEDED");
    }

    @Test
    void exhaustedRetriesGoToDeadLetterWithLastError() {
        UUID id = submit("sleep", "{\"durationMs\": 10, \"failUntilAttempt\": 99}", Priority.LOW, 2, 30);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("DEAD"));
        assertThat(jdbc.queryForObject("SELECT last_error FROM jobs WHERE id = ?", String.class, id)).contains("planned failure on attempt 2");
    }

    @Test
    void reaperRecoversJobFromCrashedWorker() {
        relayEnabled.set(false);
        UUID id = submit("sleep", "{\"durationMs\": 10}", Priority.NORMAL, 3, 30);
        // A worker that claims the job and then dies without a single heartbeat.
        ClaimedJob ghost = store.claim(id, "ghost-worker", Duration.ofSeconds(1)).orElseThrow();
        relayEnabled.set(true);

        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("SUCCEEDED"));
        assertThat(jdbc.queryForList("SELECT outcome FROM job_attempts WHERE job_id = ? ORDER BY attempt", String.class, id))
                .containsExactly("LEASE_EXPIRED", "SUCCEEDED");
        // The ghost wakes up: its result is rejected.
        assertThat(store.complete(ghost, Json.MAPPER.createObjectNode(), java.util.List.of())).isFalse();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_results WHERE job_id = ?", Integer.class, id)).isEqualTo(1);
    }

    @Test
    void runningJobCanBeCancelled() {
        UUID id = submit("sleep", "{\"durationMs\": 60000}", Priority.HIGH, 3, 300);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("RUNNING"));
        assertThat(store.cancel(id)).isEqualTo(JobStore.CancelResult.CANCEL_REQUESTED);
        await().atMost(Duration.ofSeconds(10)).until(() -> status(id).equals("CANCELLED"));
        assertThat(jdbc.queryForObject("SELECT outcome FROM job_attempts WHERE job_id = ?", String.class, id)).isEqualTo("CANCELLED");
    }

    @Test
    void perJobTimeoutStopsTheHandler() {
        UUID id = submit("sleep", "{\"durationMs\": 60000}", Priority.NORMAL, 1, 1);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("DEAD"));
        assertThat(jdbc.queryForObject("SELECT outcome FROM job_attempts WHERE job_id = ?", String.class, id)).isEqualTo("TIMED_OUT");
    }

    @Test
    void unknownJobTypeIsDeadLettered() {
        UUID id = submit("no-such-type", "{}", Priority.NORMAL, 3, 30);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("DEAD"));
        assertThat(jdbc.queryForObject("SELECT last_error FROM jobs WHERE id = ?", String.class, id)).contains("No handler");
    }

    @Test
    void cpuHandlerProducesResult() {
        UUID id = submit("image-resize", "{\"width\": 1024, \"height\": 1024, \"targetWidth\": 128, \"targetHeight\": 128}", Priority.NORMAL, 3, 60);
        await().atMost(Duration.ofSeconds(60)).until(() -> status(id).equals("SUCCEEDED"));
        JsonNode out = Json.read(jdbc.queryForObject("SELECT output::text FROM job_results WHERE job_id = ?", String.class, id));
        assertThat(out.get("width").asInt()).isEqualTo(128);
    }

    @Test
    void workerRegistersItself() {
        await().atMost(Duration.ofSeconds(10)).until(() ->
                jdbc.queryForObject("SELECT count(*) FROM workers WHERE status = 'UP'", Integer.class) >= 1);
        assertThat(jdbc.queryForObject("SELECT job_types FROM workers WHERE status = 'UP' LIMIT 1", String.class))
                .contains("sleep", "image-resize", "ml-eval");
    }
}
