package com.jobscheduler.api;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "scheduler.topic-partitions=1",
        "scheduler.lag-interval=1s"
})
class ApiIT {

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withStartupTimeout(java.time.Duration.ofMinutes(3));
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withStartupTimeout(java.time.Duration.ofMinutes(3));

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired TestRestTemplate http;
    @Autowired JdbcTemplate jdbc;

    private ResponseEntity<JsonNode> post(String path, String body, String idempotencyKey) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        if (idempotencyKey != null) h.set("Idempotency-Key", idempotencyKey);
        return http.exchange(path, HttpMethod.POST, new HttpEntity<>(body, h), JsonNode.class);
    }

    @Test
    void idempotentSubmit() {
        String body = "{\"type\":\"sleep\",\"payload\":{\"durationMs\":5},\"priority\":\"HIGH\"}";
        ResponseEntity<JsonNode> first = post("/jobs", body, "submit-1");
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(first.getHeaders().getLocation()).isNotNull();
        assertThat(first.getBody().get("status").asText()).isEqualTo("QUEUED");

        ResponseEntity<JsonNode> again = post("/jobs", body, "submit-1");
        assertThat(again.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(again.getHeaders().getFirst("Idempotent-Replayed")).isEqualTo("true");
        assertThat(again.getBody().get("id")).isEqualTo(first.getBody().get("id"));

        ResponseEntity<JsonNode> reused = post("/jobs", body.replace("5", "6"), "submit-1");
        assertThat(reused.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(reused.getHeaders().getContentType().toString()).contains("application/problem+json");
        assertThat(reused.getBody().get("existingJobId")).isEqualTo(first.getBody().get("id"));
    }

    @Test
    void validationErrorsAreProblemDetails() {
        ResponseEntity<JsonNode> r = post("/jobs", "{\"type\":\"Bad Type!\",\"maxAttempts\":0}", null);
        assertThat(r.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(r.getHeaders().getContentType().toString()).contains("application/problem+json");
        assertThat(r.getBody().get("errors").has("type")).isTrue();
        assertThat(r.getBody().get("errors").has("maxAttempts")).isTrue();
    }

    @Test
    void unknownJobIs404Problem() {
        ResponseEntity<JsonNode> r = http.getForEntity("/jobs/" + UUID.randomUUID(), JsonNode.class);
        assertThat(r.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(r.getBody().get("title").asText()).isEqualTo("Not found");
        assertThat(http.getForEntity("/jobs/not-a-uuid", JsonNode.class).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void outboxRelayPublishesToPriorityTopic() {
        String id = post("/jobs", "{\"type\":\"sleep\",\"priority\":\"LOW\"}", null).getBody().get("id").asText();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of("jobs.low"));
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofMillis(500))) {
                    if (rec.value().equals(id)) return true;
                }
                return false;
            });
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> jdbc.queryForObject(
                "SELECT bool_and(published_at IS NOT NULL) FROM outbox WHERE job_id = ?::uuid", Boolean.class, id));
    }

    @Test
    void listFilterDetailCancelAndReplay() {
        String id = post("/jobs", "{\"type\":\"listing-test\",\"delaySeconds\":3600}", null).getBody().get("id").asText();

        JsonNode page = http.getForObject("/jobs?type=listing-test&status=QUEUED&size=5", JsonNode.class);
        assertThat(page.get("totalElements").asInt()).isEqualTo(1);
        assertThat(page.get("content").get(0).get("id").asText()).isEqualTo(id);

        JsonNode detail = http.getForObject("/jobs/" + id, JsonNode.class);
        assertThat(detail.get("job").get("type").asText()).isEqualTo("listing-test");
        assertThat(detail.get("attempts").isArray()).isTrue();

        assertThat(post("/jobs/" + id + "/cancel", "", null).getBody().get("result").asText()).isEqualTo("CANCELLED");
        assertThat(post("/jobs/" + id + "/cancel", "", null).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(post("/dlq/" + id + "/replay", "", null).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Dead-letter it directly, then replay through the API.
        jdbc.update("UPDATE jobs SET status = 'DEAD', attempts = 5, cancel_requested = FALSE, last_error = 'x' WHERE id = ?::uuid", id);
        assertThat(http.getForObject("/dlq", JsonNode.class).get("totalElements").asInt()).isGreaterThanOrEqualTo(1);
        assertThat(post("/dlq/" + id + "/replay", "", null).getBody().get("result").asText()).isEqualTo("REPLAYED");
        JsonNode after = http.getForObject("/jobs/" + id, JsonNode.class).get("job");
        assertThat(after.get("status").asText()).isEqualTo("QUEUED");
        assertThat(after.get("attempts").asInt()).isZero();
    }

    @Test
    void statsWorkersOpenApiAndMetrics() {
        JsonNode stats = http.getForObject("/stats", JsonNode.class);
        assertThat(stats.get("counts").has("QUEUED")).isTrue();
        assertThat(stats.get("throughput").size()).isEqualTo(30);
        assertThat(http.getForEntity("/workers", JsonNode.class).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(http.getForEntity("/v3/api-docs", JsonNode.class).getBody().get("paths").has("/jobs")).isTrue();
        String prom = http.getForObject("/actuator/prometheus", String.class);
        assertThat(prom).contains("scheduler_queue_depth", "scheduler_dlq_size", "scheduler_reaper_recoveries_total");
    }
}
