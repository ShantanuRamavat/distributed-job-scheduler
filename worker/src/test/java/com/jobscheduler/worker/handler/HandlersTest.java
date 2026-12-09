package com.jobscheduler.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.Json;
import com.jobscheduler.core.Priority;
import com.jobscheduler.worker.runtime.JobContext;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandlersTest {

    private static JobContext ctx(String json, int attempt) {
        return new JobContext(new ClaimedJob(UUID.randomUUID(), "t", Json.read(json), Priority.NORMAL,
                attempt, 5, attempt, 60, "test-worker"));
    }

    @Test
    void imageResizeIsDeterministic() {
        ImageResizeHandler h = new ImageResizeHandler();
        String payload = "{\"width\":512,\"height\":384,\"targetWidth\":64,\"targetHeight\":48,\"seed\":7}";
        JsonNode a = h.handle(ctx(payload, 1));
        JsonNode b = h.handle(ctx(payload, 2));
        assertThat(a.get("width").asInt()).isEqualTo(64);
        assertThat(a.get("height").asInt()).isEqualTo(48);
        assertThat(a.get("passes").asInt()).isEqualTo(3);
        assertThat(a.get("crc32")).isEqualTo(b.get("crc32"));
        assertThat(h.handle(ctx(payload.replace("\"seed\":7", "\"seed\":8"), 1)).get("crc32")).isNotEqualTo(a.get("crc32"));
    }

    @Test
    void imageResizeRejectsBadDimensions() {
        assertThatThrownBy(() -> new ImageResizeHandler().handle(ctx("{\"width\":10,\"height\":10,\"targetWidth\":20,\"targetHeight\":5}", 1)))
                .isInstanceOf(NonRetryableJobException.class);
    }

    @Test
    void sleepHandlerFailsUntilAttemptAndRecordsLedger() throws Exception {
        SleepFailHandler h = new SleepFailHandler();
        String payload = "{\"durationMs\":1,\"failUntilAttempt\":3}";
        assertThatThrownBy(() -> h.handle(ctx(payload, 2))).isInstanceOf(IllegalStateException.class);
        JobContext ok = ctx(payload, 3);
        assertThat(h.handle(ok).get("attempt").asInt()).isEqualTo(3);
        assertThat(ok.sideEffects()).hasSize(1);
        assertThatThrownBy(() -> h.handle(ctx("{\"durationMs\":1,\"nonRetryable\":true}", 1)))
                .isInstanceOf(NonRetryableJobException.class);
    }

    @Test
    void mlEvalWithoutGatewayIsNonRetryable() {
        MlEvalHandler h = new MlEvalHandler("", "", "default");
        assertThatThrownBy(() -> h.handle(ctx("{\"examples\":[{\"prompt\":\"1+1\",\"expected\":\"2\"}]}", 1)))
                .isInstanceOf(NonRetryableJobException.class);
    }

    @Test
    void mlEvalMatching() {
        assertThat(MlEvalHandler.matches("  Paris. ", "paris", false)).isTrue();
        assertThat(MlEvalHandler.matches("The answer is 4", "4", false)).isFalse();
        assertThat(MlEvalHandler.matches("The answer is 4", "4", true)).isTrue();
    }
}
