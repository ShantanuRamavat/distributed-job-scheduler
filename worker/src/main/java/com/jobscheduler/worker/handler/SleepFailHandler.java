package com.jobscheduler.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobscheduler.core.Json;
import com.jobscheduler.worker.runtime.JobContext;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Test handler: sleeps, and fails on demand.
 * <pre>
 * {
 *   "durationMs": 1000,        // how long to "work"
 *   "failRate": 0.1,           // chance each attempt throws a retryable error
 *   "failUntilAttempt": 3,     // attempts below this number always fail
 *   "nonRetryable": false,     // fail straight to the dead-letter queue
 *   "ledger": true             // record one side-effect ledger row on success
 * }
 * </pre>
 */
@Component
public class SleepFailHandler implements JobHandler {

    @Override
    public String type() {
        return "sleep";
    }

    @Override
    public JsonNode handle(JobContext ctx) throws Exception {
        JsonNode p = ctx.payload();
        long duration = p.path("durationMs").asLong(1000);
        double failRate = p.path("failRate").asDouble(0);
        int failUntil = p.path("failUntilAttempt").asInt(0);

        long end = System.currentTimeMillis() + duration;
        while (System.currentTimeMillis() < end) {
            ctx.checkCancelled();
            Thread.sleep(Math.min(100, Math.max(1, end - System.currentTimeMillis())));
        }

        if (p.path("nonRetryable").asBoolean(false)) {
            throw new NonRetryableJobException("payload asked for a permanent failure");
        }
        if (ctx.attempt() < failUntil) {
            throw new IllegalStateException("planned failure on attempt " + ctx.attempt());
        }
        if (failRate > 0 && ThreadLocalRandom.current().nextDouble() < failRate) {
            throw new IllegalStateException("random failure (failRate=" + failRate + ")");
        }

        ObjectNode out = Json.MAPPER.createObjectNode();
        out.put("sleptMs", duration);
        out.put("attempt", ctx.attempt());
        out.put("worker", ctx.job().workerId());
        if (p.path("ledger").asBoolean(true)) {
            ctx.recordSideEffect("ledger", Json.MAPPER.createObjectNode().put("note", "sleep job side effect"));
        }
        return out;
    }
}
