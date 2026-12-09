package com.jobscheduler.core;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;

public record NewJob(
        String type,
        JsonNode payload,
        Priority priority,
        int maxAttempts,
        int timeoutSeconds,
        Instant runAfter,
        String idempotencyKey) {
}
