package com.jobscheduler.core;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.UUID;

/** A job held by one worker under one fencing token. Every write back must present the token. */
public record ClaimedJob(
        UUID id,
        String type,
        JsonNode payload,
        Priority priority,
        int attempt,
        int maxAttempts,
        long fencingToken,
        int timeoutSeconds,
        String workerId) {
}
