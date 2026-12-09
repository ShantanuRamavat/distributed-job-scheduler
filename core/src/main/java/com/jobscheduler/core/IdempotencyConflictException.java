package com.jobscheduler.core;

import java.util.UUID;

/** The Idempotency-Key was already used for a different request body. */
public class IdempotencyConflictException extends RuntimeException {
    private final UUID existingJobId;

    public IdempotencyConflictException(String key, UUID existingJobId) {
        super("Idempotency-Key '" + key + "' was already used with a different request body");
        this.existingJobId = existingJobId;
    }

    public UUID existingJobId() {
        return existingJobId;
    }
}
