package com.jobscheduler.core;

import java.util.UUID;

/** {@code created} is false when an earlier request with the same Idempotency-Key already made the job. */
public record SubmitResult(UUID jobId, boolean created) {
}
