package com.jobscheduler.core;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Job lifecycle. FAILED means "the last attempt failed and a retry is scheduled at run_after";
 * DEAD is the dead-letter state (retries exhausted or a non-retryable error).
 */
public enum JobStatus {
    QUEUED, RUNNING, SUCCEEDED, FAILED, DEAD, CANCELLED;

    private static final Map<JobStatus, Set<JobStatus>> ALLOWED = Map.of(
            QUEUED, EnumSet.of(RUNNING, CANCELLED),
            RUNNING, EnumSet.of(SUCCEEDED, FAILED, DEAD, CANCELLED, QUEUED),
            FAILED, EnumSet.of(RUNNING, CANCELLED),
            DEAD, EnumSet.of(QUEUED),
            SUCCEEDED, EnumSet.noneOf(JobStatus.class),
            CANCELLED, EnumSet.noneOf(JobStatus.class));

    public boolean canTransitionTo(JobStatus next) {
        return ALLOWED.get(this).contains(next);
    }

    public boolean isTerminal() {
        return this == SUCCEEDED || this == DEAD || this == CANCELLED;
    }

    /** Statuses a worker may claim from (together with RUNNING whose lease has expired). */
    public boolean isWaiting() {
        return this == QUEUED || this == FAILED;
    }
}
