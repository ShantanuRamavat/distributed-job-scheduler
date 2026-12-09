package com.jobscheduler.api.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.Immutable;

import java.time.Instant;
import java.util.UUID;

@Entity
@Immutable
@Table(name = "job_attempts")
public class JobAttemptEntity {
    @Id
    private Long id;
    private UUID jobId;
    private int attempt;
    private long fencingToken;
    private String workerId;
    private Instant startedAt;
    private Instant endedAt;
    private String outcome;
    private String error;

    protected JobAttemptEntity() {
    }

    public Long getId() { return id; }
    public UUID getJobId() { return jobId; }
    public int getAttempt() { return attempt; }
    public long getFencingToken() { return fencingToken; }
    public String getWorkerId() { return workerId; }
    public Instant getStartedAt() { return startedAt; }
    public Instant getEndedAt() { return endedAt; }
    public String getOutcome() { return outcome; }
    public String getError() { return error; }
}
