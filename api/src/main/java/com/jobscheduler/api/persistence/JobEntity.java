package com.jobscheduler.api.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.JobStatus;
import com.jobscheduler.core.Priority;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.Immutable;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

/**
 * Read model of a job. All writes go through {@link com.jobscheduler.core.JobStore}'s
 * conditional SQL, so JPA never writes this table.
 */
@Entity
@Immutable
@Table(name = "jobs")
public class JobEntity {
    @Id
    private UUID id;
    private String type;
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb")
    private JsonNode payload;
    @Enumerated(EnumType.STRING)
    private Priority priority;
    @Enumerated(EnumType.STRING)
    private JobStatus status;
    private int attempts;
    private int maxAttempts;
    private int timeoutSeconds;
    private String leaseOwner;
    private Instant leaseExpiresAt;
    private long fencingToken;
    private boolean cancelRequested;
    private String idempotencyKey;
    private String lastError;
    private Instant runAfter;
    private Instant createdAt;
    private Instant updatedAt;
    private Instant finishedAt;

    protected JobEntity() {
    }

    public UUID getId() { return id; }
    public String getType() { return type; }
    public JsonNode getPayload() { return payload; }
    public Priority getPriority() { return priority; }
    public JobStatus getStatus() { return status; }
    public int getAttempts() { return attempts; }
    public int getMaxAttempts() { return maxAttempts; }
    public int getTimeoutSeconds() { return timeoutSeconds; }
    public String getLeaseOwner() { return leaseOwner; }
    public Instant getLeaseExpiresAt() { return leaseExpiresAt; }
    public long getFencingToken() { return fencingToken; }
    public boolean isCancelRequested() { return cancelRequested; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public String getLastError() { return lastError; }
    public Instant getRunAfter() { return runAfter; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Instant getFinishedAt() { return finishedAt; }
}
