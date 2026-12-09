package com.jobscheduler.api.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.Immutable;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

@Entity
@Immutable
@Table(name = "job_results")
public class JobResultEntity {
    @Id
    private UUID jobId;
    private long fencingToken;
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb")
    private JsonNode output;
    private Instant createdAt;

    protected JobResultEntity() {
    }

    public UUID getJobId() { return jobId; }
    public long getFencingToken() { return fencingToken; }
    public JsonNode getOutput() { return output; }
    public Instant getCreatedAt() { return createdAt; }
}
