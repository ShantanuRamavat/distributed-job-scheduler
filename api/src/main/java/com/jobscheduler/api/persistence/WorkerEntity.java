package com.jobscheduler.api.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.Immutable;

import java.time.Instant;

@Entity
@Immutable
@Table(name = "workers")
public class WorkerEntity {
    @Id
    private String id;
    private String host;
    private String jobTypes;
    private int concurrency;
    private int runningJobs;
    private String status;
    private Instant startedAt;
    private Instant lastHeartbeat;

    protected WorkerEntity() {
    }

    public String getId() { return id; }
    public String getHost() { return host; }
    public String getJobTypes() { return jobTypes; }
    public int getConcurrency() { return concurrency; }
    public int getRunningJobs() { return runningJobs; }
    public String getStatus() { return status; }
    public Instant getStartedAt() { return startedAt; }
    public Instant getLastHeartbeat() { return lastHeartbeat; }
}
