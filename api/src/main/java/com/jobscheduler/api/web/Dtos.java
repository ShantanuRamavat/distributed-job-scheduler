package com.jobscheduler.api.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.api.persistence.JobAttemptEntity;
import com.jobscheduler.api.persistence.JobEntity;
import com.jobscheduler.api.persistence.JobResultEntity;
import com.jobscheduler.api.persistence.WorkerEntity;
import com.jobscheduler.core.JobStatus;
import com.jobscheduler.core.Priority;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.data.domain.Page;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

public final class Dtos {
    private Dtos() {
    }

    public record SubmitJobRequest(
            @NotBlank @Size(max = 64) @Pattern(regexp = "[a-z0-9][a-z0-9._-]*", message = "lowercase letters, digits, '.', '_' or '-'")
            @Schema(example = "sleep") String type,
            @Schema(example = "{\"durationMs\": 1000}") JsonNode payload,
            @Schema(defaultValue = "NORMAL") Priority priority,
            @Min(1) @Max(100) @Schema(defaultValue = "5") Integer maxAttempts,
            @Min(1) @Max(86_400) @Schema(defaultValue = "300") Integer timeoutSeconds,
            @Min(0) @Max(2_592_000) @Schema(description = "Delay before the job is first runnable") Long delaySeconds) {
    }

    public record JobView(
            UUID id, String type, JsonNode payload, Priority priority, JobStatus status,
            int attempts, int maxAttempts, int timeoutSeconds,
            String leaseOwner, Instant leaseExpiresAt, long fencingToken, boolean cancelRequested,
            String idempotencyKey, String lastError,
            Instant runAfter, Instant createdAt, Instant updatedAt, Instant finishedAt) {

        public static JobView of(JobEntity j) {
            return new JobView(j.getId(), j.getType(), j.getPayload(), j.getPriority(), j.getStatus(),
                    j.getAttempts(), j.getMaxAttempts(), j.getTimeoutSeconds(),
                    j.getLeaseOwner(), j.getLeaseExpiresAt(), j.getFencingToken(), j.isCancelRequested(),
                    j.getIdempotencyKey(), j.getLastError(),
                    j.getRunAfter(), j.getCreatedAt(), j.getUpdatedAt(), j.getFinishedAt());
        }
    }

    public record AttemptView(int attempt, long fencingToken, String workerId, Instant startedAt, Instant endedAt,
                              Long durationMs, String outcome, String error) {
        public static AttemptView of(JobAttemptEntity a) {
            Long ms = a.getEndedAt() == null ? null : Duration.between(a.getStartedAt(), a.getEndedAt()).toMillis();
            return new AttemptView(a.getAttempt(), a.getFencingToken(), a.getWorkerId(), a.getStartedAt(), a.getEndedAt(),
                    ms, a.getOutcome(), a.getError());
        }
    }

    public record ResultView(long fencingToken, JsonNode output, Instant createdAt) {
        public static ResultView of(JobResultEntity r) {
            return new ResultView(r.getFencingToken(), r.getOutput(), r.getCreatedAt());
        }
    }

    public record JobDetail(JobView job, List<AttemptView> attempts, ResultView result) {
    }

    public record PageView<T>(List<T> content, int page, int size, long totalElements, int totalPages) {
        public static <E, T> PageView<T> of(Page<E> page, java.util.function.Function<E, T> map) {
            return new PageView<>(page.getContent().stream().map(map).toList(), page.getNumber(), page.getSize(),
                    page.getTotalElements(), page.getTotalPages());
        }
    }

    public record WorkerView(String id, String host, List<String> jobTypes, int concurrency, int runningJobs,
                             String status, Instant startedAt, Instant lastHeartbeat, double heartbeatAgeSeconds) {
        public static WorkerView of(WorkerEntity w, Instant now) {
            return new WorkerView(w.getId(), w.getHost(), Arrays.asList(w.getJobTypes().split(",")), w.getConcurrency(),
                    w.getRunningJobs(), w.getStatus(), w.getStartedAt(), w.getLastHeartbeat(),
                    Duration.between(w.getLastHeartbeat(), now).toMillis() / 1000.0);
        }
    }

    public record ActionResult(UUID jobId, String result) {
    }
}
