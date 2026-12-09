package com.jobscheduler.api.web;

import com.jobscheduler.api.persistence.JobAttemptRepository;
import com.jobscheduler.api.persistence.JobEntity;
import com.jobscheduler.api.persistence.JobRepository;
import com.jobscheduler.api.persistence.JobResultRepository;
import com.jobscheduler.api.service.JobMetrics;
import com.jobscheduler.api.web.Dtos.ActionResult;
import com.jobscheduler.api.web.Dtos.AttemptView;
import com.jobscheduler.api.web.Dtos.JobDetail;
import com.jobscheduler.api.web.Dtos.JobView;
import com.jobscheduler.api.web.Dtos.PageView;
import com.jobscheduler.api.web.Dtos.ResultView;
import com.jobscheduler.api.web.Dtos.SubmitJobRequest;
import com.jobscheduler.core.JobStatus;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.Json;
import com.jobscheduler.core.NewJob;
import com.jobscheduler.core.Priority;
import com.jobscheduler.core.SubmitResult;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping
@Validated
@Tag(name = "Jobs")
public class JobController {

    private final JobStore store;
    private final JobRepository jobs;
    private final JobAttemptRepository attempts;
    private final JobResultRepository results;
    private final JobMetrics metrics;

    public JobController(JobStore store, JobRepository jobs, JobAttemptRepository attempts,
                         JobResultRepository results, JobMetrics metrics) {
        this.store = store;
        this.jobs = jobs;
        this.attempts = attempts;
        this.results = results;
        this.metrics = metrics;
    }

    @PostMapping("/jobs")
    @Operation(summary = "Submit a job",
            description = "Idempotent when an Idempotency-Key header is sent: repeating the request returns the same job "
                    + "(200 with Idempotent-Replayed: true). Reusing a key with a different body returns 422.")
    public ResponseEntity<JobView> submit(
            @Parameter(description = "Client-chosen key that makes retries of this request safe")
            @RequestHeader(value = "Idempotency-Key", required = false) @Size(max = 255) String idempotencyKey,
            @Valid @RequestBody SubmitJobRequest req) {
        Priority priority = req.priority() == null ? Priority.NORMAL : req.priority();
        NewJob job = new NewJob(
                req.type(),
                req.payload() == null ? Json.MAPPER.createObjectNode() : req.payload(),
                priority,
                req.maxAttempts() == null ? 5 : req.maxAttempts(),
                req.timeoutSeconds() == null ? 300 : req.timeoutSeconds(),
                req.delaySeconds() == null || req.delaySeconds() == 0 ? null : Instant.now().plusSeconds(req.delaySeconds()),
                idempotencyKey == null || idempotencyKey.isBlank() ? null : idempotencyKey);
        SubmitResult result = store.submit(job);
        JobView view = JobView.of(jobs.findById(result.jobId()).orElseThrow());
        if (!result.created()) {
            return ResponseEntity.ok().header("Idempotent-Replayed", "true").body(view);
        }
        metrics.submitted(priority, req.type());
        var location = ServletUriComponentsBuilder.fromCurrentRequest().path("/{id}").buildAndExpand(result.jobId()).toUri();
        return ResponseEntity.created(location).body(view);
    }

    @GetMapping("/jobs")
    @Operation(summary = "List jobs, newest first")
    public PageView<JobView> list(@RequestParam(required = false) JobStatus status,
                                  @RequestParam(required = false) String type,
                                  @RequestParam(defaultValue = "0") @Min(0) int page,
                                  @RequestParam(defaultValue = "20") @Min(1) @Max(200) int size) {
        Specification<JobEntity> spec = (root, q, cb) -> cb.conjunction();
        if (status != null) {
            spec = spec.and((root, q, cb) -> cb.equal(root.get("status"), status));
        }
        if (type != null && !type.isBlank()) {
            spec = spec.and((root, q, cb) -> cb.equal(root.get("type"), type));
        }
        var pageable = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt"));
        return PageView.of(jobs.findAll(spec, pageable), JobView::of);
    }

    @GetMapping("/jobs/{id}")
    @Operation(summary = "Get a job with its attempt history and result")
    public JobDetail get(@PathVariable UUID id) {
        JobEntity job = jobs.findById(id).orElseThrow(() -> new NotFoundException("Job " + id + " not found"));
        return new JobDetail(JobView.of(job),
                attempts.findByJobIdOrderByFencingTokenAsc(id).stream().map(AttemptView::of).toList(),
                results.findById(id).map(ResultView::of).orElse(null));
    }

    @PostMapping("/jobs/{id}/cancel")
    @Operation(summary = "Cancel a job",
            description = "Queued jobs are cancelled at once. Running jobs are flagged; the worker sees the flag on its next heartbeat and stops.")
    public ResponseEntity<ActionResult> cancel(@PathVariable UUID id) {
        return switch (store.cancel(id)) {
            case CANCELLED -> ResponseEntity.ok(new ActionResult(id, "CANCELLED"));
            case CANCEL_REQUESTED -> ResponseEntity.status(HttpStatus.ACCEPTED).body(new ActionResult(id, "CANCEL_REQUESTED"));
            case ALREADY_FINISHED -> throw new ConflictException("Job " + id + " has already finished");
            case NOT_FOUND -> throw new NotFoundException("Job " + id + " not found");
        };
    }

    @GetMapping("/dlq")
    @Operation(summary = "List dead-lettered jobs", tags = "Dead-letter queue")
    public PageView<JobView> deadLetters(@RequestParam(defaultValue = "0") @Min(0) int page,
                                         @RequestParam(defaultValue = "20") @Min(1) @Max(200) int size) {
        return list(JobStatus.DEAD, null, page, size);
    }

    @PostMapping("/dlq/{id}/replay")
    @Operation(summary = "Replay a dead-lettered job with a fresh attempt budget", tags = "Dead-letter queue")
    public ActionResult replay(@PathVariable UUID id) {
        return switch (store.replay(id)) {
            case REPLAYED -> {
                metrics.replayed();
                yield new ActionResult(id, "REPLAYED");
            }
            case NOT_DEAD -> throw new ConflictException("Job " + id + " is not in the dead-letter queue");
            case NOT_FOUND -> throw new NotFoundException("Job " + id + " not found");
        };
    }
}
