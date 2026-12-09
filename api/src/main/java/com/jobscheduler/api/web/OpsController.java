package com.jobscheduler.api.web;

import com.jobscheduler.api.persistence.WorkerRepository;
import com.jobscheduler.api.service.EventHub;
import com.jobscheduler.api.service.StatsService;
import com.jobscheduler.api.web.Dtos.WorkerView;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@RestController
@Tag(name = "Operations")
public class OpsController {

    private final WorkerRepository workers;
    private final StatsService stats;
    private final EventHub events;

    public OpsController(WorkerRepository workers, StatsService stats, EventHub events) {
        this.workers = workers;
        this.stats = stats;
        this.events = events;
    }

    @GetMapping("/workers")
    @Operation(summary = "Live workers and ones that stopped in the last 10 minutes")
    public List<WorkerView> workers() {
        Instant now = Instant.now();
        return workers.findRecent(now.minus(Duration.ofMinutes(10))).stream()
                .map(w -> WorkerView.of(w, now)).toList();
    }

    @GetMapping("/stats")
    @Operation(summary = "Counts per status, queue depth, throughput per minute, Kafka lag")
    public StatsService.Stats stats() {
        return stats.current();
    }

    @GetMapping(path = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Server-Sent Events: a 'tick' every second with stats and changed job ids")
    public SseEmitter events() {
        return events.subscribe();
    }
}
