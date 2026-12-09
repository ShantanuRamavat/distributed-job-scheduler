package com.jobscheduler.api.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Server-Sent Events for the dashboard. Once a second every subscriber gets one "tick" with the
 * current stats and the ids of jobs that changed since the last tick. Batching keeps the stream
 * readable even while thousands of jobs per minute change state.
 */
@Component
public class EventHub {

    private static final Logger log = LoggerFactory.getLogger(EventHub.class);

    public record Tick(StatsService.Stats stats, List<UUID> changedJobIds, boolean moreChanged) {
    }

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final StatsService stats;
    private final JdbcTemplate jdbc;
    private Instant lastTick = Instant.now();

    public EventHub(StatsService stats, JdbcTemplate jdbc) {
        this.stats = stats;
        this.jdbc = jdbc;
    }

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        emitters.add(emitter);
        try {
            emitter.send(SseEmitter.event().name("tick").data(new Tick(stats.current(), List.of(), false)));
        } catch (IOException e) {
            emitters.remove(emitter);
        }
        return emitter;
    }

    @Scheduled(fixedDelayString = "${scheduler.events-interval:1s}")
    public void broadcast() {
        if (emitters.isEmpty()) {
            lastTick = Instant.now();
            return;
        }
        Instant since = lastTick;
        lastTick = Instant.now();
        List<UUID> changed = jdbc.query("SELECT id FROM jobs WHERE updated_at > ? ORDER BY updated_at DESC LIMIT 201",
                (rs, i) -> rs.getObject(1, UUID.class), Timestamp.from(since));
        boolean more = changed.size() > 200;
        Tick tick = new Tick(stats.current(), more ? changed.subList(0, 200) : changed, more);
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("tick").data(tick));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
                log.debug("Dropped SSE subscriber: {}", e.getMessage());
            }
        }
    }

    public Map<String, Integer> info() {
        return Map.of("subscribers", emitters.size());
    }
}
