package com.jobscheduler.api.service;

import com.jobscheduler.core.JobStatus;
import com.jobscheduler.core.Priority;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Computes dashboard and Prometheus statistics on a timer, so the cost is fixed no matter how
 * many dashboards or scrapers are connected.
 */
@Service
public class StatsService {

    public record MinuteBucket(Instant minute, long succeeded, long failedAttempts, long dead) {
    }

    public record Stats(
            Instant at,
            Map<JobStatus, Long> counts,
            Map<Priority, Long> queueDepth,
            long succeededLastMinute,
            long deadLastMinute,
            long workersUp,
            long workersLost,
            Map<String, Long> kafkaLag,
            List<MinuteBucket> throughput) {
    }

    private final JdbcTemplate jdbc;
    private final KafkaLagMonitor lagMonitor;
    private final AtomicReference<Stats> current = new AtomicReference<>();

    public StatsService(JdbcTemplate jdbc, KafkaLagMonitor lagMonitor, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.lagMonitor = lagMonitor;
        for (JobStatus s : JobStatus.values()) {
            Gauge.builder("scheduler.jobs.current", () -> {
                        Stats st = current.get();
                        return st == null ? 0 : st.counts().getOrDefault(s, 0L);
                    })
                    .description("Jobs per status")
                    .tag("status", s.name()).register(registry);
        }
        for (Priority p : Priority.values()) {
            Gauge.builder("scheduler.queue.depth", () -> {
                        Stats st = current.get();
                        return st == null ? 0 : st.queueDepth().getOrDefault(p, 0L);
                    })
                    .description("Waiting (QUEUED or FAILED) jobs per priority")
                    .tag("priority", p.name()).register(registry);
        }
        Gauge.builder("scheduler.dlq.size", () -> {
            Stats st = current.get();
            return st == null ? 0 : st.counts().getOrDefault(JobStatus.DEAD, 0L);
        }).description("Jobs in the dead-letter queue").register(registry);
    }

    public Stats current() {
        Stats s = current.get();
        return s != null ? s : refresh();
    }

    @Scheduled(fixedDelayString = "${scheduler.stats-interval:1s}")
    public Stats refresh() {
        Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
        for (JobStatus s : JobStatus.values()) {
            counts.put(s, 0L);
        }
        jdbc.query("SELECT status, count(*) FROM jobs GROUP BY status",
                rs -> {
                    counts.put(JobStatus.valueOf(rs.getString(1)), rs.getLong(2));
                });

        Map<Priority, Long> depth = new EnumMap<>(Priority.class);
        for (Priority p : Priority.values()) {
            depth.put(p, 0L);
        }
        jdbc.query("SELECT priority, count(*) FROM jobs WHERE status IN ('QUEUED', 'FAILED') GROUP BY priority",
                rs -> {
                    depth.put(Priority.valueOf(rs.getString(1)), rs.getLong(2));
                });

        Map<String, Object> recent = jdbc.queryForMap("""
                SELECT count(*) FILTER (WHERE status = 'SUCCEEDED') AS succeeded,
                       count(*) FILTER (WHERE status = 'DEAD') AS dead
                  FROM jobs WHERE finished_at > now() - interval '1 minute'
                """);
        Map<String, Object> workers = jdbc.queryForMap("""
                SELECT count(*) FILTER (WHERE status = 'UP') AS up,
                       count(*) FILTER (WHERE status = 'LOST' AND last_heartbeat > now() - interval '10 minutes') AS lost
                  FROM workers
                """);

        List<MinuteBucket> throughput = new ArrayList<>();
        jdbc.query("""
                WITH minutes AS (
                    SELECT generate_series(date_trunc('minute', now()) - interval '29 minutes',
                                           date_trunc('minute', now()), interval '1 minute') AS m),
                     done AS (
                    SELECT date_trunc('minute', finished_at) AS m,
                           count(*) FILTER (WHERE status = 'SUCCEEDED') AS ok,
                           count(*) FILTER (WHERE status = 'DEAD') AS dead
                      FROM jobs WHERE finished_at > now() - interval '30 minutes' GROUP BY 1),
                     failed AS (
                    SELECT date_trunc('minute', ended_at) AS m, count(*) AS n
                      FROM job_attempts
                     WHERE ended_at > now() - interval '30 minutes'
                       AND outcome IN ('FAILED', 'TIMED_OUT', 'LEASE_EXPIRED') GROUP BY 1)
                SELECT minutes.m, COALESCE(done.ok, 0), COALESCE(failed.n, 0), COALESCE(done.dead, 0)
                  FROM minutes LEFT JOIN done ON done.m = minutes.m LEFT JOIN failed ON failed.m = minutes.m
                 ORDER BY minutes.m
                """, rs -> {
            Timestamp m = rs.getTimestamp(1);
            throughput.add(new MinuteBucket(m.toInstant(), rs.getLong(2), rs.getLong(3), rs.getLong(4)));
        });

        Stats stats = new Stats(Instant.now(), counts, depth,
                ((Number) recent.get("succeeded")).longValue(), ((Number) recent.get("dead")).longValue(),
                ((Number) workers.get("up")).longValue(), ((Number) workers.get("lost")).longValue(),
                lagMonitor.snapshot(), throughput);
        current.set(stats);
        return stats;
    }
}
