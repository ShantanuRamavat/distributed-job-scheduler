package com.jobscheduler.api.service;

import com.jobscheduler.core.Priority;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class JobMetrics {

    private final MeterRegistry registry;
    private final Counter replayed;

    public JobMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.replayed = Counter.builder("scheduler.jobs.replayed").description("Dead-lettered jobs replayed").register(registry);
    }

    public void submitted(Priority priority, String type) {
        Counter.builder("scheduler.jobs.submitted")
                .description("Jobs accepted by the API")
                .tag("priority", priority.name())
                .tag("type", type)
                .register(registry)
                .increment();
    }

    public void replayed() {
        replayed.increment();
    }
}
