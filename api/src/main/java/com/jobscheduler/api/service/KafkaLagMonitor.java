package com.jobscheduler.api.service;

import com.jobscheduler.core.Priority;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/** Consumer lag per priority topic: end offsets minus the worker group's committed offsets. */
@Component
public class KafkaLagMonitor implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(KafkaLagMonitor.class);

    private final KafkaAdmin kafkaAdmin;
    private final Map<Priority, AtomicLong> lag = new EnumMap<>(Priority.class);
    private AdminClient admin;

    public KafkaLagMonitor(KafkaAdmin kafkaAdmin, MeterRegistry registry) {
        this.kafkaAdmin = kafkaAdmin;
        for (Priority p : Priority.values()) {
            AtomicLong value = new AtomicLong(-1);
            lag.put(p, value);
            Gauge.builder("scheduler.kafka.lag", value, AtomicLong::get)
                    .description("Messages not yet consumed by workers (-1 = unknown)")
                    .tag("topic", p.topic())
                    .register(registry);
        }
    }

    public Map<String, Long> snapshot() {
        Map<String, Long> out = new HashMap<>();
        lag.forEach((p, v) -> out.put(p.topic(), v.get()));
        return out;
    }

    @Scheduled(fixedDelayString = "${scheduler.lag-interval:5s}", initialDelayString = "10s")
    public void refresh() {
        try {
            if (admin == null) {
                admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
            }
            for (Priority p : Priority.values()) {
                Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(p.consumerGroup())
                        .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                var partitions = admin.describeTopics(java.util.List.of(p.topic())).allTopicNames().get(5, TimeUnit.SECONDS)
                        .get(p.topic()).partitions().stream()
                        .map(info -> new TopicPartition(p.topic(), info.partition()))
                        .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = admin.listOffsets(partitions)
                        .all().get(5, TimeUnit.SECONDS);
                long total = 0;
                for (var e : ends.entrySet()) {
                    OffsetAndMetadata c = committed.get(e.getKey());
                    total += Math.max(0, e.getValue().offset() - (c == null ? 0 : c.offset()));
                }
                lag.get(p).set(total);
            }
        } catch (Exception e) {
            log.debug("Lag refresh failed: {}", e.toString());
            lag.values().forEach(v -> v.set(-1));
        }
    }

    @Override
    public void destroy() {
        if (admin != null) {
            admin.close();
        }
    }
}
