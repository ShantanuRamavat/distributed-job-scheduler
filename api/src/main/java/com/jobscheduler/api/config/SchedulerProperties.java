package com.jobscheduler.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("scheduler")
public record SchedulerProperties(
        @DefaultValue("true") boolean relayEnabled,
        @DefaultValue("200ms") Duration relayInterval,
        @DefaultValue("500") int relayBatchSize,
        @DefaultValue("true") boolean reaperEnabled,
        @DefaultValue("2s") Duration reaperInterval,
        @DefaultValue("2m") Duration redispatchAfter,
        @DefaultValue("30s") Duration workerTimeout,
        @DefaultValue("1h") Duration outboxRetention,
        @DefaultValue("1s") Duration backoffBase,
        @DefaultValue("5m") Duration backoffCap,
        @DefaultValue("6") int topicPartitions,
        @DefaultValue("1") short topicReplication) {
}
