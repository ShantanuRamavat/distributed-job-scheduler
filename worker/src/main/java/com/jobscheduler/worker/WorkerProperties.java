package com.jobscheduler.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("worker")
public record WorkerProperties(
        String id,
        @DefaultValue("8") int concurrency,
        @DefaultValue("15s") Duration lease,
        @DefaultValue("3s") Duration heartbeatInterval,
        @DefaultValue("20s") Duration shutdownGrace,
        @DefaultValue("6") int weightHigh,
        @DefaultValue("3") int weightNormal,
        @DefaultValue("1") int weightLow,
        @DefaultValue("true") boolean consumerEnabled) {
}
