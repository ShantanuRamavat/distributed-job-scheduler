package com.jobscheduler.core;

/** One Kafka topic per priority. */
public enum Priority {
    HIGH("jobs.high"), NORMAL("jobs.normal"), LOW("jobs.low");

    private final String topic;

    Priority(String topic) {
        this.topic = topic;
    }

    public String topic() {
        return topic;
    }

    /** Each priority topic has its own consumer group so workers can poll them at different rates. */
    public String consumerGroup() {
        return "scheduler-workers-" + name().toLowerCase();
    }

    public static Priority fromTopic(String topic) {
        for (Priority p : values()) {
            if (p.topic.equals(topic)) {
                return p;
            }
        }
        throw new IllegalArgumentException("Unknown topic: " + topic);
    }
}
