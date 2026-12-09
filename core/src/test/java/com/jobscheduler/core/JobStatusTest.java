package com.jobscheduler.core;

import org.junit.jupiter.api.Test;

import static com.jobscheduler.core.JobStatus.*;
import static org.assertj.core.api.Assertions.assertThat;

class JobStatusTest {

    @Test
    void terminalStatesHaveNoExitExceptDeadReplay() {
        assertThat(SUCCEEDED.canTransitionTo(QUEUED)).isFalse();
        assertThat(CANCELLED.canTransitionTo(QUEUED)).isFalse();
        assertThat(DEAD.canTransitionTo(QUEUED)).isTrue();   // DLQ replay
        assertThat(DEAD.canTransitionTo(RUNNING)).isFalse();
        for (JobStatus s : values()) {
            assertThat(SUCCEEDED.canTransitionTo(s)).isFalse();
        }
    }

    @Test
    void onlyWaitingJobsCanBeClaimedOrRunningCanFinish() {
        assertThat(QUEUED.canTransitionTo(RUNNING)).isTrue();
        assertThat(FAILED.canTransitionTo(RUNNING)).isTrue();
        assertThat(QUEUED.canTransitionTo(SUCCEEDED)).isFalse();
        assertThat(RUNNING.canTransitionTo(SUCCEEDED)).isTrue();
        assertThat(RUNNING.canTransitionTo(FAILED)).isTrue();
        assertThat(RUNNING.canTransitionTo(DEAD)).isTrue();
        assertThat(RUNNING.canTransitionTo(QUEUED)).isTrue();   // reaper / graceful release
    }

    @Test
    void classification() {
        assertThat(QUEUED.isWaiting()).isTrue();
        assertThat(FAILED.isWaiting()).isTrue();
        assertThat(RUNNING.isWaiting()).isFalse();
        assertThat(SUCCEEDED.isTerminal()).isTrue();
        assertThat(DEAD.isTerminal()).isTrue();
        assertThat(CANCELLED.isTerminal()).isTrue();
        assertThat(FAILED.isTerminal()).isFalse();
    }

    @Test
    void priorityTopics() {
        assertThat(Priority.fromTopic("jobs.high")).isEqualTo(Priority.HIGH);
        assertThat(Priority.LOW.topic()).isEqualTo("jobs.low");
    }
}
