package com.jobscheduler.worker.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.JobStore;
import com.jobscheduler.core.Json;
import com.jobscheduler.core.Priority;
import com.jobscheduler.worker.WorkerProperties;
import com.jobscheduler.worker.handler.JobHandler;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A heartbeat for job A can be in flight while A completes. If it then returns LOST and stops A,
 * the interrupt must not reach the next job the same pool thread is running.
 */
class JobRunnerStopRaceTest {

    private static ClaimedJob job(String type) {
        return new ClaimedJob(UUID.randomUUID(), type, Json.read("{}"), Priority.NORMAL, 1, 1, 1, 60, "w-1");
    }

    @Test
    void lateStopOfFinishedJobDoesNotInterruptTheNextJob() throws Exception {
        CountDownLatch releaseA = new CountDownLatch(1);
        CountDownLatch aRunning = new CountDownLatch(1);
        CountDownLatch bRunning = new CountDownLatch(1);
        CountDownLatch heartbeatStarted = new CountDownLatch(1);

        JobHandler a = new JobHandler() {
            public String type() { return "a"; }
            public JsonNode handle(JobContext ctx) throws Exception {
                aRunning.countDown();
                releaseA.await();
                return null;
            }
        };
        JobHandler b = new JobHandler() {
            public String type() { return "b"; }
            public JsonNode handle(JobContext ctx) throws Exception {
                bRunning.countDown();
                Thread.sleep(1500); // throws if a stray interrupt arrives
                return null;
            }
        };

        ClaimedJob jobA = job("a");
        ClaimedJob jobB = job("b");
        JobStore store = mock(JobStore.class);
        when(store.complete(any(), any(), any())).thenReturn(true);
        when(store.heartbeat(any(), anyLong(), any())).thenReturn(JobStore.HeartbeatResult.OK);
        // A's heartbeat is slow: it only answers (LOST, since A has finished) once B is running.
        when(store.heartbeat(eq(jobA.id()), anyLong(), any())).thenAnswer(inv -> {
            heartbeatStarted.countDown();
            assertThat(bRunning.await(10, TimeUnit.SECONDS)).isTrue();
            return JobStore.HeartbeatResult.LOST;
        });

        WorkerProperties props = new WorkerProperties("w-1", 1, Duration.ofSeconds(15), Duration.ofSeconds(3),
                Duration.ofSeconds(5), 6, 3, 1, false);
        JobRunner runner = new JobRunner(store, props, new WorkerIdentity(props), List.of(a, b),
                new SimpleMeterRegistry());

        runner.submit(jobA);
        assertThat(aRunning.await(10, TimeUnit.SECONDS)).isTrue();
        Thread heartbeat = new Thread(runner::heartbeatAll);
        heartbeat.start();
        assertThat(heartbeatStarted.await(10, TimeUnit.SECONDS)).isTrue();

        releaseA.countDown();                       // A completes while its heartbeat is in flight
        verify(store, timeout(5000)).complete(eq(jobA), any(), any());
        runner.submit(jobB);                        // same single pool thread picks up B
        heartbeat.join(10_000);

        verify(store, timeout(5000)).complete(eq(jobB), any(), any());
        verify(store, never()).fail(any(), anyString(), anyBoolean(), anyString());
        runner.stop();
    }
}
