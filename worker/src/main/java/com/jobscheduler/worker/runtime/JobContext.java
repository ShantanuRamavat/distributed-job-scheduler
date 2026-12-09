package com.jobscheduler.worker.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.core.ClaimedJob;
import com.jobscheduler.core.SideEffect;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;

public class JobContext {

    private final ClaimedJob job;
    private final List<SideEffect> sideEffects = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean stopRequested;

    public JobContext(ClaimedJob job) {
        this.job = job;
    }

    public ClaimedJob job() {
        return job;
    }

    public JsonNode payload() {
        return job.payload();
    }

    public int attempt() {
        return job.attempt();
    }

    /** Buffered; written in the same fenced transaction as the result, so it happens once per job. */
    public void recordSideEffect(String kind, JsonNode data) {
        sideEffects.add(new SideEffect(kind, data));
    }

    public List<SideEffect> sideEffects() {
        return List.copyOf(sideEffects);
    }

    public boolean isStopRequested() {
        return stopRequested || Thread.currentThread().isInterrupted();
    }

    public void checkCancelled() {
        if (isStopRequested()) {
            throw new CancellationException("job " + job.id() + " was stopped");
        }
    }

    void requestStop() {
        stopRequested = true;
    }
}
