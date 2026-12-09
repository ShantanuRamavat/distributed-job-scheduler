package com.jobscheduler.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.worker.runtime.JobContext;

/**
 * A pluggable piece of work. Implementations are Spring beans; the worker routes a job to the
 * handler whose {@link #type()} matches the job's type.
 *
 * <p>Handlers must be safe to run more than once for the same job: a worker can die after doing
 * the work but before recording the result. Side effects that must happen exactly once go through
 * {@link JobContext#recordSideEffect}, which commits them atomically with the result.
 *
 * <p>Long-running handlers should call {@link JobContext#checkCancelled()} regularly and respond
 * to thread interruption: that is how cancellation, timeouts and lost leases stop them.
 */
public interface JobHandler {

    String type();

    /** Returns the job's output (stored as JSONB). Throw to fail the attempt. */
    JsonNode handle(JobContext context) throws Exception;
}
