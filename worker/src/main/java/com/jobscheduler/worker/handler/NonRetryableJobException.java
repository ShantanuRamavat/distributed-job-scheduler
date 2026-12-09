package com.jobscheduler.worker.handler;

/** Retrying can't help (bad input, missing config): the job goes straight to the dead-letter queue. */
public class NonRetryableJobException extends RuntimeException {
    public NonRetryableJobException(String message) {
        super(message);
    }

    public NonRetryableJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
