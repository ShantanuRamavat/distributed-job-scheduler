package com.jobscheduler.core;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * Exponential backoff with "equal jitter": the delay for attempt n is half of
 * min(cap, base * 2^(n-1)) plus a random share of the other half. Half is fixed so
 * retries never fire immediately; the random half spreads a burst of failures out.
 */
public final class Backoff {

    private final Duration base;
    private final Duration cap;
    private final DoubleSupplier random;

    public Backoff(Duration base, Duration cap) {
        this(base, cap, () -> ThreadLocalRandom.current().nextDouble());
    }

    public Backoff(Duration base, Duration cap, DoubleSupplier random) {
        if (base.isNegative() || base.isZero()) {
            throw new IllegalArgumentException("base must be positive");
        }
        if (cap.compareTo(base) < 0) {
            throw new IllegalArgumentException("cap must be >= base");
        }
        this.base = base;
        this.cap = cap;
        this.random = random;
    }

    /** Upper bound of the delay before retry number {@code attempt} (1-based: the attempt that just failed). */
    public Duration ceiling(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        int shift = Math.min(attempt - 1, 30);
        long millis = base.toMillis();
        long exp = millis > (Long.MAX_VALUE >> shift) ? Long.MAX_VALUE : millis << shift;
        return Duration.ofMillis(Math.min(exp, cap.toMillis()));
    }

    public Duration delay(int attempt) {
        long ceiling = ceiling(attempt).toMillis();
        long half = ceiling / 2;
        long jitter = (long) (random.getAsDouble() * (ceiling - half));
        return Duration.ofMillis(half + jitter);
    }
}
