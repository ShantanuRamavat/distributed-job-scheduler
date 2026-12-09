package com.jobscheduler.core;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BackoffTest {

    private final Duration base = Duration.ofSeconds(1);
    private final Duration cap = Duration.ofSeconds(60);

    @Test
    void ceilingDoublesPerAttemptUntilCap() {
        Backoff b = new Backoff(base, cap, () -> 0.0);
        assertThat(b.ceiling(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(b.ceiling(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(b.ceiling(3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(b.ceiling(6)).isEqualTo(Duration.ofSeconds(32));
        assertThat(b.ceiling(7)).isEqualTo(Duration.ofSeconds(60));
        assertThat(b.ceiling(1_000)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void jitterStaysBetweenHalfAndFullCeiling() {
        Backoff low = new Backoff(base, cap, () -> 0.0);
        Backoff high = new Backoff(base, cap, () -> 0.999999);
        for (int attempt = 1; attempt <= 10; attempt++) {
            long ceiling = low.ceiling(attempt).toMillis();
            assertThat(low.delay(attempt).toMillis()).isEqualTo(ceiling / 2);
            assertThat(high.delay(attempt).toMillis()).isBetween(ceiling / 2, ceiling);
        }
    }

    @Test
    void randomDelaysAreAlwaysInRange() {
        Backoff b = new Backoff(Duration.ofMillis(100), Duration.ofSeconds(10));
        for (int i = 0; i < 10_000; i++) {
            int attempt = 1 + (i % 12);
            long d = b.delay(attempt).toMillis();
            long ceiling = b.ceiling(attempt).toMillis();
            assertThat(d).isBetween(ceiling / 2, ceiling);
        }
    }

    @Test
    void rejectsBadArguments() {
        assertThatThrownBy(() -> new Backoff(Duration.ZERO, cap)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(cap, base)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(base, cap).delay(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
