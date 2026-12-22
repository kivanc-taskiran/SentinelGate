package io.sentinelgate.core.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SlidingWindowRateLimiterTest {

    @Test
    void allowsUpToWindowLimitAndDeniesExcessWithRetryAfter() {
        AtomicLong clockNanos = new AtomicLong(0L);
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(clockNanos::get, Duration.ofSeconds(1));

        for (int i = 0; i < 4; i++) {
            RateLimitDecision d = limiter.tryAcquire("ingest:c1", 4.0, 10L);
            assertThat(d.allowed()).isTrue();
            assertThat(d.algorithm()).isEqualTo(RateLimitAlgorithm.SLIDING_WINDOW);
            assertThat(d.limit()).isEqualTo(4L);
        }

        RateLimitDecision denied = limiter.tryAcquire("ingest:c1", 4.0, 10L);
        assertThat(denied.allowed()).isFalse();
        assertThat(denied.remainingTokens()).isZero();
        assertThat(denied.retryAfterMs()).isGreaterThan(0L).isLessThanOrEqualTo(1000L);
    }

    @Test
    void preventsBoundarySpikeUsingPreviousWindowWeighting() {
        AtomicLong clockNanos = new AtomicLong(0L);
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(clockNanos::get, Duration.ofSeconds(1));

        // Consume all 10 requests in window 0
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.tryAcquireWindow("k", 10L).allowed()).isTrue();
        }
        assertThat(limiter.tryAcquireWindow("k", 10L).allowed()).isFalse();

        // Advance to 30% into window 1 (previous weight = 0.7 -> weighted count = 7.0 -> 3 permits available)
        clockNanos.set(1_300_000_000L);
        assertThat(limiter.tryAcquireWindow("k", 10L).allowed()).isTrue();
        assertThat(limiter.tryAcquireWindow("k", 10L).allowed()).isTrue();
        assertThat(limiter.tryAcquireWindow("k", 10L).allowed()).isTrue();
        RateLimitDecision fourth = limiter.tryAcquireWindow("k", 10L);
        assertThat(fourth.allowed()).isFalse();
        assertThat(fourth.retryAfterMs()).isGreaterThan(0L);

        // Advance past 2 full windows -> previous count resets to 0
        clockNanos.set(4_000_000_000L);
        RateLimitDecision fresh = limiter.tryAcquireWindow("k", 10L);
        assertThat(fresh.allowed()).isTrue();
        assertThat(fresh.remainingTokens()).isEqualTo(9L);
    }

    @Test
    void validatesInputsAndSupportsReset() {
        AtomicLong clockNanos = new AtomicLong(0L);
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(clockNanos::get, Duration.ofSeconds(1));

        assertThat(limiter.tryAcquireWindow("client-x", 1L).allowed()).isTrue();
        assertThat(limiter.tryAcquireWindow("client-x", 1L).allowed()).isFalse();

        limiter.reset("client-x");
        assertThat(limiter.tryAcquireWindow("client-x", 1L).allowed()).isTrue();

        assertThatThrownBy(() -> limiter.tryAcquire("", 5.0, 5L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter.tryAcquireWindow("ok", 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SlidingWindowRateLimiter(clockNanos::get, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void remainsExactUnderConcurrentVirtualThreadAccess() throws Exception {
        AtomicLong fixedClock = new AtomicLong(500_000_000L);
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(fixedClock::get, Duration.ofSeconds(1));

        int total = 50;
        long limit = 15L;
        AtomicInteger allowed = new AtomicInteger();

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                tasks.add(() -> {
                    if (limiter.tryAcquireWindow("concurrent-key", limit).allowed()) {
                        allowed.incrementAndGet();
                    }
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        }

        assertThat(allowed.get()).isEqualTo((int) limit);
    }
}
