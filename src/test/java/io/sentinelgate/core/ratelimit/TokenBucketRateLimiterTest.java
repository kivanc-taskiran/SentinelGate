package io.sentinelgate.core.ratelimit;

import org.junit.jupiter.api.Test;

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

class TokenBucketRateLimiterTest {

    @Test
    void allowsBurstUpToCapacityAndRejectsNextWithRetryAfter() {
        AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(clockNanos::get);

        for (int i = 0; i < 5; i++) {
            RateLimitDecision d = limiter.tryAcquire("svc:client-a", 10.0, 5L);
            assertThat(d.allowed()).isTrue();
            assertThat(d.remainingTokens()).isEqualTo(4L - i);
            assertThat(d.retryAfterMs()).isZero();
            assertThat(d.algorithm()).isEqualTo(RateLimitAlgorithm.TOKEN_BUCKET);
        }

        RateLimitDecision rejected = limiter.tryAcquire("svc:client-a", 10.0, 5L);
        assertThat(rejected.allowed()).isFalse();
        assertThat(rejected.remainingTokens()).isZero();
        assertThat(rejected.retryAfterMs()).isEqualTo(100L);
    }

    @Test
    void refillsTokensContinuouslyOverTimeAndCapsAtBurstCapacity() {
        AtomicLong clockNanos = new AtomicLong(0L);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(clockNanos::get);

        // Drain full burst of 3
        for (int i = 0; i < 3; i++) {
            assertThat(limiter.tryAcquire("key", 2.0, 3L).allowed()).isTrue();
        }
        assertThat(limiter.tryAcquire("key", 2.0, 3L).allowed()).isFalse();

        // Advance 500ms at 2 permits/sec -> exactly 1 token refilled
        clockNanos.addAndGet(500_000_000L);
        assertThat(limiter.tryAcquire("key", 2.0, 3L).allowed()).isTrue();
        assertThat(limiter.tryAcquire("key", 2.0, 3L).allowed()).isFalse();

        // Advance 10 seconds -> capped at burst capacity 3
        clockNanos.addAndGet(10_000_000_000L);
        RateLimitDecision afterLongIdle = limiter.tryAcquire("key", 2.0, 3L);
        assertThat(afterLongIdle.allowed()).isTrue();
        assertThat(afterLongIdle.remainingTokens()).isEqualTo(2L);
    }

    @Test
    void isolatesBucketsPerKeyAndSupportsReset() {
        AtomicLong clockNanos = new AtomicLong(0L);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(clockNanos::get);

        assertThat(limiter.tryAcquire("k1", 1.0, 1L).allowed()).isTrue();
        assertThat(limiter.tryAcquire("k1", 1.0, 1L).allowed()).isFalse();
        assertThat(limiter.tryAcquire("k2", 1.0, 1L).allowed()).isTrue();
        assertThat(limiter.trackedKeyCount()).isEqualTo(2);

        limiter.reset("k1");
        assertThat(limiter.tryAcquire("k1", 1.0, 1L).allowed()).isTrue();

        limiter.resetAll();
        assertThat(limiter.trackedKeyCount()).isZero();
    }

    @Test
    void rejectsInvalidArguments() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter();
        assertThatThrownBy(() -> limiter.tryAcquire(" ", 10.0, 5L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter.tryAcquire("k", 0.0, 5L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter.tryAcquire("k", 10.0, 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enforcesExactBurstUnderHighConcurrency() throws Exception {
        AtomicLong fixedClock = new AtomicLong(1_000L);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(fixedClock::get);

        int threads = 64;
        long burst = 20L;
        AtomicInteger allowed = new AtomicInteger();
        AtomicInteger denied = new AtomicInteger();

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> {
                    if (limiter.tryAcquire("hot-key", 10.0, burst).allowed()) {
                        allowed.incrementAndGet();
                    } else {
                        denied.incrementAndGet();
                    }
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        }

        assertThat(allowed.get()).isEqualTo((int) burst);
        assertThat(denied.get()).isEqualTo(threads - (int) burst);
    }
}
