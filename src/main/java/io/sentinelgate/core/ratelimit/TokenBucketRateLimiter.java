package io.sentinelgate.core.ratelimit;

import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Lock-free per-key Token Bucket rate limiter backed by {@link ConcurrentHashMap},
 * compare-and-swap ({@link AtomicReference}) bucket snapshots, and a monotonic nanosecond clock.
 *
 * <p>Each key starts with a full bucket of {@code burstCapacity} tokens and refills continuously
 * at {@code permitsPerSecond} tokens per second.
 */
@Component
public class TokenBucketRateLimiter implements RateLimiter {

    private static final double NANOS_PER_SECOND = 1_000_000_000.0;

    private final ConcurrentHashMap<String, AtomicReference<BucketSnapshot>> buckets = new ConcurrentHashMap<>();
    private final LongSupplier nanoTimeSource;

    public TokenBucketRateLimiter() {
        this(System::nanoTime);
    }

    public TokenBucketRateLimiter(LongSupplier nanoTimeSource) {
        this.nanoTimeSource = Objects.requireNonNull(nanoTimeSource, "nanoTimeSource must not be null");
    }

    @Override
    public RateLimitDecision tryAcquire(String key, double permitsPerSecond, long burstCapacity) {
        validateArgs(key, permitsPerSecond, burstCapacity);

        long now = nanoTimeSource.getAsLong();
        AtomicReference<BucketSnapshot> ref = buckets.computeIfAbsent(
                key,
                ignored -> new AtomicReference<>(new BucketSnapshot(burstCapacity, now))
        );

        while (true) {
            BucketSnapshot current = ref.get();
            long elapsedNanos = Math.max(0L, now - current.lastRefillNanos());
            double refilledTokens = Math.min(
                    (double) burstCapacity,
                    current.tokens() + (elapsedNanos / NANOS_PER_SECOND) * permitsPerSecond
            );

            if (refilledTokens >= 1.0) {
                double remaining = refilledTokens - 1.0;
                BucketSnapshot updated = new BucketSnapshot(remaining, now);
                if (ref.compareAndSet(current, updated)) {
                    return new RateLimitDecision(
                            true,
                            (long) Math.floor(remaining),
                            0L,
                            burstCapacity,
                            RateLimitAlgorithm.TOKEN_BUCKET
                    );
                }
            } else {
                // Keep refilled fractional tokens and timestamp consistent when rejecting
                BucketSnapshot updated = new BucketSnapshot(refilledTokens, now);
                if (ref.compareAndSet(current, updated)) {
                    double deficit = 1.0 - refilledTokens;
                    long retryAfterMs = Math.max(1L, (long) Math.ceil((deficit / permitsPerSecond) * 1000.0));
                    return new RateLimitDecision(
                            false,
                            0L,
                            retryAfterMs,
                            burstCapacity,
                            RateLimitAlgorithm.TOKEN_BUCKET
                    );
                }
            }
        }
    }

    @Override
    public RateLimitAlgorithm algorithm() {
        return RateLimitAlgorithm.TOKEN_BUCKET;
    }

    @Override
    public void reset(String key) {
        buckets.remove(key);
    }

    @Override
    public void resetAll() {
        buckets.clear();
    }

    public int trackedKeyCount() {
        return buckets.size();
    }

    private static void validateArgs(String key, double permitsPerSecond, long burstCapacity) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Rate limit key must not be blank");
        }
        if (permitsPerSecond <= 0.0 || !Double.isFinite(permitsPerSecond)) {
            throw new IllegalArgumentException("permitsPerSecond must be finite and > 0");
        }
        if (burstCapacity <= 0L) {
            throw new IllegalArgumentException("burstCapacity must be > 0");
        }
    }

    private record BucketSnapshot(double tokens, long lastRefillNanos) {
    }
}
