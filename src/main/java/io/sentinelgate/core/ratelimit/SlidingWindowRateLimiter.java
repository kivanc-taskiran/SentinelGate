package io.sentinelgate.core.ratelimit;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Lock-free per-key Sliding Window Counter rate limiter using monotonic nanosecond time.
 *
 * <p>Eliminates fixed-window boundary burst spikes by interpolating the previous window's count
 * proportionally to how far the current window has progressed:
 * <pre>
 *   estimatedCount = previousCount * (1.0 - elapsedInCurrentWindow / windowDuration) + currentCount
 * </pre>
 */
@Component
public class SlidingWindowRateLimiter implements RateLimiter {

    private static final long DEFAULT_WINDOW_NANOS = Duration.ofSeconds(1).toNanos();

    private final ConcurrentHashMap<String, AtomicReference<WindowSnapshot>> windows = new ConcurrentHashMap<>();
    private final LongSupplier nanoTimeSource;
    private final long windowDurationNanos;

    public SlidingWindowRateLimiter() {
        this(System::nanoTime, DEFAULT_WINDOW_NANOS);
    }

    public SlidingWindowRateLimiter(LongSupplier nanoTimeSource, Duration windowDuration) {
        this(nanoTimeSource, Objects.requireNonNull(windowDuration, "windowDuration must not be null").toNanos());
    }

    private SlidingWindowRateLimiter(LongSupplier nanoTimeSource, long windowDurationNanos) {
        this.nanoTimeSource = Objects.requireNonNull(nanoTimeSource, "nanoTimeSource must not be null");
        if (windowDurationNanos <= 0L) {
            throw new IllegalArgumentException("windowDuration must be positive");
        }
        this.windowDurationNanos = windowDurationNanos;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, double permitsPerSecond, long burstCapacity) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Rate limit key must not be blank");
        }
        if (permitsPerSecond <= 0.0 || !Double.isFinite(permitsPerSecond)) {
            throw new IllegalArgumentException("permitsPerSecond must be finite and > 0");
        }
        if (burstCapacity <= 0L) {
            throw new IllegalArgumentException("burstCapacity must be > 0");
        }

        double windowSeconds = windowDurationNanos / 1_000_000_000.0;
        long windowLimit = Math.max(1L, Math.min(burstCapacity, (long) Math.floor(permitsPerSecond * windowSeconds + 1e-9)));
        return tryAcquireWindow(key, windowLimit);
    }

    /**
     * Direct evaluation against an explicit maximum request count per window.
     */
    public RateLimitDecision tryAcquireWindow(String key, long maxRequestsPerWindow) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Rate limit key must not be blank");
        }
        if (maxRequestsPerWindow <= 0L) {
            throw new IllegalArgumentException("maxRequestsPerWindow must be > 0");
        }

        long now = nanoTimeSource.getAsLong();
        AtomicReference<WindowSnapshot> ref = windows.computeIfAbsent(
                key,
                ignored -> new AtomicReference<>(new WindowSnapshot(now, 0L, 0L))
        );

        while (true) {
            WindowSnapshot current = ref.get();
            WindowSnapshot rolled = advanceWindow(current, now);
            long elapsedNanos = Math.max(0L, now - rolled.windowStartNanos());
            double elapsedFraction = Math.min(1.0, (double) elapsedNanos / windowDurationNanos);
            double previousWeight = 1.0 - elapsedFraction;
            double estimatedCount = (rolled.previousCount() * previousWeight) + rolled.currentCount();

            if (estimatedCount + 1.0 <= maxRequestsPerWindow + 1e-9) {
                WindowSnapshot next = new WindowSnapshot(
                        rolled.windowStartNanos(),
                        rolled.previousCount(),
                        rolled.currentCount() + 1L
                );
                if (ref.compareAndSet(current, next)) {
                    long remaining = Math.max(0L, (long) Math.floor(maxRequestsPerWindow - (estimatedCount + 1.0)));
                    return new RateLimitDecision(
                            true,
                            remaining,
                            0L,
                            maxRequestsPerWindow,
                            RateLimitAlgorithm.SLIDING_WINDOW
                    );
                }
            } else {
                // Compute precise wait time until weighted estimate drops enough for 1 permit
                long retryAfterMs = computeRetryAfterMs(rolled, elapsedNanos, maxRequestsPerWindow);
                if (ref.compareAndSet(current, rolled)) {
                    return new RateLimitDecision(
                            false,
                            0L,
                            retryAfterMs,
                            maxRequestsPerWindow,
                            RateLimitAlgorithm.SLIDING_WINDOW
                    );
                }
            }
        }
    }

    private WindowSnapshot advanceWindow(WindowSnapshot snapshot, long now) {
        long elapsed = now - snapshot.windowStartNanos();
        if (elapsed < windowDurationNanos) {
            return snapshot;
        }
        long windowsPassed = elapsed / windowDurationNanos;
        long newStart = snapshot.windowStartNanos() + (windowsPassed * windowDurationNanos);
        if (windowsPassed == 1L) {
            return new WindowSnapshot(newStart, snapshot.currentCount(), 0L);
        }
        return new WindowSnapshot(newStart, 0L, 0L);
    }

    private long computeRetryAfterMs(WindowSnapshot rolled, long elapsedNanos, long maxRequests) {
        long remainingInWindowNanos = Math.max(1L, windowDurationNanos - elapsedNanos);
        if (rolled.currentCount() >= maxRequests || rolled.previousCount() == 0L) {
            return Math.max(1L, (long) Math.ceil(remainingInWindowNanos / 1_000_000.0));
        }
        // Solve: prev * (1 - t/W) + curr + 1 <= max  =>  t >= W * (1 - (max - curr - 1) / prev)
        double allowedPrevContribution = Math.max(0.0, (double) (maxRequests - rolled.currentCount() - 1L));
        double requiredElapsedFraction = 1.0 - (allowedPrevContribution / rolled.previousCount());
        long requiredElapsedNanos = (long) Math.ceil(requiredElapsedFraction * windowDurationNanos);
        long waitNanos = Math.max(1L, requiredElapsedNanos - elapsedNanos);
        return Math.max(1L, (long) Math.ceil(Math.min(waitNanos, remainingInWindowNanos) / 1_000_000.0));
    }

    @Override
    public RateLimitAlgorithm algorithm() {
        return RateLimitAlgorithm.SLIDING_WINDOW;
    }

    @Override
    public void reset(String key) {
        windows.remove(key);
    }

    @Override
    public void resetAll() {
        windows.clear();
    }

    private record WindowSnapshot(long windowStartNanos, long previousCount, long currentCount) {
    }
}
