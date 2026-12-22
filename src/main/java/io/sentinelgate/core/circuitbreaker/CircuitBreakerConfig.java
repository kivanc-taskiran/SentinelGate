package io.sentinelgate.core.circuitbreaker;

/**
 * Tunable resilience thresholds for a {@link CircuitBreaker}.
 */
public record CircuitBreakerConfig(
        double failureRateThreshold,
        int minimumNumberOfCalls,
        int slidingWindowSize,
        long openDurationMs,
        int permittedHalfOpenCalls
) {
    public CircuitBreakerConfig {
        if (failureRateThreshold <= 0.0 || failureRateThreshold > 100.0) {
            throw new IllegalArgumentException("failureRateThreshold must be in (0, 100]");
        }
        if (minimumNumberOfCalls < 1) {
            throw new IllegalArgumentException("minimumNumberOfCalls must be >= 1");
        }
        if (slidingWindowSize < minimumNumberOfCalls) {
            throw new IllegalArgumentException("slidingWindowSize must be >= minimumNumberOfCalls");
        }
        if (openDurationMs < 50L) {
            throw new IllegalArgumentException("openDurationMs must be >= 50ms");
        }
        if (permittedHalfOpenCalls < 1) {
            throw new IllegalArgumentException("permittedHalfOpenCalls must be >= 1");
        }
    }

    public static CircuitBreakerConfig defaults() {
        return new CircuitBreakerConfig(50.0, 8, 20, 12_000L, 3);
    }
}
