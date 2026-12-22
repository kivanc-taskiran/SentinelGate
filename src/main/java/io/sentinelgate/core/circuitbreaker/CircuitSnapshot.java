package io.sentinelgate.core.circuitbreaker;

/**
 * Point-in-time read-only telemetry snapshot of a circuit breaker.
 */
public record CircuitSnapshot(
        String serviceId,
        CircuitState state,
        double failureRate,
        int bufferedCalls,
        int failedCalls,
        long rejectedCalls,
        long remainingOpenMs,
        int halfOpenSuccesses,
        CircuitBreakerConfig config
) {
}
