package io.sentinelgate.gateway;

import io.sentinelgate.core.circuitbreaker.CircuitBreakerConfig;
import io.sentinelgate.core.ratelimit.RateLimitAlgorithm;

/**
 * Complete gateway route configuration combining upstream target, auth requirement,
 * rate-limiting policy, and circuit-breaker thresholds.
 */
public record RoutePolicy(
        String serviceId,
        String displayName,
        String description,
        String upstreamTarget,
        boolean authRequired,
        RateLimitAlgorithm algorithm,
        double requestsPerSecond,
        long burstCapacity,
        CircuitBreakerConfig circuitBreaker
) {
}
