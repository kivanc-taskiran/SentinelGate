package io.sentinelgate.core.ratelimit;

/**
 * Immutable decision returned by a rate limiter evaluation.
 *
 * @param allowed         whether the request is permitted to proceed
 * @param remainingTokens remaining capacity available immediately after this decision
 * @param retryAfterMs    suggested wait time in milliseconds before retrying (0 when allowed)
 * @param limit           configured capacity / limit evaluated for this decision
 * @param algorithm       rate-limiting algorithm that produced this decision
 */
public record RateLimitDecision(
        boolean allowed,
        long remainingTokens,
        long retryAfterMs,
        long limit,
        RateLimitAlgorithm algorithm
) {
}
