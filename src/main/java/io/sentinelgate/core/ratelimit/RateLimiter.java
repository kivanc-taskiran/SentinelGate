package io.sentinelgate.core.ratelimit;

/**
 * Thread-safe rate limiter contract keyed by logical client/route identity.
 */
public interface RateLimiter {

    /**
     * Attempts to acquire a single permit for {@code key}.
     *
     * @param key              partition key (typically {@code serviceId:clientId})
     * @param permitsPerSecond sustained refill rate in requests per second
     * @param burstCapacity    maximum burst capacity
     * @return immutable {@link RateLimitDecision}
     */
    RateLimitDecision tryAcquire(String key, double permitsPerSecond, long burstCapacity);

    RateLimitAlgorithm algorithm();

    void reset(String key);

    void resetAll();
}
