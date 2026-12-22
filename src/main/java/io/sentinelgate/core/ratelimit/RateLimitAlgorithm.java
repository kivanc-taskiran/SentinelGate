package io.sentinelgate.core.ratelimit;

/**
 * Supported rate limiting strategies selectable per gateway route.
 */
public enum RateLimitAlgorithm {
    TOKEN_BUCKET,
    SLIDING_WINDOW
}
