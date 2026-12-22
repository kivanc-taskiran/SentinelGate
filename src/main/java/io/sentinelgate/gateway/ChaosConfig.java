package io.sentinelgate.gateway;

/**
 * Injectable chaos fault configuration for simulating degraded or failing upstreams.
 */
public record ChaosConfig(
        int failurePercent,
        long artificialLatencyMs,
        long jitterMs
) {
    public ChaosConfig {
        if (failurePercent < 0 || failurePercent > 100) {
            throw new IllegalArgumentException("failurePercent must be in [0, 100]");
        }
        if (artificialLatencyMs < 0 || artificialLatencyMs > 5_000) {
            throw new IllegalArgumentException("artificialLatencyMs must be in [0, 5000]");
        }
        if (jitterMs < 0 || jitterMs > 2_000) {
            throw new IllegalArgumentException("jitterMs must be in [0, 2000]");
        }
    }

    public static ChaosConfig healthy(long baseLatencyMs) {
        return new ChaosConfig(0, baseLatencyMs, 8L);
    }
}
