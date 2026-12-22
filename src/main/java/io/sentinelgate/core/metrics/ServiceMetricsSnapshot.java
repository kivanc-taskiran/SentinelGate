package io.sentinelgate.core.metrics;

/**
 * Per-service real-time traffic and latency telemetry snapshot.
 */
public record ServiceMetricsSnapshot(
        String serviceId,
        long totalRequests,
        long allowedRequests,
        long rateLimitedRequests,
        long circuitBrokenRequests,
        long unauthorizedRequests,
        long upstreamFailures,
        double currentRps,
        double p50LatencyMs,
        double p95LatencyMs,
        double p99LatencyMs
) {
}
