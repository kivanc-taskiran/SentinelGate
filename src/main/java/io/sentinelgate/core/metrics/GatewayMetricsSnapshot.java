package io.sentinelgate.core.metrics;

import java.time.Instant;
import java.util.Map;

/**
 * Global + per-service real-time gateway telemetry snapshot.
 */
public record GatewayMetricsSnapshot(
        Instant timestamp,
        long uptimeSeconds,
        long totalRequests,
        long allowedRequests,
        long rateLimitedRequests,
        long circuitBrokenRequests,
        long unauthorizedRequests,
        long upstreamFailures,
        double totalRps,
        double p50LatencyMs,
        double p95LatencyMs,
        double p99LatencyMs,
        Map<String, ServiceMetricsSnapshot> services
) {
}
