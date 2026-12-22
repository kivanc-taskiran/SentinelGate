package io.sentinelgate.gateway;

import io.sentinelgate.core.circuitbreaker.CircuitSnapshot;
import io.sentinelgate.core.metrics.ServiceMetricsSnapshot;

/**
 * Combined control-plane view for a single registered gateway route.
 */
public record RouteStatusView(
        RoutePolicy policy,
        ChaosConfig chaos,
        CircuitSnapshot circuit,
        ServiceMetricsSnapshot metrics
) {
}
