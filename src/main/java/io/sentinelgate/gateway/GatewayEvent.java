package io.sentinelgate.gateway;

import java.time.Instant;
import java.util.UUID;

/**
 * Real-time gateway or control-plane event streamed to SSE subscribers.
 */
public record GatewayEvent(
        String id,
        String type,
        String serviceId,
        int statusCode,
        String circuitState,
        double latencyMs,
        String message,
        Instant timestamp
) {
    public static GatewayEvent of(
            String type,
            String serviceId,
            int statusCode,
            String circuitState,
            double latencyMs,
            String message
    ) {
        return new GatewayEvent(
                UUID.randomUUID().toString().substring(0, 8),
                type,
                serviceId,
                statusCode,
                circuitState,
                Math.round(latencyMs * 100.0) / 100.0,
                message,
                Instant.now()
        );
    }
}
