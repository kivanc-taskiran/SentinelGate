package io.sentinelgate.gateway;

import io.sentinelgate.core.circuitbreaker.CircuitBreaker;
import io.sentinelgate.core.circuitbreaker.CircuitBreakerConfig;
import io.sentinelgate.core.circuitbreaker.CircuitBreakerRegistry;
import io.sentinelgate.core.metrics.MetricsCollector;
import io.sentinelgate.core.ratelimit.RateLimitAlgorithm;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Live mutable route registry holding per-service rate-limit policies, circuit-breaker configs,
 * and chaos fault injection profiles.
 */
@Component
public class RouteRegistry {

    private final ConcurrentHashMap<String, RoutePolicy> routes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ChaosConfig> chaosConfigs = new ConcurrentHashMap<>();
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final MetricsCollector metricsCollector;

    public RouteRegistry(CircuitBreakerRegistry circuitBreakerRegistry, MetricsCollector metricsCollector) {
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.metricsCollector = metricsCollector;
        seedDefaultRoutes();
    }

    private void seedDefaultRoutes() {
        registerRoute(
                new RoutePolicy(
                        "auth-service",
                        "Auth & Identity Service",
                        "Session verification, OAuth introspection & token refresh",
                        "sim://auth-service",
                        false,
                        RateLimitAlgorithm.TOKEN_BUCKET,
                        25.0,
                        30L,
                        new CircuitBreakerConfig(50.0, 8, 20, 12_000L, 3)
                ),
                ChaosConfig.healthy(12L)
        );

        registerRoute(
                new RoutePolicy(
                        "payments-api",
                        "Payments Settlement API",
                        "JWT-protected ledger authorizations and idempotent captures",
                        "sim://payments-api",
                        true,
                        RateLimitAlgorithm.TOKEN_BUCKET,
                        15.0,
                        20L,
                        new CircuitBreakerConfig(40.0, 6, 16, 15_000L, 3)
                ),
                ChaosConfig.healthy(18L)
        );

        registerRoute(
                new RoutePolicy(
                        "telemetry-ingest",
                        "Telemetry Ingest Pipeline",
                        "High-throughput IoT & edge event ingestion with sliding-window throttling",
                        "sim://telemetry-ingest",
                        false,
                        RateLimitAlgorithm.SLIDING_WINDOW,
                        35.0,
                        35L,
                        new CircuitBreakerConfig(55.0, 10, 20, 10_000L, 3)
                ),
                ChaosConfig.healthy(8L)
        );

        registerRoute(
                new RoutePolicy(
                        "inventory-core",
                        "Inventory Reservation Core",
                        "Real-time SKU stock reservation & warehouse allocation",
                        "sim://inventory-core",
                        false,
                        RateLimitAlgorithm.TOKEN_BUCKET,
                        20.0,
                        25L,
                        new CircuitBreakerConfig(50.0, 8, 20, 12_000L, 3)
                ),
                ChaosConfig.healthy(14L)
        );
    }

    public void registerRoute(RoutePolicy policy, ChaosConfig chaos) {
        routes.put(policy.serviceId(), policy);
        chaosConfigs.put(policy.serviceId(), chaos);
        circuitBreakerRegistry.getOrCreate(policy.serviceId(), policy.circuitBreaker());
        metricsCollector.registerService(policy.serviceId());
    }

    public Optional<RoutePolicy> findRoute(String serviceId) {
        return Optional.ofNullable(routes.get(serviceId));
    }

    public RoutePolicy requireRoute(String serviceId) {
        RoutePolicy policy = routes.get(serviceId);
        if (policy == null) {
            throw new NoSuchElementException("Unknown serviceId: " + serviceId);
        }
        return policy;
    }

    public ChaosConfig getChaos(String serviceId) {
        requireRoute(serviceId);
        return chaosConfigs.getOrDefault(serviceId, ChaosConfig.healthy(10L));
    }

    public RoutePolicy updatePolicy(
            String serviceId,
            RateLimitAlgorithm algorithm,
            Double requestsPerSecond,
            Long burstCapacity,
            Boolean authRequired,
            Double failureRateThreshold,
            Integer minimumNumberOfCalls,
            Long openDurationMs,
            Integer permittedHalfOpenCalls
    ) {
        RoutePolicy existing = requireRoute(serviceId);
        CircuitBreakerConfig existingCb = existing.circuitBreaker();

        int nextMinCalls = minimumNumberOfCalls != null ? minimumNumberOfCalls : existingCb.minimumNumberOfCalls();
        int nextWindowSize = Math.max(existingCb.slidingWindowSize(), nextMinCalls);

        CircuitBreakerConfig updatedCb = new CircuitBreakerConfig(
                failureRateThreshold != null ? failureRateThreshold : existingCb.failureRateThreshold(),
                nextMinCalls,
                nextWindowSize,
                openDurationMs != null ? openDurationMs : existingCb.openDurationMs(),
                permittedHalfOpenCalls != null ? permittedHalfOpenCalls : existingCb.permittedHalfOpenCalls()
        );

        RoutePolicy updated = new RoutePolicy(
                existing.serviceId(),
                existing.displayName(),
                existing.description(),
                existing.upstreamTarget(),
                authRequired != null ? authRequired : existing.authRequired(),
                algorithm != null ? algorithm : existing.algorithm(),
                requestsPerSecond != null ? requestsPerSecond : existing.requestsPerSecond(),
                burstCapacity != null ? burstCapacity : existing.burstCapacity(),
                updatedCb
        );

        routes.put(serviceId, updated);
        circuitBreakerRegistry.updateConfig(serviceId, updatedCb);
        return updated;
    }

    public ChaosConfig updateChaos(String serviceId, ChaosConfig chaos) {
        requireRoute(serviceId);
        chaosConfigs.put(serviceId, chaos);
        return chaos;
    }

    public CircuitBreaker getCircuitBreaker(String serviceId) {
        RoutePolicy policy = requireRoute(serviceId);
        return circuitBreakerRegistry.getOrCreate(serviceId, policy.circuitBreaker());
    }

    public List<RouteStatusView> listAllViews() {
        return routes.values().stream()
                .sorted(Comparator.comparing(RoutePolicy::serviceId))
                .map(policy -> new RouteStatusView(
                        policy,
                        chaosConfigs.getOrDefault(policy.serviceId(), ChaosConfig.healthy(10L)),
                        circuitBreakerRegistry.getOrCreate(policy.serviceId(), policy.circuitBreaker()).snapshot(),
                        metricsCollector.serviceSnapshot(policy.serviceId())
                ))
                .toList();
    }

    public int routeCount() {
        return routes.size();
    }
}
