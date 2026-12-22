package io.sentinelgate.api;

import io.sentinelgate.core.auth.JwtClaims;
import io.sentinelgate.core.auth.JwtTokenService;
import io.sentinelgate.core.circuitbreaker.CircuitBreaker;
import io.sentinelgate.core.circuitbreaker.CircuitBreakerRegistry;
import io.sentinelgate.core.circuitbreaker.CircuitSnapshot;
import io.sentinelgate.core.circuitbreaker.CircuitTransitionEvent;
import io.sentinelgate.core.metrics.GatewayMetricsSnapshot;
import io.sentinelgate.core.metrics.MetricsCollector;
import io.sentinelgate.core.ratelimit.RateLimitAlgorithm;
import io.sentinelgate.gateway.ChaosConfig;
import io.sentinelgate.gateway.GatewayEvent;
import io.sentinelgate.gateway.GatewayEventBus;
import io.sentinelgate.gateway.ProxyGatewayService;
import io.sentinelgate.gateway.ProxyGatewayService.BurstReport;
import io.sentinelgate.gateway.RoutePolicy;
import io.sentinelgate.gateway.RouteRegistry;
import io.sentinelgate.gateway.RouteStatusView;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
@Tag(name = "Control Plane", description = "Live route policy management, chaos fault injection, virtual-thread burst testing, JWT minting, and SSE telemetry")
public class ControlPlaneController {

    private final RouteRegistry routeRegistry;
    private final ProxyGatewayService proxyGatewayService;
    private final MetricsCollector metricsCollector;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final GatewayEventBus eventBus;
    private final JwtTokenService jwtTokenService;

    public ControlPlaneController(
            RouteRegistry routeRegistry,
            ProxyGatewayService proxyGatewayService,
            MetricsCollector metricsCollector,
            CircuitBreakerRegistry circuitBreakerRegistry,
            GatewayEventBus eventBus,
            JwtTokenService jwtTokenService
    ) {
        this.routeRegistry = routeRegistry;
        this.proxyGatewayService = proxyGatewayService;
        this.metricsCollector = metricsCollector;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.eventBus = eventBus;
        this.jwtTokenService = jwtTokenService;
    }

    public record RoutePolicyUpdateRequest(
            RateLimitAlgorithm algorithm,
            @DecimalMin("0.5") @DecimalMax("10000.0") Double requestsPerSecond,
            @Min(1) @Max(50000) Long burstCapacity,
            Boolean authRequired,
            @DecimalMin("1.0") @DecimalMax("100.0") Double failureRateThreshold,
            @Min(1) @Max(200) Integer minimumNumberOfCalls,
            @Min(50) @Max(300000) Long openDurationMs,
            @Min(1) @Max(50) Integer permittedHalfOpenCalls
    ) {
    }

    public record ChaosUpdateRequest(
            @Min(0) @Max(100) Integer failurePercent,
            @Min(0) @Max(5000) Long artificialLatencyMs,
            @Min(0) @Max(2000) Long jitterMs
    ) {
    }

    public record BurstRequest(
            @Min(1) @Max(200) Integer count,
            String clientId,
            Boolean autoMintDemoAuth
    ) {
    }

    public record TokenRequest(
            String subject,
            List<String> roles,
            @Min(10) @Max(86400) Long ttlSeconds
    ) {
    }

    @Operation(summary = "Gateway health, runtime info, and virtual-thread status")
    @GetMapping("/health")
    public Map<String, Object> health() {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "UP");
        response.put("service", "SentinelGate");
        response.put("version", "1.0.0");
        response.put("javaVersion", System.getProperty("java.version"));
        response.put("virtualThreadsEnabled", true);
        response.put("registeredRoutes", routeRegistry.routeCount());
        response.put("activeSseSubscribers", eventBus.activeSubscribers());
        response.put("uptimeSeconds", metricsCollector.uptimeSeconds());
        response.put("timestamp", Instant.now().toString());
        return response;
    }

    @Operation(summary = "List all registered routes with live policies, chaos settings, circuit state, and metrics")
    @GetMapping("/routes")
    public List<RouteStatusView> listRoutes() {
        return routeRegistry.listAllViews();
    }

    @Operation(summary = "Update a route's rate-limit policy or circuit-breaker thresholds live")
    @PutMapping("/routes/{serviceId}")
    public RouteStatusView updateRoute(
            @PathVariable String serviceId,
            @Valid @RequestBody RoutePolicyUpdateRequest req
    ) {
        RoutePolicy updated = routeRegistry.updatePolicy(
                serviceId,
                req.algorithm(),
                req.requestsPerSecond(),
                req.burstCapacity(),
                req.authRequired(),
                req.failureRateThreshold(),
                req.minimumNumberOfCalls(),
                req.openDurationMs(),
                req.permittedHalfOpenCalls()
        );
        proxyGatewayService.resetRateLimiters(serviceId);

        CircuitSnapshot circuit = routeRegistry.getCircuitBreaker(serviceId).snapshot();
        eventBus.publish(GatewayEvent.of(
                "POLICY_UPDATED",
                serviceId,
                200,
                circuit.state().name(),
                0.0,
                String.format("Policy updated: %s %.1f rps (burst=%d), auth=%s, CB threshold=%.0f%%",
                        updated.algorithm(), updated.requestsPerSecond(), updated.burstCapacity(),
                        updated.authRequired(), updated.circuitBreaker().failureRateThreshold())
        ));

        return new RouteStatusView(
                updated,
                routeRegistry.getChaos(serviceId),
                circuit,
                metricsCollector.serviceSnapshot(serviceId)
        );
    }

    @Operation(summary = "Force-reset a service's circuit breaker back to CLOSED and clear rate-limit state")
    @PostMapping("/routes/{serviceId}/reset-circuit")
    public CircuitSnapshot resetCircuit(@PathVariable String serviceId) {
        CircuitBreaker breaker = routeRegistry.getCircuitBreaker(serviceId);
        breaker.forceReset();
        proxyGatewayService.resetRateLimiters(serviceId);
        return breaker.snapshot();
    }

    @Operation(summary = "Retrieve global and per-service traffic, RPS, and latency percentile metrics")
    @GetMapping("/metrics")
    public GatewayMetricsSnapshot metrics() {
        return metricsCollector.snapshot();
    }

    @Operation(summary = "Subscribe to real-time Server-Sent Events (SSE) for metrics, requests, and circuit transitions")
    @GetMapping(value = "/events/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamEvents() {
        return eventBus.subscribe();
    }

    @Operation(summary = "Fetch recent gateway and control-plane events")
    @GetMapping("/events/recent")
    public List<GatewayEvent> recentEvents() {
        return eventBus.recentEvents();
    }

    @Operation(summary = "Fetch recent circuit-breaker state transitions")
    @GetMapping("/circuits/transitions")
    public List<CircuitTransitionEvent> recentTransitions() {
        return circuitBreakerRegistry.recentTransitions();
    }

    @Operation(summary = "Configure chaos fault injection (failure percentage, artificial latency, jitter) for a service")
    @PostMapping("/chaos/{serviceId}")
    public ChaosConfig updateChaos(
            @PathVariable String serviceId,
            @Valid @RequestBody ChaosUpdateRequest req
    ) {
        ChaosConfig current = routeRegistry.getChaos(serviceId);
        ChaosConfig next = new ChaosConfig(
                req.failurePercent() != null ? req.failurePercent() : current.failurePercent(),
                req.artificialLatencyMs() != null ? req.artificialLatencyMs() : current.artificialLatencyMs(),
                req.jitterMs() != null ? req.jitterMs() : current.jitterMs()
        );
        routeRegistry.updateChaos(serviceId, next);

        String circuitState = routeRegistry.getCircuitBreaker(serviceId).getState().name();
        eventBus.publish(GatewayEvent.of(
                "CHAOS_UPDATED",
                serviceId,
                200,
                circuitState,
                0.0,
                String.format("Chaos updated: failure=%d%%, latency=%dms, jitter=%dms",
                        next.failurePercent(), next.artificialLatencyMs(), next.jitterMs())
        ));
        return next;
    }

    @Operation(summary = "Fire a concurrent burst of requests using Java 21 Virtual Threads against a gateway route")
    @PostMapping("/traffic/burst/{serviceId}")
    public BurstReport triggerBurst(
            @PathVariable String serviceId,
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @Valid @RequestBody(required = false) BurstRequest req
    ) {
        int count = (req != null && req.count() != null) ? req.count() : 40;
        String clientId = (req != null && req.clientId() != null) ? req.clientId() : "dashboard-burst";
        boolean autoMint = (req == null || req.autoMintDemoAuth() == null) || req.autoMintDemoAuth();
        return proxyGatewayService.executeVirtualThreadBurst(serviceId, count, clientId, authorization, autoMint);
    }

    @Operation(summary = "Mint an HMAC-SHA256 (HS256) signed JWT for calling protected gateway routes")
    @PostMapping("/auth/token")
    public ResponseEntity<Map<String, Object>> mintToken(@Valid @RequestBody(required = false) TokenRequest req) {
        String subject = (req != null && req.subject() != null && !req.subject().isBlank())
                ? req.subject().trim()
                : "demo-operator";
        List<String> roles = (req != null && req.roles() != null && !req.roles().isEmpty())
                ? req.roles()
                : List.of("OPERATOR", "PAYMENTS_CLIENT");
        long ttlSeconds = (req != null && req.ttlSeconds() != null) ? req.ttlSeconds() : 3600L;

        String token = jwtTokenService.issueToken(subject, roles, Duration.ofSeconds(ttlSeconds));
        JwtClaims claims = jwtTokenService.verifyToken(token);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("token", token);
        body.put("tokenType", "Bearer");
        body.put("subject", claims.subject());
        body.put("roles", claims.roles());
        body.put("issuer", claims.issuer());
        body.put("issuedAt", claims.issuedAt().toString());
        body.put("expiresAt", claims.expiresAt().toString());
        body.put("expiresInSeconds", ttlSeconds);
        return ResponseEntity.ok(body);
    }
}
