package io.sentinelgate.gateway;

import io.sentinelgate.core.auth.JwtClaims;
import io.sentinelgate.core.auth.JwtTokenService;
import io.sentinelgate.core.auth.JwtValidationException;
import io.sentinelgate.core.circuitbreaker.CircuitBreaker;
import io.sentinelgate.core.circuitbreaker.CircuitSnapshot;
import io.sentinelgate.core.metrics.MetricsCollector;
import io.sentinelgate.core.metrics.MetricsCollector.RequestOutcome;
import io.sentinelgate.core.ratelimit.RateLimitAlgorithm;
import io.sentinelgate.core.ratelimit.RateLimitDecision;
import io.sentinelgate.core.ratelimit.RateLimiter;
import io.sentinelgate.core.ratelimit.SlidingWindowRateLimiter;
import io.sentinelgate.core.ratelimit.TokenBucketRateLimiter;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Core SentinelGate reverse-proxy execution pipeline:
 * <ol>
 *   <li>Route Resolution</li>
 *   <li>HMAC-SHA256 JWT Verification (for protected routes)</li>
 *   <li>Per-Client/Route Rate Limiting (Token Bucket or Sliding Window)</li>
 *   <li>Circuit Breaker FSM Guard ({@code CLOSED / OPEN / HALF_OPEN})</li>
 *   <li>Upstream Execution (Virtual-Thread-friendly HTTP or Chaos-Injectable Simulator)</li>
 * </ol>
 */
@Service
public class ProxyGatewayService {

    public record GatewayResult(
            int statusCode,
            Map<String, String> headers,
            Map<String, Object> body,
            double latencyMs
    ) {
    }

    public record BurstReport(
            String serviceId,
            int totalSent,
            int status200,
            int status401,
            int status429,
            int status502,
            int status503,
            double avgLatencyMs,
            long totalDurationMs,
            String circuitStateBefore,
            String circuitStateAfter,
            boolean executedOnVirtualThreads
    ) {
    }

    private final RouteRegistry routeRegistry;
    private final TokenBucketRateLimiter tokenBucketRateLimiter;
    private final SlidingWindowRateLimiter slidingWindowRateLimiter;
    private final JwtTokenService jwtTokenService;
    private final UpstreamAdapter upstreamAdapter;
    private final MetricsCollector metricsCollector;
    private final GatewayEventBus eventBus;

    public ProxyGatewayService(
            RouteRegistry routeRegistry,
            TokenBucketRateLimiter tokenBucketRateLimiter,
            SlidingWindowRateLimiter slidingWindowRateLimiter,
            JwtTokenService jwtTokenService,
            UpstreamAdapter upstreamAdapter,
            MetricsCollector metricsCollector,
            GatewayEventBus eventBus
    ) {
        this.routeRegistry = routeRegistry;
        this.tokenBucketRateLimiter = tokenBucketRateLimiter;
        this.slidingWindowRateLimiter = slidingWindowRateLimiter;
        this.jwtTokenService = jwtTokenService;
        this.upstreamAdapter = upstreamAdapter;
        this.metricsCollector = metricsCollector;
        this.eventBus = eventBus;
    }

    public GatewayResult handleRequest(
            String serviceId,
            String method,
            String subPath,
            String clientId,
            String authorizationHeader,
            String requestBody
    ) {
        long startNanos = System.nanoTime();
        String safeClientId = (clientId == null || clientId.isBlank()) ? "anonymous" : clientId.trim();

        Optional<RoutePolicy> routeOpt = routeRegistry.findRoute(serviceId);
        if (routeOpt.isEmpty()) {
            double latencyMs = elapsedMs(startNanos);
            return new GatewayResult(
                    404,
                    Map.of("X-Gateway-Latency-Ms", formatMs(latencyMs)),
                    Map.of(
                            "error", "ROUTE_NOT_FOUND",
                            "message", "No route registered for serviceId '" + serviceId + "'",
                            "timestamp", Instant.now().toString()
                    ),
                    latencyMs
            );
        }

        RoutePolicy route = routeOpt.get();
        CircuitBreaker circuitBreaker = routeRegistry.getCircuitBreaker(serviceId);
        String initialCircuitState = circuitBreaker.getState().name();

        // 1. JWT Authentication check on protected routes
        JwtClaims verifiedClaims = null;
        if (route.authRequired()) {
            try {
                verifiedClaims = jwtTokenService.verifyToken(authorizationHeader);
            } catch (JwtValidationException ex) {
                long elapsed = System.nanoTime() - startNanos;
                double latencyMs = elapsed / 1_000_000.0;
                metricsCollector.record(serviceId, RequestOutcome.UNAUTHORIZED, elapsed);
                eventBus.publish(GatewayEvent.of(
                        "REQUEST",
                        serviceId,
                        401,
                        initialCircuitState,
                        latencyMs,
                        "401 Unauthorized for client=" + safeClientId + " (" + ex.getMessage() + ")"
                ));
                return new GatewayResult(
                        401,
                        Map.of(
                                "X-Circuit-State", initialCircuitState,
                                "X-Gateway-Latency-Ms", formatMs(latencyMs),
                                "WWW-Authenticate", "Bearer realm=\"SentinelGate\""
                        ),
                        Map.of(
                                "error", "UNAUTHORIZED",
                                "service", serviceId,
                                "message", ex.getMessage(),
                                "hint", "Mint a demo JWT via POST /api/auth/token",
                                "timestamp", Instant.now().toString()
                        ),
                        latencyMs
                );
            }
        }

        // 2. Per-client/route Rate Limiter check
        String rateKey = serviceId + ":" + (verifiedClaims != null ? verifiedClaims.subject() : safeClientId);
        RateLimiter limiter = route.algorithm() == RateLimitAlgorithm.SLIDING_WINDOW
                ? slidingWindowRateLimiter
                : tokenBucketRateLimiter;
        RateLimitDecision decision = limiter.tryAcquire(rateKey, route.requestsPerSecond(), route.burstCapacity());

        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-RateLimit-Limit", String.valueOf(decision.limit()));
        headers.put("X-RateLimit-Remaining", String.valueOf(decision.remainingTokens()));
        headers.put("X-RateLimit-Algorithm", decision.algorithm().name());

        if (!decision.allowed()) {
            long elapsed = System.nanoTime() - startNanos;
            double latencyMs = elapsed / 1_000_000.0;
            String retrySeconds = String.valueOf(Math.max(1L, (long) Math.ceil(decision.retryAfterMs() / 1000.0)));
            headers.put("Retry-After", retrySeconds);
            headers.put("X-RateLimit-Retry-After-Ms", String.valueOf(decision.retryAfterMs()));
            headers.put("X-Circuit-State", initialCircuitState);
            headers.put("X-Gateway-Latency-Ms", formatMs(latencyMs));

            metricsCollector.record(serviceId, RequestOutcome.RATE_LIMITED, elapsed);
            eventBus.publish(GatewayEvent.of(
                    "REQUEST",
                    serviceId,
                    429,
                    initialCircuitState,
                    latencyMs,
                    "429 Rate limited client=" + safeClientId + " via " + decision.algorithm()
                            + " (retry in " + decision.retryAfterMs() + "ms)"
            ));

            return new GatewayResult(
                    429,
                    headers,
                    Map.of(
                            "error", "RATE_LIMIT_EXCEEDED",
                            "service", serviceId,
                            "algorithm", decision.algorithm().name(),
                            "limit", decision.limit(),
                            "retryAfterMs", decision.retryAfterMs(),
                            "timestamp", Instant.now().toString()
                    ),
                    latencyMs
            );
        }

        // 3. Circuit Breaker permission guard
        if (!circuitBreaker.tryAcquirePermission()) {
            long elapsed = System.nanoTime() - startNanos;
            double latencyMs = elapsed / 1_000_000.0;
            CircuitSnapshot snapshot = circuitBreaker.snapshot();
            String retrySeconds = String.valueOf(Math.max(1L, (long) Math.ceil(snapshot.remainingOpenMs() / 1000.0)));

            headers.put("X-Circuit-State", snapshot.state().name());
            headers.put("Retry-After", retrySeconds);
            headers.put("X-Gateway-Latency-Ms", formatMs(latencyMs));

            metricsCollector.record(serviceId, RequestOutcome.CIRCUIT_BROKEN, elapsed);
            eventBus.publish(GatewayEvent.of(
                    "REQUEST",
                    serviceId,
                    503,
                    snapshot.state().name(),
                    latencyMs,
                    "503 Fast-failed by Circuit Breaker (" + snapshot.state() + ", cooldown " + snapshot.remainingOpenMs() + "ms)"
            ));

            return new GatewayResult(
                    503,
                    headers,
                    Map.of(
                            "error", "CIRCUIT_BREAKER_OPEN",
                            "service", serviceId,
                            "circuitState", snapshot.state().name(),
                            "failureRate", snapshot.failureRate(),
                            "remainingOpenMs", snapshot.remainingOpenMs(),
                            "timestamp", Instant.now().toString()
                    ),
                    latencyMs
            );
        }

        // 4. Forward to Upstream Adapter
        try {
            ChaosConfig chaos = routeRegistry.getChaos(serviceId);
            Map<String, Object> upstreamResponse = upstreamAdapter.invoke(route, chaos, method, subPath, requestBody);
            circuitBreaker.onSuccess();

            long elapsed = System.nanoTime() - startNanos;
            double latencyMs = elapsed / 1_000_000.0;
            String finalState = circuitBreaker.getState().name();
            headers.put("X-Circuit-State", finalState);
            headers.put("X-Gateway-Latency-Ms", formatMs(latencyMs));

            metricsCollector.record(serviceId, RequestOutcome.ALLOWED, elapsed);

            Map<String, Object> responseBody = new LinkedHashMap<>(upstreamResponse);
            responseBody.put("gateway", Map.of(
                    "clientId", safeClientId,
                    "authenticatedSubject", verifiedClaims != null ? verifiedClaims.subject() : "anonymous",
                    "circuitState", finalState,
                    "rateLimitAlgorithm", decision.algorithm().name(),
                    "remainingTokens", decision.remainingTokens(),
                    "latencyMs", Math.round(latencyMs * 100.0) / 100.0
            ));

            eventBus.publish(GatewayEvent.of(
                    "REQUEST",
                    serviceId,
                    200,
                    finalState,
                    latencyMs,
                    "200 OK " + method + " /gateway/" + serviceId + subPath + " (" + formatMs(latencyMs) + "ms)"
            ));

            return new GatewayResult(200, headers, responseBody, latencyMs);
        } catch (UpstreamAdapter.UpstreamFailureException ex) {
            circuitBreaker.onFailure();

            long elapsed = System.nanoTime() - startNanos;
            double latencyMs = elapsed / 1_000_000.0;
            String finalState = circuitBreaker.getState().name();
            headers.put("X-Circuit-State", finalState);
            headers.put("X-Gateway-Latency-Ms", formatMs(latencyMs));

            metricsCollector.record(serviceId, RequestOutcome.UPSTREAM_FAILURE, elapsed);
            eventBus.publish(GatewayEvent.of(
                    "REQUEST",
                    serviceId,
                    502,
                    finalState,
                    latencyMs,
                    "502 Upstream failure: " + ex.getMessage() + " [circuit=" + finalState + "]"
            ));

            return new GatewayResult(
                    502,
                    headers,
                    Map.of(
                            "error", "UPSTREAM_FAILURE",
                            "service", serviceId,
                            "circuitState", finalState,
                            "message", ex.getMessage(),
                            "timestamp", Instant.now().toString()
                    ),
                    latencyMs
            );
        }
    }

    /**
     * Fires {@code count} concurrent requests on Java 21 Virtual Threads through the live gateway pipeline.
     */
    public BurstReport executeVirtualThreadBurst(
            String serviceId,
            int count,
            String clientId,
            String authorizationHeader,
            boolean autoMintDemoAuth
    ) {
        RoutePolicy route = routeRegistry.requireRoute(serviceId);
        int boundedCount = Math.max(1, Math.min(count, 200));

        String effectiveAuth = authorizationHeader;
        if (route.authRequired() && (effectiveAuth == null || effectiveAuth.isBlank()) && autoMintDemoAuth) {
            effectiveAuth = "Bearer " + jwtTokenService.issueToken("burst-simulator", List.of("GATEWAY_TESTER"));
        }
        String finalAuth = effectiveAuth;
        String effectiveClient = (clientId == null || clientId.isBlank()) ? "burst-client" : clientId.trim();

        CircuitBreaker cb = routeRegistry.getCircuitBreaker(serviceId);
        String stateBefore = cb.getState().name();

        AtomicInteger c200 = new AtomicInteger();
        AtomicInteger c401 = new AtomicInteger();
        AtomicInteger c429 = new AtomicInteger();
        AtomicInteger c502 = new AtomicInteger();
        AtomicInteger c503 = new AtomicInteger();
        LongAdder totalLatencyMicros = new LongAdder();

        long burstStartNanos = System.nanoTime();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(boundedCount);
            for (int i = 0; i < boundedCount; i++) {
                final int reqNum = i + 1;
                futures.add(executor.submit(() -> {
                    GatewayResult result = handleRequest(
                            serviceId,
                            "GET",
                            "/burst/" + reqNum,
                            effectiveClient,
                            finalAuth,
                            null
                    );
                    totalLatencyMicros.add((long) (result.latencyMs() * 1000.0));
                    switch (result.statusCode()) {
                        case 200 -> c200.incrementAndGet();
                        case 401 -> c401.incrementAndGet();
                        case 429 -> c429.incrementAndGet();
                        case 502 -> c502.incrementAndGet();
                        case 503 -> c503.incrementAndGet();
                        default -> { }
                    }
                }));
            }
            for (Future<?> future : futures) {
                future.get();
            }
        } catch (Exception ex) {
            throw new IllegalStateException("Virtual-thread burst execution failed", ex);
        }

        long totalDurationMs = (System.nanoTime() - burstStartNanos) / 1_000_000L;
        double avgLatencyMs = Math.round(((totalLatencyMicros.sum() / 1000.0) / boundedCount) * 100.0) / 100.0;
        String stateAfter = cb.getState().name();

        eventBus.publish(GatewayEvent.of(
                "BURST_COMPLETE",
                serviceId,
                200,
                stateAfter,
                avgLatencyMs,
                String.format("Virtual-thread burst (%d reqs in %dms): 200=%d, 429=%d, 502=%d, 503=%d [%s -> %s]",
                        boundedCount, totalDurationMs, c200.get(), c429.get(), c502.get(), c503.get(), stateBefore, stateAfter)
        ));

        return new BurstReport(
                serviceId,
                boundedCount,
                c200.get(),
                c401.get(),
                c429.get(),
                c502.get(),
                c503.get(),
                avgLatencyMs,
                totalDurationMs,
                stateBefore,
                stateAfter,
                true
        );
    }

    public void resetRateLimiters(String serviceId) {
        tokenBucketRateLimiter.resetAll();
        slidingWindowRateLimiter.resetAll();
    }

    private static double elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000.0;
    }

    private static String formatMs(double ms) {
        return String.format("%.2f", ms);
    }
}
