package io.sentinelgate.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.sentinelgate.core.ratelimit.RateLimitAlgorithm;
import io.sentinelgate.gateway.ChaosConfig;
import io.sentinelgate.gateway.ProxyGatewayService;
import io.sentinelgate.gateway.RouteRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class GatewayIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private RouteRegistry routeRegistry;

    @Autowired
    private ProxyGatewayService proxyGatewayService;

    @BeforeEach
    void resetState() {
        for (String svc : new String[]{"auth-service", "payments-api", "telemetry-ingest", "inventory-core"}) {
            routeRegistry.updateChaos(svc, new ChaosConfig(0, 0L, 0L));
            routeRegistry.getCircuitBreaker(svc).forceReset();
        }
        routeRegistry.updatePolicy("auth-service", RateLimitAlgorithm.TOKEN_BUCKET, 25.0, 30L, false, 50.0, 8, 12_000L, 3);
        routeRegistry.updatePolicy("payments-api", RateLimitAlgorithm.TOKEN_BUCKET, 15.0, 20L, true, 40.0, 6, 15_000L, 3);
        routeRegistry.updatePolicy("inventory-core", RateLimitAlgorithm.TOKEN_BUCKET, 20.0, 25L, false, 50.0, 8, 12_000L, 3);
        proxyGatewayService.resetRateLimiters("all");
    }

    @Test
    void healthRoutesAndMetricsEndpointsRespondSuccessfully() throws Exception {
        mockMvc.perform(get("/api/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.service").value("SentinelGate"))
                .andExpect(jsonPath("$.virtualThreadsEnabled").value(true));

        mockMvc.perform(get("/api/routes"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(4));

        mockMvc.perform(get("/api/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.services.auth-service").exists());
    }

    @Test
    void proxiesHealthyRequestAndReturnsGatewayHeaders() throws Exception {
        mockMvc.perform(get("/gateway/auth-service/v1/session")
                        .header("X-Client-Id", "it-client-200"))
                .andExpect(status().isOk())
                .andExpect(header().exists("X-RateLimit-Remaining"))
                .andExpect(header().string("X-Circuit-State", "CLOSED"))
                .andExpect(jsonPath("$.service").value("auth-service"))
                .andExpect(jsonPath("$.status").value("OK"))
                .andExpect(jsonPath("$.gateway.clientId").value("it-client-200"));
    }

    @Test
    void enforcesJwtAuthenticationOnProtectedPaymentsRoute() throws Exception {
        // Missing JWT -> 401
        mockMvc.perform(get("/gateway/payments-api/v1/charge")
                        .header("X-Client-Id", "unauth-client"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().exists("WWW-Authenticate"))
                .andExpect(jsonPath("$.error").value("UNAUTHORIZED"));

        // Mint valid JWT -> 200
        MvcResult tokenResult = mockMvc.perform(post("/api/auth/token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"subject\":\"integration-tester\",\"roles\":[\"PAYMENTS\"],\"ttlSeconds\":600}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.token").isNotEmpty())
                .andReturn();

        JsonNode json = objectMapper.readTree(tokenResult.getResponse().getContentAsString());
        String token = json.get("token").asText();

        mockMvc.perform(get("/gateway/payments-api/v1/charge")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.service").value("payments-api"))
                .andExpect(jsonPath("$.gateway.authenticatedSubject").value("integration-tester"));
    }

    @Test
    void returns429WithRetryAfterWhenRateLimitExhausted() throws Exception {
        // Tighten auth-service to burst=2, rps=1
        mockMvc.perform(put("/api/routes/auth-service")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"algorithm\":\"TOKEN_BUCKET\",\"requestsPerSecond\":1.0,\"burstCapacity\":2}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.policy.burstCapacity").value(2));

        mockMvc.perform(get("/gateway/auth-service/ping").header("X-Client-Id", "rl-client"))
                .andExpect(status().isOk());
        mockMvc.perform(get("/gateway/auth-service/ping").header("X-Client-Id", "rl-client"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/gateway/auth-service/ping").header("X-Client-Id", "rl-client"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"))
                .andExpect(header().exists("X-RateLimit-Retry-After-Ms"))
                .andExpect(jsonPath("$.error").value("RATE_LIMIT_EXCEEDED"));
    }

    @Test
    void tripsCircuitBreakerTo503UnderChaosOutageAndResetsCleanly() throws Exception {
        // Configure fast-tripping circuit breaker (minCalls=4, threshold=50%)
        mockMvc.perform(put("/api/routes/inventory-core")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"requestsPerSecond\":100.0,\"burstCapacity\":100,\"failureRateThreshold\":50.0,\"minimumNumberOfCalls\":4,\"openDurationMs\":30000}"))
                .andExpect(status().isOk());

        // Inject 100% failure chaos
        mockMvc.perform(post("/api/chaos/inventory-core")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"failurePercent\":100,\"artificialLatencyMs\":0,\"jitterMs\":0}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.failurePercent").value(100));

        // First 4 calls hit failing upstream (502) and trip circuit to OPEN
        for (int i = 0; i < 4; i++) {
            mockMvc.perform(get("/gateway/inventory-core/sku/42").header("X-Client-Id", "cb-client"))
                    .andExpect(status().isBadGateway());
        }

        // Next call fast-fails with 503 CIRCUIT_BREAKER_OPEN
        mockMvc.perform(get("/gateway/inventory-core/sku/42").header("X-Client-Id", "cb-client"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("X-Circuit-State", "OPEN"))
                .andExpect(header().exists("Retry-After"))
                .andExpect(jsonPath("$.error").value("CIRCUIT_BREAKER_OPEN"));

        // Recover chaos + reset circuit -> 200 OK again
        mockMvc.perform(post("/api/chaos/inventory-core")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"failurePercent\":0,\"artificialLatencyMs\":0,\"jitterMs\":0}"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/routes/inventory-core/reset-circuit"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("CLOSED"));

        mockMvc.perform(get("/gateway/inventory-core/sku/42").header("X-Client-Id", "cb-client"))
                .andExpect(status().isOk());
    }

    @Test
    void executesVirtualThreadTrafficBurstAndUpdatesMetrics() throws Exception {
        MvcResult burstResult = mockMvc.perform(post("/api/traffic/burst/telemetry-ingest")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"count\":25,\"clientId\":\"vt-burst-it\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalSent").value(25))
                .andExpect(jsonPath("$.executedOnVirtualThreads").value(true))
                .andReturn();

        JsonNode report = objectMapper.readTree(burstResult.getResponse().getContentAsString());
        assertThat(report.get("status200").asInt() + report.get("status429").asInt()).isEqualTo(25);

        mockMvc.perform(get("/api/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRequests", greaterThanOrEqualTo(25)));
    }

    @Test
    void servesEmbeddedControlPlaneDashboardAtRoot() throws Exception {
        mockMvc.perform(get("/"))
                .andExpect(status().isOk());
    }
}
