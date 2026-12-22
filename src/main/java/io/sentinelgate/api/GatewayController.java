package io.sentinelgate.api;

import io.sentinelgate.gateway.ProxyGatewayService;
import io.sentinelgate.gateway.ProxyGatewayService.GatewayResult;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@Tag(name = "Gateway Proxy", description = "Resilient reverse-proxy entry point protected by Auth, Rate Limiter, and Circuit Breaker")
public class GatewayController {

    private final ProxyGatewayService proxyGatewayService;

    public GatewayController(ProxyGatewayService proxyGatewayService) {
        this.proxyGatewayService = proxyGatewayService;
    }

    @Operation(summary = "Proxy a request through SentinelGate resilience pipeline")
    @RequestMapping(
            value = {"/gateway/{serviceId}", "/gateway/{serviceId}/**"},
            method = {RequestMethod.GET, RequestMethod.POST, RequestMethod.PUT, RequestMethod.DELETE}
    )
    public ResponseEntity<Map<String, Object>> proxy(
            @PathVariable String serviceId,
            @RequestHeader(value = "X-Client-Id", required = false) String clientIdHeader,
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestBody(required = false) String body,
            HttpServletRequest request
    ) {
        String effectiveClientId = (clientIdHeader != null && !clientIdHeader.isBlank())
                ? clientIdHeader.trim()
                : request.getRemoteAddr();

        String uri = request.getRequestURI();
        String prefix = "/gateway/" + serviceId;
        String subPath = uri.length() > prefix.length() ? uri.substring(prefix.length()) : "";

        GatewayResult result = proxyGatewayService.handleRequest(
                serviceId,
                request.getMethod(),
                subPath,
                effectiveClientId,
                authorization,
                body
        );

        HttpHeaders responseHeaders = new HttpHeaders();
        result.headers().forEach(responseHeaders::add);

        return ResponseEntity.status(result.statusCode())
                .headers(responseHeaders)
                .body(result.body());
    }
}
