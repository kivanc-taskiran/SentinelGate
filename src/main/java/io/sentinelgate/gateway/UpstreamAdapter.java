package io.sentinelgate.gateway;

import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Upstream execution adapter supporting both:
 * <ul>
 *   <li>{@code sim://<service>} deterministic/chaos-injectable simulated microservices (ideal for demos &amp; tests)</li>
 *   <li>{@code http://} / {@code https://} live upstream proxying via Java 21 {@link HttpClient}</li>
 * </ul>
 */
@Component
public class UpstreamAdapter {

    public static class UpstreamFailureException extends RuntimeException {
        private final int upstreamStatus;

        public UpstreamFailureException(String message, int upstreamStatus) {
            super(message);
            this.upstreamStatus = upstreamStatus;
        }

        public int getUpstreamStatus() {
            return upstreamStatus;
        }
    }

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    public Map<String, Object> invoke(
            RoutePolicy route,
            ChaosConfig chaos,
            String method,
            String subPath,
            String body
    ) {
        if (route.upstreamTarget().startsWith("http://") || route.upstreamTarget().startsWith("https://")) {
            return invokeHttp(route, method, subPath, body);
        }
        return invokeSimulated(route, chaos, method, subPath);
    }

    private Map<String, Object> invokeSimulated(
            RoutePolicy route,
            ChaosConfig chaos,
            String method,
            String subPath
    ) {
        long delayMs = chaos.artificialLatencyMs();
        if (chaos.jitterMs() > 0L) {
            delayMs += ThreadLocalRandom.current().nextLong(chaos.jitterMs() + 1L);
        }
        if (delayMs > 0L) {
            try {
                // Virtual-thread-friendly park (does not block platform carrier threads)
                Thread.sleep(delayMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new UpstreamFailureException("Upstream call interrupted", 502);
            }
        }

        int failurePercent = chaos.failurePercent();
        if (failurePercent > 0) {
            int roll = ThreadLocalRandom.current().nextInt(100);
            if (roll < failurePercent) {
                throw new UpstreamFailureException(
                        "Simulated upstream 500 error on " + route.serviceId()
                                + " (chaos failurePercent=" + failurePercent + "%)",
                        500
                );
            }
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("service", route.serviceId());
        payload.put("upstream", route.upstreamTarget());
        payload.put("method", method);
        payload.put("path", subPath.isEmpty() ? "/" : subPath);
        payload.put("status", "OK");
        payload.put("handledByThread", Thread.currentThread().toString());
        payload.put("virtualThread", Thread.currentThread().isVirtual());
        payload.put("simulatedLatencyMs", delayMs);
        payload.put("timestamp", Instant.now().toString());
        return payload;
    }

    private Map<String, Object> invokeHttp(
            RoutePolicy route,
            String method,
            String subPath,
            String body
    ) {
        try {
            String base = route.upstreamTarget().endsWith("/")
                    ? route.upstreamTarget().substring(0, route.upstreamTarget().length() - 1)
                    : route.upstreamTarget();
            String targetUrl = base + (subPath.startsWith("/") || subPath.isEmpty() ? subPath : "/" + subPath);

            HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(URI.create(targetUrl))
                    .timeout(Duration.ofSeconds(4));

            HttpRequest.BodyPublisher publisher = (body == null || body.isEmpty())
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body);

            builder.method(method, publisher);
            HttpResponse<String> response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() >= 500) {
                throw new UpstreamFailureException(
                        "HTTP upstream returned status " + response.statusCode(),
                        response.statusCode()
                );
            }

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("service", route.serviceId());
            payload.put("upstream", targetUrl);
            payload.put("upstreamStatus", response.statusCode());
            payload.put("body", response.body());
            payload.put("virtualThread", Thread.currentThread().isVirtual());
            payload.put("timestamp", Instant.now().toString());
            return payload;
        } catch (UpstreamFailureException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new UpstreamFailureException("HTTP upstream invocation failed: " + ex.getMessage(), 502);
        }
    }
}
