package io.sentinelgate.gateway;

import io.sentinelgate.core.circuitbreaker.CircuitBreakerRegistry;
import io.sentinelgate.core.circuitbreaker.CircuitTransitionEvent;
import io.sentinelgate.core.metrics.MetricsCollector;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Real-time Server-Sent Events (SSE) broadcaster pushing live metrics ticks,
 * circuit-breaker FSM transitions, chaos updates, and gateway traffic events to dashboard clients.
 */
@Component
public class GatewayEventBus {

    private static final int MAX_RECENT_EVENTS = 100;

    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final ConcurrentLinkedDeque<GatewayEvent> recentEvents = new ConcurrentLinkedDeque<>();
    private final MetricsCollector metricsCollector;
    private final CircuitBreakerRegistry circuitBreakerRegistry;

    public GatewayEventBus(MetricsCollector metricsCollector, CircuitBreakerRegistry circuitBreakerRegistry) {
        this.metricsCollector = metricsCollector;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.circuitBreakerRegistry.addTransitionListener(this::onCircuitTransition);
    }

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L); // no server timeout; cleaned up on disconnect/error
        emitters.add(emitter);

        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> {
            emitters.remove(emitter);
            emitter.complete();
        });
        emitter.onError(ex -> emitters.remove(emitter));

        try {
            emitter.send(SseEmitter.event()
                    .name("connected")
                    .data(Map.of(
                            "status", "connected",
                            "metrics", metricsCollector.snapshot(),
                            "circuits", circuitBreakerRegistry.allSnapshots(),
                            "recentEvents", recentEvents()
                    )));
        } catch (IOException ex) {
            emitters.remove(emitter);
        }
        return emitter;
    }

    public void publish(GatewayEvent event) {
        recentEvents.addFirst(event);
        while (recentEvents.size() > MAX_RECENT_EVENTS) {
            recentEvents.pollLast();
        }
        broadcast("gateway-event", event);
    }

    public List<GatewayEvent> recentEvents() {
        return new ArrayList<>(recentEvents);
    }

    public int activeSubscribers() {
        return emitters.size();
    }

    private void onCircuitTransition(CircuitTransitionEvent transition) {
        GatewayEvent event = GatewayEvent.of(
                "CIRCUIT_TRANSITION",
                transition.serviceId(),
                transition.toState().name().equals("OPEN") ? 503 : 200,
                transition.toState().name(),
                0.0,
                String.format("[%s -> %s] %s", transition.fromState(), transition.toState(), transition.reason())
        );
        publish(event);
        broadcast("circuit-transition", transition);
    }

    @Scheduled(fixedRateString = "${sentinelgate.sse.metrics-interval-ms:1000}")
    public void pushMetricsTick() {
        if (emitters.isEmpty()) {
            return;
        }
        Map<String, Object> payload = Map.of(
                "metrics", metricsCollector.snapshot(),
                "circuits", circuitBreakerRegistry.allSnapshots()
        );
        broadcast("metrics", payload);
    }

    private void broadcast(String eventName, Object data) {
        if (emitters.isEmpty()) {
            return;
        }
        List<SseEmitter> dead = new ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name(eventName).data(data));
            } catch (Exception ex) {
                dead.add(emitter);
            }
        }
        if (!dead.isEmpty()) {
            emitters.removeAll(dead);
        }
    }
}
