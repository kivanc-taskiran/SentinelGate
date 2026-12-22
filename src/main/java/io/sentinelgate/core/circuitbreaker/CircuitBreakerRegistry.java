package io.sentinelgate.core.circuitbreaker;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Registry managing per-service {@link CircuitBreaker} instances, transition history,
 * and live transition listeners (such as SSE telemetry broadcasters).
 */
@Component
public class CircuitBreakerRegistry {

    private static final int MAX_TRANSITION_HISTORY = 100;

    private final ConcurrentHashMap<String, CircuitBreaker> breakers = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<CircuitTransitionEvent> transitionHistory = new ConcurrentLinkedDeque<>();
    private final CopyOnWriteArrayList<Consumer<CircuitTransitionEvent>> listeners = new CopyOnWriteArrayList<>();

    public CircuitBreaker getOrCreate(String serviceId, CircuitBreakerConfig config) {
        return breakers.computeIfAbsent(
                serviceId,
                id -> new CircuitBreaker(id, config, this::handleTransition)
        );
    }

    public CircuitBreaker get(String serviceId) {
        return breakers.get(serviceId);
    }

    public void updateConfig(String serviceId, CircuitBreakerConfig config) {
        CircuitBreaker breaker = breakers.get(serviceId);
        if (breaker != null) {
            breaker.updateConfig(config);
        } else {
            getOrCreate(serviceId, config);
        }
    }

    public Map<String, CircuitSnapshot> allSnapshots() {
        ConcurrentHashMap<String, CircuitSnapshot> snapshots = new ConcurrentHashMap<>();
        breakers.forEach((id, cb) -> snapshots.put(id, cb.snapshot()));
        return snapshots;
    }

    public List<CircuitTransitionEvent> recentTransitions() {
        return new ArrayList<>(transitionHistory);
    }

    public void addTransitionListener(Consumer<CircuitTransitionEvent> listener) {
        listeners.add(listener);
    }

    private void handleTransition(CircuitTransitionEvent event) {
        transitionHistory.addFirst(event);
        while (transitionHistory.size() > MAX_TRANSITION_HISTORY) {
            transitionHistory.pollLast();
        }
        for (Consumer<CircuitTransitionEvent> listener : listeners) {
            try {
                listener.accept(event);
            } catch (Exception ignored) {
                // Listener exceptions must never break circuit breaker state transitions
            }
        }
    }
}
