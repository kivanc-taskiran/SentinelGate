package io.sentinelgate.core.circuitbreaker;

import java.time.Instant;

/**
 * Immutable audit event emitted whenever a circuit breaker transitions between FSM states.
 */
public record CircuitTransitionEvent(
        String serviceId,
        CircuitState fromState,
        CircuitState toState,
        double failureRate,
        String reason,
        Instant timestamp
) {
}
