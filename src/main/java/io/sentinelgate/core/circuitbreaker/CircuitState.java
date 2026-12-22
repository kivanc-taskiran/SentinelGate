package io.sentinelgate.core.circuitbreaker;

/**
 * Finite state machine states for a SentinelGate circuit breaker.
 */
public enum CircuitState {
    /** Normal traffic flow; failures are tracked in a sliding call ring buffer. */
    CLOSED,
    /** Fast-fail state protecting downstream services from cascading overload. */
    OPEN,
    /** Recovery probe state allowing a bounded number of trial calls. */
    HALF_OPEN
}
