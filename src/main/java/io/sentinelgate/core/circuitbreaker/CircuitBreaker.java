package io.sentinelgate.core.circuitbreaker;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Thread-safe finite-state-machine Circuit Breaker ({@code CLOSED -> OPEN -> HALF_OPEN -> CLOSED}).
 *
 * <p>Uses a fixed-size circular outcome ring buffer in {@code CLOSED} state, monotonic nanosecond
 * timers for cooldown tracking, bounded trial permits in {@code HALF_OPEN}, and emits immutable
 * {@link CircuitTransitionEvent}s outside the critical section to avoid listener deadlocks.
 */
public class CircuitBreaker {

    private final String serviceId;
    private final LongSupplier nanoTimeSource;
    private final Supplier<Instant> wallClock;
    private final Consumer<CircuitTransitionEvent> transitionListener;
    private final ReentrantLock lock = new ReentrantLock();

    private CircuitBreakerConfig config;
    private CircuitState state = CircuitState.CLOSED;

    // Circular ring buffer for CLOSED state call outcomes (true = failure, false = success)
    private boolean[] outcomeRing;
    private int ringIndex;
    private int bufferedCalls;
    private int failedCalls;

    // OPEN / HALF_OPEN state tracking
    private long openedAtNanos;
    private int halfOpenPermitsIssued;
    private int halfOpenSuccesses;
    private long rejectedCalls;
    private double lastRecordedFailureRate;

    public CircuitBreaker(
            String serviceId,
            CircuitBreakerConfig config,
            Consumer<CircuitTransitionEvent> transitionListener
    ) {
        this(serviceId, config, System::nanoTime, Instant::now, transitionListener);
    }

    public CircuitBreaker(
            String serviceId,
            CircuitBreakerConfig config,
            LongSupplier nanoTimeSource,
            Supplier<Instant> wallClock,
            Consumer<CircuitTransitionEvent> transitionListener
    ) {
        this.serviceId = Objects.requireNonNull(serviceId, "serviceId must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.nanoTimeSource = Objects.requireNonNull(nanoTimeSource, "nanoTimeSource must not be null");
        this.wallClock = Objects.requireNonNull(wallClock, "wallClock must not be null");
        this.transitionListener = transitionListener != null ? transitionListener : ignored -> {};
        this.outcomeRing = new boolean[config.slidingWindowSize()];
    }

    /**
     * Evaluates whether a downstream call may proceed through this circuit breaker.
     *
     * @return {@code true} if permitted, {@code false} if fast-failed ({@code 503})
     */
    public boolean tryAcquirePermission() {
        CircuitTransitionEvent eventToEmit = null;
        boolean permitted;

        lock.lock();
        try {
            long now = nanoTimeSource.getAsLong();

            if (state == CircuitState.CLOSED) {
                permitted = true;
            } else if (state == CircuitState.OPEN) {
                long elapsedNanos = now - openedAtNanos;
                long openDurationNanos = config.openDurationMs() * 1_000_000L;
                if (elapsedNanos >= openDurationNanos) {
                    eventToEmit = transitionLocked(
                            CircuitState.HALF_OPEN,
                            lastRecordedFailureRate,
                            "Open cooldown expired (" + config.openDurationMs() + "ms); allowing "
                                    + config.permittedHalfOpenCalls() + " recovery probe(s)"
                    );
                    halfOpenPermitsIssued = 1;
                    halfOpenSuccesses = 0;
                    permitted = true;
                } else {
                    rejectedCalls++;
                    permitted = false;
                }
            } else {
                // HALF_OPEN: allow only up to permittedHalfOpenCalls probes
                if (halfOpenPermitsIssued < config.permittedHalfOpenCalls()) {
                    halfOpenPermitsIssued++;
                    permitted = true;
                } else {
                    rejectedCalls++;
                    permitted = false;
                }
            }
        } finally {
            lock.unlock();
        }

        if (eventToEmit != null) {
            transitionListener.accept(eventToEmit);
        }
        return permitted;
    }

    /**
     * Records a successful upstream invocation.
     */
    public void onSuccess() {
        CircuitTransitionEvent eventToEmit = null;

        lock.lock();
        try {
            if (state == CircuitState.CLOSED) {
                recordOutcomeLocked(false);
            } else if (state == CircuitState.HALF_OPEN) {
                halfOpenSuccesses++;
                if (halfOpenSuccesses >= config.permittedHalfOpenCalls()) {
                    resetRingLocked();
                    halfOpenPermitsIssued = 0;
                    halfOpenSuccesses = 0;
                    lastRecordedFailureRate = 0.0;
                    eventToEmit = transitionLocked(
                            CircuitState.CLOSED,
                            0.0,
                            "All " + config.permittedHalfOpenCalls() + " half-open recovery probes succeeded"
                    );
                }
            }
        } finally {
            lock.unlock();
        }

        if (eventToEmit != null) {
            transitionListener.accept(eventToEmit);
        }
    }

    /**
     * Records a failed upstream invocation (timeout, 5xx, or connection failure).
     */
    public void onFailure() {
        CircuitTransitionEvent eventToEmit = null;

        lock.lock();
        try {
            long now = nanoTimeSource.getAsLong();

            if (state == CircuitState.CLOSED) {
                recordOutcomeLocked(true);
                if (bufferedCalls >= config.minimumNumberOfCalls()) {
                    double failureRate = computeFailureRateLocked();
                    if (failureRate >= config.failureRateThreshold()) {
                        openedAtNanos = now;
                        lastRecordedFailureRate = failureRate;
                        eventToEmit = transitionLocked(
                                CircuitState.OPEN,
                                failureRate,
                                String.format("Failure rate %.1f%% >= threshold %.1f%% (%d/%d calls failed)",
                                        failureRate, config.failureRateThreshold(), failedCalls, bufferedCalls)
                        );
                    }
                }
            } else if (state == CircuitState.HALF_OPEN) {
                openedAtNanos = now;
                halfOpenPermitsIssued = 0;
                halfOpenSuccesses = 0;
                lastRecordedFailureRate = 100.0;
                eventToEmit = transitionLocked(
                        CircuitState.OPEN,
                        100.0,
                        "Half-open recovery probe failed; re-opening circuit"
                );
            }
        } finally {
            lock.unlock();
        }

        if (eventToEmit != null) {
            transitionListener.accept(eventToEmit);
        }
    }

    /**
     * Updates circuit breaker thresholds live without restarting the service.
     */
    public void updateConfig(CircuitBreakerConfig newConfig) {
        Objects.requireNonNull(newConfig, "newConfig must not be null");
        lock.lock();
        try {
            boolean windowChanged = newConfig.slidingWindowSize() != this.config.slidingWindowSize();
            this.config = newConfig;
            if (windowChanged) {
                this.outcomeRing = new boolean[newConfig.slidingWindowSize()];
                resetRingLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Forces the circuit back to {@link CircuitState#CLOSED} and clears failure counters.
     */
    public void forceReset() {
        CircuitTransitionEvent eventToEmit = null;

        lock.lock();
        try {
            CircuitState previous = this.state;
            resetRingLocked();
            halfOpenPermitsIssued = 0;
            halfOpenSuccesses = 0;
            lastRecordedFailureRate = 0.0;
            if (previous != CircuitState.CLOSED) {
                eventToEmit = transitionLocked(
                        CircuitState.CLOSED,
                        0.0,
                        "Manual operator reset via control plane"
                );
            }
        } finally {
            lock.unlock();
        }

        if (eventToEmit != null) {
            transitionListener.accept(eventToEmit);
        }
    }

    public CircuitState getState() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    public CircuitSnapshot snapshot() {
        lock.lock();
        try {
            long remainingOpenMs = 0L;
            if (state == CircuitState.OPEN) {
                long elapsedMs = (nanoTimeSource.getAsLong() - openedAtNanos) / 1_000_000L;
                remainingOpenMs = Math.max(0L, config.openDurationMs() - elapsedMs);
            }
            double rate = state == CircuitState.CLOSED ? computeFailureRateLocked() : lastRecordedFailureRate;
            return new CircuitSnapshot(
                    serviceId,
                    state,
                    Math.round(rate * 10.0) / 10.0,
                    bufferedCalls,
                    failedCalls,
                    rejectedCalls,
                    remainingOpenMs,
                    halfOpenSuccesses,
                    config
            );
        } finally {
            lock.unlock();
        }
    }

    public String getServiceId() {
        return serviceId;
    }

    private void recordOutcomeLocked(boolean failed) {
        if (bufferedCalls == outcomeRing.length) {
            if (outcomeRing[ringIndex]) {
                failedCalls--;
            }
        } else {
            bufferedCalls++;
        }
        outcomeRing[ringIndex] = failed;
        if (failed) {
            failedCalls++;
        }
        ringIndex = (ringIndex + 1) % outcomeRing.length;
        lastRecordedFailureRate = computeFailureRateLocked();
    }

    private double computeFailureRateLocked() {
        if (bufferedCalls == 0) {
            return 0.0;
        }
        return (failedCalls * 100.0) / bufferedCalls;
    }

    private void resetRingLocked() {
        for (int i = 0; i < outcomeRing.length; i++) {
            outcomeRing[i] = false;
        }
        ringIndex = 0;
        bufferedCalls = 0;
        failedCalls = 0;
    }

    private CircuitTransitionEvent transitionLocked(CircuitState target, double failureRate, String reason) {
        CircuitState previous = this.state;
        this.state = target;
        return new CircuitTransitionEvent(
                serviceId,
                previous,
                target,
                Math.round(failureRate * 10.0) / 10.0,
                reason,
                wallClock.get()
        );
    }
}
