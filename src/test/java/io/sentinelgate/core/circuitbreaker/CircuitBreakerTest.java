package io.sentinelgate.core.circuitbreaker;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CircuitBreakerTest {

    @Test
    void transitionsClosedToOpenToHalfOpenToClosedOnRecovery() {
        AtomicLong clockNanos = new AtomicLong(0L);
        List<CircuitTransitionEvent> transitions = new ArrayList<>();
        CircuitBreakerConfig cfg = new CircuitBreakerConfig(50.0, 4, 6, 1_000L, 2);
        CircuitBreaker cb = new CircuitBreaker("payments-api", cfg, clockNanos::get, Instant::now, transitions::add);

        assertThat(cb.getState()).isEqualTo(CircuitState.CLOSED);

        // 2 successes, 2 failures -> 50% >= 50% at minimumNumberOfCalls=4 -> OPEN
        cb.onSuccess();
        cb.onSuccess();
        cb.onFailure();
        assertThat(cb.getState()).isEqualTo(CircuitState.CLOSED);
        cb.onFailure();
        assertThat(cb.getState()).isEqualTo(CircuitState.OPEN);

        // Fast-fails while cooldown is active
        assertThat(cb.tryAcquirePermission()).isFalse();
        assertThat(cb.snapshot().rejectedCalls()).isEqualTo(1L);
        assertThat(cb.snapshot().remainingOpenMs()).isGreaterThan(0L);

        // Advance past 1_000ms cooldown -> HALF_OPEN with 2 permitted probe calls
        clockNanos.addAndGet(1_000_000_000L);
        assertThat(cb.tryAcquirePermission()).isTrue();
        assertThat(cb.getState()).isEqualTo(CircuitState.HALF_OPEN);
        assertThat(cb.tryAcquirePermission()).isTrue();
        // 3rd concurrent probe rejected while only 2 permitted
        assertThat(cb.tryAcquirePermission()).isFalse();

        // Both probes succeed -> CLOSED
        cb.onSuccess();
        assertThat(cb.getState()).isEqualTo(CircuitState.HALF_OPEN);
        cb.onSuccess();
        assertThat(cb.getState()).isEqualTo(CircuitState.CLOSED);

        assertThat(transitions)
                .extracting(CircuitTransitionEvent::fromState, CircuitTransitionEvent::toState)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(CircuitState.CLOSED, CircuitState.OPEN),
                        org.assertj.core.groups.Tuple.tuple(CircuitState.OPEN, CircuitState.HALF_OPEN),
                        org.assertj.core.groups.Tuple.tuple(CircuitState.HALF_OPEN, CircuitState.CLOSED)
                );
    }

    @Test
    void reopensImmediatelyWhenHalfOpenProbeFails() {
        AtomicLong clockNanos = new AtomicLong(0L);
        CircuitBreakerConfig cfg = new CircuitBreakerConfig(50.0, 2, 4, 500L, 2);
        CircuitBreaker cb = new CircuitBreaker("auth-service", cfg, clockNanos::get, Instant::now, null);

        cb.onFailure();
        cb.onFailure();
        assertThat(cb.getState()).isEqualTo(CircuitState.OPEN);

        clockNanos.addAndGet(600_000_000L);
        assertThat(cb.tryAcquirePermission()).isTrue();
        assertThat(cb.getState()).isEqualTo(CircuitState.HALF_OPEN);

        cb.onFailure();
        assertThat(cb.getState()).isEqualTo(CircuitState.OPEN);
        assertThat(cb.tryAcquirePermission()).isFalse();
    }

    @Test
    void ringBufferEvictsOldFailuresAndForceResetClearsState() {
        AtomicLong clockNanos = new AtomicLong(0L);
        CircuitBreakerConfig cfg = new CircuitBreakerConfig(75.0, 4, 4, 500L, 1);
        CircuitBreaker cb = new CircuitBreaker("inventory-core", cfg, clockNanos::get, Instant::now, null);

        // 2 failures + 2 successes = 50% < 75% (stays CLOSED)
        cb.onFailure();
        cb.onFailure();
        cb.onSuccess();
        cb.onSuccess();
        assertThat(cb.getState()).isEqualTo(CircuitState.CLOSED);
        assertThat(cb.snapshot().failureRate()).isEqualTo(50.0);

        // 2 more successes overwrite the 2 old failures -> 0%
        cb.onSuccess();
        cb.onSuccess();
        assertThat(cb.snapshot().failureRate()).isEqualTo(0.0);

        // Trip to OPEN, then forceReset -> CLOSED
        cb.onFailure();
        cb.onFailure();
        cb.onFailure();
        assertThat(cb.getState()).isEqualTo(CircuitState.OPEN);

        cb.forceReset();
        assertThat(cb.getState()).isEqualTo(CircuitState.CLOSED);
        assertThat(cb.snapshot().bufferedCalls()).isZero();
        assertThat(cb.snapshot().failedCalls()).isZero();
    }

    @Test
    void validatesConfigConstraints() {
        assertThatThrownBy(() -> new CircuitBreakerConfig(0.0, 5, 10, 1000L, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CircuitBreakerConfig(50.0, 10, 5, 1000L, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CircuitBreakerConfig(50.0, 5, 10, 10L, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
