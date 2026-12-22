package io.sentinelgate.core.metrics;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Lock-free high-throughput metrics collector using {@link LongAdder} counters,
 * fixed-size {@link AtomicLongArray} latency sample rings, and rolling 10-second RPS buckets.
 */
@Component
public class MetricsCollector {

    public enum RequestOutcome {
        ALLOWED,
        RATE_LIMITED,
        CIRCUIT_BROKEN,
        UNAUTHORIZED,
        UPSTREAM_FAILURE
    }

    private static final int LATENCY_RING_SIZE = 1024;
    private static final int RPS_WINDOW_SECONDS = 10;

    private final Instant startedAt = Instant.now();
    private final MetricBucket globalBucket = new MetricBucket();
    private final ConcurrentHashMap<String, MetricBucket> serviceBuckets = new ConcurrentHashMap<>();

    public void registerService(String serviceId) {
        serviceBuckets.computeIfAbsent(serviceId, ignored -> new MetricBucket());
    }

    public void record(String serviceId, RequestOutcome outcome, long latencyNanos) {
        long latencyMicros = Math.max(0L, latencyNanos / 1_000L);
        long epochSecond = Instant.now().getEpochSecond();

        globalBucket.record(outcome, latencyMicros, epochSecond);
        serviceBuckets.computeIfAbsent(serviceId, ignored -> new MetricBucket())
                .record(outcome, latencyMicros, epochSecond);
    }

    public ServiceMetricsSnapshot serviceSnapshot(String serviceId) {
        MetricBucket bucket = serviceBuckets.computeIfAbsent(serviceId, ignored -> new MetricBucket());
        return bucket.toSnapshot(serviceId, Instant.now().getEpochSecond());
    }

    public GatewayMetricsSnapshot snapshot() {
        Instant now = Instant.now();
        long epochSecond = now.getEpochSecond();
        Map<String, ServiceMetricsSnapshot> perService = new LinkedHashMap<>();
        serviceBuckets.keySet().stream().sorted().forEach(id ->
                perService.put(id, serviceBuckets.get(id).toSnapshot(id, epochSecond))
        );

        LatencyPercentiles globalPercentiles = globalBucket.percentiles();
        return new GatewayMetricsSnapshot(
                now,
                Duration.between(startedAt, now).getSeconds(),
                globalBucket.total.sum(),
                globalBucket.allowed.sum(),
                globalBucket.rateLimited.sum(),
                globalBucket.circuitBroken.sum(),
                globalBucket.unauthorized.sum(),
                globalBucket.upstreamFailures.sum(),
                globalBucket.currentRps(epochSecond),
                globalPercentiles.p50Ms(),
                globalPercentiles.p95Ms(),
                globalPercentiles.p99Ms(),
                perService
        );
    }

    public long uptimeSeconds() {
        return Duration.between(startedAt, Instant.now()).getSeconds();
    }

    private record LatencyPercentiles(double p50Ms, double p95Ms, double p99Ms) {
    }

    private static final class MetricBucket {
        private final LongAdder total = new LongAdder();
        private final LongAdder allowed = new LongAdder();
        private final LongAdder rateLimited = new LongAdder();
        private final LongAdder circuitBroken = new LongAdder();
        private final LongAdder unauthorized = new LongAdder();
        private final LongAdder upstreamFailures = new LongAdder();

        // Ring buffer of microsecond latency samples
        private final AtomicLongArray latencyMicrosRing = new AtomicLongArray(LATENCY_RING_SIZE);
        private final AtomicInteger latencyCursor = new AtomicInteger(0);
        private final LongAdder latencySamplesWritten = new LongAdder();

        // Rolling 1-second buckets over RPS_WINDOW_SECONDS
        private final AtomicLongArray rpsEpochSeconds = new AtomicLongArray(RPS_WINDOW_SECONDS);
        private final AtomicLongArray rpsCounts = new AtomicLongArray(RPS_WINDOW_SECONDS);

        void record(RequestOutcome outcome, long latencyMicros, long epochSecond) {
            total.increment();
            switch (outcome) {
                case ALLOWED -> allowed.increment();
                case RATE_LIMITED -> rateLimited.increment();
                case CIRCUIT_BROKEN -> circuitBroken.increment();
                case UNAUTHORIZED -> unauthorized.increment();
                case UPSTREAM_FAILURE -> upstreamFailures.increment();
            }

            int idx = Math.floorMod(latencyCursor.getAndIncrement(), LATENCY_RING_SIZE);
            latencyMicrosRing.set(idx, latencyMicros);
            latencySamplesWritten.increment();

            recordRps(epochSecond);
        }

        private void recordRps(long epochSecond) {
            int slot = (int) Math.floorMod(epochSecond, RPS_WINDOW_SECONDS);
            long existingSecond = rpsEpochSeconds.get(slot);
            if (existingSecond != epochSecond) {
                if (rpsEpochSeconds.compareAndSet(slot, existingSecond, epochSecond)) {
                    rpsCounts.set(slot, 1L);
                    return;
                }
            }
            rpsCounts.incrementAndGet(slot);
        }

        double currentRps(long nowEpochSecond) {
            long sum = 0L;
            long minValidSecond = nowEpochSecond - RPS_WINDOW_SECONDS + 1;
            for (int i = 0; i < RPS_WINDOW_SECONDS; i++) {
                long sec = rpsEpochSeconds.get(i);
                if (sec >= minValidSecond && sec <= nowEpochSecond) {
                    sum += rpsCounts.get(i);
                }
            }
            return round1(sum / (double) RPS_WINDOW_SECONDS);
        }

        LatencyPercentiles percentiles() {
            int count = (int) Math.min(LATENCY_RING_SIZE, latencySamplesWritten.sum());
            if (count == 0) {
                return new LatencyPercentiles(0.0, 0.0, 0.0);
            }
            long[] copy = new long[count];
            for (int i = 0; i < count; i++) {
                copy[i] = latencyMicrosRing.get(i);
            }
            Arrays.sort(copy);
            return new LatencyPercentiles(
                    round2(percentile(copy, 0.50) / 1000.0),
                    round2(percentile(copy, 0.95) / 1000.0),
                    round2(percentile(copy, 0.99) / 1000.0)
            );
        }

        private static long percentile(long[] sorted, double p) {
            int index = (int) Math.ceil(p * sorted.length) - 1;
            int clamped = Math.max(0, Math.min(sorted.length - 1, index));
            return sorted[clamped];
        }

        ServiceMetricsSnapshot toSnapshot(String serviceId, long epochSecond) {
            LatencyPercentiles p = percentiles();
            return new ServiceMetricsSnapshot(
                    serviceId,
                    total.sum(),
                    allowed.sum(),
                    rateLimited.sum(),
                    circuitBroken.sum(),
                    unauthorized.sum(),
                    upstreamFailures.sum(),
                    currentRps(epochSecond),
                    p.p50Ms(),
                    p.p95Ms(),
                    p.p99Ms()
            );
        }

        private static double round1(double v) {
            return Math.round(v * 10.0) / 10.0;
        }

        private static double round2(double v) {
            return Math.round(v * 100.0) / 100.0;
        }
    }
}
