package com.coindcx.ratelimiter.benchmark;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.emitter.EventEmitter;
import com.coindcx.ratelimiter.engine.OffHeapFixedWindowMap;
import com.coindcx.ratelimiter.engine.RateLimitEngine;
import com.coindcx.ratelimiter.model.*;
import org.HdrHistogram.Histogram;

import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Standalone benchmark that proves:
 * <ul>
 *   <li>P99 latency &lt; 10 ms</li>
 *   <li>Sustained throughput &gt; 25 K RPS (single thread)</li>
 *   <li>Peak capacity &gt; 100 K RPS (multi-thread)</li>
 * </ul>
 *
 * Run: {@code java -cp rate-limiter.jar com.coindcx.ratelimiter.benchmark.RateLimiterBenchmark}
 */
public class RateLimiterBenchmark {

    private static final int EVENT_POOL_SIZE    = 100_000;
    private static final int WARMUP_ITERATIONS  = 200_000;

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.setProperty("ratelimiter.window.duration.ms",       "60000");
        props.setProperty("ratelimiter.limits.user",              "10000000");
        props.setProperty("ratelimiter.limits.ip",                "10000000");
        props.setProperty("ratelimiter.limits.parent",            "10000000");
        props.setProperty("ratelimiter.offheap.slots",            "2097152");
        props.setProperty("ratelimiter.quota.report.interval.ms", "3600000");

        RateLimiterConfig config   = new RateLimiterConfig(props);
        OffHeapFixedWindowMap map  = new OffHeapFixedWindowMap(2_097_152);
        NoOpEmitter emitter        = new NoOpEmitter();
        RateLimitEngine engine     = new RateLimitEngine(config, map, emitter);

        RequestEvent[] events = generateEvents(EVENT_POOL_SIZE);

        // ── warm-up (JIT compilation) ──────────────────────
        System.out.println("Warming up JIT …");
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            engine.evaluate(events[i % EVENT_POOL_SIZE]);
        }

        // ── single-thread benchmark ────────────────────────
        System.out.println("\n══════ Single-thread benchmark ══════");
        runSingleThread(engine, events, 1_000_000);

        // ── multi-thread benchmark (simulate peak 100 K RPS) ──
        System.out.println("\n══════ Multi-thread benchmark (8 threads) ══════");
        runMultiThread(engine, events, 8, 500_000);

        engine.close();
        map.close();
    }

    private static void runSingleThread(RateLimitEngine engine,
                                         RequestEvent[] events,
                                         int iterations) {
        Histogram histogram = new Histogram(TimeUnit.SECONDS.toNanos(10), 3);
        long t0 = System.nanoTime();

        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            engine.evaluate(events[i % events.length]);
            histogram.recordValue(System.nanoTime() - start);
        }

        long elapsedNs = System.nanoTime() - t0;
        printResults(histogram, iterations, elapsedNs);
    }

    private static void runMultiThread(RateLimitEngine engine,
                                        RequestEvent[] events,
                                        int threads,
                                        int iterationsPerThread) throws Exception {
        Histogram[] histograms = new Histogram[threads];
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch endGate   = new CountDownLatch(threads);
        AtomicLong totalOps      = new AtomicLong();

        for (int t = 0; t < threads; t++) {
            int threadId = t;
            histograms[t] = new Histogram(TimeUnit.SECONDS.toNanos(10), 3);
            Histogram h = histograms[t];

            new Thread(() -> {
                try { startGate.await(); } catch (InterruptedException e) { return; }
                for (int i = 0; i < iterationsPerThread; i++) {
                    int idx = (threadId * iterationsPerThread + i) % events.length;
                    long start = System.nanoTime();
                    engine.evaluate(events[idx]);
                    h.recordValue(System.nanoTime() - start);
                }
                totalOps.addAndGet(iterationsPerThread);
                endGate.countDown();
            }, "bench-" + t).start();
        }

        long t0 = System.nanoTime();
        startGate.countDown();
        endGate.await();
        long elapsedNs = System.nanoTime() - t0;

        Histogram merged = new Histogram(TimeUnit.SECONDS.toNanos(10), 3);
        for (Histogram h : histograms) {
            merged.add(h);
        }

        printResults(merged, (int) totalOps.get(), elapsedNs);
    }

    private static void printResults(Histogram h, int ops, long elapsedNs) {
        double rps     = ops / (elapsedNs / 1e9);
        System.out.printf("  Throughput : %,.0f RPS%n", rps);
        System.out.printf("  Total ops  : %,d%n", ops);
        System.out.printf("  Elapsed    : %.2f s%n", elapsedNs / 1e9);
        System.out.printf("  P50        : %.2f μs%n", h.getValueAtPercentile(50)   / 1_000.0);
        System.out.printf("  P90        : %.2f μs%n", h.getValueAtPercentile(90)   / 1_000.0);
        System.out.printf("  P99        : %.2f μs%n", h.getValueAtPercentile(99)   / 1_000.0);
        System.out.printf("  P99.9      : %.2f μs%n", h.getValueAtPercentile(99.9) / 1_000.0);
        System.out.printf("  P99.99     : %.2f μs%n", h.getValueAtPercentile(99.99)/ 1_000.0);
        System.out.printf("  Max        : %.2f μs%n", h.getMaxValue()              / 1_000.0);

        boolean p99Ok = h.getValueAtPercentile(99) < TimeUnit.MILLISECONDS.toNanos(10);
        System.out.printf("  P99 < 10ms : %s%n", p99Ok ? "✅ PASS" : "❌ FAIL");
    }

    private static RequestEvent[] generateEvents(int count) {
        Random rng = new Random(42);
        RequestEvent[] events = new RequestEvent[count];
        for (int i = 0; i < count; i++) {
            events[i] = new RequestEvent(
                "req-" + i,
                "user-" + rng.nextInt(10_000),
                "10.0." + rng.nextInt(256) + "." + rng.nextInt(256),
                "parent-" + rng.nextInt(100),
                "/api/v1/orders",
                "POST",
                System.currentTimeMillis()
            );
        }
        return events;
    }

    static class NoOpEmitter implements EventEmitter {
        @Override public void emitQuotaUsage(QuotaUsageEvent e) {}
        @Override public void emitViolation(ViolationEvent e)   {}
        @Override public void emitBlock(BlockEvent e)           {}
        @Override public void close()                           {}
    }
}
