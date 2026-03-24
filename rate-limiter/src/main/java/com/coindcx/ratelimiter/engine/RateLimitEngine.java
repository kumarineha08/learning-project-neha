package com.coindcx.ratelimiter.engine;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.emitter.EventEmitter;
import com.coindcx.ratelimiter.model.*;
import org.HdrHistogram.Recorder;
import org.HdrHistogram.Histogram;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * High-performance, zero-allocation (hot-path) rate-limit evaluator.
 *
 * <h3>Performance characteristics</h3>
 * <ul>
 *   <li><b>Hot path</b> ({@link #evaluate}): off-heap CAS increment + limit
 *       comparison.  No object allocation when the request is allowed.</li>
 *   <li><b>Cold path</b> (violation/block emission + quota reporting): event
 *       objects are created only when limits are breached – a tiny fraction
 *       of total traffic.</li>
 *   <li>Latency is tracked via an HdrHistogram {@link Recorder} and logged
 *       every reporting interval.</li>
 * </ul>
 */
public class RateLimitEngine implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RateLimitEngine.class);

    private static final RateLimitResult ALLOWED = RateLimitResult.allowed();

    private final OffHeapFixedWindowMap map;
    private final long windowDurationMs;
    private final EventEmitter emitter;
    private final LongSupplier clock;
    private final ScheduledExecutorService scheduler;

    // Cached as primitives – avoids EnumMap lookup on every evaluate()
    private final int userLimit;
    private final int ipLimit;
    private final int parentLimit;

    // Latency tracking (thread-safe, concurrent writers + single reader)
    private final Recorder latencyRecorder;
    private final AtomicLong evalCount = new AtomicLong();

    public RateLimitEngine(RateLimiterConfig config,
                           OffHeapFixedWindowMap map,
                           EventEmitter emitter) {
        this(config, map, emitter, System::currentTimeMillis);
    }

    RateLimitEngine(RateLimiterConfig config,
                    OffHeapFixedWindowMap map,
                    EventEmitter emitter,
                    LongSupplier clock) {
        this.map             = map;
        this.windowDurationMs = config.getWindowDurationMs();
        this.emitter         = emitter;
        this.clock           = clock;

        this.userLimit   = config.getUserLimit();
        this.ipLimit     = config.getIpLimit();
        this.parentLimit = config.getParentLimit();

        // HdrHistogram: track up to 10 s with 3-digit precision
        this.latencyRecorder = new Recorder(TimeUnit.SECONDS.toNanos(10), 3);

        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "rl-reporter");
            t.setDaemon(true);
            return t;
        });

        long interval = config.getQuotaReportIntervalMs();
        scheduler.scheduleAtFixedRate(this::periodicReport, interval, interval,
                                      TimeUnit.MILLISECONDS);

        log.info("Engine started – window={}ms  limits: user={} ip={} parent={}",
                 windowDurationMs, userLimit, ipLimit, parentLimit);
    }

    /**
     * Evaluates rate limits for a request across USER → IP → PARENT dimensions.
     * Returns immediately on the first dimension that exceeds its limit.
     *
     * <p><b>Zero allocation on the happy path</b> (returns pre-allocated
     * {@code ALLOWED} singleton).
     */
    public RateLimitResult evaluate(RequestEvent event) {
        long startNs    = System.nanoTime();
        long now        = clock.getAsLong();
        int  windowId   = (int) (now / windowDurationMs);
        long windowStart = (long) windowId * windowDurationMs;

        try {
            // ── USER ───────────────────────────────────────────
            String userId = event.getUserId();
            if (userId != null && !userId.isEmpty()) {
                int count = map.incrementAndGet(Dimension.USER, userId, windowId);
                if (count > userLimit) {
                    long retryMs = Math.max(0, windowStart + windowDurationMs - now);
                    emitViolationAndBlock(event, Dimension.USER, userId,
                                          count, userLimit, windowStart, retryMs, now);
                    return RateLimitResult.blocked(Dimension.USER, userId,
                                                   count, userLimit, windowStart, retryMs);
                }
            }

            // ── IP ─────────────────────────────────────────────
            String ip = event.getIpAddress();
            if (ip != null && !ip.isEmpty()) {
                int count = map.incrementAndGet(Dimension.IP, ip, windowId);
                if (count > ipLimit) {
                    long retryMs = Math.max(0, windowStart + windowDurationMs - now);
                    emitViolationAndBlock(event, Dimension.IP, ip,
                                          count, ipLimit, windowStart, retryMs, now);
                    return RateLimitResult.blocked(Dimension.IP, ip,
                                                   count, ipLimit, windowStart, retryMs);
                }
            }

            // ── PARENT ─────────────────────────────────────────
            String parentId = event.getParentId();
            if (parentId != null && !parentId.isEmpty()) {
                int count = map.incrementAndGet(Dimension.PARENT, parentId, windowId);
                if (count > parentLimit) {
                    long retryMs = Math.max(0, windowStart + windowDurationMs - now);
                    emitViolationAndBlock(event, Dimension.PARENT, parentId,
                                          count, parentLimit, windowStart, retryMs, now);
                    return RateLimitResult.blocked(Dimension.PARENT, parentId,
                                                   count, parentLimit, windowStart, retryMs);
                }
            }

            return ALLOWED;

        } finally {
            latencyRecorder.recordValue(System.nanoTime() - startNs);
            evalCount.incrementAndGet();
        }
    }

    /* ── event builders (cold path – allocation is acceptable) ── */

    private void emitViolationAndBlock(RequestEvent req, Dimension dim, String value,
                                       int count, int limit, long windowStart,
                                       long retryMs, long now) {
        ViolationEvent v = new ViolationEvent();
        v.setRequestId(req.getRequestId());
        v.setDimension(dim);
        v.setDimensionValue(value);
        v.setCurrentCount(count);
        v.setLimit(limit);
        v.setWindowStartMs(windowStart);
        v.setTimestampMs(now);
        emitter.emitViolation(v);

        BlockEvent b = new BlockEvent();
        b.setRequestId(req.getRequestId());
        b.setUserId(req.getUserId());
        b.setIpAddress(req.getIpAddress());
        b.setParentId(req.getParentId());
        b.setEndpoint(req.getEndpoint());
        b.setBlockedByDimension(dim);
        b.setBlockedByValue(value);
        b.setCurrentCount(count);
        b.setLimit(limit);
        b.setRetryAfterMs(retryMs);
        b.setTimestampMs(now);
        emitter.emitBlock(b);
    }

    /* ── periodic quota + latency reporting (cold path) ── */

    private void periodicReport() {
        try {
            long now      = clock.getAsLong();
            int  windowId = (int) (now / windowDurationMs);
            long windowStart = (long) windowId * windowDurationMs;

            map.forEachActive(windowId, (dim, value, count) -> {
                int limit = limitFor(dim);
                QuotaUsageEvent u = new QuotaUsageEvent();
                u.setDimension(dim);
                u.setDimensionValue(value);
                u.setWindowStartMs(windowStart);
                u.setWindowDurationMs(windowDurationMs);
                u.setCurrentCount(count);
                u.setLimit(limit);
                u.setUtilizationPct(limit > 0 ? (count * 100.0 / limit) : 0.0);
                u.setTimestampMs(now);
                emitter.emitQuotaUsage(u);
            });

            Histogram h = latencyRecorder.getIntervalHistogram();
            if (h.getTotalCount() > 0) {
                log.info("Perf ─ evals={} | P50={} μs | P99={} μs | P99.9={} μs | max={} μs",
                         h.getTotalCount(),
                         fmt(h.getValueAtPercentile(50)),
                         fmt(h.getValueAtPercentile(99)),
                         fmt(h.getValueAtPercentile(99.9)),
                         fmt(h.getMaxValue()));
            }
        } catch (Exception e) {
            log.error("Periodic report failed", e);
        }
    }

    private int limitFor(Dimension dim) {
        return switch (dim) {
            case USER   -> userLimit;
            case IP     -> ipLimit;
            case PARENT -> parentLimit;
        };
    }

    private static String fmt(long nanos) {
        return String.format("%.2f", nanos / 1_000.0);
    }

    public long getEvalCount() { return evalCount.get(); }

    @Override
    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
