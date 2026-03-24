package com.coindcx.ratelimiter.engine;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.emitter.EventEmitter;
import com.coindcx.ratelimiter.model.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitEngineTest {

    private OffHeapFixedWindowMap map;
    private RecordingEmitter emitter;
    private RateLimitEngine engine;
    private AtomicLong fakeClock;

    @BeforeEach
    void setUp() {
        Properties props = new Properties();
        props.setProperty("ratelimiter.window.duration.ms",       "60000");
        props.setProperty("ratelimiter.limits.user",              "3");
        props.setProperty("ratelimiter.limits.ip",                "5");
        props.setProperty("ratelimiter.limits.parent",            "10");
        props.setProperty("ratelimiter.offheap.slots",            "1024");
        props.setProperty("ratelimiter.quota.report.interval.ms", "3600000");

        fakeClock = new AtomicLong(60_000L);
        map       = new OffHeapFixedWindowMap(1024);
        emitter   = new RecordingEmitter();
        engine    = new RateLimitEngine(
            new RateLimiterConfig(props), map, emitter, fakeClock::get);
    }

    @AfterEach
    void tearDown() {
        engine.close();
        map.close();
    }

    /* ── allowed path ── */

    @Test
    void evaluate_allowsRequestWithinAllLimits() {
        RateLimitResult r = engine.evaluate(event("u1", "1.2.3.4", "p1"));

        assertThat(r.isAllowed()).isTrue();
        assertThat(emitter.violations).isEmpty();
        assertThat(emitter.blocks).isEmpty();
    }

    /* ── user dimension ── */

    @Test
    void evaluate_blocksWhenUserLimitExceeded() {
        for (int i = 0; i < 3; i++) {
            assertThat(engine.evaluate(event("u1", "ip" + i, "p1")).isAllowed()).isTrue();
        }

        RateLimitResult blocked = engine.evaluate(event("u1", "ip99", "p1"));

        assertThat(blocked.isAllowed()).isFalse();
        assertThat(blocked.getBlockedByDimension()).isEqualTo(Dimension.USER);
        assertThat(blocked.getBlockedByValue()).isEqualTo("u1");
        assertThat(blocked.getCurrentCount()).isEqualTo(4);
        assertThat(blocked.getLimit()).isEqualTo(3);

        assertThat(emitter.violations).hasSize(1);
        assertThat(emitter.blocks).hasSize(1);
    }

    /* ── IP dimension ── */

    @Test
    void evaluate_blocksWhenIpLimitExceeded() {
        for (int i = 0; i < 5; i++) {
            engine.evaluate(event("u" + i, "shared-ip", "p" + i));
        }

        RateLimitResult blocked = engine.evaluate(event("u99", "shared-ip", "p99"));
        assertThat(blocked.isAllowed()).isFalse();
        assertThat(blocked.getBlockedByDimension()).isEqualTo(Dimension.IP);
    }

    /* ── parent dimension ── */

    @Test
    void evaluate_blocksWhenParentLimitExceeded() {
        for (int i = 0; i < 10; i++) {
            engine.evaluate(event("u" + i, "ip" + i, "shared-parent"));
        }

        RateLimitResult blocked = engine.evaluate(event("u99", "ip99", "shared-parent"));
        assertThat(blocked.isAllowed()).isFalse();
        assertThat(blocked.getBlockedByDimension()).isEqualTo(Dimension.PARENT);
    }

    /* ── independence ── */

    @Test
    void evaluate_differentUsersAreIndependent() {
        for (int i = 0; i < 3; i++) {
            engine.evaluate(event("u1", "ip" + i, "p" + i));
        }
        assertThat(engine.evaluate(event("u2", "ip_new", "p_new")).isAllowed()).isTrue();
    }

    /* ── null dimensions ── */

    @Test
    void evaluate_skipsMissingDimensions() {
        for (int i = 0; i < 5; i++) {
            assertThat(engine.evaluate(event(null, "1.2.3.4", null)).isAllowed()).isTrue();
        }

        RateLimitResult blocked = engine.evaluate(event(null, "1.2.3.4", null));
        assertThat(blocked.isAllowed()).isFalse();
        assertThat(blocked.getBlockedByDimension()).isEqualTo(Dimension.IP);
    }

    /* ── window rollover ── */

    @Test
    void evaluate_newWindowResetsCounters() {
        for (int i = 0; i < 3; i++) {
            engine.evaluate(event("u1", "ip1", "p1"));
        }
        assertThat(engine.evaluate(event("u1", "ip1", "p1")).isAllowed()).isFalse();

        fakeClock.set(120_001L);
        assertThat(engine.evaluate(event("u1", "ip1", "p1")).isAllowed()).isTrue();
    }

    /* ── retry-after ── */

    @Test
    void evaluate_retryAfterPointsToWindowEnd() {
        for (int i = 0; i < 3; i++) {
            engine.evaluate(event("u1", "ip" + i, "p" + i));
        }

        fakeClock.set(90_000L);
        RateLimitResult blocked = engine.evaluate(event("u1", "ip99", "p99"));
        assertThat(blocked.getRetryAfterMs()).isEqualTo(30_000L);
    }

    /* ── eval counter ── */

    @Test
    void evaluate_incrementsEvalCount() {
        engine.evaluate(event("u1", "ip1", "p1"));
        engine.evaluate(event("u2", "ip2", "p2"));
        assertThat(engine.getEvalCount()).isEqualTo(2);
    }

    /* ── helpers ── */

    private RequestEvent event(String userId, String ip, String parentId) {
        return new RequestEvent(
            UUID.randomUUID().toString(), userId, ip, parentId,
            "/api/test", "GET", fakeClock.get());
    }

    static class RecordingEmitter implements EventEmitter {
        final List<QuotaUsageEvent> quotas     = new CopyOnWriteArrayList<>();
        final List<ViolationEvent>  violations = new CopyOnWriteArrayList<>();
        final List<BlockEvent>      blocks     = new CopyOnWriteArrayList<>();

        @Override public void emitQuotaUsage(QuotaUsageEvent e) { quotas.add(e); }
        @Override public void emitViolation(ViolationEvent e)   { violations.add(e); }
        @Override public void emitBlock(BlockEvent e)           { blocks.add(e); }
        @Override public void close() {}
    }
}
