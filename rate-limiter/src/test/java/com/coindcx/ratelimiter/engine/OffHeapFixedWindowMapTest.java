package com.coindcx.ratelimiter.engine;

import com.coindcx.ratelimiter.model.Dimension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OffHeapFixedWindowMapTest {

    private OffHeapFixedWindowMap map;

    @BeforeEach
    void setUp() {
        map = new OffHeapFixedWindowMap(1024);
    }

    @AfterEach
    void tearDown() {
        map.close();
    }

    /* ── basic increment ── */

    @Test
    void incrementAndGet_singleKey() {
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(1);
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(2);
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(3);
    }

    @Test
    void incrementAndGet_multipleKeys_independent() {
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(1);
        assertThat(map.incrementAndGet(Dimension.USER, "bob",   1)).isEqualTo(1);
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(2);
        assertThat(map.incrementAndGet(Dimension.USER, "bob",   1)).isEqualTo(2);
    }

    @Test
    void incrementAndGet_sameName_differentDimensions_independent() {
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(1);
        assertThat(map.incrementAndGet(Dimension.IP,   "alice", 1)).isEqualTo(1);
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 1)).isEqualTo(2);
        assertThat(map.incrementAndGet(Dimension.IP,   "alice", 1)).isEqualTo(2);
    }

    /* ── window transitions ── */

    @Test
    void incrementAndGet_newWindow_resetsCounter() {
        map.incrementAndGet(Dimension.USER, "alice", 1);
        map.incrementAndGet(Dimension.USER, "alice", 1);
        assertThat(map.incrementAndGet(Dimension.USER, "alice", 2)).isEqualTo(1);
    }

    /* ── getCount ── */

    @Test
    void getCount_unknownKey_returnsZero() {
        assertThat(map.getCount(Dimension.USER, "unknown", 1)).isEqualTo(0);
    }

    @Test
    void getCount_oldWindow_returnsZero() {
        map.incrementAndGet(Dimension.USER, "alice", 1);
        assertThat(map.getCount(Dimension.USER, "alice", 2)).isEqualTo(0);
    }

    @Test
    void getCount_currentWindow_returnsAccurate() {
        map.incrementAndGet(Dimension.IP, "10.0.0.1", 5);
        map.incrementAndGet(Dimension.IP, "10.0.0.1", 5);
        map.incrementAndGet(Dimension.IP, "10.0.0.1", 5);
        assertThat(map.getCount(Dimension.IP, "10.0.0.1", 5)).isEqualTo(3);
    }

    /* ── forEachActive ── */

    @Test
    void forEachActive_yieldsOnlyMatchingWindow() {
        map.incrementAndGet(Dimension.USER, "alice",   1);
        map.incrementAndGet(Dimension.USER, "alice",   1);
        map.incrementAndGet(Dimension.USER, "bob",     1);
        map.incrementAndGet(Dimension.IP,   "1.2.3.4", 2); // different window

        Map<String, Integer> active = new HashMap<>();
        map.forEachActive(1, (dim, value, count) ->
            active.put(dim.name() + ":" + value, count));

        assertThat(active).hasSize(2)
            .containsEntry("USER:alice", 2)
            .containsEntry("USER:bob", 1);
    }

    /* ── concurrency ── */

    @Test
    void concurrentIncrements_noLostUpdates() throws Exception {
        int threads             = 8;
        int incrementsPerThread = 10_000;
        ExecutorService pool    = Executors.newFixedThreadPool(threads);
        CountDownLatch latch    = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                for (int j = 0; j < incrementsPerThread; j++) {
                    map.incrementAndGet(Dimension.USER, "shared", 1);
                }
                latch.countDown();
            });
        }

        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        pool.shutdown();

        assertThat(map.getCount(Dimension.USER, "shared", 1))
            .isEqualTo(threads * incrementsPerThread);
    }

    /* ── hash quality ── */

    @Test
    void hash_differentDimensions_differentSlots() {
        long h1 = OffHeapFixedWindowMap.hash(Dimension.USER.ordinal(),   "key");
        long h2 = OffHeapFixedWindowMap.hash(Dimension.IP.ordinal(),     "key");
        long h3 = OffHeapFixedWindowMap.hash(Dimension.PARENT.ordinal(), "key");
        assertThat(h1).isNotEqualTo(h2);
        assertThat(h2).isNotEqualTo(h3);
    }

    @Test
    void hash_neverReturnsZero() {
        for (int d = 0; d < 3; d++) {
            for (int i = 0; i < 1000; i++) {
                assertThat(OffHeapFixedWindowMap.hash(d, "val" + i)).isNotEqualTo(0L);
            }
        }
    }

    /* ── capacity guard ── */

    @Test
    void incrementAndGet_throwsWhenFull() {
        OffHeapFixedWindowMap small = new OffHeapFixedWindowMap(16);
        for (int i = 0; i < 16; i++) {
            small.incrementAndGet(Dimension.USER, "u" + i, 1);
        }
        assertThatThrownBy(() -> small.incrementAndGet(Dimension.USER, "overflow", 1))
            .isInstanceOf(IllegalStateException.class);
        small.close();
    }
}
