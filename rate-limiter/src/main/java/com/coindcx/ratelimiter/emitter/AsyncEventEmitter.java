package com.coindcx.ratelimiter.emitter;

import com.coindcx.ratelimiter.model.BlockEvent;
import com.coindcx.ratelimiter.model.QuotaUsageEvent;
import com.coindcx.ratelimiter.model.ViolationEvent;
import org.agrona.concurrent.ManyToOneConcurrentArrayQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking decorator that enqueues events into a lock-free ring buffer
 * and drains them on a background thread.
 *
 * <p>This keeps the hot evaluate() path free from Kafka I/O latency.
 * The queue is bounded; when full, events are dropped and counted so that
 * back-pressure is observable via {@link #getDropCount()}.
 */
public class AsyncEventEmitter implements EventEmitter {

    private static final Logger log = LoggerFactory.getLogger(AsyncEventEmitter.class);

    private final EventEmitter delegate;
    private final ManyToOneConcurrentArrayQueue<Runnable> queue;
    private final Thread drainThread;
    private final AtomicLong dropCount = new AtomicLong();
    private volatile boolean running = true;

    public AsyncEventEmitter(EventEmitter delegate, int queueCapacity) {
        this.delegate    = delegate;
        this.queue       = new ManyToOneConcurrentArrayQueue<>(queueCapacity);
        this.drainThread = new Thread(this::drainLoop, "async-event-drain");
        this.drainThread.setDaemon(true);
        this.drainThread.start();
        log.info("Async event emitter started – queue capacity={}", queueCapacity);
    }

    @Override
    public void emitQuotaUsage(QuotaUsageEvent event) {
        if (!queue.offer(() -> delegate.emitQuotaUsage(event))) {
            dropCount.incrementAndGet();
        }
    }

    @Override
    public void emitViolation(ViolationEvent event) {
        if (!queue.offer(() -> delegate.emitViolation(event))) {
            dropCount.incrementAndGet();
        }
    }

    @Override
    public void emitBlock(BlockEvent event) {
        if (!queue.offer(() -> delegate.emitBlock(event))) {
            dropCount.incrementAndGet();
        }
    }

    public long getDropCount() {
        return dropCount.get();
    }

    private void drainLoop() {
        while (running) {
            int drained = queue.drain(Runnable::run, 128);
            if (drained == 0) {
                Thread.onSpinWait();
            }
        }
        // Final drain on shutdown
        queue.drain(Runnable::run, Integer.MAX_VALUE);
    }

    @Override
    public void close() throws Exception {
        running = false;
        drainThread.join(5_000);
        long drops = dropCount.get();
        if (drops > 0) {
            log.warn("Async emitter closed – {} events were dropped due to back-pressure", drops);
        }
        delegate.close();
    }
}
