package com.coindcx.ratelimiter.consumer;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.engine.RateLimitEngine;
import com.coindcx.ratelimiter.model.RequestEvent;
import com.coindcx.ratelimiter.serde.JsonCodec;
import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.YieldingIdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Subscribes to an Aeron channel and feeds each request event into the engine.
 *
 * <p>Uses {@link YieldingIdleStrategy} for a good balance between latency
 * (no sleep/park) and CPU courtesy (yields when idle).  Fragment limit is
 * set high (100) to batch-drain in bursts at peak throughput.
 */
public class AeronRequestConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AeronRequestConsumer.class);
    private static final int FRAGMENT_LIMIT = 100;

    private final Subscription subscription;
    private final RateLimitEngine engine;
    private final JsonCodec codec;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final IdleStrategy idleStrategy;
    private final Thread thread;

    public AeronRequestConsumer(Aeron aeron, RateLimiterConfig config,
                                RateLimitEngine engine, JsonCodec codec) {
        this.subscription  = aeron.addSubscription(
            config.getAeronConsumerChannel(), config.getAeronConsumerStreamId());
        this.engine        = engine;
        this.codec         = codec;
        this.idleStrategy  = new YieldingIdleStrategy();
        this.thread        = new Thread(this::poll, "aeron-request-consumer");
        this.thread.setDaemon(true);
        log.info("Aeron consumer ready → channel={} streamId={}",
                 config.getAeronConsumerChannel(), config.getAeronConsumerStreamId());
    }

    public void start() {
        thread.start();
        log.info("Aeron consumer thread started");
    }

    private void poll() {
        FragmentHandler handler = (buffer, offset, length, header) -> {
            try {
                byte[] data = new byte[length];
                buffer.getBytes(offset, data);
                RequestEvent event = codec.decode(data, RequestEvent.class);
                engine.evaluate(event);
            } catch (Exception e) {
                log.error("Failed to process Aeron fragment", e);
            }
        };

        while (running.get()) {
            int fragments = subscription.poll(handler, FRAGMENT_LIMIT);
            idleStrategy.idle(fragments);
        }
    }

    @Override
    public void close() {
        running.set(false);
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        subscription.close();
        log.info("Aeron consumer closed");
    }
}
