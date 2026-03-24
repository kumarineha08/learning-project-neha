package com.coindcx.ratelimiter;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.consumer.AeronRequestConsumer;
import com.coindcx.ratelimiter.consumer.KafkaRequestConsumer;
import com.coindcx.ratelimiter.emitter.AeronEventEmitter;
import com.coindcx.ratelimiter.emitter.AsyncEventEmitter;
import com.coindcx.ratelimiter.emitter.CompositeEventEmitter;
import com.coindcx.ratelimiter.emitter.KafkaEventEmitter;
import com.coindcx.ratelimiter.engine.OffHeapFixedWindowMap;
import com.coindcx.ratelimiter.engine.RateLimitEngine;
import com.coindcx.ratelimiter.serde.JsonCodec;
import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CountDownLatch;

public class RateLimiterApplication {

    private static final Logger log = LoggerFactory.getLogger(RateLimiterApplication.class);

    public static void main(String[] args) throws Exception {
        String configPath = args.length > 0
            ? args[0]
            : "src/main/resources/application.properties";

        log.info("=== Rate Limiter Service starting ===");
        RateLimiterConfig config = new RateLimiterConfig(configPath);
        JsonCodec codec = new JsonCodec();

        // -- Aeron embedded media driver --
        MediaDriver.Context mdCtx = new MediaDriver.Context()
            .aeronDirectoryName(config.getAeronDirectory())
            .dirDeleteOnShutdown(true);
        MediaDriver mediaDriver = MediaDriver.launchEmbedded(mdCtx);

        Aeron aeron = Aeron.connect(new Aeron.Context()
            .aeronDirectoryName(mediaDriver.aeronDirectoryName()));

        // -- Off-heap counter map (open-addressing, fully off-heap hot path) --
        OffHeapFixedWindowMap map = new OffHeapFixedWindowMap(config.getOffHeapSlots());

        // -- Emitters: Aeron + Kafka wrapped in async decorator --
        AeronEventEmitter aeronEmitter = new AeronEventEmitter(aeron, config, codec);
        KafkaEventEmitter kafkaEmitter = new KafkaEventEmitter(config, codec);
        CompositeEventEmitter composite =
            new CompositeEventEmitter(List.of(aeronEmitter, kafkaEmitter));
        AsyncEventEmitter asyncEmitter = new AsyncEventEmitter(composite, 65_536);

        // -- Rate-limit engine --
        RateLimitEngine engine = new RateLimitEngine(config, map, asyncEmitter);

        // -- Consumers: Aeron + Kafka --
        AeronRequestConsumer aeronConsumer =
            new AeronRequestConsumer(aeron, config, engine, codec);
        KafkaRequestConsumer kafkaConsumer =
            new KafkaRequestConsumer(config, engine, codec);

        aeronConsumer.start();
        kafkaConsumer.start();

        log.info("=== Rate Limiter Service started ===");

        // -- Graceful shutdown --
        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received …");
            closeQuietly("AeronConsumer",  aeronConsumer);
            closeQuietly("KafkaConsumer",  kafkaConsumer);
            closeQuietly("Engine",         engine);
            closeQuietly("AsyncEmitter",   asyncEmitter);
            closeQuietly("CounterMap",     map);
            closeQuietly("Aeron",          aeron);
            closeQuietly("MediaDriver",    mediaDriver);
            log.info("=== Rate Limiter Service stopped ===");
            latch.countDown();
        }, "shutdown-hook"));

        latch.await();
    }

    private static void closeQuietly(String name, AutoCloseable c) {
        try {
            c.close();
        } catch (Exception e) {
            log.error("Error closing {}", name, e);
        }
    }
}
