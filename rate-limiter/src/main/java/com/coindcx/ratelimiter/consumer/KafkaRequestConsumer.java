package com.coindcx.ratelimiter.consumer;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.engine.RateLimitEngine;
import com.coindcx.ratelimiter.model.RequestEvent;
import com.coindcx.ratelimiter.serde.JsonCodec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Polls a Kafka topic for {@link RequestEvent}s and evaluates each one
 * through the {@link RateLimitEngine}.
 */
public class KafkaRequestConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaRequestConsumer.class);

    private final KafkaConsumer<String, String> consumer;
    private final RateLimitEngine engine;
    private final JsonCodec codec;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread thread;

    public KafkaRequestConsumer(RateLimiterConfig config,
                                RateLimitEngine engine, JsonCodec codec) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  config.getKafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG,           config.getKafkaConsumerGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,   "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,  "true");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,    "500");

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(config.getKafkaConsumerTopic()));
        this.engine = engine;
        this.codec  = codec;
        this.thread = new Thread(this::pollLoop, "kafka-request-consumer");
        this.thread.setDaemon(true);
        log.info("Kafka consumer ready → topic={} group={}",
                 config.getKafkaConsumerTopic(), config.getKafkaConsumerGroupId());
    }

    public void start() {
        thread.start();
        log.info("Kafka consumer thread started");
    }

    private void pollLoop() {
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> rec : records) {
                    try {
                        RequestEvent event = codec.decode(rec.value(), RequestEvent.class);
                        engine.evaluate(event);
                    } catch (Exception e) {
                        log.error("Failed to process Kafka record (offset={})", rec.offset(), e);
                    }
                }
            }
        } catch (WakeupException ignored) {
            // expected during shutdown
        } finally {
            consumer.close();
        }
    }

    @Override
    public void close() {
        running.set(false);
        consumer.wakeup();
        try {
            thread.join(10_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Kafka consumer closed");
    }
}
