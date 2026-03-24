package com.coindcx.ratelimiter.config;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class RateLimiterConfig {

    private final Properties props;

    public RateLimiterConfig(String path) throws IOException {
        props = new Properties();
        try (InputStream in = new FileInputStream(path)) {
            props.load(in);
        }
    }

    public RateLimiterConfig(Properties props) {
        this.props = props;
    }

    /* ---- rate-limit window ---- */

    public long getWindowDurationMs() {
        return getLong("ratelimiter.window.duration.ms", 60_000);
    }

    /* ---- per-dimension limits ---- */

    public int getUserLimit() {
        return getInt("ratelimiter.limits.user", 100);
    }

    public int getIpLimit() {
        return getInt("ratelimiter.limits.ip", 200);
    }

    public int getParentLimit() {
        return getInt("ratelimiter.limits.parent", 500);
    }

    /* ---- off-heap ---- */

    public int getOffHeapSlots() {
        return getInt("ratelimiter.offheap.slots", 1_048_576);
    }

    /* ---- quota reporter ---- */

    public long getQuotaReportIntervalMs() {
        return getLong("ratelimiter.quota.report.interval.ms", 10_000);
    }

    /* ---- Aeron ---- */

    public String getAeronDirectory() {
        return getString("aeron.directory", "/dev/shm/aeron-rate-limiter");
    }

    public String getAeronConsumerChannel() {
        return getString("aeron.consumer.channel", "aeron:udp?endpoint=localhost:40123");
    }

    public int getAeronConsumerStreamId() {
        return getInt("aeron.consumer.stream.id", 1001);
    }

    public String getAeronProducerChannel() {
        return getString("aeron.producer.channel", "aeron:udp?endpoint=localhost:40124");
    }

    public int getAeronProducerStreamId() {
        return getInt("aeron.producer.stream.id", 1002);
    }

    /* ---- Kafka ---- */

    public String getKafkaBootstrapServers() {
        return getString("kafka.bootstrap.servers", "localhost:9092");
    }

    public String getKafkaConsumerGroupId() {
        return getString("kafka.consumer.group.id", "rate-limiter");
    }

    public String getKafkaConsumerTopic() {
        return getString("kafka.consumer.topic", "request-events");
    }

    public String getKafkaQuotaTopic() {
        return getString("kafka.producer.quota.topic", "quota-usage-events");
    }

    public String getKafkaViolationTopic() {
        return getString("kafka.producer.violation.topic", "violation-events");
    }

    public String getKafkaBlockTopic() {
        return getString("kafka.producer.block.topic", "block-events");
    }

    /* ---- helpers ---- */

    private String getString(String key, String def) {
        return props.getProperty(key, def);
    }

    private int getInt(String key, int def) {
        return Integer.parseInt(props.getProperty(key, String.valueOf(def)));
    }

    private long getLong(String key, long def) {
        return Long.parseLong(props.getProperty(key, String.valueOf(def)));
    }
}
