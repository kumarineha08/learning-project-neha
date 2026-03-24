package com.coindcx.ratelimiter.emitter;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.model.BlockEvent;
import com.coindcx.ratelimiter.model.QuotaUsageEvent;
import com.coindcx.ratelimiter.model.ViolationEvent;
import com.coindcx.ratelimiter.serde.JsonCodec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class KafkaEventEmitter implements EventEmitter {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventEmitter.class);

    private final KafkaProducer<String, String> producer;
    private final String quotaTopic;
    private final String violationTopic;
    private final String blockTopic;
    private final JsonCodec codec;

    public KafkaEventEmitter(RateLimiterConfig config, JsonCodec codec) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,  config.getKafkaBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG,       "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG,  "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        this.producer       = new KafkaProducer<>(props);
        this.quotaTopic     = config.getKafkaQuotaTopic();
        this.violationTopic = config.getKafkaViolationTopic();
        this.blockTopic     = config.getKafkaBlockTopic();
        this.codec          = codec;
        log.info("Kafka emitter started → bootstrap={}", config.getKafkaBootstrapServers());
    }

    @Override
    public void emitQuotaUsage(QuotaUsageEvent event) {
        send(quotaTopic, event.getDimensionValue(), event);
    }

    @Override
    public void emitViolation(ViolationEvent event) {
        send(violationTopic, event.getDimensionValue(), event);
    }

    @Override
    public void emitBlock(BlockEvent event) {
        send(blockTopic, event.getRequestId(), event);
    }

    private void send(String topic, String key, Object event) {
        try {
            String json = codec.encodeToString(event);
            producer.send(new ProducerRecord<>(topic, key, json), (meta, ex) -> {
                if (ex != null) {
                    log.error("Kafka send failed → topic={}", topic, ex);
                }
            });
        } catch (Exception e) {
            log.error("Failed to serialize event for Kafka topic {}", topic, e);
        }
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
