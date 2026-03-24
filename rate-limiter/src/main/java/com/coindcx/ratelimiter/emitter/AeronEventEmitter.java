package com.coindcx.ratelimiter.emitter;

import com.coindcx.ratelimiter.config.RateLimiterConfig;
import com.coindcx.ratelimiter.model.BlockEvent;
import com.coindcx.ratelimiter.model.QuotaUsageEvent;
import com.coindcx.ratelimiter.model.ViolationEvent;
import com.coindcx.ratelimiter.serde.JsonCodec;
import io.aeron.Aeron;
import io.aeron.Publication;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;

public class AeronEventEmitter implements EventEmitter {

    private static final Logger log = LoggerFactory.getLogger(AeronEventEmitter.class);
    private static final int MAX_MESSAGE_SIZE = 8192;

    private final Publication publication;
    private final JsonCodec codec;
    private final UnsafeBuffer sendBuffer;

    public AeronEventEmitter(Aeron aeron, RateLimiterConfig config, JsonCodec codec) {
        this.publication = aeron.addPublication(
            config.getAeronProducerChannel(), config.getAeronProducerStreamId());
        this.codec      = codec;
        this.sendBuffer = new UnsafeBuffer(ByteBuffer.allocateDirect(MAX_MESSAGE_SIZE));
        log.info("Aeron emitter started → channel={} streamId={}",
                 config.getAeronProducerChannel(), config.getAeronProducerStreamId());
    }

    @Override
    public void emitQuotaUsage(QuotaUsageEvent event) { publish("quota_usage", event); }

    @Override
    public void emitViolation(ViolationEvent event) { publish("violation", event); }

    @Override
    public void emitBlock(BlockEvent event) { publish("block", event); }

    private void publish(String type, Object event) {
        try {
            byte[] payload = codec.encode(event);
            sendBuffer.putBytes(0, payload);
            long result = publication.offer(sendBuffer, 0, payload.length);
            if (result < 0) {
                log.warn("Aeron publish failed for {}: result={}", type, result);
            }
        } catch (Exception e) {
            log.error("Failed to publish {} event via Aeron", type, e);
        }
    }

    @Override
    public void close() {
        publication.close();
    }
}
