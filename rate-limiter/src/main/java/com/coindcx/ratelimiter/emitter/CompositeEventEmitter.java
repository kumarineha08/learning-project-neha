package com.coindcx.ratelimiter.emitter;

import com.coindcx.ratelimiter.model.BlockEvent;
import com.coindcx.ratelimiter.model.QuotaUsageEvent;
import com.coindcx.ratelimiter.model.ViolationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Fans out every emitted event to multiple downstream {@link EventEmitter}s
 * (typically Aeron + Kafka).  Individual emitter failures are logged but
 * never propagate to the caller.
 */
public class CompositeEventEmitter implements EventEmitter {

    private static final Logger log = LoggerFactory.getLogger(CompositeEventEmitter.class);
    private final List<EventEmitter> delegates;

    public CompositeEventEmitter(List<EventEmitter> delegates) {
        this.delegates = List.copyOf(delegates);
        log.info("Composite emitter initialized with {} delegate(s)", delegates.size());
    }

    @Override
    public void emitQuotaUsage(QuotaUsageEvent event) {
        for (EventEmitter d : delegates) {
            try { d.emitQuotaUsage(event); }
            catch (Exception e) { log.error("Delegate failed on quota_usage", e); }
        }
    }

    @Override
    public void emitViolation(ViolationEvent event) {
        for (EventEmitter d : delegates) {
            try { d.emitViolation(event); }
            catch (Exception e) { log.error("Delegate failed on violation", e); }
        }
    }

    @Override
    public void emitBlock(BlockEvent event) {
        for (EventEmitter d : delegates) {
            try { d.emitBlock(event); }
            catch (Exception e) { log.error("Delegate failed on block", e); }
        }
    }

    @Override
    public void close() throws Exception {
        for (EventEmitter d : delegates) {
            try { d.close(); }
            catch (Exception e) { log.error("Delegate close failed", e); }
        }
    }
}
