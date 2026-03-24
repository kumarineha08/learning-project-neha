package com.coindcx.ratelimiter.emitter;

import com.coindcx.ratelimiter.model.BlockEvent;
import com.coindcx.ratelimiter.model.QuotaUsageEvent;
import com.coindcx.ratelimiter.model.ViolationEvent;

public interface EventEmitter extends AutoCloseable {

    void emitQuotaUsage(QuotaUsageEvent event);

    void emitViolation(ViolationEvent event);

    void emitBlock(BlockEvent event);
}
