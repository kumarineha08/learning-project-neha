package com.coindcx.ratelimiter.model;

public final class RateLimitResult {

    private final boolean   allowed;
    private final Dimension blockedByDimension;
    private final String    blockedByValue;
    private final int       currentCount;
    private final int       limit;
    private final long      windowStartMs;
    private final long      retryAfterMs;

    private RateLimitResult(boolean allowed, Dimension blockedByDimension,
                            String blockedByValue, int currentCount,
                            int limit, long windowStartMs, long retryAfterMs) {
        this.allowed            = allowed;
        this.blockedByDimension = blockedByDimension;
        this.blockedByValue     = blockedByValue;
        this.currentCount       = currentCount;
        this.limit              = limit;
        this.windowStartMs      = windowStartMs;
        this.retryAfterMs       = retryAfterMs;
    }

    public static RateLimitResult allowed() {
        return new RateLimitResult(true, null, null, 0, 0, 0, 0);
    }

    public static RateLimitResult blocked(Dimension dimension, String value,
                                          int count, int limit,
                                          long windowStartMs, long retryAfterMs) {
        return new RateLimitResult(false, dimension, value, count, limit,
                                   windowStartMs, retryAfterMs);
    }

    public boolean   isAllowed()             { return allowed; }
    public Dimension getBlockedByDimension() { return blockedByDimension; }
    public String    getBlockedByValue()     { return blockedByValue; }
    public int       getCurrentCount()       { return currentCount; }
    public int       getLimit()              { return limit; }
    public long      getWindowStartMs()      { return windowStartMs; }
    public long      getRetryAfterMs()       { return retryAfterMs; }
}
