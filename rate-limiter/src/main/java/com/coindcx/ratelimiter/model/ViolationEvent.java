package com.coindcx.ratelimiter.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ViolationEvent {

    @JsonProperty("request_id")
    private String requestId;

    private Dimension dimension;

    @JsonProperty("dimension_value")
    private String dimensionValue;

    @JsonProperty("current_count")
    private int currentCount;

    private int limit;

    @JsonProperty("window_start_ms")
    private long windowStartMs;

    @JsonProperty("timestamp_ms")
    private long timestampMs;

    public ViolationEvent() {}

    public String    getRequestId()                   { return requestId; }
    public void      setRequestId(String v)           { this.requestId = v; }

    public Dimension getDimension()                   { return dimension; }
    public void      setDimension(Dimension v)        { this.dimension = v; }

    public String    getDimensionValue()              { return dimensionValue; }
    public void      setDimensionValue(String v)      { this.dimensionValue = v; }

    public int       getCurrentCount()                { return currentCount; }
    public void      setCurrentCount(int v)           { this.currentCount = v; }

    public int       getLimit()                       { return limit; }
    public void      setLimit(int v)                  { this.limit = v; }

    public long      getWindowStartMs()               { return windowStartMs; }
    public void      setWindowStartMs(long v)         { this.windowStartMs = v; }

    public long      getTimestampMs()                 { return timestampMs; }
    public void      setTimestampMs(long v)           { this.timestampMs = v; }
}
