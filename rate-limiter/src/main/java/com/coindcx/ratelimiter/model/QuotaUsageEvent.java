package com.coindcx.ratelimiter.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class QuotaUsageEvent {

    private Dimension dimension;

    @JsonProperty("dimension_value")
    private String dimensionValue;

    @JsonProperty("window_start_ms")
    private long windowStartMs;

    @JsonProperty("window_duration_ms")
    private long windowDurationMs;

    @JsonProperty("current_count")
    private int currentCount;

    private int limit;

    @JsonProperty("utilization_pct")
    private double utilizationPct;

    @JsonProperty("timestamp_ms")
    private long timestampMs;

    public QuotaUsageEvent() {}

    public Dimension getDimension()                     { return dimension; }
    public void      setDimension(Dimension v)          { this.dimension = v; }

    public String getDimensionValue()                   { return dimensionValue; }
    public void   setDimensionValue(String v)           { this.dimensionValue = v; }

    public long   getWindowStartMs()                    { return windowStartMs; }
    public void   setWindowStartMs(long v)              { this.windowStartMs = v; }

    public long   getWindowDurationMs()                 { return windowDurationMs; }
    public void   setWindowDurationMs(long v)           { this.windowDurationMs = v; }

    public int    getCurrentCount()                     { return currentCount; }
    public void   setCurrentCount(int v)                { this.currentCount = v; }

    public int    getLimit()                            { return limit; }
    public void   setLimit(int v)                       { this.limit = v; }

    public double getUtilizationPct()                   { return utilizationPct; }
    public void   setUtilizationPct(double v)           { this.utilizationPct = v; }

    public long   getTimestampMs()                      { return timestampMs; }
    public void   setTimestampMs(long v)                { this.timestampMs = v; }
}
