package com.coindcx.ratelimiter.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class BlockEvent {

    @JsonProperty("request_id")
    private String requestId;

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("ip_address")
    private String ipAddress;

    @JsonProperty("parent_id")
    private String parentId;

    private String endpoint;

    @JsonProperty("blocked_by_dimension")
    private Dimension blockedByDimension;

    @JsonProperty("blocked_by_value")
    private String blockedByValue;

    @JsonProperty("current_count")
    private int currentCount;

    private int limit;

    @JsonProperty("retry_after_ms")
    private long retryAfterMs;

    @JsonProperty("timestamp_ms")
    private long timestampMs;

    public BlockEvent() {}

    public String    getRequestId()                         { return requestId; }
    public void      setRequestId(String v)                 { this.requestId = v; }

    public String    getUserId()                             { return userId; }
    public void      setUserId(String v)                    { this.userId = v; }

    public String    getIpAddress()                          { return ipAddress; }
    public void      setIpAddress(String v)                 { this.ipAddress = v; }

    public String    getParentId()                           { return parentId; }
    public void      setParentId(String v)                  { this.parentId = v; }

    public String    getEndpoint()                           { return endpoint; }
    public void      setEndpoint(String v)                  { this.endpoint = v; }

    public Dimension getBlockedByDimension()                 { return blockedByDimension; }
    public void      setBlockedByDimension(Dimension v)     { this.blockedByDimension = v; }

    public String    getBlockedByValue()                     { return blockedByValue; }
    public void      setBlockedByValue(String v)            { this.blockedByValue = v; }

    public int       getCurrentCount()                       { return currentCount; }
    public void      setCurrentCount(int v)                 { this.currentCount = v; }

    public int       getLimit()                              { return limit; }
    public void      setLimit(int v)                        { this.limit = v; }

    public long      getRetryAfterMs()                       { return retryAfterMs; }
    public void      setRetryAfterMs(long v)                { this.retryAfterMs = v; }

    public long      getTimestampMs()                        { return timestampMs; }
    public void      setTimestampMs(long v)                 { this.timestampMs = v; }
}
