package com.coindcx.ratelimiter.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public class RequestEvent {

    @JsonProperty("request_id")
    private String requestId;

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("ip_address")
    private String ipAddress;

    @JsonProperty("parent_id")
    private String parentId;

    private String endpoint;
    private String method;

    @JsonProperty("timestamp_ms")
    private long timestampMs;

    public RequestEvent() {}

    public RequestEvent(String requestId, String userId, String ipAddress,
                        String parentId, String endpoint, String method,
                        long timestampMs) {
        this.requestId   = requestId;
        this.userId      = userId;
        this.ipAddress   = ipAddress;
        this.parentId    = parentId;
        this.endpoint    = endpoint;
        this.method      = method;
        this.timestampMs = timestampMs;
    }

    public String getRequestId()               { return requestId; }
    public void   setRequestId(String v)       { this.requestId = v; }

    public String getUserId()                   { return userId; }
    public void   setUserId(String v)          { this.userId = v; }

    public String getIpAddress()                { return ipAddress; }
    public void   setIpAddress(String v)       { this.ipAddress = v; }

    public String getParentId()                 { return parentId; }
    public void   setParentId(String v)        { this.parentId = v; }

    public String getEndpoint()                 { return endpoint; }
    public void   setEndpoint(String v)        { this.endpoint = v; }

    public String getMethod()                   { return method; }
    public void   setMethod(String v)          { this.method = v; }

    public long   getTimestampMs()              { return timestampMs; }
    public void   setTimestampMs(long v)       { this.timestampMs = v; }

    @Override
    public String toString() {
        return "RequestEvent{requestId='" + requestId +
               "', userId='" + userId +
               "', ip='" + ipAddress +
               "', parentId='" + parentId +
               "', endpoint='" + endpoint + "'}";
    }
}
