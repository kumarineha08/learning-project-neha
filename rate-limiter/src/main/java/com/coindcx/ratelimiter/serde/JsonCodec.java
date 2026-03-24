package com.coindcx.ratelimiter.serde;

import com.fasterxml.jackson.databind.ObjectMapper;

public class JsonCodec {

    private final ObjectMapper mapper = new ObjectMapper();

    public byte[] encode(Object obj) {
        try {
            return mapper.writeValueAsBytes(obj);
        } catch (Exception e) {
            throw new CodecException("JSON encode failed", e);
        }
    }

    public String encodeToString(Object obj) {
        try {
            return mapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new CodecException("JSON encode failed", e);
        }
    }

    public <T> T decode(byte[] data, Class<T> type) {
        try {
            return mapper.readValue(data, type);
        } catch (Exception e) {
            throw new CodecException("JSON decode failed", e);
        }
    }

    public <T> T decode(String data, Class<T> type) {
        try {
            return mapper.readValue(data, type);
        } catch (Exception e) {
            throw new CodecException("JSON decode failed", e);
        }
    }

    public static class CodecException extends RuntimeException {
        public CodecException(String msg, Throwable cause) { super(msg, cause); }
    }
}
