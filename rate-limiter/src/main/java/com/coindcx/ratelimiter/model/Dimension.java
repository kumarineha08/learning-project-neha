package com.coindcx.ratelimiter.model;

/**
 * Rate-limit dimensions – each request is checked against
 * every dimension whose value is present.
 */
public enum Dimension {
    USER,
    IP,
    PARENT
}
