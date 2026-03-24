# Rate Limiter Service

A high-performance, fixed-window rate limiter that consumes request events from
**Aeron** and **Kafka**, enforces per-user / per-IP / per-parent rate limits
using **off-heap counters**, and emits quota-usage, violation, and block events
back to Aeron and Kafka.

---

## Architecture

```
                  ┌────────────┐     ┌────────────┐
                  │   Aeron    │     │   Kafka    │
                  │  (inbound) │     │  (inbound) │
                  └─────┬──────┘     └─────┬──────┘
                        │                  │
                        ▼                  ▼
              ┌─────────────────────────────────────┐
              │        RateLimitEngine               │
              │  ┌───────────────────────────────┐   │
              │  │    OffHeapCounterMap           │   │
              │  │  (Agrona UnsafeBuffer / CAS)  │   │
              │  └───────────────────────────────┘   │
              │                                     │
              │  Fixed-window evaluation per:        │
              │    • USER   (default 100 req/min)    │
              │    • IP     (default 200 req/min)    │
              │    • PARENT (default 500 req/min)    │
              └──────────┬──────────────────┬───────┘
                         │                  │
                         ▼                  ▼
               ┌────────────┐     ┌────────────┐
               │   Aeron    │     │   Kafka    │
               │ (outbound) │     │ (outbound) │
               └────────────┘     └────────────┘
                quota-usage        quota-usage-events
                violation          violation-events
                block              block-events
```

## Key Design Decisions

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Counter storage | Off-heap `DirectByteBuffer` via Agrona `UnsafeBuffer` | Zero GC pressure on the hot path |
| Atomicity | CAS spin loop on packed `(windowId, counter)` long | Lock-free, single CAS handles both window rollover and increment |
| Window algorithm | Fixed window (`epoch_ms / window_duration`) | Simple, predictable, low overhead |
| Serialisation | Jackson JSON | Human-readable, easy debugging; swap for SBE/Protobuf in prod |
| Dual transport | Aeron (ultra-low latency) + Kafka (durability & replay) | Best of both worlds |

## Slot Layout (8 bytes per counter)

```
  Bits 63 ─── 32    31 ─── 0
  ┌──────────────┬──────────────┐
  │   windowId   │   counter    │
  │   (int32)    │  (uint32)    │
  └──────────────┴──────────────┘
```

Window transitions are handled atomically in a single `compareAndSetLong`.

---

## Prerequisites

- **Java 17+**
- **Maven 3.8+**
- **Kafka** (for Kafka consumer/producer – optional at dev time)
- Aeron uses an embedded `MediaDriver` by default

## Build

```bash
cd rate-limiter
mvn clean package -DskipTests   # fat JAR via maven-shade-plugin
```

## Test

```bash
mvn test
```

## Run

```bash
java -jar target/rate-limiter-1.0.0-SNAPSHOT.jar [path/to/application.properties]
```

If no config path is given the service loads `src/main/resources/application.properties`.

## Configuration

All settings live in `application.properties`:

```properties
# Window duration
ratelimiter.window.duration.ms=60000

# Per-dimension limits
ratelimiter.limits.user=100
ratelimiter.limits.ip=200
ratelimiter.limits.parent=500

# Off-heap capacity
ratelimiter.offheap.slots=1048576

# Quota reporting interval
ratelimiter.quota.report.interval.ms=10000

# Aeron
aeron.directory=/dev/shm/aeron-rate-limiter
aeron.consumer.channel=aeron:udp?endpoint=localhost:40123
aeron.consumer.stream.id=1001
aeron.producer.channel=aeron:udp?endpoint=localhost:40124
aeron.producer.stream.id=1002

# Kafka
kafka.bootstrap.servers=localhost:9092
kafka.consumer.group.id=rate-limiter
kafka.consumer.topic=request-events
kafka.producer.quota.topic=quota-usage-events
kafka.producer.violation.topic=violation-events
kafka.producer.block.topic=block-events
```

## Event Schemas

### Inbound – Request Event

```json
{
  "request_id":   "uuid",
  "user_id":      "user123",
  "ip_address":   "1.2.3.4",
  "parent_id":    "parent456",
  "endpoint":     "/api/v1/orders",
  "method":       "POST",
  "timestamp_ms": 1711100000000
}
```

### Outbound – Quota Usage

```json
{
  "dimension":        "USER",
  "dimension_value":  "user123",
  "window_start_ms":  1711100000000,
  "window_duration_ms": 60000,
  "current_count":    45,
  "limit":            100,
  "utilization_pct":  45.0,
  "timestamp_ms":     1711100030000
}
```

### Outbound – Violation

```json
{
  "request_id":      "uuid",
  "dimension":       "USER",
  "dimension_value": "user123",
  "current_count":   101,
  "limit":           100,
  "window_start_ms": 1711100000000,
  "timestamp_ms":    1711100045000
}
```

### Outbound – Block

```json
{
  "request_id":            "uuid",
  "user_id":               "user123",
  "ip_address":            "1.2.3.4",
  "parent_id":             "parent456",
  "endpoint":              "/api/v1/orders",
  "blocked_by_dimension":  "USER",
  "blocked_by_value":      "user123",
  "current_count":         101,
  "limit":                 100,
  "retry_after_ms":        15000,
  "timestamp_ms":          1711100045000
}
```

## Project Structure

```
rate-limiter/
├── pom.xml
├── src/main/java/com/coindcx/ratelimiter/
│   ├── RateLimiterApplication.java          # Entry point
│   ├── config/
│   │   └── RateLimiterConfig.java           # Properties loader
│   ├── model/
│   │   ├── Dimension.java                   # USER / IP / PARENT
│   │   ├── RequestEvent.java                # Inbound event
│   │   ├── RateLimitResult.java             # Evaluation outcome
│   │   ├── QuotaUsageEvent.java             # Outbound
│   │   ├── ViolationEvent.java              # Outbound
│   │   └── BlockEvent.java                  # Outbound
│   ├── engine/
│   │   ├── OffHeapCounterMap.java           # Off-heap CAS counters
│   │   └── RateLimitEngine.java             # Core evaluation logic
│   ├── consumer/
│   │   ├── AeronRequestConsumer.java        # Aeron subscription
│   │   └── KafkaRequestConsumer.java        # Kafka poll loop
│   ├── emitter/
│   │   ├── EventEmitter.java                # Interface
│   │   ├── AeronEventEmitter.java           # Aeron publication
│   │   ├── KafkaEventEmitter.java           # Kafka producer
│   │   └── CompositeEventEmitter.java       # Fan-out
│   └── serde/
│       └── JsonCodec.java                   # Jackson wrapper
├── src/main/resources/
│   ├── application.properties
│   └── log4j2.xml
└── src/test/java/com/coindcx/ratelimiter/engine/
    ├── OffHeapCounterMapTest.java
    └── RateLimitEngineTest.java
```
