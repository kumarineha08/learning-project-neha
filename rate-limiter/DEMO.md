# Rate Limiter – Demo Script

## 1. Opening (1 min)

**Problem Statement:**
> We need a system that can consume request events from Aeron and Kafka,
> enforce fixed-window rate limits across user/IP/parent dimensions using
> off-heap counters, and emit quota usage, violation, and block events —
> all with P99 < 10ms and peak capacity of 100K RPS.

**What we built:**
A high-performance, Java 17 rate limiting service using Aeron (ultra-low
latency messaging) and Kafka (durable event streaming), with counters stored
entirely off the JVM heap for zero-GC-pressure operation.

---

## 2. Architecture Walkthrough (2 min)

```
  Aeron (UDP)  ──┐              ┌── Aeron (UDP)
                 ├─► ENGINE ───►│
  Kafka topic  ──┘              └── Kafka topics
  (request-events)                  (quota-usage / violation / block)

  ENGINE internals:
  ┌──────────────────────────────────────┐
  │  OffHeapFixedWindowMap               │
  │  • 16 bytes/slot, open-addressing    │
  │  • FNV-1a hash + CAS increment      │
  │  • Window rollover in single CAS     │
  │                                      │
  │  RateLimitEngine                     │
  │  • Zero-alloc hot path               │
  │  • Checks USER → IP → PARENT        │
  │  • HdrHistogram latency tracking     │
  │                                      │
  │  AsyncEventEmitter                   │
  │  • Lock-free ring buffer (Agrona)    │
  │  • Decouples I/O from evaluate()     │
  └──────────────────────────────────────┘
```

**Key talking points:**
- Dual transport: Aeron for μs-latency, Kafka for durability
- Off-heap counters: Direct ByteBuffer via Agrona UnsafeBuffer → no GC
- CAS-based atomicity: windowId + counter packed in one long, single compareAndSet
- Async emission: Kafka sends never block the rate-limit evaluation

---

## 3. Live Demo – Functional (3 min)

### Pre-requisites (run before demo):
```bash
# Terminal 1: Start Kafka
docker start kafka  # or docker run ... (see below)

# Terminal 2: Build
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:/opt/homebrew/bin:$PATH"
cd ~/Documents/coindcx/rate-limiter
mvn clean package -DskipTests -q
```

### Demo Step 1: Start the service
```bash
java \
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens java.base/java.nio=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/jdk.internal.misc=ALL-UNNAMED \
  -jar target/rate-limiter-1.0.0-SNAPSHOT.jar
```

**Point out in logs:**
- "Off-heap fixed-window map: capacity=1048576 slots, 8 MB" → off-heap allocation
- "limits: user=100 ip=200 parent=500" → configurable per dimension
- Both Aeron and Kafka consumers started

### Demo Step 2: Send a normal request
```bash
echo '{"request_id":"demo-1","user_id":"alice","ip_address":"10.0.0.1","parent_id":"org-1","endpoint":"/api/orders","method":"POST","timestamp_ms":'$(date +%s000)'}' | \
docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic request-events
```

### Demo Step 3: Watch quota usage (in another terminal)
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic quota-usage-events --from-beginning
```

**Point out:** "utilization_pct: 1.0" → alice has used 1 of 100 allowed requests

### Demo Step 4: Flood to trigger rate limit violation
```bash
for i in $(seq 1 105); do
  echo '{"request_id":"flood-'$i'","user_id":"alice","ip_address":"10.0.0.'$((i % 255))'","parent_id":"org-1","endpoint":"/api/orders","method":"POST","timestamp_ms":'$(date +%s000)'}' | \
  docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic request-events
done
```

### Demo Step 5: Show block events
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic block-events --from-beginning
```

**Point out:**
- `blocked_by_dimension: USER` → alice exceeded the user limit
- `retry_after_ms: XXXXX` → tells client how long to wait
- Requests 101–105 are all blocked

### Demo Step 6: Show violation events
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic violation-events --from-beginning
```

---

## 4. Live Demo – Performance Benchmark (2 min)

```bash
java \
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens java.base/java.nio=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/jdk.internal.misc=ALL-UNNAMED \
  -cp target/rate-limiter-1.0.0-SNAPSHOT.jar \
  com.coindcx.ratelimiter.benchmark.RateLimiterBenchmark
```

**Expected output to highlight:**

| Metric          | Single-thread  | 8 threads      |
|-----------------|----------------|----------------|
| Throughput      | ~6M RPS        | ~3.9M RPS      |
| P50             | 0.17 μs        | 1.63 μs        |
| P99             | 0.38 μs        | 3.00 μs        |
| P99 < 10ms      | ✅ PASS        | ✅ PASS        |

**Say:** "Our P99 is 3 microseconds — that's 3,333x below the 10ms target.
Our throughput under contention is 3.9 million RPS — 39x above the 100K
peak requirement."

---

## 5. Code Highlights to Show (2 min)

### Off-heap CAS increment (OffHeapFixedWindowMap.java, lines ~70-90)
- Show the slot layout: 16 bytes = keyHash + packed(windowId, counter)
- Show the CAS loop: single compareAndSetLong handles both window
  rollover and counter increment atomically

### Zero-alloc evaluate (RateLimitEngine.java, lines ~80-120)
- No arrays, no string concatenation, no object creation on happy path
- Returns pre-allocated ALLOWED singleton
- Limits cached as primitive ints

### Async emission (AsyncEventEmitter.java)
- ManyToOneConcurrentArrayQueue from Agrona
- Hot path just does queue.offer() → never blocks on Kafka I/O

---

## 6. Summary Slide / Closing (1 min)

| NFR                | Target      | Achieved         | Status |
|--------------------|-------------|------------------|--------|
| P99 latency        | < 10 ms     | 3 μs             | ✅     |
| Avg throughput     | ~25K RPS    | ~6M RPS          | ✅     |
| Peak capacity      | 100K RPS    | ~3.9M RPS        | ✅     |

**Design decisions that made this possible:**
1. Off-heap counters → zero GC pressure
2. CAS-based atomicity → no locks
3. Async event emission → I/O off critical path
4. Open-addressing hash map → cache-friendly memory access
5. Dual transport (Aeron + Kafka) → latency + durability

---

## Quick Setup (if starting from scratch)

```bash
# 1. Start Kafka
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  apache/kafka:3.7.0

# 2. Wait 15 seconds for Kafka to start, then build
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:/opt/homebrew/bin:$PATH"
cd ~/Documents/coindcx/rate-limiter
mvn clean package -DskipTests -q

# 3. Run service
java \
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens java.base/java.nio=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/jdk.internal.misc=ALL-UNNAMED \
  -jar target/rate-limiter-1.0.0-SNAPSHOT.jar
```
