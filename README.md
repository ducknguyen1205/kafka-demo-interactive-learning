# Kafka Demo — Interactive Kafka Visualization

An interactive full-stack demo that teaches Apache Kafka through live, hands-on visualization. Every message you produce travels through the real Kafka broker and flows back to your browser in real time via WebSocket. You can watch partition assignment, consumer lag, retries, and dead-letter handling happen live — not in a diagram, but in a running system.

---

## Table of Contents

1. [What is Apache Kafka?](#1-what-is-apache-kafka)
2. [Core Kafka Concepts](#2-core-kafka-concepts)
3. [The 5 Interactive Scenarios](#3-the-5-interactive-scenarios)
4. [Tech Stack](#4-tech-stack)
5. [Project Structure](#5-project-structure)
6. [Architecture Deep Dive](#6-architecture-deep-dive)
7. [Backend Internals](#7-backend-internals)
8. [Frontend Internals](#8-frontend-internals)
9. [Configuration Reference](#9-configuration-reference)
10. [Quick Start](#10-quick-start)
11. [Local Development (without Docker)](#11-local-development-without-docker)
12. [Common Pitfalls & How This Demo Avoids Them](#12-common-pitfalls--how-this-demo-avoids-them)
13. [Glossary](#13-glossary)

---

## 1. What is Apache Kafka?

Apache Kafka is a **distributed event streaming platform**. At its core it is a commit log — an append-only, ordered sequence of records — that multiple producers can write to and multiple consumers can read from, independently, at their own pace.

Unlike a traditional message queue (RabbitMQ, ActiveMQ), Kafka:

- **Retains messages** for a configurable period (default: 7 days) regardless of whether they have been consumed
- **Decouples producers from consumers** completely — a producer never knows who is reading its messages
- **Scales horizontally** by splitting topics into partitions distributed across multiple brokers
- **Guarantees ordering** within a partition, allowing consistent processing of related events

Kafka is used at scale for event-driven architectures, real-time analytics pipelines, database change data capture, microservice communication, and audit logging.

---

## 2. Core Kafka Concepts

Understanding these six concepts is enough to understand everything in this demo.

### 2.1 Topics and Partitions

A **topic** is a named category of messages (e.g., `orders`). Topics are split into **partitions** — independent, ordered, immutable logs.

```
Topic: orders
┌──────────────────────────────────────────────────┐
│ Partition 0  │ msg@0 │ msg@1 │ msg@2 │ msg@3 │ → │
│ Partition 1  │ msg@0 │ msg@1 │ msg@2 │        │ → │
│ Partition 2  │ msg@0 │ msg@1 │        │        │ → │
└──────────────────────────────────────────────────┘
```

Each message in a partition is assigned a monotonically increasing **offset** (0, 1, 2 …). Offsets never repeat and never change. This makes Kafka's log structure predictable and replay-friendly.

### 2.2 Keys and Partition Routing

When a producer sends a message, it can include a **key**. Kafka hashes the key and routes the message to a partition deterministically:

```
partition = hash(key) % numberOfPartitions
```

This means:
- All messages with the same key always land on the same partition
- Within that partition they are strictly ordered
- This demo uses `customerId` as the key — all orders from the same customer go to the same partition

### 2.3 Offsets and Consumer Positions

Each consumer tracks its **current position** in a partition by storing the offset of the last message it processed. This is called the **committed offset** and is stored in a special Kafka topic (`__consumer_offsets`).

```
Partition 0:  [msg@0] [msg@1] [msg@2] [msg@3] [msg@4]
                                         ↑
                              committed offset = 3
                              (consumer has processed up to here)
```

**Consumer lag** = latest offset − committed offset. A lag of 0 means the consumer is up to date.

### 2.4 Consumer Groups

A **consumer group** is a set of consumers that jointly consume a topic. Kafka guarantees that each partition is assigned to exactly one consumer in the group at a time:

```
Topic: orders (3 partitions)
Consumer Group: order-processors (2 consumers)

consumer-1 → Partition 0, Partition 1
consumer-2 → Partition 2
```

This enables horizontal scaling: adding more consumers (up to the number of partitions) increases throughput linearly. Extra consumers beyond the partition count sit idle.

### 2.5 Rebalancing

When a consumer joins or leaves a group, Kafka redistributes partition ownership. This is called a **rebalance**. During a traditional rebalance, all consumers in the group stop processing — this is the "stop the world" problem.

This demo uses `CooperativeStickyAssignor`, which performs **incremental rebalancing**: only the partitions that actually need to move are revoked. Unaffected consumers keep processing without pause.

### 2.6 KRaft Mode (No ZooKeeper)

Historically, Kafka required ZooKeeper for cluster coordination (leader election, topic metadata). Since Kafka 3.3, **KRaft** (Kafka Raft) replaces ZooKeeper with a built-in consensus protocol. This demo runs in KRaft mode with a single broker acting as both broker and controller — no ZooKeeper container needed.

---

## 3. The 5 Interactive Scenarios

Each scenario is controlled from the right-hand panel in the UI.

### Scenario 1 — Partition Distribution & Message Ordering

**What to do:** Select a Customer ID from the dropdown, then click "Produce Order(s)". Try different customers. Try producing a batch of 10.

**What you will see:**
- The message animates into a specific partition lane (blue, purple, or teal)
- The same customer ID always lands on the same partition — every time, without exception
- Partition 0, 1, or 2 lights up with a yellow flash as each message arrives
- The pipeline diagram animates from left to right: Producer → Topic → Broker → Consumer → UI

**The lesson:**
Kafka's default partitioner computes `murmur2(key) % partitionCount`. With 3 partitions and 5 customers:
- `cust-alice` → always Partition 0 (or whichever its hash maps to)
- `cust-bob` → always Partition 1
- etc.

This gives you **ordering guarantees**: all of Alice's orders will be processed in the exact sequence they were produced, because they all live in one partition and a partition is a strict sequential log.

If you do NOT provide a key, Kafka uses round-robin across partitions — you lose ordering but gain even distribution.

### Scenario 2 — Consumer Group & Rebalancing

**What to do:** Click "2 Consumers", then "3 Consumers", then back to "1 Consumer".

**What you will see:**
- The Consumer Group panel shows `REBALANCING` immediately
- Partition assignments redistribute: with 1 consumer it owns all 3 partitions; with 2 consumers one owns P0+P1 and the other owns P2; with 3 consumers each owns one partition
- After a few seconds, the state returns to `STABLE`
- The Lag Monitor may show a brief spike during rebalancing

**The lesson:**
This is a real Kafka rebalance — not simulated. The backend calls `container.stop()`, changes concurrency, then calls `container.start()`, which causes the `order-processors` consumer group to renegotiate partition ownership with the broker.

The `CooperativeStickyAssignor` minimises disruption by only revoking partitions that actually need to move. Compare this to the classic `RangeAssignor` which revokes all partitions from all consumers at the start of every rebalance.

### Scenario 3 — Consumer Lag

**What to do:** Toggle "Slow consumer (2s delay)" on, then produce a batch of 10 messages. Watch the Lag Monitor. Then toggle slow mode off.

**What you will see:**
- Each consumed message takes 2 seconds to process (simulated by `Thread.sleep(2000)`)
- Messages accumulate in Kafka faster than they are consumed — lag grows
- The lag bars turn yellow, then red as lag grows past 100, then 500 messages
- When you turn slow mode off, the consumer processes messages at full speed and lag drains back to 0

**The lesson:**
Consumer lag is the single most important health metric in a Kafka deployment. A lag of 0 is ideal. Growing lag means:
1. Your consumer is too slow for the incoming message rate
2. You need to scale out consumers (up to the partition count), optimize processing, or both

Real production systems alert on lag thresholds (e.g., PagerDuty fires when lag exceeds 10,000). The Lag Monitor in this demo mirrors what you would see in Grafana with a Kafka exporter.

**How the lag is computed:**
```
lag(partition) = latestOffset(partition) − committedOffset(partition)
```
Both values are fetched via Kafka's `AdminClient` every 2 seconds.

### Scenario 4 — Retry with Backoff & Dead Letter Queue

**What to do:** Slide the "Failure rate" to 50%. Produce 5–10 messages. Watch the live feed and the DLT panel. Then click ↺ Replay on one of the dead letters.

**What you will see:**
1. Some `CONSUMED` events appear normally
2. Some messages trigger a `FAILED` event and are retried automatically
3. After 3 retries, the message appears in the **Dead Letter Queue** panel with its error message and original partition/offset
4. Clicking ↺ Replay re-publishes that exact message to the `orders` topic, where it will be picked up and processed again

**The retry chain:**
```
Consumer throws ProcessingException
         ↓
DefaultErrorHandler intercepts
         ↓
Retry 1: wait 100ms, re-process
         ↓ (still fails)
Retry 2: wait 200ms, re-process
         ↓ (still fails)
Retry 3: wait 400ms, re-process
         ↓ (still fails)
DeadLetterPublishingRecoverer
→ Sends to orders-dlt (same partition number as original)
→ Adds headers: original partition, original offset, exception message
         ↓
DltConsumerService receives it
→ Broadcasts DLT event to WebSocket → UI
```

**The lesson:**
Never discard a message you cannot process. The DLT pattern gives you:
- **Resilience**: transient failures (database hiccup, downstream service timeout) are retried automatically
- **Visibility**: messages that truly cannot be processed are preserved for inspection
- **Recoverability**: once the root cause is fixed, dead letters can be replayed

The `DeadLetterPublishingRecoverer` sends failed messages to `orders-dlt` on the **same partition number** as the original. This preserves partition affinity, which matters if your DLT processor is also key-aware.

### Scenario 5 — Idempotent Producer

**What to do:** Toggle "Idempotent producer" off. Note the warning. Toggle it back on.

**The lesson:**
Without idempotence, if the producer sends a message, the broker acknowledges it, but the acknowledgment is lost in transit (network failure), the producer's retry logic will resend the same message. The broker has no way to detect the duplicate — it writes it twice.

With `enable.idempotence=true` (the default since Kafka 3.0):
- Each producer is assigned a unique Producer ID (PID)
- Each message carries a sequence number per partition
- The broker rejects any message with a sequence number it has already seen from that PID
- Exactly-once delivery from producer to broker is guaranteed

This demo exposes two pre-configured `KafkaTemplate` beans — one with idempotence on, one off — and switches between them at runtime based on the toggle.

---

## 4. Tech Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| Message broker | Apache Kafka (KRaft mode) | 4.x (latest) |
| Kafka management UI | Redpanda Console | latest |
| Backend framework | Spring Boot | 3.3.4 |
| Backend language | Java | 17 |
| Kafka client | spring-kafka | managed by Spring Boot |
| WebSocket protocol | STOMP over SockJS | — |
| Frontend framework | React | 18.3.1 |
| Frontend language | TypeScript | 5.5.3 (strict) |
| Build tool | Vite | 5.4.1 |
| CSS framework | Tailwind CSS | 3.4.10 |
| HTTP client | axios | 1.7.7 |
| WebSocket client | @stomp/stompjs + sockjs-client | 7.0.0 / 1.6.1 |
| Containerisation | Docker Compose | — |

---

## 5. Project Structure

```
kafka-demo/
├── docker-compose.yml              # Orchestrates all 4 services
├── README.md
│
├── backend/
│   ├── Dockerfile                  # Multi-stage: Maven build → JRE 17 runtime
│   ├── pom.xml                     # Spring Boot 3.3.4 parent, spring-kafka, spring-retry
│   └── src/main/
│       ├── resources/
│       │   └── application.yml     # All configuration with ${ENV_VAR:default} pattern
│       └── java/com/kafkademo/
│           ├── KafkaDemoApplication.java
│           ├── config/
│           │   ├── KafkaProducerConfig.java    # Producer beans + topic creation
│           │   ├── KafkaConsumerConfig.java    # Error handler + DLQ + container factory
│           │   └── WebSocketConfig.java        # STOMP endpoint registration
│           ├── controller/
│           │   ├── OrderController.java        # POST /api/orders/produce + /control
│           │   └── MetricsController.java      # POST /api/metrics/replay-dlt
│           ├── service/
│           │   ├── OrderProducerService.java   # Wraps KafkaTemplate, broadcasts PRODUCED
│           │   ├── OrderConsumerService.java   # @KafkaListener + slow/failure/scale flags
│           │   ├── DltConsumerService.java     # @KafkaListener on orders-dlt
│           │   ├── KafkaMetricsService.java    # @Scheduled AdminClient poller
│           │   └── WebSocketBroadcastService.java
│           ├── model/
│           │   └── Order.java                  # Plain POJO, no JPA/database
│           └── dto/
│               ├── KafkaEvent.java             # Single WebSocket event DTO
│               ├── ProduceRequest.java
│               └── ScenarioControl.java
│
└── frontend/
    ├── Dockerfile                  # Multi-stage: Vite build → nginx runtime
    ├── nginx.conf                  # Proxies /api and /ws to backend
    ├── package.json
    ├── vite.config.ts              # Dev proxy config
    ├── tsconfig.json               # Strict TypeScript
    ├── tailwind.config.js
    └── src/
        ├── main.tsx
        ├── App.tsx                 # Root layout, derives summary counters
        ├── index.css               # Tailwind + custom keyframe animations
        ├── types/
        │   └── KafkaTypes.ts       # All TypeScript interfaces
        ├── hooks/
        │   └── useKafkaWebSocket.ts  # STOMP connection + derived state
        ├── api/
        │   ├── orders.ts           # axios client: produce, control, replayDlt
        │   └── metrics.ts
        └── components/
            ├── PipelineDiagram.tsx   # 5-stage animated pipeline
            ├── PartitionView.tsx     # 3 animated partition lanes
            ├── ConsumerGroupPanel.tsx
            ├── LagMonitor.tsx        # CSS bar chart, no chart library
            ├── MessageFeed.tsx       # Live scrolling event feed
            ├── DltPanel.tsx          # Dead letters + replay button
            └── ControlPanel.tsx      # All 5 scenario controls
```

---

## 6. Architecture Deep Dive

### 6.1 End-to-End Event Flow

```
① User clicks "Produce Order(s)"
          ↓
② POST /api/orders/produce (REST)
          ↓
③ OrderProducerService.produce()
   → KafkaTemplate.send("orders", customerId, order)
   → Kafka broker writes to correct partition (key hash)
   → .whenComplete() callback fires with partition + offset
   → Broadcasts PRODUCED event via WebSocket
          ↓
④ Kafka broker stores message in partition log
          ↓
⑤ OrderConsumerService.consume() (running on its own thread)
   → Reads ConsumerRecord<String, Order>
   → Applies slowMode / failureRate checks
   → On success: broadcasts CONSUMED event, calls ack.acknowledge()
   → On failure: throws ProcessingException (propagates to error handler)
          ↓
⑥ KafkaMetricsService (every 2 seconds, separate thread)
   → AdminClient fetches committed offsets + end offsets → computes lag
   → AdminClient describes consumer group → partition assignments + state
   → Broadcasts METRICS event via WebSocket
          ↓
⑦ React useKafkaWebSocket hook receives all events on /topic/kafka-events
   → Prepends to events array (max 100 events retained)
   → Derives latestMetrics, dltMessages, isRebalancing from the array
   → Components re-render with new data
```

### 6.2 WebSocket Architecture

Spring Boot runs a **STOMP message broker** over WebSocket with SockJS fallback. SockJS falls back to HTTP long-polling if the browser or network does not support WebSocket (useful in corporate proxies).

```
Browser                            Spring Boot
   │                                    │
   │── SockJS handshake ───────────────▶│  /ws endpoint
   │◀─ Upgrade to WebSocket ────────────│
   │                                    │
   │── STOMP CONNECT ─────────────────▶│
   │── STOMP SUBSCRIBE /topic/kafka-events ▶│
   │                                    │
   │          [backend broadcasts]      │
   │◀─ STOMP MESSAGE ──────────────────│  SimpMessagingTemplate
   │◀─ STOMP MESSAGE ──────────────────│  .convertAndSend("/topic/kafka-events", event)
```

The `WebSocketBroadcastService` is a thin wrapper around `SimpMessagingTemplate` to give all services a single injection point and hide the topic string constant.

### 6.3 Docker Compose Service Dependencies

```
kafka          → (healthcheck: kafka-topics.sh --list)
    ↑
    ├── redpanda-console  (depends_on kafka: healthy)
    └── backend           (depends_on kafka: healthy)
            ↑
            └── frontend  (depends_on backend)
```

The backend will not start until Kafka passes its healthcheck. This prevents the Spring Boot startup from failing because Kafka is not yet ready to accept connections.

---

## 7. Backend Internals

### 7.1 KafkaProducerConfig.java

This class creates two `KafkaTemplate` beans — one with idempotence enabled (default) and one without (Scenario 5):

```java
// Default — idempotent producer
@Bean
public KafkaTemplate<String, Object> kafkaTemplate() {
    return new KafkaTemplate<>(producerFactory());   // idempotent=true
}

// Scenario 5 — non-idempotent, to demonstrate duplicates
@Bean("nonIdempotentKafkaTemplate")
public KafkaTemplate<String, Object> nonIdempotentKafkaTemplate() {
    return new KafkaTemplate<>(nonIdempotentProducerFactory());  // idempotent=false
}
```

It also declares two `NewTopic` beans. Spring Kafka's `KafkaAdmin` picks these up at startup and creates the topics if they do not exist:

```java
@Bean
public NewTopic ordersTopic() {
    return TopicBuilder.name("orders").partitions(3).replicas(1).build();
}

@Bean
public NewTopic dltTopic() {
    return TopicBuilder.name("orders-dlt").partitions(3).replicas(1).build();
}
```

### 7.2 KafkaConsumerConfig.java

This is the most important configuration class. It wires together the full error-handling pipeline:

```java
@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
    // Where to send messages after all retries are exhausted
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
        kafkaTemplate,
        (record, exception) -> new TopicPartition("orders-dlt", record.partition())
    );

    // Exponential backoff: 100ms → 200ms → 400ms (max elapsed 800ms = ~3 retries)
    ExponentialBackOff backoff = new ExponentialBackOff(100L, 2.0);
    backoff.setMaxElapsedTime(800L);

    return new DefaultErrorHandler(recoverer, backoff);
}
```

The `ConcurrentKafkaListenerContainerFactory` is configured with:
- `setConcurrency(1)` — starts with 1 consumer thread (Scenario 2 changes this at runtime)
- `AckMode.MANUAL_IMMEDIATE` — the consumer must explicitly call `ack.acknowledge()` after successful processing; the offset is not committed until then
- `setPollTimeout(1000)` — Kafka's `poll()` returns after at most 1 second; this makes the container stop quickly when Scenario 2 changes consumer count

**Why manual acknowledgment matters:**
With auto-commit, the consumer commits the offset on a timer regardless of whether processing succeeded. If the process crashes after committing but before completing work, that message is lost. With manual acknowledgment, the offset is only committed after `ack.acknowledge()` is called — after the work is done and the WebSocket event is sent.

### 7.3 OrderConsumerService.java

The `@KafkaListener` method receives a `ConsumerRecord<String, Order>` and an `Acknowledgment`:

```java
@KafkaListener(
    id = "order-processor-container",
    topics = "${kafka.topic.orders}",
    groupId = "order-processors",
    containerFactory = "kafkaListenerContainerFactory"
)
public void consume(ConsumerRecord<String, Order> record, Acknowledgment ack) {
    // Scenario 3: slow consumer
    if (slowMode) Thread.sleep(2000);

    // Scenario 4: failure injection
    if (Math.random() < failureRate) throw new ProcessingException("...");

    // Success path
    ack.acknowledge();  // commit offset only on success
}
```

**Scaling consumers at runtime (Scenario 2):**

```java
public void setConsumerCount(int count) {
    MessageListenerContainer container = registry.getListenerContainer("order-processor-container");
    if (container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
        container.stop();                  // gracefully drains in-flight messages
        concurrent.setConcurrency(count);  // change thread count
        container.start();                 // triggers a Kafka group rebalance
    }
}
```

`KafkaListenerEndpointRegistry` is Spring's registry of all `@KafkaListener` containers. Looking one up by its `id` and stopping/starting it causes the underlying Kafka consumer clients to leave and rejoin the consumer group, triggering a real rebalance.

### 7.4 KafkaMetricsService.java

Polls Kafka every 2 seconds using `AdminClient` (the same admin API used by `kafka-topics.sh`):

```java
@Scheduled(fixedDelay = 2000)
public void pollAndBroadcast() {
    try (AdminClient client = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {

        // Step 1: Get what the consumer group has committed
        Map<TopicPartition, OffsetAndMetadata> committed =
            client.listConsumerGroupOffsets("order-processors")
                  .partitionsToOffsetAndMetadata().get();

        // Step 2: Get the latest offset in each partition
        Map<TopicPartition, OffsetSpec> request = ...;
        Map<TopicPartition, ListOffsetsResultInfo> endOffsets =
            client.listOffsets(request).all().get();

        // Step 3: lag = endOffset - committedOffset
        lag.put(partition, endOffset - committedOffset);

        // Step 4: Get partition assignments and group state
        ConsumerGroupDescription desc =
            client.describeConsumerGroups(List.of("order-processors")).all().get()
                  .get("order-processors");
    }
}
```

The `AdminClient` is created fresh on each poll (try-with-resources auto-closes it). This avoids holding a long-lived connection and keeps the service stateless.

Consumer IDs from the Kafka API are long UUIDs. The service maintains a `ConcurrentHashMap<fullId, "consumer-N">` to assign stable short display names.

### 7.5 DltConsumerService.java

A separate `@KafkaListener` on `orders-dlt` that reads the special headers added by `DeadLetterPublishingRecoverer`:

```java
@KafkaListener(topics = "${kafka.topic.dlt}", groupId = "dlt-monitor")
public void consumeDlt(
    ConsumerRecord<String, Order> record,
    @Header(KafkaHeaders.DLT_ORIGINAL_PARTITION) Integer originalPartition,
    @Header(KafkaHeaders.DLT_ORIGINAL_OFFSET) Long originalOffset,
    @Header(KafkaHeaders.DLT_EXCEPTION_MESSAGE) String errorMessage,
    Acknowledgment ack) { ... }
```

`DeadLetterPublishingRecoverer` automatically adds these headers to every dead letter:
- `DLT_ORIGINAL_TOPIC` — where it came from
- `DLT_ORIGINAL_PARTITION` — which partition it was on
- `DLT_ORIGINAL_OFFSET` — its offset in the original topic
- `DLT_EXCEPTION_MESSAGE` — the exception message from the last retry attempt
- `DLT_EXCEPTION_STACKTRACE` — full stack trace (omitted from the UI for brevity)

---

## 8. Frontend Internals

### 8.1 useKafkaWebSocket.ts — The Central Hook

All real-time data flows through this single custom hook. It:
1. Creates a STOMP client connected to `/ws` via SockJS
2. Subscribes to `/topic/kafka-events`
3. Prepends each incoming event to the `events` array (capped at 100)
4. Derives computed state that components consume directly

```typescript
const MAX_EVENTS = 100

export function useKafkaWebSocket() {
  const [events, setEvents] = useState<KafkaEvent[]>([])

  useEffect(() => {
    const client = new Client({
      webSocketFactory: () => new SockJS('/ws'),
      reconnectDelay: 3000,       // auto-reconnect after 3s if disconnected
      onConnect: () => {
        client.subscribe('/topic/kafka-events', (message) => {
          const event: KafkaEvent = JSON.parse(message.body)
          setEvents((prev) => [event, ...prev].slice(0, MAX_EVENTS))
        })
      },
    })
    client.activate()
    return () => { client.deactivate() }  // cleanup on unmount
  }, [])

  // Derived state — computed once here, not in every component
  const latestMetrics = events.find((e) => e.type === 'METRICS') ?? null
  const dltMessages   = events.filter((e) => e.type === 'DLT')
  const isRebalancing = events.some((e) => e.type === 'REBALANCE')
                        && latestMetrics?.groupState !== 'STABLE'

  return { events, status, clearEvents, latestMetrics, dltMessages, isRebalancing }
}
```

`METRICS` events arrive every 2 seconds. They are filtered out of the live feed (too noisy) but consumed by `LagMonitor` and `ConsumerGroupPanel` via `latestMetrics`.

### 8.2 PartitionView.tsx — Animated Partition Lanes

Each partition lane watches for new `PRODUCED` events with its partition number:

```typescript
useEffect(() => {
  if (!latestProduced) return

  setActive(true)                    // triggers yellow flash CSS animation
  setTimeout(() => setActive(false), 500)

  setMessages((prev) => [bubble, ...prev].slice(0, 8))  // keep last 8 visible
}, [latestProduced])
```

The CSS animation in `index.css`:
```css
@keyframes partition-flash {
  0%   { box-shadow: 0 0 0 0 rgba(251, 191, 36, 0.8); }
  70%  { box-shadow: 0 0 0 12px rgba(251, 191, 36, 0); }
  100% { box-shadow: 0 0 0 0 rgba(251, 191, 36, 0); }
}

@keyframes fly-in {
  0%   { transform: translateX(-40px); opacity: 0; }
  100% { transform: translateX(0);     opacity: 1; }
}
```

### 8.3 LagMonitor.tsx — CSS Bar Chart

No chart library. Each partition bar is a pair of `div`s:

```tsx
<div className="h-3 bg-gray-800 rounded overflow-hidden">
  <div
    className={`h-full rounded transition-all duration-500 ${lagBarColor(partLag)}`}
    style={{ width: `${(partLag / maxLag) * 100}%` }}
  />
</div>
```

The `transition-all duration-500` makes lag changes animate smoothly. Color thresholds:
- Green: lag < 100
- Yellow: 100 ≤ lag < 500
- Red: lag ≥ 500

### 8.4 WebSocket Event Type Discrimination

The single `KafkaEvent` type uses a `type` discriminator field. Components filter the event stream by type:

```typescript
type EventType = 'PRODUCED' | 'CONSUMED' | 'FAILED' | 'DLT' | 'METRICS' | 'REBALANCE'

interface KafkaEvent {
  type: EventType
  partition?: number     // present on PRODUCED, CONSUMED, FAILED, DLT
  lag?: Record<number, number>      // present on METRICS only
  assignments?: Record<string, number[]>  // present on METRICS only
  // ... other optional fields
}
```

Using `@JsonInclude(JsonInclude.Include.NON_NULL)` on the Java DTO means null fields are omitted from the JSON payload — METRICS events don't carry empty `partition` or `consumerId` fields, keeping the WebSocket traffic lean.

---

## 9. Configuration Reference

### application.yml — Key Settings Explained

```yaml
spring:
  kafka:
    bootstrap-servers: ${SPRING_KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    #  ↑ Reads from env var; falls back to localhost:9092 for local dev without Docker

    producer:
      acks: all
      # ↑ Producer waits for ALL in-sync replicas to acknowledge before
      #   considering the send successful. Maximum durability guarantee.

      properties:
        enable.idempotence: true
        # ↑ Assign a Producer ID; track sequence numbers per partition;
        #   broker rejects duplicates. Requires acks=all.

        max.in.flight.requests.per.connection: 5
        # ↑ Max unacknowledged requests. With idempotence=true, Kafka
        #   can safely handle up to 5 in-flight requests without duplicates.

    consumer:
      enable-auto-commit: false
      # ↑ Critical for exactly-once: offsets are only committed when
      #   ack.acknowledge() is explicitly called in the listener.

      auto-offset-reset: earliest
      # ↑ When a consumer group starts with no committed offsets,
      #   start reading from the beginning of the topic.

      properties:
        spring.json.trusted.packages: "com.kafkademo.model"
        # ↑ CRITICAL: JsonDeserializer adds a __TypeId__ header to each
        #   message. On the consumer side, it refuses to deserialize unless
        #   the class package is in the trusted list. Without this, you get
        #   a ClassCastException or deserialization failure.

        partition.assignment.strategy: CooperativeStickyAssignor
        # ↑ Incremental rebalance: only revoke partitions that need to move.
        #   Alternative: RangeAssignor (default, revokes everything during rebalance).

kafka:
  topic:
    orders: orders
    dlt: orders-dlt
    partitions: 3
    replication-factor: 1
    # ↑ replication-factor=1 is fine for a single-broker demo.
    #   In production with 3 brokers, use replication-factor=3.
```

### docker-compose.yml — Kafka KRaft Variables

```yaml
KAFKA_NODE_ID: 0
# ↑ Unique ID for this broker node in the KRaft cluster

KAFKA_PROCESS_ROLES: broker,controller
# ↑ This single node acts as both the data broker and the
#   cluster controller (leader election, metadata management)

KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
# ↑ Two listeners: one for client traffic (9092), one for
#   inter-controller communication (9093)

KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
# ↑ What clients are told to connect to. Uses the Docker
#   service name "kafka" so other containers resolve it.

KAFKA_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
# ↑ The KRaft quorum: node ID 0 at address kafka:9093.
#   In a 3-node cluster this would be: 0@kafka1:9093,1@kafka2:9093,2@kafka3:9093

KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
# ↑ Disabled so that the Spring Boot NewTopic beans are the
#   authoritative source of truth for topic configuration.
#   Prevents accidental topic creation with wrong partition count.

KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
# ↑ These three are required for single-broker setup. Kafka's
#   internal topics (__consumer_offsets, __transaction_state)
#   default to replication-factor=3. With only 1 broker,
#   they cannot be created with factor=3, so the broker
#   stays in an unready state. Setting these to 1 fixes it.
```

---

## 10. Quick Start

**Prerequisites:** Docker Desktop (or Docker Engine + Compose plugin)

```bash
# Clone / navigate into the project
cd kafka-demo

# First run: build images and start all 4 services
docker compose up --build

# Subsequent runs (images already built)
docker compose up -d

# Stop everything
docker compose down
```

| Service | URL | Purpose |
|---------|-----|---------|
| React UI | http://localhost:3000 | Main learning interface |
| Spring Boot | http://localhost:8080 | REST API + WebSocket |
| Redpanda Console | http://localhost:8090 | Inspect topics, offsets, messages |
| Kafka broker | localhost:9092 | Direct Kafka client access |

Open **Redpanda Console** alongside the React UI to see the raw Kafka data (topic contents, consumer group offsets, partition details) while you interact with the demo.

---

## 11. Local Development (without Docker)

Start Kafka in Docker, but run the backend and frontend on your machine for a faster feedback loop:

**Step 1 — Start Kafka only:**
```bash
docker compose up kafka -d
# Wait for: "Kafka Server started"
docker compose logs -f kafka
```

**Step 2 — Start the backend:**
```bash
cd backend
mvn spring-boot:run
# Spring Boot connects to localhost:9092 (the fallback in application.yml)
# Topics are created automatically at startup
```

**Step 3 — Start the frontend dev server:**
```bash
cd frontend
npm install
npm run dev
# Vite starts at http://localhost:5173
# /api → proxied to http://localhost:8080
# /ws  → proxied to http://localhost:8080 (WebSocket-aware)
```

The Vite proxy in `vite.config.ts` means you never deal with CORS during development — all requests from the browser go to Vite's dev server, which forwards them to the Spring Boot backend.

**Rebuilding only the backend image (if you change Java code):**
```bash
docker compose up --build backend -d
```

---

## 12. Common Pitfalls & How This Demo Avoids Them

### Pitfall 1: `JsonDeserializer` rejects messages

**Symptom:** `IllegalArgumentException: The class 'com.kafkademo.model.Order' is not in the trusted packages`

**Why it happens:** Spring's `JsonSerializer` adds a `__TypeId__` header to every message containing the full Java class name. On the consumer side, `JsonDeserializer` checks that class against a whitelist before deserializing.

**This demo's fix:** `spring.json.trusted.packages: "com.kafkademo.model"` in both `application.yml` and the explicit `ConsumerFactory` props map in `KafkaConsumerConfig.java`.

### Pitfall 2: Broker stays in unhealthy state with single node

**Symptom:** Broker starts but `__consumer_offsets` cannot be created; consumers cannot commit offsets.

**Why it happens:** Kafka's internal topics default to `replication.factor=3`. With a single broker, it cannot fulfil this requirement.

**This demo's fix:** `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1` and the two `TRANSACTION_STATE_LOG` variables in `docker-compose.yml`.

### Pitfall 3: Committing offsets before processing completes

**Symptom:** Messages appear processed but are actually lost on consumer crash.

**Why it happens:** With `enable-auto-commit: true`, the consumer commits the offset on a timer. If the process crashes after the commit but before the work is done, the message is never retried.

**This demo's fix:** `enable-auto-commit: false` + `AckMode.MANUAL_IMMEDIATE`. The offset is committed only after `ack.acknowledge()` is called inside the listener — after the WebSocket broadcast confirms the event was processed.

### Pitfall 4: Consumer count cast fails silently

**Why it happens:** `KafkaListenerEndpointRegistry.getListenerContainer()` returns a `MessageListenerContainer` interface. Calling `setConcurrency()` requires casting to `ConcurrentMessageListenerContainer`.

**This demo's fix:** Uses Java 16+ pattern matching instanceof: `if (container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent)` — the cast is safe and null-checked in one line.

### Pitfall 5: Long consumer IDs unreadable in UI

**Why it happens:** Kafka assigns each consumer a UUID-based member ID like `consumer-kafka-demo-backend-1-a3f2c1d4-...`.

**This demo's fix:** `KafkaMetricsService` maintains a `ConcurrentHashMap<fullId, "consumer-N">` using `computeIfAbsent`, assigning stable short names (consumer-1, consumer-2, consumer-3) the first time each full ID is seen.

---

## 13. Glossary

| Term | Meaning |
|------|---------|
| **Topic** | A named, append-only log of records. Like a database table but immutable and time-ordered. |
| **Partition** | A topic is split into partitions for parallelism. Each partition is an independent ordered log. |
| **Offset** | A monotonically increasing integer that identifies each record's position within a partition. Never changes. |
| **Producer** | A client that writes records to a Kafka topic. |
| **Consumer** | A client that reads records from a Kafka topic. Tracks its position via committed offsets. |
| **Consumer Group** | A set of consumers sharing the work of reading a topic. Each partition is read by exactly one consumer in the group. |
| **Consumer Lag** | The difference between the latest offset in a partition and the consumer's committed offset. Measures how far behind the consumer is. |
| **Rebalancing** | The process of redistributing partition ownership among consumers in a group when membership changes. |
| **CooperativeStickyAssignor** | A rebalance strategy that revokes only the partitions that need to move, allowing other consumers to keep processing uninterrupted. |
| **KRaft** | Kafka Raft — the built-in consensus protocol that replaced ZooKeeper for cluster coordination (since Kafka 3.3). |
| **Offset Commit** | Writing the consumer's current position to `__consumer_offsets` so it can resume from the right place after a restart. |
| **Auto-commit** | Committing offsets on a timer regardless of processing status. Risky: can lose messages on crash. |
| **Manual Acknowledgment** | Committing the offset only after the application explicitly signals success. Safer, used in this demo. |
| **DLT (Dead Letter Topic)** | A separate topic where messages are sent after all retry attempts are exhausted. Enables inspection and replay. |
| **DeadLetterPublishingRecoverer** | A Spring Kafka class that automatically routes failed messages to the DLT and attaches diagnostic headers. |
| **DefaultErrorHandler** | Spring Kafka's error handler that intercepts listener exceptions, performs retries with backoff, and eventually invokes the recoverer. |
| **ExponentialBackOff** | A retry strategy where the wait time doubles between each attempt (e.g., 100ms → 200ms → 400ms). |
| **Idempotent Producer** | A Kafka producer configuration (`enable.idempotence=true`) that assigns sequence numbers to messages so the broker can deduplicate retries. |
| **acks=all** | Producer setting requiring all in-sync replicas to acknowledge a write before the producer considers it successful. Maximum durability. |
| **ISR (In-Sync Replicas)** | The set of replicas that are fully caught up with the partition leader. A write is durable only when all ISR members have it. |
| **KafkaTemplate** | Spring Kafka's high-level abstraction for sending messages. Wraps the native Kafka `Producer`. |
| **AdminClient** | Kafka's management API client. Used here to read consumer group offsets, partition end offsets, and group membership for metrics. |
| **STOMP** | Simple Text Oriented Message Protocol — a higher-level messaging protocol layered on top of WebSocket. |
| **SockJS** | A JavaScript library that provides a WebSocket-like API with fallback transports (e.g., HTTP long-polling) for environments where WebSocket is blocked. |
