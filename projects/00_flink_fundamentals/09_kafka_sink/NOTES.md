# Step 09 — Kafka Sink

## Core Concept

`KafkaSink` writes Flink records back to Kafka topics. It completes the full pipeline: **Source → Process → Sink**. Everything you learned about KafkaSource applies symmetrically — the key new concepts are delivery guarantees and serialization.

---

## Full Pipeline — What We Built

```
Producer (local)
      │
      ▼
[Kafka: flink-fundamentals-input]
      │
      ▼
Flink Job (Docker)
  parse JSON
  enrich with severity
      │
      ├──────────────────────────────────▶ [Kafka: flink-fundamentals-output]
      │         all readings                (ALL enriched records)
      │
      └── filter(severity != NORMAL) ───▶ [Kafka: flink-fundamentals-alerts]
                                           (only WARNING/CRITICAL/EMERGENCY)
```

---

## KafkaSink Builder — Every Option Explained

```python
sink = (
    KafkaSink.builder()

    # Kafka broker — same as source
    .set_bootstrap_servers("kafka:29092")

    # How to convert Flink record → Kafka message
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()

        # Which topic to write to
        # Can be dynamic — covered below
        .set_topic("output-topic")

        # How to serialize the VALUE (message content)
        # SimpleStringSchema → UTF-8 bytes
        .set_value_serialization_schema(SimpleStringSchema())

        # Optional: how to serialize the KEY
        # Key determines which Kafka partition record goes to
        # No key = round-robin partition assignment
        # .set_key_serialization_schema(SimpleStringSchema())

        .build()
    )

    # Delivery guarantee — how strong is the promise?
    .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)

    .build()
)
```

---

## Delivery Guarantees — The Most Important Concept

This is asked in almost every senior Flink interview.

### AT_LEAST_ONCE
```
Promise: every record is written at least once
Risk:    duplicates possible (same record written twice on failure/retry)
Speed:   fast
Requires: nothing special

When to use:
  Dashboards, monitoring, logging
  Downstream can handle or deduplicate
  Slight inaccuracy is acceptable
```

### EXACTLY_ONCE
```
Promise: every record written exactly once — no loss, no duplicates
Risk:    none (for the delivery)
Speed:   slower (requires coordination)
Requires: checkpointing enabled + Kafka transaction support

When to use:
  Financial transactions, billing, inventory
  Any downstream system that cannot handle duplicates
  Audit logs, compliance data
```

### NONE
```
Promise: best effort — may lose records
Risk:    data loss possible
Speed:   fastest
Requires: nothing

When to use:
  Metrics, non-critical telemetry
  Fire-and-forget monitoring
  Never for business-critical data
```

---

## How EXACTLY_ONCE Works — Two-Phase Commit (2PC)

This is a deep interview topic. Understand it well.

```
Normal write (AT_LEAST_ONCE):
  Flink processes record → writes to Kafka immediately
  If crash after write but before ack → record written twice on retry

Two-phase commit (EXACTLY_ONCE):
  Phase 1 — Pre-commit (during checkpoint):
    Flink processes records → writes to Kafka as PENDING transaction
    Records exist in Kafka but are NOT visible to consumers yet
    Checkpoint completes → Flink notes "transaction X is ready"

  Phase 2 — Commit (after checkpoint confirmed):
    Checkpoint fully written to durable storage
    Flink sends COMMIT to Kafka → records become visible to consumers

  On failure:
    If crash before checkpoint → transaction rolled back → records gone
    Flink restarts from checkpoint → reprocesses → new transaction
    If crash after checkpoint → transaction committed on recovery
    Result: exactly once ✅
```

Visual:

```
Timeline:
  t=1: record A processed → written to Kafka as PENDING
  t=2: record B processed → written to Kafka as PENDING
  t=3: CHECKPOINT starts
  t=4: checkpoint written to S3/HDFS successfully
  t=5: COMMIT sent to Kafka → records A,B become visible ✅

Crash at t=2 (before checkpoint):
  Kafka transaction rolled back → A,B not visible
  Restart from last checkpoint → reprocess → new transaction ✅

Crash at t=4 (after checkpoint, before commit):
  On recovery: Flink sees pending transaction → sends COMMIT
  Records become visible ✅ — no data loss, no duplicates
```

Cost of exactly-once:
```
  Higher latency — records visible only after checkpoint
  More memory — pending transactions held in Kafka
  More coordination — 2PC between Flink and Kafka
  Typical checkpoint interval: 1-5 minutes → that's your minimum latency
```

---

## Serialization — Source vs Sink Symmetry

```
KafkaSource (reading):                KafkaSink (writing):
  Kafka bytes → Flink record            Flink record → Kafka bytes
  set_value_only_deserializer()         set_value_serialization_schema()
  SimpleStringSchema() → String         SimpleStringSchema() → UTF-8 bytes

They are mirror images of each other.
Same schema class works for both directions.
```

---

## One Stream → Multiple Sinks

You can reuse the same DataStream for multiple sinks:

```python
enriched_stream.sink_to(all_sink)      # all records → topic A

alert_stream = enriched_stream.filter(...)
alert_stream.sink_to(alerts_sink)      # filtered records → topic B
```

Flink handles this efficiently — `enriched_stream` is computed once and
its output is shared between the two downstream branches. No double computation.

```
                    ┌──────────────────▶ all_sink (topic A)
enriched_stream ────┤
                    └── filter ────────▶ alerts_sink (topic B)
```

---

## Dynamic Topic Routing

Sometimes you want to write to different topics based on record content:

```python
# Write to different topics based on severity
class DynamicTopicSerializer(KafkaRecordSerializationSchema):
    def serialize(self, element, sink_context, timestamp):
        data = json.loads(element)
        topic = (
            "critical-alerts" if data["severity"] == "CRITICAL"
            else "normal-readings"
        )
        return KafkaProducerRecord(topic, element.encode())
```

---

## Key Takeaways

- `KafkaSink` = symmetric to `KafkaSource` — completes the pipeline
- Three delivery guarantees: NONE (fast, lossy), AT_LEAST_ONCE (fast, duplicates OK), EXACTLY_ONCE (slow, no duplicates)
- Exactly-once uses two-phase commit — records pending until checkpoint confirmed
- One DataStream can fan out to multiple sinks — Flink computes upstream once
- AT_LEAST_ONCE is fine for 90% of use cases — use EXACTLY_ONCE only when duplicates are truly unacceptable
- Checkpointing interval = minimum latency for exactly-once delivery

---

## Interview Q&A

**Q: What are the three delivery guarantees in Flink and when do you use each?**
> NONE is fire-and-forget — fastest but may lose records. Use for non-critical metrics. AT_LEAST_ONCE guarantees no data loss but allows duplicates — suitable for dashboards and monitoring where slight duplication is acceptable. EXACTLY_ONCE guarantees no loss and no duplicates using two-phase commit — use for financial transactions, billing, and any system that cannot tolerate duplicates. The tradeoff is latency — exactly-once records are only visible after the checkpoint commits.

**Q: Explain how exactly-once delivery works in Flink with Kafka.**
> Flink uses a two-phase commit protocol. In phase one, during a checkpoint, records are written to Kafka as pending transactions — they exist in Kafka but are not visible to consumers. In phase two, after the checkpoint is fully written to durable storage, Flink sends a commit to Kafka and the records become visible. If a crash happens before the checkpoint completes, the Kafka transaction is rolled back and Flink reprocesses from the last checkpoint. If a crash happens after the checkpoint but before the commit, Flink recovers the pending transaction and commits it on restart. This ensures each record is written exactly once.

**Q: What is the latency cost of exactly-once delivery?**
> Records are only visible to consumers after the checkpoint that covers them is committed. If checkpointing is configured to run every 60 seconds, the minimum end-to-end latency is 60 seconds. This is why exactly-once is not suitable for use cases requiring sub-second latency.

**Q: Can one Flink stream write to multiple Kafka topics?**
> Yes — you can apply multiple sinks to the same DataStream or to filtered versions of it. You can also implement dynamic topic routing in a custom serializer that selects the topic based on record content. Flink computes the upstream DataStream once and fans the output to all downstream sinks efficiently.

**Q: What is the difference between set_value_only_deserializer and set_value_serialization_schema?**
> They are mirror images. set_value_only_deserializer is used in KafkaSource to convert raw Kafka bytes into Flink records when reading. set_value_serialization_schema is used in KafkaSink to convert Flink records back into bytes when writing. Both can use SimpleStringSchema for UTF-8 string data.

---

## Setup for This Step

Add the alerts topic to `setup_kafka.py` — add this to the TOPICS list:

```python
{"name": "flink-fundamentals-alerts", "partitions": 4},
```

Then run setup and rebuild:

```powershell
python setup_kafka.py
docker-compose up -d --build
docker exec jobmanager flink run --python /opt/flink/jobs/00_flink_fundamentals/09_kafka_sink/job.py
python 08_kafka_source/producer.py   # reuse the same producer
```

Watch both output topics in Kafka UI:
  - `flink-fundamentals-output` → all enriched readings
  - `flink-fundamentals-alerts` → only WARNING/CRITICAL/EMERGENCY