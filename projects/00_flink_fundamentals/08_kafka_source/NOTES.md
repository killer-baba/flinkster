# Step 08 — Kafka Source

## Core Concept

`KafkaSource` replaces `from_collection()` for real streaming. It connects Flink directly to a Kafka topic — each Flink subtask reads one Kafka partition independently. The stream is **unbounded** — the job runs forever until you cancel it.

---

## What Changes From Previous Steps

```
Steps 01-07                          Step 08+
────────────────────────────────     ────────────────────────────────
from_collection([1, 2, 3])           KafkaSource → Kafka topic
bounded — has an end                 unbounded — runs forever
runs locally (python job.py)         runs in Docker cluster
job finishes automatically           job runs until cancelled
parallelism=1 for clarity            parallelism=4 to match partitions
```

---

## How Flink Reads From Kafka Internally

```
Kafka Topic: flink-fundamentals-input (4 partitions)

┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ Partition 0 │  │ Partition 1 │  │ Partition 2 │  │ Partition 3 │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │                │
       ▼                ▼                ▼                ▼
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│TM1 Slot1 │    │TM1 Slot2 │    │TM2 Slot1 │    │TM2 Slot2 │
│Source 1/4│    │Source 2/4│    │Source 3/4│    │Source 4/4│
└──────────┘    └──────────┘    └──────────┘    └──────────┘

Each TaskManager slot reads directly from its own Kafka partition.
No coordinator involved — pure parallel reads.
No round-robin distribution — Kafka's partitions ARE the distribution.
```

---

## KafkaSource Builder — Every Option Explained

```python
source = (
    KafkaSource.builder()

    # Kafka broker address
    # Inside Docker: "kafka:29092" (internal network)
    # Outside Docker: "localhost:9092"
    .set_bootstrap_servers("kafka:29092")

    # Topic(s) to read from — can pass multiple:
    # .set_topics("topic-a", "topic-b")
    .set_topics("flink-fundamentals-input")

    # Consumer group ID
    # Kafka tracks reading progress per group
    # Same group = shared partitions (bad for two separate jobs)
    # Different group = each job reads all partitions independently
    .set_group_id("flink-fundamentals-group")

    # Where to start reading:
    # earliest()        → from the very beginning of the topic
    # latest()          → only new messages from now onwards
    # committedOffsets()→ resume from last checkpoint (production)
    # forTimestamp(ts)  → from a specific point in time
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())

    # How to deserialize Kafka bytes → Flink records
    # SimpleStringSchema() → UTF-8 string (most common starting point)
    # For production: custom deserializer or JsonRowDeserializationSchema
    .set_value_only_deserializer(SimpleStringSchema())

    .build()
)
```

---

## Offset Management — Critical for Production

Kafka tracks which messages each consumer group has read using **offsets**. An offset is just a number — the position in a partition.

```
Partition 0: [msg0, msg1, msg2, msg3, msg4, msg5...]
                                        ↑
                              committed offset = 4
              "this group has read up to msg3, next is msg4"
```

**Starting offset strategies:**

```
earliest():
  Start from offset 0 — read ALL messages ever written to topic
  Use when: replaying history, testing, initializing new job

latest():
  Start from current end — only read NEW messages
  Use when: you only care about what happens from now on
  Warning: messages produced before job starts are MISSED

committedOffsets():
  Resume from where this consumer group last stopped
  Use when: job restarts after failure or maintenance
  Requires: checkpointing enabled so offsets are committed

forTimestamp(epoch_ms):
  Start from a specific point in time
  Use when: you need to replay from a specific incident time
```

---

## Consumer Groups — What They Are and Why They Matter

```
Consumer group = a named set of consumers reading a topic together

Flink job A (group="job-a"):
  reads partition 0, 1, 2, 3 independently

Flink job B (group="job-b"):
  reads partition 0, 1, 2, 3 independently

Both jobs read ALL messages — consumer groups are independent.
Kafka tracks offset progress per group separately.

If you used same group for both jobs:
  Partition 0 assigned to job A → job B can't read partition 0
  Both jobs get SOME partitions but not all → incomplete data
```

**Practical rule:** each Flink job that needs all data → unique consumer group ID.

---

## Deserialization — Converting Kafka Bytes to Flink Records

Kafka stores messages as raw bytes. Flink needs to convert them:

```
Kafka:  [0x7B, 0x22, 0x73, 0x65, 0x6E, ...]  ← raw bytes
                        ↓ deserializer
Flink:  '{"sensor_id": "sensor-A1", "temperature": 45.2}'  ← String

Then your flatMap/map parses the String into structured records.
```

```python
# SimpleStringSchema — UTF-8 bytes → String
# Good for: JSON messages (parse manually), simple string data
.set_value_only_deserializer(SimpleStringSchema())

# For production with schema registry or fixed schemas:
# JsonRowDeserializationSchema, AvroDeserializationSchema, etc.
```

---

## Handling Malformed Messages

Always use `flatMap` with try/except when parsing Kafka messages:

```python
def parse_sensor_event(json_str):
    try:
        data = json.loads(json_str)
        yield (data["sensor_id"], float(data["temperature"]))
    except (json.JSONDecodeError, KeyError, ValueError):
        pass  # skip silently — in production route to dead letter queue

# flatMap because:
#   Good message → yield one record → continues
#   Bad message  → yield nothing → job doesn't crash
#   map() would crash the entire job on one bad message
```

**Never use `map()` for parsing untrusted input.** One malformed message would crash the subtask and restart the whole job.

---

## Unbounded Stream — Job Never Finishes

```
from_collection():          KafkaSource:
  list ends → job finishes    topic never ends → job runs forever
  [1, 2, 3] → done            infinite stream → until cancelled

Cancelling a Kafka job:
  Flink UI → Running Jobs → click job → Cancel Job button
  OR: docker exec jobmanager flink cancel <job-id>
  OR: docker exec jobmanager flink list  (to get job-id first)
```

---

## Viewing Output

Since the job runs inside Docker, `print()` goes to TaskManager logs:

```powershell
# See output from both TaskManagers
docker logs taskmanager-1 -f
docker logs taskmanager-2 -f

# Or filter for just your output lines
docker logs taskmanager-1 2>&1 | findstr "ALERT\|READ"
```

---

## Key Takeaways

- `KafkaSource` = unbounded source — job runs forever until cancelled
- Each Flink subtask reads one Kafka partition directly — no coordinator needed
- Parallelism should match number of Kafka partitions for maximum efficiency
- Use `flatMap` with try/except for parsing — never `map` for untrusted input
- `earliest()` = replay all, `latest()` = new only, `committedOffsets()` = resume (production)
- Each job needs a unique consumer group ID to read all partitions independently
- Output goes to TaskManager logs — view with `docker logs taskmanager-1 -f`

---

## Interview Q&A

**Q: How does Flink read from Kafka internally?**
> Each Flink source subtask is assigned one or more Kafka partitions and reads from them directly. With parallelism matching the partition count, each subtask reads exactly one partition with no coordination overhead. Flink's KafkaSource uses Kafka's consumer API internally and manages offsets per consumer group.

**Q: What is a Kafka consumer group and why does it matter in Flink?**
> A consumer group is a named set of consumers that share partition assignments. Kafka tracks reading progress (offsets) per group independently. In Flink, each job should use a unique consumer group ID so it reads all partitions independently. If two Flink jobs share a consumer group, Kafka splits partitions between them and each job only sees part of the data.

**Q: What is the difference between earliest(), latest(), and committedOffsets()?**
> earliest() starts reading from the beginning of the topic — replays all historical messages. latest() starts from the current end — only reads new messages produced after the job starts. committedOffsets() resumes from where the consumer group last stopped, which is used in production to resume after a job restart without losing or replaying data. committedOffsets() requires checkpointing to be enabled.

**Q: Why use flatMap instead of map when parsing Kafka messages?**
> flatMap allows yielding zero records for malformed messages — the job skips bad input without crashing. map() must return exactly one record per input, so a malformed message would throw an exception, crash the subtask, and trigger a job restart. With flatMap and try/except, bad messages are silently skipped or routed to a dead letter queue, and the job continues processing good messages.

**Q: What happens if Flink parallelism is less than the number of Kafka partitions?**
> Each Flink subtask reads from multiple partitions. For example, with 4 partitions and parallelism=2, each subtask reads 2 partitions. The job still works correctly but at reduced parallelism. If parallelism exceeds partition count, some subtasks are idle — they have no partition to read from.

---

## Deep Dive — Questions From Learning Session

---

### Can't we just configure Kafka to read from the last committed offset instead of checkpointing?

This is a subtle but critical distinction. The problem is not just "where to start reading" — it's **state consistency**.

```
Kafka committed offsets (external):
  Stored in Kafka's __consumer_offsets topic
  Updated by Kafka consumer periodically
  Only tracks reading position — nothing about Flink operator state

Flink checkpoint offsets (internal):
  Stored atomically with ALL operator state (windows, running sums, etc.)
  Stored in S3/HDFS as part of checkpoint
  Kafka offsets + Flink state committed TOGETHER in one atomic operation
```

Why Kafka offsets alone are not enough:

```
Timeline without checkpointing:

t=0:  Job starts, reads from Kafka offset 100
t=1:  Reads msgs 100-200, Flink running sum = 800
      Kafka committed offset updated → Kafka knows "read to 200" ✅
t=2:  Reads msgs 200-500, Flink running sum = 1500
      Kafka offset NOT committed yet (happens periodically)
t=3:  JOB CRASHES

t=4:  Job restarts
      Reads Kafka committed offset → starts from 200 ✅ (no duplicate reads)
      BUT Flink state is GONE (no checkpoint) → running sum = 0 ❌

Result:
  Msgs 200-500 re-read → processed again with sum starting at 0
  Running sum = 0 + (200-500 values) → WRONG RESULT
  Kafka offset and Flink state are OUT OF SYNC ❌
```

The core rule:

```
Kafka offsets and Flink state MUST be committed atomically together.
Committing one without the other = inconsistency on restart.

Checkpointing does this:
  1. Flink triggers checkpoint
  2. All operators flush their state to durable storage
  3. Kafka offsets at this exact moment written to checkpoint
  4. Checkpoint marked complete ONLY when both succeed
  5. On restart: restore state + resume Kafka from checkpoint offset
  → Always in sync ✅
```

So yes — you can configure Kafka consumer to commit offsets. But that only fixes "where to start reading", not "what was my running state". You need checkpointing to fix both atomically.

---

### rebalance() after keyBy breaks aggregations — correction

The note about using `rebalance()` after `keyBy()` to fix data skew was **wrong**. You correctly identified this.

```
WRONG — breaks aggregation:
stream
  .key_by(lambda r: r["user_id"])   # user-A → subtask 1 (guaranteed)
  .rebalance()                       # user-A re-distributed randomly ❌
  .reduce(...)                       # subtask 2 gets some user-A records
                                     # subtask 3 gets other user-A records
                                     # no subtask sees ALL user-A records
                                     # aggregation is WRONG
```

rebalance() after keyBy destroys the key guarantee that makes aggregations correct.

**Correct ways to handle data skew:**

```python
# Option 1: Better partition key — use high cardinality key
# BAD:  key_by(status)     → "active"/"inactive" → 2 values → skew
# GOOD: key_by(user_id)    → millions of values → even distribution

# Option 2: Key salting + two-phase aggregation
# Phase 1: split one hot key into N shards
stream
  .key_by(lambda r: r["user_id"] + "_" + str(hash(r["user_id"]) % 4))
  .window(...).reduce(partial_sum)       # partial sums per shard

# Phase 2: merge all shards for final result
  .key_by(lambda r: r["user_id"])        # now group all shards
  .window(...).reduce(merge_sums)        # merge into final result

# Option 3: rebalance() BEFORE keyBy (not after)
# Only useful for evening out source distribution before keyBy
# keyBy will re-route by hash anyway — limited benefit
stream.rebalance().key_by(...).reduce(...)

# Option 4: Accept skew — sometimes unavoidable
# Monitor with Flink UI backpressure indicators
# Scale up the hot subtask's TaskManager resources
```

Rule: **never use rebalance() after keyBy if you need correct aggregations.**

---

## Running This Step

```powershell
# 1. Create Kafka topics
cd projects/00_flink_fundamentals
python setup_kafka.py

# 2. Rebuild Docker image (new job files need to be included)
cd "c:\Users\KillerBaba\OneDrive\Documents\VS Code\flinkster"
docker-compose up -d --build

# 3. Submit Flink job
docker exec jobmanager flink run --python /opt/flink/jobs/00_flink_fundamentals/08_kafka_source/job.py

# 4. Start producer (new terminal)
cd projects/00_flink_fundamentals
python 08_kafka_source/producer.py

# 5. Watch output
docker logs taskmanager-1 -f
```