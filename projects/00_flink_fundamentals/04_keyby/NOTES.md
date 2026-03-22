# Step 04 — KeyBy

## Core Concept

`keyBy` partitions a stream so that **all records with the same key always go to the same operator subtask**. It is the most important concept in Flink — without it you cannot do windowed aggregations, stateful operations, or any meaningful per-entity computation.

Think of it as `GROUP BY` in SQL — except it works on an infinite stream in real time.

---

## Why keyBy is Essential

Without `keyBy`, records are distributed round-robin across subtasks:

```
Stream without keyBy (parallelism=2):
sensor-A1(45.2) → subtask 1
sensor-B2(82.7) → subtask 2
sensor-A1(51.3) → subtask 1   ← lucky, same subtask
sensor-A1(67.8) → subtask 2   ← different subtask this time!

Problem: sensor-A1's records are split across subtasks.
         No single subtask sees all of sensor-A1's data.
         Impossible to compute max/sum/count for sensor-A1.
```

With `keyBy`:

```
Stream with keyBy("sensor_id") (parallelism=2):
sensor-A1(45.2) → subtask 1   ← hash("sensor-A1") % 2 = 1
sensor-B2(82.7) → subtask 2   ← hash("sensor-B2") % 2 = 2
sensor-A1(51.3) → subtask 1   ← always subtask 1, guaranteed
sensor-A1(67.8) → subtask 1   ← always subtask 1, guaranteed

Subtask 1 owns all sensor-A1 records → can compute max/sum/count
Subtask 2 owns all sensor-B2 records → can compute max/sum/count
```

---

## How Flink Routes Records

```
subtask_index = hash(key) % parallelism

"sensor-A1" → hash = 982451653 → 982451653 % 4 = 1 → subtask 1
"sensor-B2" → hash = 123456789 → 123456789 % 4 = 3 → subtask 3
"sensor-C3" → hash = 456789123 → 456789123 % 4 = 2 → subtask 2
```

Same key = same hash = same subtask. **Always. No exceptions.**

This is called a **hash partition** — the same mechanism used by hash tables, consistent hashing in distributed systems, and Kafka's default partitioner.

---

## DataStream vs KeyedStream

`keyBy()` does not return a regular `DataStream` — it returns a `KeyedStream`:

```
DataStream          KeyedStream
────────────────    ─────────────────────────────────
.map()         ✅   .map()                        ✅
.filter()      ✅   .filter()                     ✅
.flatMap()     ✅   .flatMap()                    ✅
.keyBy()       ✅   .keyBy()                      ✅
.reduce()      ❌   .reduce()                     ✅  ← unlocked
.window()      ❌   .window()                     ✅  ← unlocked
.aggregate()   ❌   .aggregate()                  ✅  ← unlocked
.process()     ✅   .process() with KeyedContext   ✅  ← more powerful
```

`KeyedStream` is the prerequisite for everything stateful and windowed in Flink.

---

## reduce() on KeyedStream

`reduce()` maintains a **running aggregation per key**. For each key it keeps a "running state" and combines it with each new arriving record.

```
reduce(f) signature:
  f(accumulator, current_record) → new_accumulator

  accumulator   = the running result for this key so far
  current_record = the new record that just arrived
  return value   = becomes the new accumulator
```

Visual example — running max temperature per sensor:

```
sensor-A1 records arrive in order: 45.2, 51.3, 67.8

Step 1: first record (45.2)
        no accumulator yet → accumulator = (sensor-A1, 45.2)
        output: (sensor-A1, 45.2)

Step 2: second record (51.3)
        reduce(acc=(sensor-A1,45.2), cur=(sensor-A1,51.3))
        51.3 > 45.2 → new accumulator = (sensor-A1, 51.3)
        output: (sensor-A1, 51.3)

Step 3: third record (67.8)
        reduce(acc=(sensor-A1,51.3), cur=(sensor-A1,67.8))
        67.8 > 51.3 → new accumulator = (sensor-A1, 67.8)
        output: (sensor-A1, 67.8)
```

Note: `reduce()` emits a record after **every** input record — it's a running/continuous result, not a final one. For final results over a time window, use `window()` (Step 05).

---

## Network Shuffle — The Cost of keyBy

`keyBy` causes a **network shuffle** — records may need to travel across the network from one TaskManager to another to reach the correct subtask.

```
Before keyBy:                    After keyBy:
TM1: sensor-A1, sensor-B2   →   TM1: all sensor-A1 (some moved from TM2)
TM2: sensor-A1, sensor-C3   →   TM2: all sensor-B2, all sensor-C3

Records physically moved across network: ← this costs time and bandwidth
```

This is different from `map/filter/flatMap` which process records locally without any network movement. This is why operator chaining (fusing map+filter) is valuable — no shuffle between them.

```
Cheap  (local, no network):  map → filter → flatMap (fused, same thread)
Costly (network shuffle):    keyBy (records move across TaskManagers)
```

This doesn't mean avoid `keyBy` — it's essential. Just understand the cost so you can reason about performance.

---

## Common Mistakes

**Mistake 1: Using keyBy on unbounded high-cardinality keys**
```python
# BAD — if user_id is unique per user and you have millions of users
# Flink maintains state for every key indefinitely → memory leak
stream.key_by(lambda r: r["user_id"])

# Solution: use time windows to bound the state (Step 05)
stream.key_by(lambda r: r["user_id"]).window(...)
```

**Mistake 2: Forgetting keyBy before reduce/window**
```python
# BAD — will throw an error at runtime
stream.reduce(...)          # ❌ reduce only works on KeyedStream

# GOOD
stream.key_by(...).reduce(...)   # ✅
```

**Mistake 3: Using a bad key that causes data skew**
```python
# BAD — if 90% of records have status="active"
# subtask handling "active" gets 90% of load → bottleneck
stream.key_by(lambda r: r["status"])

# BETTER — use a higher cardinality key
stream.key_by(lambda r: r["sensor_id"])
```

---

## Key Takeaways

- `keyBy` guarantees same key → same subtask, always
- Uses `hash(key) % parallelism` for routing
- Returns `KeyedStream` which unlocks `reduce()`, `window()`, `aggregate()`
- Causes a network shuffle — records may move between TaskManagers
- Essential prerequisite for any per-entity computation
- `reduce()` maintains a running aggregation per key, emits after every record

---

## Interview Q&A

**Q: What does keyBy do in Flink?**
> keyBy partitions a DataStream so that all records with the same key are routed to the same operator subtask. It uses hash(key) % parallelism to determine routing. This guarantees that a subtask sees all records for a given key, which is required for stateful operations and windowed aggregations.

**Q: What is the difference between DataStream and KeyedStream?**
> DataStream is an unpartitioned stream — records are distributed round-robin. KeyedStream is partitioned by key — same key always goes to same subtask. KeyedStream unlocks reduce(), window(), and aggregate() which are not available on DataStream.

**Q: What is a network shuffle and when does it happen?**
> A network shuffle is when records move across the network between TaskManagers to reach the correct subtask. It happens after keyBy — records must travel to the subtask that owns their key. map/filter/flatMap process records locally with no shuffle.

**Q: What is data skew and how does keyBy cause it?**
> Data skew is when some subtasks receive far more records than others due to an imbalanced key distribution. For example if 90% of records have the same key value, one subtask handles 90% of the load while others are idle. Choose high-cardinality keys with even distribution to avoid skew.

**Q: What is the difference between reduce() and a window aggregation?**
> reduce() emits a result after every incoming record — it's a continuous running aggregation. A window aggregation collects records over a time period and emits one result when the window closes. Use reduce() for running totals, use windows for periodic summaries (e.g. max temperature per sensor per minute).

**Q: Can you keyBy on multiple fields?**
> Yes — return a tuple from the key selector:
> `stream.key_by(lambda r: (r["city"], r["sensor_type"]))`
> Flink hashes the entire tuple as the composite key.