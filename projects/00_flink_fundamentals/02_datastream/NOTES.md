# Step 02 — DataStream Basics

## Core Concept

A `DataStream<T>` is an **unbounded, immutable, typed sequence of records** flowing through your pipeline. It is the fundamental building block of every Flink program.

---

## DataStream vs Python Collection

This mental shift is critical. A DataStream is NOT a list.

```
Python List                         Flink DataStream
──────────────────────────────────  ──────────────────────────────────
Exists fully in memory              Records arrive one by one
You can index it    → lst[2]        No random access — forward only
Has a fixed length  → len(lst)      Potentially infinite (no length)
Process whenever you want           Processed as records arrive
Mutable — you can modify it         Immutable — produces a NEW stream
```

---

## Immutability — Very Important

Every transformation produces a **new** DataStream. The original is never modified.

```python
ds = env.from_collection([1, 2, 3, 4, 5])

# This does NOT modify ds
# It creates a brand new DataStream
doubled = ds.map(lambda x: x * 2)

# ds still has [1, 2, 3, 4, 5]
# doubled has [2, 4, 6, 8, 10]
# Both can be used independently
```

This is why Flink can build a DAG — each transformation is a new node pointing to the previous one.

---

## Why Explicit Types?

Python is dynamically typed but **Flink runs on the JVM which is strictly typed**.

```
Python code                    JVM (where Flink actually runs)
──────────────────────         ──────────────────────────────────
x = 42        # just works     int x = 42;  // must declare type
x = "hello"   # just works     // can't reassign different type
```

When Flink sends data across the network (TaskManager 1 → TaskManager 2), it **serializes** records into bytes. To do this efficiently it needs to know the exact byte layout:

```
Types.INT()     →  4 bytes, always
Types.STRING()  →  variable length, but Flink knows how to handle it
Types.FLOAT()   →  4 bytes, always
```

Without explicit types Flink falls back to **Python pickling** — which works but is 10–100x slower. So:

```
Explicit types  →  fast JVM serialization  →  production ready
No types        →  Python pickle           →  slow, avoid in production
```

---

## Type System Overview

```python
from pyflink.common.typeinfo import Types

# Primitives
Types.INT()         # 32-bit integer
Types.LONG()        # 64-bit integer
Types.FLOAT()       # 32-bit float
Types.DOUBLE()      # 64-bit float
Types.STRING()      # UTF-8 string
Types.BOOLEAN()     # true/false
Types.BYTE()        # single byte

# Structured
Types.ROW([...])    # fixed schema — like a database row
                    # used for tuples / structured records

# Collections
Types.LIST(...)     # list of a type
Types.MAP(...)      # key-value pairs
```

---

## The +I Notation

When you print a ROW type stream you'll see `+I` before each record:

```
+I[sensor-A1, 45.2, zone-1]
```

This is Flink's **changelog format**:

| Symbol | Meaning |
|---|---|
| `+I` | Insert — new record arriving |
| `-U` | Update Before — old value before an update |
| `+U` | Update After — new value after an update |
| `-D` | Delete — record being removed |

For simple streaming pipelines you'll only see `+I`. You'll see all four when working with stateful aggregations and the Table API.

---

## Stream Types in Flink

```
DataStream<T>          →  regular stream, any type
KeyedStream<T, K>      →  stream partitioned by a key (after keyBy)
WindowedStream         →  stream grouped into windows
ConnectedStream        →  two streams joined together
```

We'll encounter each of these in upcoming steps.

---

## Two Phases — Critical to Understand

```
Phase 1 — Job Graph Construction (on your machine, Python)
──────────────────────────────────────────────────────────
env.from_collection(...)    runs immediately — adds Source to DAG
str_stream.print()          runs immediately — adds Sink to DAG
print("--- header ---")     runs immediately — prints to YOUR terminal

Phase 2 — Job Execution (inside JVM / cluster)
──────────────────────────────────────────────
env.execute()               NOW records flow through the DAG
                            output appears from the JVM
                            printed to TaskManager logs
```

This is why headers appear before data in the output — headers are Phase 1, data is Phase 2.

---

## Key Takeaways

- A DataStream is immutable — every transformation produces a new stream
- Records flow one by one — no random access, no length
- Always declare types explicitly for JVM serialization performance
- `+I` in output means "Insert" — a new record arriving in the stream
- `from_collection()` creates a bounded stream for learning — real sources are unbounded

---

## Output from this step

```
--- Integer Stream ---
--- String Stream ---
--- Tuple Stream ---
10
20
30
40
50
flink
kafka
streaming
pipeline
+I[sensor-A1, 45.2, zone-1]
+I[sensor-B2, 82.7, zone-2]
+I[sensor-C3, 23.1, zone-1]
```

Note: headers print first (Phase 1), data prints after (Phase 2).
Note: actual output order may vary slightly depending on JVM scheduling.