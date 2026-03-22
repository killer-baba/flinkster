# Step 03 — Transformations

## Core Concept

Transformations are operations that take a DataStream and produce a **new** DataStream. They are the building blocks of every Flink pipeline. Three fundamental ones cover ~90% of all use cases.

---

## The Three Fundamental Transformations

### 1. map — One In, One Out

Transforms every record into a new record. The count never changes.

```
input:   [A,    B,    C,    D   ]
map(f):  [f(A), f(B), f(C), f(D)]
output:  [A',   B',   C',   D'  ]   ← same count, transformed values
```

Use for: enriching records, reformatting, converting units, extracting fields.

```python
# Convert Celsius to Fahrenheit
stream.map(
    lambda row: (row[0], (row[1] * 9/5) + 32),
    output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE()])
)
```

**Key rule:** Every input record produces exactly one output record. No more, no less.

---

### 2. filter — One In, Zero or One Out

Keeps records where condition is `True`. Drops records where condition is `False` — dropped records are gone forever, they don't go anywhere else.

```
input:     [10,  25,  65,  80,  42]
filter>50: [          65,  80     ]
output:    [65,  80]   ← fewer records, values unchanged
```

Use for: removing noise, selecting relevant events, dropping malformed records.

```python
# Keep only high temperature readings
stream.filter(lambda row: row[1] > 65.0)
```

**Key rule:** Values are never modified by filter — only kept or dropped.

---

### 3. flatMap — One In, Zero or Many Out

The most flexible transformation. Each input record can produce any number of output records — zero, one, or many.

```
input:    [A,      B,   C        ]
flatMap:  [A1, A2, B1,  C1,C2,C3]   ← variable output per record
output:   [A1, A2, B1, C1, C2, C3]  ← all flattened into one stream
```

The "flat" means the nested lists are flattened into a single stream. Compare:

```python
# map would give nested lists:   [[A1, A2], [B1], [C1, C2, C3]]
# flatMap gives a flat stream:    [A1, A2, B1, C1, C2, C3]
```

Use for: splitting records, expanding one event into many, generating alerts alongside normal events, tokenizing text.

```python
def generate_events(row):
    yield f"READING | {row[0]} | {row[1]}°C"   # always emit
    if row[1] > 80:
        yield f"ALERT | {row[0]} | CRITICAL"    # emit only if critical
    # zero additional records for normal readings
```

**Key rule:** Use `yield` (generator) inside flatMap — each `yield` emits one record downstream.

---

## Comparison Table

| Transformation | Input | Output | Count Change | Use When |
|---|---|---|---|---|
| `map` | 1 record | 1 record | Same | Transform/enrich every record |
| `filter` | 1 record | 0 or 1 | Same or fewer | Remove unwanted records |
| `flatMap` | 1 record | 0 or many | Any | Expand, split, or conditionally emit |

---

## Operator Chaining

Flink **fuses** chained transformations into a single task — they run in the same thread with no network overhead between them.

```python
result = (
    stream
    .filter(lambda row: row[1] > 65.0)    # fused ─┐
    .map(lambda row: enrich(row))          # fused ─┘ same thread
)
```

```
Without chaining:   Source → [network] → Filter → [network] → Map → Sink
With chaining:      Source → [Filter + Map fused] → Sink
                              └── no network between them ──┘
```

This is one of Flink's key performance optimizations — you get it for free just by chaining transformations.

---

## Lazy Evaluation Reminder

None of these transformations run when you write them. They build the DAG:

```
readings = env.from_collection(...)   # Source node added to DAG
filtered = readings.filter(...)       # Filter node added to DAG
mapped   = filtered.map(...)          # Map node added to DAG
mapped.print()                        # Sink node added to DAG
env.execute()                         # NOW data flows through all nodes
```

---

## output_type — When Do You Need It?

You need `output_type` whenever the return type **changes** from the input:

```python
# Input: ROW(STRING, DOUBLE) → Output: STRING — type changed, declare it
stream.map(
    lambda row: f"{row[0]}: {row[1]}",
    output_type=Types.STRING()          # ← required
)

# Input: ROW(STRING, DOUBLE) → Output: same ROW — type unchanged
stream.filter(lambda row: row[1] > 65)  # ← output_type not needed
```

Without `output_type` when the type changes, Flink falls back to pickling.

---

## Complete Transformation Reference

The three we covered are fundamental but not complete. Here is the full picture you need for interviews:

```
Transformations — complete list
─────────────────────────────────────────────────────────
map          - 1 in, 1 out — transform every record
filter       - 1 in, 0/1 out — keep or drop
flatMap      - 1 in, 0/many out — expand or split
keyBy        - partitions stream by key (Step 04)
reduce       - combines records within a keyed stream
union        - merges two streams of the SAME type
connect      - joins two streams of DIFFERENT types
side output  - splits one stream into multiple (Step 11)
process      - most powerful, full control over everything
```

### union vs connect

```python
# union — both streams must be same type
# result is one merged stream
stream_a.union(stream_b)

# connect — streams can be different types
# you handle each stream separately in the same operator
stream_a.connect(stream_b)
```

### process() — the escape hatch

`process()` is what you use when `map/filter/flatMap` are not enough.
It gives you access to:
- Timers (trigger logic at a future time)
- Side outputs (emit to secondary streams)
- State (remember things across records)
- Full record context (timestamp, watermark)

```python
# map/filter/flatMap cover 90% of cases
# process() covers the remaining 10% — the hard stuff
```

We will cover `process()` properly in Step 10 (Stateful Operations)
and Step 11 (Side Outputs).

---

## Key Takeaways

- `map` → always one output per input, used to transform
- `filter` → keeps or drops, values never change
- `flatMap` → most flexible, use `yield` to emit records
- Chained transformations are fused by Flink — free performance
- Declare `output_type` when return type differs from input type
- `process()` is the most powerful — unlocks timers, state, side outputs

---

## Interview Q&A

**Q: What is the difference between map and flatMap?**
> map always produces exactly one output per input — the count never changes. flatMap can produce zero, one, or many outputs per input. flatMap subsumes map — you could implement map using flatMap but not vice versa.

**Q: What is the difference between filter and map?**
> filter never modifies values — it only keeps or drops records. map always outputs one transformed record per input and never drops records.

**Q: When would you use flatMap over map?**
> When one input event needs to generate multiple output events — for example generating both a raw reading and an alert from one sensor event, tokenizing a sentence into individual words, or expanding an array field into individual records.

**Q: What is operator chaining?**
> Flink automatically fuses consecutive compatible transformations (map, filter, flatMap) into a single task running in the same thread. This eliminates network overhead between them. It happens automatically — you get it for free just by chaining transformations.

**Q: What is the difference between union and connect?**
> union merges two or more streams of the same type into one stream — you can't distinguish which stream a record came from. connect joins two streams of potentially different types — you handle each stream's records separately inside the same operator, and can share state between them.

**Q: What does process() do that map/filter/flatMap cannot?**
> process() gives access to timers (trigger logic at a future time), side outputs (emit to secondary streams), full record context (timestamp, watermark), and operator state (remember things across records). It is the escape hatch for complex logic that the simpler operators can't express.

**Q: What is lazy evaluation in Flink?**
> Writing transformations in Flink builds a DAG (job graph) but does not execute anything. No data flows until env.execute() is called. This allows Flink to optimize the entire pipeline — fusing operators, optimizing shuffles — before any record is processed.

**Q: How many records does flatMap produce for this input?**
```
Input: [A(normal), B(critical), C(normal), D(critical), E(warning)]
flatMap: emit reading always, emit alert if critical
```
> 7 records — 5 readings (one per input) + 2 alerts (for B and D).

---

## Expected Output

```
--- map: Celsius to Fahrenheit ---
--- filter: temp > 65°C only ---
--- flatMap: readings + alerts ---
--- chained: filter + map ---
(sensor-A1, 113.36)
(sensor-B2, 180.86)
...
+I[sensor-B2, 82.7]
+I[sensor-D4, 105.5]
+I[sensor-E5, 67.3]
READING | sensor-A1 | 45.2°C
READING | sensor-B2 | 82.7°C
ALERT   | sensor-B2 | CRITICAL 82.7°C
...
sensor-B2 → 82.7°C → CRITICAL
sensor-D4 → 105.5°C → CRITICAL
sensor-E5 → 67.3°C → WARNING
```