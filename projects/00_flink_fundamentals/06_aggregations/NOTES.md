# Step 06 — Aggregations

## Core Concept

Aggregations compute a single result from multiple records in a window. Flink provides three levels of window aggregation — each with different tradeoffs between simplicity, flexibility, and memory efficiency.

---

## Why aggregate() When We Have reduce()?

`reduce()` has one hard constraint: **input, accumulator, and output must be the same type**.

```
reduce() constraint:
  input type       = ROW(sensor_id, temperature)
  accumulator type = ROW(sensor_id, temperature)   ← must match input
  output type      = ROW(sensor_id, temperature)   ← must match input

This means you can compute sum (same shape) but NOT average
because average needs to track sum AND count separately.
```

`aggregate()` breaks this constraint:

```
aggregate() freedom:
  input type       = ROW(sensor_id, temperature)
  accumulator type = (sensor_id, sum, count)        ← different shape
  output type      = ROW(sensor_id, avg)            ← different shape

Now you can compute averages, ratios, percentages — anything.
```

---

## AggregateFunction — Four Methods

You must implement all four. Understanding each one is essential for interviews.

```python
class AggregateFunction:

    def create_accumulator(self):
        # Called ONCE when a new window starts
        # Returns the "zero value" / initial state
        # Example: (None, 0.0, 0) for (sensor_id, sum, count)
        pass

    def add(self, value, accumulator):
        # Called for EACH record arriving in the window
        # value       = the incoming record
        # accumulator = current running state
        # Returns the UPDATED accumulator
        # This is where you fold the record into the accumulator
        pass

    def get_result(self, accumulator):
        # Called ONCE when the window trigger fires
        # accumulator = final accumulated state
        # Returns the OUTPUT record emitted downstream
        # This is where you compute the final metric (e.g. sum/count)
        pass

    def merge(self, acc1, acc2):
        # Called when two accumulators need to be merged
        # Happens in session windows when two sessions merge
        # Also needed for fault tolerance (merging partial state)
        # Returns merged accumulator
        pass
```

### Lifecycle of AggregateFunction

```
Window starts → create_accumulator() → acc = (None, 0.0, 0)

Record 1 arrives (A1, 10.0):
  add((A1,10.0), (None,0.0,0)) → (A1, 10.0, 1)

Record 2 arrives (A1, 20.0):
  add((A1,20.0), (A1,10.0,1)) → (A1, 30.0, 2)

Record 3 arrives (A1, 30.0):
  add((A1,30.0), (A1,30.0,2)) → (A1, 60.0, 3)

Window fires (count=3 reached):
  get_result((A1, 60.0, 3)) → Row(A1, 20.0)  ← 60/3 = 20.0

Output emitted: Row("sensor-A1", 20.0)
Accumulator cleared from memory.
```

---

## Built-in Aggregations on KeyedStream

For simple cases Flink provides shortcuts directly on KeyedStream — no window needed:

```python
keyed_stream.sum(field_index)     # running sum per key
keyed_stream.min(field_index)     # running minimum per key
keyed_stream.max(field_index)     # running maximum per key
keyed_stream.minBy(field_index)   # running min — returns full record
keyed_stream.maxBy(field_index)   # running max — returns full record
```

**Key difference between min() and minBy():**

```
Input records for sensor-A1:
  (sensor-A1, 45.2, zone-1)
  (sensor-A1, 23.1, zone-2)
  (sensor-A1, 67.8, zone-1)

.min(1) output after 3rd record:
  (sensor-A1, 23.1, zone-1)   ← minimum temp, but zone-1 is WRONG
                                  min() only updates the min field
                                  other fields stay from first record

.minBy(1) output after 3rd record:
  (sensor-A1, 23.1, zone-2)   ← the ENTIRE record with minimum temp
                                  minBy() returns the actual record
                                  that had the minimum value
```

**These are running (continuous) aggregations — no window needed:**

```
Record 1 arrives → emit running result
Record 2 arrives → emit updated running result
Record 3 arrives → emit updated running result
...never stops, updates with every record
```

---

## Comparison: reduce vs aggregate vs process

| | reduce() | aggregate() | ProcessWindowFunction |
|---|---|---|---|
| Type flexibility | Same type only | Full flexibility | Full flexibility |
| Memory | O(1) — one accumulator | O(1) — one accumulator | O(n) — all records |
| Window metadata | ❌ No | ❌ No | ✅ Yes (start, end, key) |
| Code complexity | Simple (lambda) | Medium (4 methods) | Complex (class) |
| Best for | sum, max, min | avg, ratio, complex metrics | top-N, enrichment with window time |

---

## Best Practice: Combining aggregate() + ProcessWindowFunction

In production you often need both efficiency AND window metadata:

```python
# This pattern gives you:
# 1. Memory efficiency of aggregate() (incremental computation)
# 2. Window metadata access of ProcessWindowFunction (start/end time)

stream
  .key_by(...)
  .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
  .aggregate(
      MyAggregateFunction(),        # incremental computation
      MyProcessWindowFunction()     # enrichment with window metadata
  )

# ProcessWindowFunction receives ONE result from AggregateFunction
# (not all records — they were already aggregated)
# So you get O(1) memory AND access to window start/end time.
```

This is the most common production pattern for windowed aggregations.

---

## Key Takeaways

- `aggregate()` solves the type constraint of `reduce()` — input, accumulator, output can all be different types
- AggregateFunction has four methods: `create_accumulator`, `add`, `get_result`, `merge`
- `add()` is called per record (incremental), `get_result()` is called once when window fires
- Built-in aggregations (`sum`, `min`, `max`, `minBy`, `maxBy`) work on KeyedStream directly without windows — they are running/continuous
- `minBy/maxBy` returns the full record with the min/max value; `min/max` only updates the specified field
- Best production pattern: `aggregate()` + `ProcessWindowFunction` combined

---

## Interview Q&A

**Q: What is the difference between reduce() and aggregate() in Flink windows?**
> reduce() requires the input, accumulator, and output to all be the same type — limiting it to operations where the shape doesn't change (sum, max, min). aggregate() allows the input, accumulator, and output to be completely different types, making it suitable for averages, ratios, and complex metrics where you need to track additional state (like both sum and count for an average).

**Q: Walk me through the four methods of AggregateFunction.**
> create_accumulator() is called once when a new window starts and returns the initial zero-value accumulator. add() is called for every record arriving in the window and combines the record with the running accumulator, returning the updated accumulator. get_result() is called once when the window trigger fires and converts the final accumulator into the output record. merge() is called when two accumulators need to be combined, which happens in session windows or during fault recovery.

**Q: What is the difference between min() and minBy() on a KeyedStream?**
> min(field) returns a record where only the specified field is updated to the minimum value — other fields retain their values from the first record seen. minBy(field) returns the entire record that had the minimum value of the specified field. minBy() is almost always what you want in practice.

**Q: When would you combine aggregate() with ProcessWindowFunction?**
> When you need both memory efficiency and window metadata. aggregate() computes the result incrementally (O(1) memory), and ProcessWindowFunction receives the single aggregated result along with the window's start time, end time, and key. This gives you efficiency without storing all records, plus the ability to enrich the output with window timing information.

**Q: What is the difference between windowed aggregations and built-in KeyedStream aggregations like sum() and max()?**
> Built-in KeyedStream aggregations (sum, min, max, minBy, maxBy) are running/continuous — they emit an updated result after every record arrives, maintaining state indefinitely. Windowed aggregations collect records over a bounded time/count period, compute when the window fires, clear state after firing, and then start fresh. Use built-ins for running totals/extremes, use windowed aggregations for periodic summaries.

---

## Expected Output

```
--- aggregate(): average per tumbling window of 3 ---
--- built-in: running max per key (no window) ---

AVG | sensor-A1 | avg = 20.0    ← (10+20+30)/3
AVG | sensor-B2 | avg = 25.0    ← (15+25+35)/3
AVG | sensor-A1 | avg = 50.0    ← (40+50+60)/3
AVG | sensor-B2 | avg = 55.0    ← (45+55+65)/3

MAX | sensor-A1 | running_max = 10.0   ← after record 1
MAX | sensor-A1 | running_max = 20.0   ← after record 2
MAX | sensor-A1 | running_max = 30.0   ← after record 3
MAX | sensor-A1 | running_max = 40.0   ← after record 4
MAX | sensor-A1 | running_max = 50.0   ← after record 5
MAX | sensor-A1 | running_max = 60.0   ← after record 6
MAX | sensor-B2 | running_max = 15.0
...
```