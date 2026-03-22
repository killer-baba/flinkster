# Step 05 — Windows

## Core Concept

Windows **slice an infinite stream into finite, computable chunks**. Without windows you cannot compute aggregations (sum, avg, count, max) on a stream because the stream never ends. Windows give you a bounded set of records to compute on.

---

## Why Windows Exist

```
Infinite stream — no windows:
──────────────────────────────────────────────────────▶ time
45.2, 82.7, 23.1, 67.8, 91.0, 45.5, 33.2, 78.9, ...

"What is the average temperature?" → IMPOSSIBLE — stream never ends

With tumbling windows (every 3 records):
├── window 1: [45.2, 82.7, 23.1] → avg = 50.3  ← finite, computable ✅
├── window 2: [67.8, 91.0, 45.5] → avg = 68.1  ← finite, computable ✅
├── window 3: [33.2, 78.9, ...]  → ongoing...
```

---

## The Three Window Types

### 1. Tumbling Window

Fixed size, **no overlap**, no gaps. Every record belongs to exactly one window.

```
size = 3

Stream:   [1,  2,  3,  4,  5,  6,  7,  8,  9]
          └──W1──┘  └──W2──┘  └──W3──┘

Window 1: [1, 2, 3]   → compute → emit → clear
Window 2: [4, 5, 6]   → compute → emit → clear
Window 3: [7, 8, 9]   → compute → emit → clear

Record 3 is in W1 only. Record 4 is in W2 only. No overlap.
```

**Use for:** hourly reports, daily summaries, non-overlapping batch periods.

```python
# Count-based
.count_window(3)

# Time-based (processing time)
.window(TumblingProcessingTimeWindows.of(Time.seconds(60)))

# Time-based (event time)
.window(TumblingEventTimeWindows.of(Time.seconds(60)))
```

---

### 2. Sliding Window

Fixed size, **overlapping**. Defined by two parameters: size and slide.

```
size = 4, slide = 2

Stream:   [1,  2,  3,  4,  5,  6,  7,  8]
          └────W1────┘
                    └────W2────┘
                              └────W3────┘

Window 1: [1, 2, 3, 4]   → compute → emit
Window 2: [3, 4, 5, 6]   → compute → emit  ← 3,4 repeated
Window 3: [5, 6, 7, 8]   → compute → emit  ← 5,6 repeated

Records 3 and 4 appear in BOTH W1 and W2.
```

**Rule:** `slide < size` = overlap. `slide = size` = tumbling. `slide > size` = gaps between windows.

**Use for:** moving averages, rolling metrics, "last N minutes" calculations.

```python
# Count-based: size=4, slide=2
.count_window(4, 2)

# Time-based: 10 minute window, slides every 5 minutes
.window(SlidingProcessingTimeWindows.of(Time.minutes(10), Time.minutes(5)))
```

---

### 3. Session Window

**Dynamic size** based on inactivity gaps. No fixed size — window closes after a period of silence.

```
gap = 3 seconds

t=1:  event A  ┐
t=2:  event B  ├── Session 1 (active, gap between events < 3s)
t=2.5: event C ┘
                ← 5 second silence → gap > 3s → Session 1 closes, emits result

t=8:  event D  ┐
t=9:  event E  ├── Session 2
t=9.5: event F ┘
                ← 4 second silence → Session 2 closes

t=15: event G  ── Session 3 (single record)
```

**Use for:** user sessions on websites, burst detection, grouping related events.

```python
.window(ProcessingTimeSessionWindows.withGap(Time.seconds(5)))
```

---

## Processing Time vs Event Time

This is one of the most important concepts for interviews.

```
Processing Time                      Event Time
────────────────────────────────     ────────────────────────────────
Clock on the Flink server            Timestamp embedded in the record
"when Flink received this record"    "when this event actually happened"

Simple — no extra configuration      Requires watermarks (Step 07)
Less accurate for real analytics     Accurate even with late/out-of-order data
Good for: low-latency monitoring     Good for: billing, reporting, analytics
```

**Real world problem event time solves:**

```
Mobile app generates event at 10:00:00 (event time).
User is on subway — network delayed — Flink receives it at 10:05:30.

Processing time window [10:00 – 10:01]:
  → event arrives at 10:05:30 → MISSED the window ❌ wrong result

Event time window [10:00 – 10:01]:
  → event timestamp says 10:00:00 → IN the window ✅ correct result
```

**Rule of thumb:**
- Use processing time for: real-time dashboards, alerting (where approximate is fine)
- Use event time for: billing, analytics, any result that must be accurate

---

## Window Lifecycle — Internally

```
1. Record arrives
        │
        ▼
2. Flink assigns it to window(s)
   (tumbling: one window, sliding: possibly multiple windows)
        │
        ▼
3. Window function called incrementally (reduce/aggregate)
   OR record stored in state (process)
        │
        ▼
4. Trigger fires (count reached OR time elapsed OR gap detected)
        │
        ▼
5. Window function produces final result → emitted downstream
        │
        ▼
6. Window state CLEARED → memory freed
        │
        ▼
7. Next window starts fresh
```

---

## Window Functions

Three ways to compute inside a window:

### reduce() — Incremental, memory efficient
```python
.count_window(3)
.reduce(lambda a, b: Row(a[0], a[1] + b[1]))
```
- Combines records as they arrive — only stores ONE accumulator in state
- Best for: sum, max, min, count
- Cannot access window metadata (start time, end time)

### aggregate() — Incremental, flexible types
```python
.count_window(3)
.aggregate(MyAggregateFunction())
```
- Like reduce() but input/accumulator/output can be different types
- Best for: averages (accumulate sum+count, output sum/count)
- Cannot access window metadata

### process() — Full access, most powerful
```python
.count_window(3)
.process(MyProcessWindowFunction())
```
- Has access to ALL records in the window (stored until window closes)
- Has access to window metadata: start time, end time, key
- Most memory-intensive — stores all records until trigger fires
- Best for: complex logic, enrichment with window context, top-N per window

---

## count_window vs time window

In this step we use `count_window` because:
- Produces output immediately (no waiting for time to pass)
- Output is deterministic and predictable for learning
- Concepts are identical — only the trigger differs

In production you always use time-based windows:

```python
# This is what you'll use in real pipelines
.window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
.window(SlidingProcessingTimeWindows.of(Time.minutes(5), Time.minutes(1)))
.window(ProcessingTimeSessionWindows.withGap(Time.seconds(30)))
```

---

## Key Rules

- Windows **always** require `keyBy()` first — windows are per key
- `count_window(n)` fires when n-th record arrives **per key** independently
- Tumbling: each record in exactly one window
- Sliding: each record in `size/slide` windows
- Session: window size varies based on activity gaps
- After a window fires: result emitted, state cleared, next window starts fresh

---

## Interview Q&A

**Q: What is a window in Flink and why is it needed?**
> A window groups records from an infinite stream into finite, bounded sets so that aggregations (sum, avg, count) can be computed on them. Without windows, you can't compute aggregations because the stream never ends.

**Q: What is the difference between tumbling and sliding windows?**
> Tumbling windows have no overlap — each record belongs to exactly one window. Sliding windows overlap — a record can belong to multiple windows. Sliding windows are defined by two parameters: size (how many records/time in each window) and slide (how often a new window starts). When slide equals size, sliding becomes tumbling.

**Q: What is a session window?**
> A session window closes after a configurable period of inactivity (gap). Unlike tumbling and sliding windows, session windows have no fixed size — they grow as long as records keep arriving and close after the gap period passes with no new records. Used for modeling user sessions or burst activity.

**Q: What is the difference between processing time and event time?**
> Processing time is the clock on the Flink server — when Flink received the record. Event time is the timestamp embedded in the record — when the event actually happened. Event time is more accurate for analytics because it handles late and out-of-order records correctly, but requires watermarks. Processing time is simpler but can produce incorrect results if records arrive late.

**Q: What is the difference between reduce() and process() as window functions?**
> reduce() is incremental — it combines records as they arrive and only stores one accumulator in state. It's memory efficient but cannot access window metadata. process() stores all records until the window closes, then processes them all at once. It's more memory intensive but gives access to all records, the window's start/end time, and the current key. Use reduce() for simple aggregations, process() for complex logic or when window metadata is needed.

**Q: Do windows work on a regular DataStream?**
> No — windows always require a KeyedStream. You must call keyBy() before applying any window. This is because windows are computed independently per key — each key has its own independent set of windows.

**Q: What happens to a window's state after it fires?**
> After a window fires (trigger condition met), the window function produces a result which is emitted downstream, and then the window's state is completely cleared — all stored records or accumulators are freed from memory. The next window starts fresh with no memory of previous windows.

**Q: What is late data and how does Flink handle it?**
> Late data is records that arrive after the window they belong to has already fired and been cleared. By default Flink drops late data. You can configure an allowed lateness period to keep windows open for a while after their trigger to accept late records. For event time windows you use watermarks to define how late records can be — covered in Step 07.

---

## Expected Output

```
--- TUMBLING window (size=3): sum per window ---
--- SLIDING window (size=4, slide=2): avg per window ---

TUMBLING | sensor-A1 | sum = 60.0    ← [10+20+30]
TUMBLING | sensor-B2 | sum = 75.0    ← [15+25+35]
TUMBLING | sensor-A1 | sum = 150.0   ← [40+50+60]
TUMBLING | sensor-B2 | sum = 165.0   ← [45+55+65]
TUMBLING | sensor-A1 | sum = 240.0   ← [70+80+90]
TUMBLING | sensor-B2 | sum = 255.0   ← [75+85+95]

SLIDING  | sensor-A1 | avg = 25.0    ← [10+20+30+40]/4
SLIDING  | sensor-B2 | avg = 30.0    ← [15+25+35+45]/4
SLIDING  | sensor-A1 | avg = 45.0    ← [30+40+50+60]/4
SLIDING  | sensor-B2 | avg = 50.0    ← [35+45+55+65]/4
SLIDING  | sensor-A1 | avg = 65.0    ← [50+60+70+80]/4
SLIDING  | sensor-B2 | avg = 70.0    ← [55+65+75+85]/4
```