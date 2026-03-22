# Step 07 — Watermarks & Event Time

## Core Concept

Watermarks are Flink's mechanism for **tracking progress in event time**. They solve the fundamental problem of out-of-order events — when records arrive at Flink in a different order than they actually happened.

---

## The Problem: Out-of-Order Events

In any distributed system, events don't always arrive in order:

```
What actually happened (event time order):
  t=1s: sensor reads 45.2
  t=2s: sensor reads 55.3
  t=3s: sensor reads 62.1

What Flink receives (arrival order):
  t=1s arrives first  ✅
  t=3s arrives second ← jumped ahead
  t=2s arrives third  ← arrived late, out of order

Without watermarks:
  Processing time window [0-3s] might fire before t=2s arrives
  → t=2s is MISSED → incorrect result

With watermarks:
  Flink waits intelligently before closing windows
  → t=2s is included → correct result ✅
```

---

## What is a Watermark?

A watermark is a **special marker** flowing through the stream alongside your records. It carries a timestamp value and declares:

```
Watermark(T) means:
"I am confident all events with timestamp ≤ T have arrived.
 Any future event with timestamp ≤ T will be treated as LATE."
```

Watermarks flow downstream through operators just like records. When a watermark reaches a window operator, the window checks: "has the watermark passed my end time? If yes → fire."

```
Records:    [event(t=1), event(t=3), event(t=2), watermark(1), watermark(3)]
                                                      ↑               ↑
                                              advances event    window [0-3s]
                                              time clock        can now fire
```

---

## Bounded Out-of-Orderness — The Standard Strategy

```python
WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(2))
```

**How it works:**

```
watermark = max_event_timestamp_seen - out_of_orderness_duration

Events arriving:
  event(t=1000ms) → max_seen=1000 → watermark = 1000-2000 = -1000ms
  event(t=3000ms) → max_seen=3000 → watermark = 3000-2000 = 1000ms
  event(t=2000ms) → max_seen=3000 → watermark stays at 1000ms (t=2000 < max)
  event(t=4000ms) → max_seen=4000 → watermark = 4000-2000 = 2000ms
  event(t=5000ms) → max_seen=5000 → watermark = 5000-2000 = 3000ms
                                     ↑
                             Window [0-3s] fires! watermark(3000) = window_end(3000)
```

The `2 second` lag is the **promise** you make to Flink: "I guarantee no event will arrive more than 2 seconds late. If one does, it's truly late and I accept it may be dropped."

---

## Timestamp Assigner

Before Flink can use event time, it needs to know WHERE the timestamp is in each record:

```python
class SensorTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[2]    # field index 2 = our timestamp in milliseconds
```

This tells Flink: "the event timestamp is in field 2 of each record."

```python
# Full watermark strategy setup:
WatermarkStrategy
  .for_bounded_out_of_orderness(Duration.of_seconds(2))  # how late?
  .with_timestamp_assigner(SensorTimestampAssigner())     # where is timestamp?
```

---

## Event Time Windows vs Processing Time Windows

```
Processing Time Window                Event Time Window
──────────────────────────────────    ──────────────────────────────────
Uses Flink server clock               Uses timestamp in record
Window [0-10s] fires at wall          Window [0-10s] fires when
clock second 10                       watermark passes t=10s

Simple — no configuration             Requires timestamp assigner
                                      and watermark strategy

Late record arrives after window?     Late record arrives after window?
→ Goes into NEXT window (wrong)       → Dropped (or handled via
                                        allowed lateness)

Good for: real-time alerting,         Good for: billing, analytics,
         monitoring dashboards        any result that must be correct
```

---

## Late Data Handling

Three ways to handle records that arrive after their window fired:

### 1. Drop (default)
```python
# Do nothing — late records are silently dropped
.window(TumblingEventTimeWindows.of(Time.seconds(10)))
.reduce(...)
```

### 2. Allowed Lateness — keep window open longer
```python
# Keep window open for 5 more seconds after watermark passes end time
# Late records trigger a window re-computation and a new (updated) result
.window(TumblingEventTimeWindows.of(Time.seconds(10)))
.allowed_lateness(Time.seconds(5))
.reduce(...)
```

### 3. Side Output — route late records to a separate stream
```python
late_tag = OutputTag("late-data", Types.ROW([...]))

result = (
    stream
    .window(TumblingEventTimeWindows.of(Time.seconds(10)))
    .side_output_late_data(late_tag)
    .reduce(...)
)

# Access the late records stream separately
late_stream = result.get_side_output(late_tag)
```

Side outputs are covered in depth in Step 11.

---

## Watermark Strategies Overview

```python
# 1. No watermarks — use processing time
WatermarkStrategy.no_watermarks()
# When: you don't care about event time, just want processing time windows

# 2. Monotonically increasing timestamps — perfect order, no late data
WatermarkStrategy.for_monotonous_timestamps()
# Watermark = each record's timestamp exactly
# When: your source guarantees strict ordering (rare in practice)

# 3. Bounded out-of-orderness — most common in production
WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5))
# Watermark = max_seen_timestamp - 5 seconds
# When: events can arrive late by a known bounded amount

# 4. Custom watermark generator — full control
WatermarkStrategy.for_generator(MyWatermarkGenerator())
# When: complex custom logic (e.g. idle partitions, custom lag)
```

---

## Idle Partitions — A Common Production Problem

```
Kafka topic with 4 partitions:
  Partition 0: events flowing normally
  Partition 1: events flowing normally
  Partition 2: events flowing normally
  Partition 3: IDLE — no events for 30 seconds

Problem:
  Watermark = min(watermark across all partitions)
  Partition 3 watermark is stuck at 30 seconds ago
  ALL windows across ALL partitions stop firing ← cluster stuck!

Solution:
  WatermarkStrategy.for_bounded_out_of_orderness(...)
    .with_idleness(Duration.of_seconds(10))
  Flink ignores idle partitions when computing watermark
```

This is a very common production issue — worth knowing for interviews.

---

## Deep Dive — Questions From Learning Session

These came up during study and are important for interviews.

---

### How do watermarks actually flow in the stream?

Watermarks are **special internal records** that flow through the same pipeline as your data — completely invisible to your business logic.

```
What flows through Flink's network (interleaved):

[record(t=1000)] [record(t=3000)] [WM(1000)] [record(t=2000)] [WM(1000)] [record(t=5000)] [WM(3000)]
                                       ↑                                                        ↑
                                  watermark                                             window [0-3s]
                                  (internal)                                             can now fire
```

Watermarks are generated **periodically** by the source — every 200ms of wall clock time by default. NOT generated per record.

```
Normal record:  { type: DATA,      payload: (sensor-A1, 45.2, 1000) }
Watermark:      { type: WATERMARK, timestamp: 1000                  }

Your map/filter/reduce functions NEVER see watermarks.
Only window operators and process functions react to them.
```

How watermarks flow through operators:
```
Source → emits records + watermarks periodically
Map    → passes records through, FORWARDS watermarks unchanged
KeyBy  → routes records by key, BROADCASTS watermarks to ALL subtasks
Window → records → stored in window state
         watermark → checks: watermark >= window_end? → YES: fire → NO: wait
```

KeyBy **broadcasts** watermarks — every subtask needs to know event time progress.

With multiple parallel sources, global watermark = **minimum** across all sources:
```
Source subtask 1: WM(5000ms)
Source subtask 2: WM(3000ms)   ← slowest controls everything
Source subtask 3: WM(8000ms)

Global watermark = min(5000, 3000, 8000) = 3000ms

The slowest source controls global event time progress.
```

---

### Why use allowed_lateness instead of just a bigger watermark lag?

They serve **different purposes** — this is a common interview trap.

```
Bigger watermark lag only:
  Window fires ONCE — later, after waiting longer
  Higher latency before ANY result appears
  All-or-nothing: included or dropped, no corrections
  Simpler to reason about

Smaller lag + allowed_lateness:
  Window fires EARLY → downstream gets fast approximate result
  Window RE-FIRES if late data arrives within the lateness period
  Lower initial latency + corrections when late data trickles in
  More complex: downstream must handle multiple results per window
```

Real world example:
```
Dashboard "orders per minute", lag=5s, allowed_lateness=30s:

t=10:00:05 → window [9:59-10:00] fires → shows "142 orders" (fast! ✅)
t=10:00:15 → late order (t=9:59:50) arrives → re-fires → "143 orders"
t=10:00:35 → another late → re-fires → "144 orders"
t=10:01:05 → lateness expired → state cleared → no more corrections

Without allowed_lateness + lag=30s:
  Dashboard waits 30 full seconds before showing ANYTHING.
```

Rule: bigger lag = one correct result, higher wait.
      allowed_lateness = fast result + corrections, more complex.

---

### Idle Partitions — Why One Idle Partition Freezes Everything

Global watermark = **minimum** watermark across ALL source partitions.
Idle partition → no records → no watermarks → watermark stuck → global min stuck → ALL windows frozen.

```
All partitions active:
  P0: WM=98s   P1: WM=98s   P2: WM=97s
  Global = min(98, 98, 97) = 97s → windows fire normally ✅

One partition idle:
  P0: WM=98s   P1: WM=98s   P2: WM=3s  (idle, no events, stuck)
  Global = min(98, 98, 3) = 3s → ALL windows frozen ❌

  Even P0 and P1 (with events at t=100s) can't fire their windows.
  Window [0-10s] needs watermark=10 → never reached → never fires.
```

Why Flink can't just ignore it:
```
Flink's guarantee: "I won't fire a window until ALL partitions confirm
                    they've sent all events up to the watermark time."

Flink thinks: "Maybe P2 is about to send events at t=4s, t=8s..."
              "I can't advance past t=3s without P2's confirmation."
              But in reality P2 is just empty (sensor offline, service crashed).
```

Fix:
```python
WatermarkStrategy
  .for_bounded_out_of_orderness(Duration.of_seconds(2))
  .with_idleness(Duration.of_seconds(10))

# Partition silent for 10s → marked IDLE → excluded from global min
# Becomes active again → included again automatically
```

---

### Which window does event_time=2:01 go into?

**The event timestamp determines the window. Watermark lag does NOT.**

```
Windows: [1:00-2:00], [2:00-3:00], [3:00-4:00]
Event:   t=2:01

Window assignment: [2:00-3:00] — ALWAYS, regardless of watermark lag.

Watermark lag only controls WHEN the window fires, NOT which window.
```

The only way t=2:01 doesn't land in [2:00-3:00] is if it arrives AFTER
the window already fired (truly late):

```
Window [2:00-3:00] fires when watermark reaches 3:00.
With 5min lag: watermark=3:00 when event at t=3:05 arrives.

event(t=2:01) arrives at 3:08:
  Current watermark ≈ 3:03
  t=2:01 < watermark(3:03) → LATE → dropped by default ❌
  Does NOT go to [1:00-2:00] — it belongs to [2:00-3:00] but missed it.

With allowed_lateness=10min:
  Window [2:00-3:00] state kept until watermark=3:10
  event(t=2:01) at 3:08 → within lateness → accepted → re-fires ✅
```

Complete rule:
```
1. Which window?       → EVENT TIMESTAMP only. Always.
2. When does it fire?  → When watermark passes window end time.
3. If record is late?  → Default: dropped.
                          allowed_lateness: window re-fires with correction.
                          side output: routed to separate stream.
```

---

## Key Takeaways

- Watermarks track event time progress — `Watermark(T)` means all events with timestamp ≤ T have arrived
- Event time windows fire when watermark passes window end time — not wall clock
- Bounded out-of-orderness: `watermark = max_seen - lag` — tells Flink how long to wait for late events
- The lag is a tradeoff: larger lag = more late events captured = higher latency
- Late data (arriving after watermark passed their window end) is dropped by default
- Handle late data with: allowed lateness (recompute), or side output (route separately)
- Idle partitions in Kafka can stall all watermark progress — use `.with_idleness()`

---

## Interview Q&A

**Q: What is a watermark in Flink?**
> A watermark is a special marker that flows through the stream alongside records. It carries a timestamp T and declares that all events with timestamp ≤ T have arrived. When a watermark reaches a window operator, the window checks if the watermark has passed its end time — if yes, the window fires. Watermarks are Flink's mechanism for tracking progress in event time.

**Q: What is the difference between event time and processing time?**
> Processing time is the clock on the Flink server — it uses when Flink received the record. Event time is the timestamp embedded in the record itself — it uses when the event actually happened. Event time is more accurate for analytics because it correctly handles out-of-order and late-arriving records, but requires watermarks. Processing time is simpler but can produce wrong results when records arrive late or out of order.

**Q: What is bounded out-of-orderness and how does it work?**
> Bounded out-of-orderness is a watermark strategy where `watermark = max_event_timestamp_seen - configured_lag`. The configured lag is your promise to Flink that no event will arrive more than that amount late. For example, with a 5-second lag, when Flink sees an event at t=10s, the watermark advances to t=5s, meaning all windows ending at or before t=5s can now safely fire.

**Q: What happens to late data in event time windows?**
> By default, late data (events arriving after the watermark has passed their window's end time) is dropped. You can configure `allowed_lateness` to keep windows open for an additional period, accepting late records and re-emitting updated results. Alternatively you can use side outputs to route late records to a separate stream for separate handling.

**Q: What is the idle partition problem with watermarks?**
> Flink computes the global watermark as the minimum watermark across all input partitions. If one Kafka partition receives no events for a long time, its watermark stops advancing, which freezes the global watermark and prevents all windows from firing — even for other partitions that are receiving events normally. The solution is to configure `.with_idleness(duration)` on the watermark strategy, which tells Flink to ignore partitions that haven't received data for the specified duration when computing the global watermark.

**Q: What is the tradeoff in choosing the out-of-orderness duration?**
> Larger duration = more late events are captured (more correct results) but higher latency (windows wait longer to fire). Smaller duration = lower latency (windows fire sooner) but more late events are dropped (less correct results). The right value depends on your source — measure the actual distribution of event lateness in your system and set the lag to cover the 99th percentile or so.

---

## Expected Output

```
--- Event Time Tumbling Window (3 seconds) ---
--- Out-of-orderness tolerance: 2 seconds ---

EVENT_TIME_WINDOW | sensor-A1 | sum=162.6   ← t=1s(45.2) + t=2s(55.3) + t=3s(62.1)
EVENT_TIME_WINDOW | sensor-B2 | sum=...
EVENT_TIME_WINDOW | sensor-A1 | sum=...     ← window 2: t=4s + t=5s
```

Note: The out-of-order record (t=2s arriving after t=3s) IS included
in Window 1 because the 2-second out-of-orderness tolerance allows it.
Without the tolerance, t=2s would be dropped as late data.