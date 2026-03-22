# Step 10 — Stateful Operations

## Core Concept

State is **memory that persists across records** within an operator. Without state, each record is processed in isolation — you can't remember anything about previous records. State enables: running aggregations, change detection, session tracking, pattern matching, and timeout detection.

---

## Stateless vs Stateful Processing

```
Stateless (map, filter, flatMap):
  record arrives → process → emit → FORGET
  next record has no knowledge of previous records
  Examples: format conversion, field extraction, threshold filtering

Stateful (process with state):
  record arrives → READ state → process + state → UPDATE state → emit
  next record can use what previous records left behind
  Examples: running counts, last-seen values, trend detection, alerts
```

---

## State is Always Per Key

This is the most important rule about state in Flink:

```
After keyBy("sensor_id"):

  sensor-A1 state:              sensor-B2 state:
  ┌─────────────────────┐       ┌─────────────────────┐
  │ last_temp: 45.2     │       │ last_temp: 82.7     │
  │ alert_count: 3      │       │ alert_count: 12     │
  │ recent: [42,44,45]  │       │ recent: [80,85,83]  │
  └─────────────────────┘       └─────────────────────┘

When processing sensor-A1's record:
  Flink AUTOMATICALLY gives you sensor-A1's state
  You never see sensor-B2's state
  No manual key tracking needed
```

State is co-located with the key's subtask — no network round trip to read/write state.

---

## State Types

### ValueState\<T\> — Single value per key

```python
# Declaration in open():
self.last_temp_state = runtime_context.get_state(
    ValueStateDescriptor("last_temp", Types.DOUBLE())
)

# Usage in process_element():
value = self.last_temp_state.value()    # read — returns None if not set
self.last_temp_state.update(new_value)  # write — replaces current value
self.last_temp_state.clear()            # delete — resets to None

# Use for: last seen value, running flag, current status
```

### ListState\<T\> — List of values per key

```python
# Declaration:
self.readings_state = runtime_context.get_list_state(
    ListStateDescriptor("readings", Types.DOUBLE())
)

# Usage:
self.readings_state.add(value)          # append one item
self.readings_state.add_all([1, 2, 3])  # append multiple items
items = list(self.readings_state.get()) # read all items as iterable
self.readings_state.update([1, 2, 3])   # replace entire list
self.readings_state.clear()             # empty the list

# Use for: sliding window buffer, recent N records, event history
```

### MapState\<K, V\> — Key-value map per key

```python
# Declaration:
self.counts_state = runtime_context.get_map_state(
    MapStateDescriptor("counts", Types.STRING(), Types.LONG())
)

# Usage:
value = self.counts_state.get("WARNING")        # get value for map key
self.counts_state.put("WARNING", count)         # set value for map key
self.counts_state.contains("CRITICAL")          # check key exists
self.counts_state.remove("NORMAL")              # remove a map key
for k, v in self.counts_state.items(): ...      # iterate all entries
self.counts_state.clear()                       # empty the map

# Use for: per-category counts, lookup tables, multi-dimensional state
```

### ReducingState and AggregatingState

```python
# ReducingState — like reduce() but stored as state
self.sum_state = runtime_context.get_reducing_state(
    ReducingStateDescriptor("sum", lambda a, b: a + b, Types.DOUBLE())
)
self.sum_state.add(value)    # automatically reduces with stored value
self.sum_state.get()         # get current reduced value

# AggregatingState — like aggregate() but stored as state
# Use when accumulator type differs from input/output type
```

---

## KeyedProcessFunction — Full API

```python
class MyProcessor(KeyedProcessFunction):

    def open(self, runtime_context):
        # Called ONCE per subtask at job startup
        # Initialize state descriptors here
        # runtime_context gives access to state registration
        self.my_state = runtime_context.get_state(
            ValueStateDescriptor("name", Types.STRING())
        )

    def process_element(self, value, ctx):
        # Called for EVERY record
        # value = the current record
        # ctx   = context with access to:
        #   ctx.get_current_key()           → current key being processed
        #   ctx.timestamp()                 → record's timestamp
        #   ctx.timer_service()             → register/delete timers
        #   ctx.output(tag, value)          → emit to side output

        # Read state
        current = self.my_state.value()

        # Write state
        self.my_state.update(new_value)

        # Emit main output
        yield result

        # Register timer (fires after 10 seconds)
        ctx.timer_service().register_processing_time_timer(
            ctx.timer_service().current_processing_time() + 10_000
        )

    def on_timer(self, timestamp, ctx):
        # Called when a registered timer fires
        # timestamp = the time the timer was registered for
        # ctx.get_current_key() = which key this timer belongs to
        # Emit output here if needed
        yield timeout_result
```

---

## Timers — Trigger Logic at a Future Time

Timers are one of the most powerful features of `process()`. They let you schedule logic to run in the future — per key.

```
Use cases for timers:
  Detect sensor silence:   "if no reading in 30s → emit alert"
  Session timeout:         "if no user activity in 5min → close session"
  Delayed processing:      "emit aggregated result 1min after first event"
  Cleanup:                 "delete state for key after 24h of inactivity"
```

```python
# Register timer — fires at specific processing time
ctx.timer_service().register_processing_time_timer(
    ctx.timer_service().current_processing_time() + 30_000  # 30s from now
)

# Register timer — fires at specific event time
ctx.timer_service().register_event_time_timer(event_timestamp + 30_000)

# Delete a timer (cancel it before it fires)
ctx.timer_service().delete_processing_time_timer(timestamp)
```

**Important:** each call to `register_processing_time_timer` with the same timestamp for the same key only fires once — Flink deduplicates timers per key per timestamp.

---

## State Backend — Where State Lives

```
HashMapStateBackend (default):
  State stored in JVM heap memory of TaskManager
  Fast — direct memory access
  Limited by TaskManager heap size
  Lost on TaskManager crash unless checkpointing enabled

EmbeddedRocksDBStateBackend:
  State stored in RocksDB on local disk of TaskManager
  Slower than RAM but handles state larger than memory
  Used in production for large stateful jobs (billions of keys)
  Still lost on crash unless checkpointing enabled

Checkpointing (works with both):
  Periodically snapshots state to durable storage (S3, HDFS)
  On TaskManager crash → restore from last checkpoint
  This is how Flink achieves fault tolerance for stateful jobs
```

---

## State TTL — Preventing Memory Leaks

State grows indefinitely if you never clear it. This causes **memory leaks** — a very common production problem.

```python
from pyflink.datastream.state import StateTtlConfig
from pyflink.common import Time

# Configure state to expire after 1 hour of no access
ttl_config = (
    StateTtlConfig
    .new_builder(Time.hours(1))
    .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
    .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
    .build()
)

descriptor = ValueStateDescriptor("last_temp", Types.DOUBLE())
descriptor.enable_time_to_live(ttl_config)

self.last_temp_state = runtime_context.get_state(descriptor)
```

**Always configure TTL for state that grows with number of unique keys.**

---

## Key Takeaways

- State persists across records — enables memory within operators
- State is always per key — each key has completely independent state
- `open()` registers state descriptors — called once at job start
- `process_element()` reads/writes state and emits output
- `on_timer()` fires at scheduled times — enables timeout detection
- ValueState = single value, ListState = list, MapState = map per key
- State lives in TaskManager RAM (default) — configure TTL to prevent leaks
- Checkpointing saves state to durable storage for fault tolerance

---

## Interview Q&A

**Q: What is state in Flink and why is it needed?**
> State is memory that persists across records within an operator. Without state, each record is processed in isolation with no knowledge of previous records. State enables running aggregations, change detection, session tracking, timeout detection, and pattern matching — any use case where the result depends on more than just the current record.

**Q: What are the different types of state in Flink?**
> ValueState stores a single value per key. ListState stores a list of values per key. MapState stores a key-value map per key. ReducingState stores a running reduction per key. AggregatingState stores a running aggregation per key with different accumulator and output types. All state types are automatically scoped per key — each key has completely independent state.

**Q: What is the difference between process() and map/filter/reduce?**
> map, filter, and flatMap are stateless — they process each record independently with no memory between records. reduce() maintains a single accumulator per key. process() gives full access to multiple typed state objects, timers that can trigger future logic, side outputs for secondary streams, and the full record context including key and timestamp. process() is the most powerful operator in Flink.

**Q: What are timers in Flink and what are they used for?**
> Timers are callbacks registered to fire at a specific processing time or event time in the future, scoped per key. They enable time-based logic without polling: detecting sensor silence (no reading in 30 seconds), session timeouts, delayed aggregation, and state cleanup. Timers are registered in process_element() and handled in on_timer(). Each unique timestamp per key only fires once even if registered multiple times.

**Q: What is state TTL and why is it important?**
> State TTL (time-to-live) is a configuration that causes state to expire and be cleaned up after a specified period of inactivity. Without TTL, state grows indefinitely as new keys are encountered — for example a job tracking user sessions would accumulate state for every user_id ever seen, eventually causing an OutOfMemoryError. TTL prevents this memory leak by automatically expiring state for inactive keys.

**Q: What happens to state when a TaskManager crashes?**
> By default (no checkpointing), state is lost — the job restarts with empty state. With checkpointing enabled, Flink periodically saves a consistent snapshot of all operator state to durable storage (S3, HDFS). On restart, state is restored from the last successful checkpoint. The job resumes processing from the Kafka offset saved in that checkpoint, ensuring consistency between state and input position.