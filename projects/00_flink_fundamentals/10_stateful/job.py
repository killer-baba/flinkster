"""
Step 10 — Stateful Operations
------------------------------
Goal: Understand how Flink operators maintain state across records
      using KeyedProcessFunction with ValueState, ListState, MapState.

Key concepts:
  - State = memory that persists across records within an operator
  - State is always PER KEY — each key has its own independent state
  - State is stored in TaskManager memory (HashMapStateBackend default)
  - State descriptors define the type and name of state
  - process() gives full access to state + timers + context
  - Timers: trigger logic at a future point in time

Why process() over map/filter/reduce?
  map/filter/reduce: stateless or limited state (reduce accumulator only)
  process(): full access to multiple state objects + timers + side outputs

Run inside Docker:
  docker exec jobmanager flink run \\
    --python /opt/flink/jobs/00_flink_fundamentals/10_stateful/job.py
"""

import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor, ListStateDescriptor, MapStateDescriptor
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types
from pyflink.common.typeinfo import Types

KAFKA_BROKER = "kafka:29092"
INPUT_TOPIC  = "flink-fundamentals-input"
GROUP_ID     = "flink-stateful-group"


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(INPUT_TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_stream = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "kafka-source"
    )

    def parse(json_str):
        try:
            d = json.loads(json_str)
            yield (d["sensor_id"], float(d["temperature"]))
        except:
            pass

    parsed = raw_stream.flat_map(
        parse,
        output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE()])
    )

    # ── keyBy first — state is ALWAYS per key ──────────────────────
    keyed = parsed.key_by(lambda r: r[0], key_type=Types.STRING())

    # ══════════════════════════════════════════════════════════════
    # KeyedProcessFunction — the most powerful operator in Flink
    # ══════════════════════════════════════════════════════════════
    #
    # Gives you access to:
    #   1. Multiple state objects (ValueState, ListState, MapState)
    #   2. Timers — trigger logic at a future event/processing time
    #   3. Side outputs — emit to secondary streams
    #   4. Context — current key, timestamp, timer service
    #
    # Lifecycle:
    #   open()           → called ONCE when operator starts
    #                      initialize state descriptors here
    #   process_element() → called for EVERY record
    #                       read/write state, register timers, emit
    #   on_timer()        → called when a registered timer fires
    #                       use for timeout logic, session closing, etc.

    class SensorAnalyzer(KeyedProcessFunction):

        def open(self, runtime_context):
            # ── open() is called once per subtask when job starts ──
            # This is where you REGISTER state descriptors.
            # StateDescriptor = name + type of the state
            # Name must be unique per operator (used for checkpointing)
            # Type tells Flink how to serialize/deserialize state

            # ValueState: stores ONE value per key
            # "last_temp" = name used in checkpoint storage
            # Types.DOUBLE() = type of the stored value
            self.last_temp_state = runtime_context.get_state(
                ValueStateDescriptor("last_temp", Types.DOUBLE())
            )

            # ValueState for alert count — how many alerts this sensor had
            self.alert_count_state = runtime_context.get_state(
                ValueStateDescriptor("alert_count", Types.LONG())
            )

            # ListState: stores a LIST of values per key
            # We'll track last 3 readings for trend detection
            self.recent_readings_state = runtime_context.get_list_state(
                ListStateDescriptor("recent_readings", Types.DOUBLE())
            )

            # MapState: stores a MAP of key→value per key
            # We'll track count per severity level
            self.severity_counts_state = runtime_context.get_map_state(
                MapStateDescriptor(
                    "severity_counts",
                    Types.STRING(),   # map key type
                    Types.LONG()      # map value type
                )
            )

        def process_element(self, value, ctx):
            # value = (sensor_id, temperature) tuple
            sensor_id = value[0]
            temp      = value[1]

            # ── Read current state ─────────────────────────────────
            # State returns None if no value stored yet for this key
            last_temp   = self.last_temp_state.value()
            alert_count = self.alert_count_state.value() or 0

            # ── Detect temperature change ──────────────────────────
            if last_temp is not None:
                change = round(temp - last_temp, 2)
                direction = "↑" if change > 0 else "↓" if change < 0 else "→"
                yield f"[CHANGE] {sensor_id} | {last_temp} → {temp} | {direction}{abs(change)}"

            # ── Update ValueState ──────────────────────────────────
            # update() replaces the stored value
            self.last_temp_state.update(temp)

            # ── Update ListState ───────────────────────────────────
            # add() appends to the list
            self.recent_readings_state.add(temp)

            # Keep only last 3 readings
            # get() returns an iterable of all stored values
            all_readings = list(self.recent_readings_state.get())
            if len(all_readings) > 3:
                # clear() removes all values, then re-add last 3
                self.recent_readings_state.clear()
                for r in all_readings[-3:]:
                    self.recent_readings_state.add(r)
                all_readings = all_readings[-3:]

            # ── Update MapState ────────────────────────────────────
            severity = (
                "EMERGENCY" if temp > 100 else
                "CRITICAL"  if temp > 80  else
                "WARNING"   if temp > 65  else
                "NORMAL"
            )
            # get(key) returns None if key not in map
            current_count = self.severity_counts_state.get(severity) or 0
            # put(key, value) sets a value in the map
            self.severity_counts_state.put(severity, current_count + 1)

            # ── Alert logic with state ─────────────────────────────
            if temp > 65:
                alert_count += 1
                self.alert_count_state.update(alert_count)
                yield (
                    f"[ALERT #{alert_count}] {sensor_id} | "
                    f"{temp}°C | {severity} | "
                    f"recent: {[round(r,1) for r in all_readings]}"
                )

            # ── Emit summary every 5 alerts ────────────────────────
            if alert_count > 0 and alert_count % 5 == 0:
                # Build severity summary from MapState
                # items() returns all key-value pairs in the map
                summary = {
                    k: v for k, v in self.severity_counts_state.items()
                }
                yield (
                    f"[SUMMARY] {sensor_id} | "
                    f"total_alerts={alert_count} | "
                    f"by_severity={summary}"
                )

            # ── Register a timer ───────────────────────────────────
            # Timer fires after 10 seconds of processing time
            # If no new records arrive in 10s, on_timer() triggers
            # This is useful for detecting "sensor went silent" scenarios
            #
            # ctx.timer_service() gives access to timer management
            # register_processing_time_timer(timestamp) registers timer
            # timestamp = current time + 10 seconds
            ctx.timer_service().register_processing_time_timer(
                ctx.timer_service().current_processing_time() + 10_000
            )

        def on_timer(self, timestamp, ctx):
            # ── on_timer() fires when a registered timer triggers ──
            # ctx.get_current_key() = which key this timer belongs to
            # Timers are per-key — each key has its own timer
            sensor_id = ctx.get_current_key()

            last_temp = self.last_temp_state.value()
            yield (
                f"[TIMER] {sensor_id} | "
                f"No update for 10s | last_temp={last_temp}"
            )

    # ── Apply KeyedProcessFunction ─────────────────────────────────
    result = keyed.process(
        SensorAnalyzer(),
        output_type=Types.STRING()
    )

    result.print()
    env.execute("10 — Stateful Operations")


if __name__ == "__main__":
    main()