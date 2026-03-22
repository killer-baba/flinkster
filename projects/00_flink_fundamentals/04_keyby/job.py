"""
Step 04 — KeyBy
----------------
Goal: Understand how keyBy partitions a stream by key,
why it is essential for stateful and windowed operations,
and what happens internally when records are repartitioned.

Key concepts:
  - keyBy() partitions stream so same key always → same subtask
  - Produces a KeyedStream (not a regular DataStream)
  - Essential prerequisite for windows and aggregations
  - Uses hash(key) % parallelism to route records
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.typeinfo import Types
from pyflink.common import Row


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    # Using parallelism 2 so we can clearly see partitioning effects.
    # With parallelism 1 everything goes to one subtask — not interesting.
    env.set_parallelism(1)

    # ── Source stream ──────────────────────────────────────────────
    # Sensor readings — multiple readings per sensor.
    # Notice sensor-A1 and sensor-B2 appear multiple times.
    # Without keyBy these could end up on different subtasks each time.
    readings = env.from_collection(
        collection=[
            ("sensor-A1", 45.2),
            ("sensor-B2", 82.7),
            ("sensor-A1", 51.3),   # same sensor as first racecord
            ("sensor-C3", 23.1),
            ("sensor-B2", 79.4),   # same sensor as second record
            ("sensor-A1", 67.8),   # sensor-A1 appears third time
            ("sensor-C3", 31.2),
            ("sensor-B2", 91.0),
        ],
        type_info=Types.ROW([Types.STRING(), Types.DOUBLE()])
    )

    # ══════════════════════════════════════════════════════════════
    # WITHOUT keyBy — unpredictable routing
    # ══════════════════════════════════════════════════════════════
    # Without keyBy, records are distributed round-robin.
    # Same sensor can end up on different subtasks.
    # This makes it IMPOSSIBLE to do per-sensor aggregations.
    #
    # Subtask 1: sensor-A1(45.2), sensor-A1(51.3), sensor-B2(79.4)...
    # Subtask 2: sensor-B2(82.7), sensor-C3(23.1), sensor-A1(67.8)...
    # sensor-A1 is split across both subtasks — can't count per sensor!

    print("--- WITHOUT keyBy (round-robin, unpredictable) ---")
    readings.map(
        lambda row: f"[no-key] {row[0]} -> {row[1]}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # WITH keyBy — guaranteed routing by key
    # ══════════════════════════════════════════════════════════════
    # keyBy(0) means "partition by field at index 0" (sensor_id).
    # All records with the same sensor_id ALWAYS go to same subtask.
    #
    # hash("sensor-A1") % 2 = subtask X  (always the same X)
    # hash("sensor-B2") % 2 = subtask Y  (always the same Y)
    # hash("sensor-C3") % 2 = subtask Z  (always the same Z)
    #
    # Now each subtask "owns" certain sensors — it sees ALL records
    # for those sensors and can aggregate them reliably.
    #
    # keyBy returns a KeyedStream — NOT a regular DataStream.
    # KeyedStream unlocks: reduce(), window(), aggregate(), process()
    keyed_stream = readings.key_by(
        lambda row: row[0],          # key = sensor_id (field 0)
        key_type=Types.STRING()
    )

    print("--- WITH keyBy (same sensor always same subtask) ---")
    keyed_stream.map(
        lambda row: f"[keyed] {row[0]} -> {row[1]}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # REDUCE on KeyedStream
    # ══════════════════════════════════════════════════════════════
    # reduce() combines the current record with the last result
    # for that key — like a running aggregation per key.
    #
    # For each key, reduce keeps a "running state":
    #   sensor-A1 state: starts empty
    #   record 1 arrives (45.2): state = (sensor-A1, 45.2)
    #   record 2 arrives (51.3): reduce called → state = (sensor-A1, max(45.2, 51.3)) = 51.3
    #   record 3 arrives (67.8): reduce called → state = (sensor-A1, max(51.3, 67.8)) = 67.8
    #
    # reduce() signature: (accumulator, current_record) → new_accumulator
    # accumulator = running result for this key so far
    # current_record = new record just arrived
    #
    # IMPORTANT: reduce() only works on KeyedStream, not DataStream.
    # This is why keyBy is a prerequisite for stateful operations.

    running_max = (
        readings
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .reduce(
            # keep the record with the higher temperature
            # accumulator = best seen so far for this key
            # current = new record just arrived
            lambda accumulator, current:
                accumulator if accumulator[1] >= current[1] else current
        )
    )

    print("--- reduce: running max temp per sensor ---")
    running_max.map(
        lambda row: f"MAX so far | {row[0]} = {row[1]}",
        output_type=Types.STRING()
    ).print()

    # Running SUM — using Row instead of tuple to match the source type
    running_sum = (
        readings
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .reduce(
            lambda acc, cur: Row(acc[0], round(acc[1] + cur[1], 2))
        )
    )

    print("--- reduce: running SUM per sensor ---")
    running_sum.map(
        lambda row: f"SUM so far | {row[0]} = {row[1]}",
        output_type=Types.STRING()
    ).print()
    
    
    '''
    Run this and you'll clearly see:

    SUM so far | sensor-A1 = 45.2
    SUM so far | sensor-A1 = 96.5    ← 45.2 + 51.3
    SUM so far | sensor-A1 = 164.3   ← 96.5 + 67.8
    '''    

    env.execute("04 — KeyBy")

if __name__ == "__main__":
    main()