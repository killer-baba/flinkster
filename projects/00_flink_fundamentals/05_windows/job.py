"""
Step 05 — Windows
------------------
Goal: Understand how Flink slices infinite streams into finite
chunks for computation using tumbling, sliding, and session windows.

Key concepts:
  - Windows slice infinite streams into finite, computable chunks
  - Three types: tumbling (no overlap), sliding (overlap), session (gap-based)
  - Windows only work on KeyedStream (must keyBy first)
  - Processing time = Flink server clock (simple, used here)
  - Event time = timestamp in record (accurate, needs watermarks — Step 07)
  - Window closes → function called → result emitted → state cleared

IMPORTANT: We use count_window() here for predictable, fast output
in a learning environment. In production you'd use time-based windows
(TumblingProcessingTimeWindows, etc.) — the concepts are identical,
only the trigger mechanism differs (count vs time).
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingProcessingTimeWindows, SlidingProcessingTimeWindows
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.common.typeinfo import Types
from pyflink.common import Time, Row


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    # parallelism=1 for clean, predictable output while learning
    env.set_parallelism(1)

    # ── Source stream ──────────────────────────────────────────────
    # 9 readings per sensor so windows divide cleanly.
    # sensor-A1: 9 readings
    # sensor-B2: 9 readings
    # They're interleaved to simulate a real stream.
    readings = env.from_collection(
        collection=[
            ("sensor-A1", 10.0),
            ("sensor-A1", 20.0),
            ("sensor-A1", 30.0),   # window 1 for A1: [10, 20, 30]
            ("sensor-A1", 40.0),
            ("sensor-A1", 50.0),
            ("sensor-A1", 60.0),   # window 2 for A1: [40, 50, 60]
            ("sensor-A1", 70.0),
            ("sensor-A1", 80.0),
            ("sensor-A1", 90.0),   # window 3 for A1: [70, 80, 90]
            ("sensor-B2", 15.0),
            ("sensor-B2", 25.0),
            ("sensor-B2", 35.0),   # window 1 for B2: [15, 25, 35]
            ("sensor-B2", 45.0),
            ("sensor-B2", 55.0),
            ("sensor-B2", 65.0),   # window 2 for B2: [45, 55, 65]
            ("sensor-B2", 75.0),
            ("sensor-B2", 85.0),
            ("sensor-B2", 95.0),   # window 3 for B2: [75, 85, 95]
        ],
        type_info=Types.ROW([Types.STRING(), Types.DOUBLE()])
    )

    # All windows require keyBy first — windows are ALWAYS per key.
    # This makes sense: you want avg per sensor, not avg across all sensors.
    keyed = readings.key_by(
        lambda row: row[0],
        key_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # WINDOW TYPE 1: Tumbling Count Window
    # ══════════════════════════════════════════════════════════════
    # count_window(3) = collect 3 records per key, then compute.
    # No overlap — each record belongs to exactly one window.
    #
    # sensor-A1 timeline:
    # record 1 (10.0) → stored in window
    # record 2 (20.0) → stored in window
    # record 3 (30.0) → window FULL → trigger → emit sum=60 → clear
    # record 4 (40.0) → new window starts
    # record 5 (50.0) → stored
    # record 6 (60.0) → window FULL → trigger → emit sum=150 → clear
    # ...

    print("--- TUMBLING window (size=3): sum per window ---")
    tumbling = (
        keyed
        .count_window(3)                    # tumbling count window, size=3
        .reduce(
            # sum temperatures within each window
            lambda a, b: Row(a[0], a[1] + b[1])
        )
    )
    tumbling.map(
        lambda r: f"TUMBLING | {r[0]} | sum = {r[1]}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # WINDOW TYPE 2: Sliding Count Window
    # ══════════════════════════════════════════════════════════════
    # count_window(size=4, slide=2) = window of 4 records, slides every 2.
    # Records OVERLAP between windows.
    #
    # sensor-A1 timeline:
    # records [1,2,3,4] → Window 1 → emit
    # records [3,4,5,6] → Window 2 → emit  ← records 3,4 appear again!
    # records [5,6,7,8] → Window 3 → emit  ← records 5,6 appear again!
    # records [7,8,9,?] → incomplete, not emitted (needs 4 records)
    #
    # This gives you a MOVING average/sum — each window overlaps the previous.
    # More windows than tumbling (slide < size = more frequent output).

    print("--- SLIDING window (size=4, slide=2): avg per window ---")
    sliding = (
        keyed
        .count_window(4, 2)                  # sliding: size=4, slide=2
        .reduce(
            # running sum — we'll manually divide for avg in map
            lambda a, b: Row(a[0], a[1] + b[1])
        )
    )
    sliding.map(
        # divide sum by 4 (window size) to get average
        lambda r: f"SLIDING  | {r[0]} | avg = {round(r[1] / 4, 2)}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # WHAT HAPPENS INSIDE A WINDOW — the full picture
    # ══════════════════════════════════════════════════════════════
    # reduce() inside a window is INCREMENTAL:
    #   - As each record arrives, combine it with running accumulator
    #   - Only ONE record stored in state (the accumulator)
    #   - Memory efficient — great for sum, max, min, count
    #
    # In Step 06 we'll use aggregate() and process() for more complex
    # window computations that reduce() can't express.

    # ══════════════════════════════════════════════════════════════
    # WINDOW TRIGGER — when does a window fire?
    # ══════════════════════════════════════════════════════════════
    # count_window(3):  fires when 3rd record arrives for a key
    # TumblingProcessingTimeWindows(1 min): fires when clock hits :00
    # SlidingProcessingTimeWindows(10s, 5s): fires every 5s
    # ProcessingTimeSessionWindows(gap=5s): fires 5s after last record
    #
    # After firing:
    # 1. Window function called with accumulated result
    # 2. Result emitted downstream
    # 3. Window state CLEARED (memory freed)
    # 4. Next window starts fresh

    env.execute("05 — Windows")


if __name__ == "__main__":
    main()