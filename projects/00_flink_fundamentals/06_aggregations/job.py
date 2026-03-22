"""
Step 06 — Aggregations
-----------------------
Goal: Understand aggregate() and ProcessWindowFunction —
the two remaining window functions beyond reduce().

Why aggregate() over reduce()?
  reduce() requires input, accumulator, output to be the SAME type.
  aggregate() allows all three to be DIFFERENT types.
  This is essential for computing averages, ratios, and complex metrics.

Why ProcessWindowFunction?
  reduce() and aggregate() are INCREMENTAL — they can't see all records
  at once or access window metadata (start time, end time).
  ProcessWindowFunction receives ALL records + window context when it fires.
  Most powerful but most memory-intensive.

Key concepts:
  - AggregateFunction: createAccumulator, add, getResult, merge
  - ProcessWindowFunction: process(key, context, elements, out)
  - Combining aggregate() + ProcessWindowFunction for best of both worlds
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.common.typeinfo import Types
from pyflink.common import Row
from pyflink.util.java_utils import get_j_env_configuration
from typing import Iterable


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    readings = env.from_collection(
        collection=[
            ("sensor-A1", 10.0),
            ("sensor-A1", 20.0),
            ("sensor-A1", 30.0),
            ("sensor-A1", 40.0),
            ("sensor-A1", 50.0),
            ("sensor-A1", 60.0),
            ("sensor-B2", 15.0),
            ("sensor-B2", 25.0),
            ("sensor-B2", 35.0),
            ("sensor-B2", 45.0),
            ("sensor-B2", 55.0),
            ("sensor-B2", 65.0),
        ],
        type_info=Types.ROW([Types.STRING(), Types.DOUBLE()])
    )

    keyed = readings.key_by(
        lambda row: row[0],
        key_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # AGGREGATION 1: AggregateFunction — average per window
    # ══════════════════════════════════════════════════════════════
    # AggregateFunction has four methods you MUST implement:
    #
    # 1. create_accumulator() → initial accumulator state
    #    Called once when a new window starts.
    #    Return the "zero value" of your accumulator.
    #
    # 2. add(value, accumulator) → updated accumulator
    #    Called for EACH record arriving in the window.
    #    Combine the record with the running accumulator.
    #    Return the new accumulator.
    #
    # 3. get_result(accumulator) → output
    #    Called ONCE when the window fires (trigger condition met).
    #    Convert the final accumulator into the output record.
    #    Return the output.
    #
    # 4. merge(acc1, acc2) → merged accumulator
    #    Called when session windows merge (two sessions become one).
    #    For tumbling/sliding windows this is rarely called.
    #    Still required to implement.

    class AverageAggregator(AggregateFunction):

        def create_accumulator(self):
            # accumulator = (sensor_id, sum, count)
            # sensor_id starts as None — we fill it from first record
            # sum starts at 0.0
            # count starts at 0
            return (None, 0.0, 0)

        def add(self, value, accumulator):
            # value = incoming ROW record (sensor_id, temperature)
            # accumulator = (sensor_id, running_sum, running_count)
            #
            # Unpack accumulator
            sensor_id, running_sum, count = accumulator
            # Update accumulator with new record
            return (
                value[0],              # sensor_id from record
                running_sum + value[1],# add temperature to sum
                count + 1              # increment count
            )

        def get_result(self, accumulator):
            # Window has fired — compute final result
            sensor_id, total_sum, count = accumulator
            avg = round(total_sum / count, 2) if count > 0 else 0.0
            # Return as Row so Flink can serialize it properly
            return Row(sensor_id, avg)

        def merge(self, acc1, acc2):
            # Merge two accumulators (needed for session windows)
            return (
                acc1[0],
                acc1[1] + acc2[1],   # sum both sums
                acc1[2] + acc2[2]    # sum both counts
            )

    print("--- aggregate(): average per tumbling window of 3 ---")
    avg_stream = (
        keyed
        .count_window(3)
        .aggregate(
            AverageAggregator(),
            # Tell Flink what type get_result() returns
            output_type=Types.ROW([Types.STRING(), Types.DOUBLE()])
        )
    )
    avg_stream.map(
        lambda r: f"AVG | {r[0]} | avg = {r[1]}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # AGGREGATION 2: Built-in aggregations on KeyedStream
    # ══════════════════════════════════════════════════════════════
    # For simple aggregations Flink provides built-ins directly
    # on KeyedStream (no window needed — running aggregations):
    #
    # .sum(field)   → running sum per key
    # .min(field)   → running minimum per key
    # .max(field)   → running maximum per key
    # .minBy(field) → running min, returns the full record with min value
    # .maxBy(field) → running max, returns the full record with max value
    #
    # These are like reduce() shortcuts — they emit after every record.
    # They are NOT windowed — they run continuously on the full stream.
    #
    # IMPORTANT: These work on KeyedStream directly without .window()
    # The result is a running aggregation that updates with each record.

    print("--- built-in: running max per key (no window) ---")
    running_max = (
        readings
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .max(1)    # field index 1 = temperature
    )
    running_max.map(
        lambda r: f"MAX | {r[0]} | running_max = {r[1]}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # KEY INSIGHT: reduce vs aggregate vs process
    # ══════════════════════════════════════════════════════════════
    #
    # reduce():
    #   ✅ Simple to write
    #   ✅ Memory efficient (one accumulator)
    #   ❌ Input, accumulator, output must be same type
    #   ❌ No window metadata access
    #   Best for: sum, max, min where types don't change
    #
    # aggregate():
    #   ✅ Input, accumulator, output can be different types
    #   ✅ Memory efficient (one accumulator)
    #   ❌ More code to write (4 methods)
    #   ❌ No window metadata access
    #   Best for: averages, ratios, complex metrics
    #
    # ProcessWindowFunction (covered briefly here):
    #   ✅ Access to ALL records in window
    #   ✅ Access to window metadata (start time, end time, key)
    #   ❌ Stores all records until window fires → memory intensive
    #   ❌ Most complex to write
    #   Best for: top-N per window, complex logic needing all records
    #
    # BEST PRACTICE in production:
    #   aggregate() + ProcessWindowFunction combined:
    #   aggregate() does incremental computation (memory efficient)
    #   ProcessWindowFunction enriches with window metadata at the end
    #   This gives you efficiency AND metadata access.

    env.execute("06 — Aggregations")


if __name__ == "__main__":
    main()