"""
Step 03 — Transformations
--------------------------
Goal: Understand the three fundamental transformations in Flink:
  - map      → one record in, one record out (transform)
  - filter   → one record in, zero or one record out (keep/drop)
  - flatMap  → one record in, zero or MORE records out (expand)

Key insight: Transformations are LAZY — they add nodes to the DAG
but no data flows until env.execute() is called.

Each transformation produces a NEW DataStream — the original
is never modified (immutability).
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.typeinfo import Types


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # ── Source stream ──────────────────────────────────────────────
    # We'll use sensor readings as our data.
    # Each tuple: (sensor_id, temperature)
    # Using DOUBLE instead of FLOAT to avoid precision issues.
    readings = env.from_collection(
        collection=[
            ("sensor-A1", 45.2),
            ("sensor-B2", 82.7),
            ("sensor-C3", 23.1),
            ("sensor-D4", 105.5),
            ("sensor-E5", 67.3),
        ],
        type_info=Types.ROW([Types.STRING(), Types.DOUBLE()])
    )

    # ══════════════════════════════════════════════════════════════
    # TRANSFORMATION 1: map
    # ══════════════════════════════════════════════════════════════
    # map transforms EVERY record into a new record.
    # Input:  one record
    # Output: exactly one record (different type/shape is fine)
    # Use for: enriching, reformatting, extracting fields
    #
    # Visual:
    #   input:  [A, B, C, D]
    #   map(f): [f(A), f(B), f(C), f(D)]
    #   output: [A', B', C', D']   ← same count, transformed

    # Example: convert Celsius to Fahrenheit
    # Formula: F = (C * 9/5) + 32
    fahrenheit_stream = readings.map(
        lambda row: (row[0], round((row[1] * 9/5) + 32, 2)),
        output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE()])
    )

    print("--- map: Celsius to Fahrenheit ---")
    fahrenheit_stream.print()

    # ══════════════════════════════════════════════════════════════
    # TRANSFORMATION 2: filter
    # ══════════════════════════════════════════════════════════════
    # filter keeps records where the condition is TRUE.
    # Records where condition is FALSE are DROPPED — gone forever.
    # Input:  one record
    # Output: one record OR nothing
    # Use for: removing noise, selecting relevant events
    #
    # Visual:
    #   input:    [10, 25, 65, 80, 42]
    #   filter>50:[          65, 80    ]
    #   output:   [65, 80]   ← fewer records, unchanged values

    # Example: keep only high temperature readings (above 65°C)
    high_temp_stream = readings.filter(
        lambda row: row[1] > 65.0
    )

    print("--- filter: temp > 65°C only ---")
    high_temp_stream.print()

    # ══════════════════════════════════════════════════════════════
    # TRANSFORMATION 3: flatMap
    # ══════════════════════════════════════════════════════════════
    # flatMap can produce ZERO, ONE, or MANY records per input.
    # This is the most flexible transformation.
    # Input:  one record
    # Output: any number of records (0, 1, 2, 100...)
    # Use for: splitting records, expanding, generating multiple events
    #
    # Visual:
    #   input:   [A,    B,    C   ]
    #   flatMap: [A1,A2, B1,  C1,C2,C3]
    #   output:  [A1, A2, B1, C1, C2, C3]  ← flattened into one stream
    #
    # The "flat" in flatMap = flatten nested lists into one stream.
    # Compare with map which would give: [[A1,A2], [B1], [C1,C2,C3]]

    # Example: for each reading, generate:
    #   1. The original reading
    #   2. An alert tag if temperature is critical (> 80°C)
    def generate_events(row):
        sensor_id = row[0]
        temp      = row[1]

        # always yield the raw reading
        yield f"READING | {sensor_id} | {temp}°C"

        # additionally yield an alert if temp is critical
        if temp > 80:
            yield f"ALERT   | {sensor_id} | CRITICAL {temp}°C"

        # yield nothing extra for normal readings
        # (only one record emitted for those)

    flat_stream = readings.flat_map(
        generate_events,
        output_type=Types.STRING()
    )

    print("--- flatMap: readings + alerts ---")
    flat_stream.print()

    # ══════════════════════════════════════════════════════════════
    # CHAINING transformations
    # ══════════════════════════════════════════════════════════════
    # Transformations can be chained — each returns a new DataStream.
    # This is how you build real pipelines.
    #
    # Flink will FUSE chained operators internally (operator chaining)
    # meaning they run in the same thread without network overhead.
    # No intermediate data is written to disk between them.

    chained_stream = (
        readings
        .filter(lambda row: row[1] > 65.0)          # step 1: filter
        .map(                                         # step 2: enrich
            lambda row: f"{row[0]} → {row[1]}°C → {'CRITICAL' if row[1] > 80 else 'WARNING'}",
            output_type=Types.STRING()
        )
    )

    print("--- chained: filter + map ---")
    chained_stream.print()

    env.execute("03 — Transformations")


if __name__ == "__main__":
    main()