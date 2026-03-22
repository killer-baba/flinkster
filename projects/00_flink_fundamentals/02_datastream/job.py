"""
Step 02 — DataStream Basics
----------------------------
Goal: Understand what a DataStream is, how types work,
and the difference between bounded and unbounded streams.

Key concepts covered:
  - Creating streams from collections
  - Explicit type declarations and why they matter
  - Streams of different types (int, string, tuple/row)
  - The +I changelog notation
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.typeinfo import Types


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # ── Stream of integers ─────────────────────────────────────────
    # from_collection() creates a BOUNDED stream from a Python list.
    # Bounded = has a start and end (opposite of infinite Kafka stream).
    # Flink treats it identically to an infinite stream internally —
    # same operators, same execution model, just stops when list ends.
    #
    # type_info=Types.INT() explicitly tells the JVM serializer this
    # is a 4-byte integer. Without this, Flink uses Python pickling
    # which is 10-100x slower. Always declare types in production.
    int_stream = env.from_collection(
        collection=[10, 20, 30, 40, 50],
        type_info=Types.INT()
    )

    # NOTE: This print() runs NOW during job graph construction —
    # before any data flows. It prints to YOUR terminal (Python side).
    print("--- Integer Stream ---")

    # This adds a Print SINK node to the DAG.
    # No data flows yet — just building the blueprint.
    # The actual numbers will print during job execution (JVM side).
    int_stream.print()

    # ── Stream of strings ──────────────────────────────────────────
    # Same idea — bounded stream of strings.
    # Types.STRING() maps to Java's String type with UTF-8 encoding.
    str_stream = env.from_collection(
        collection=["flink", "kafka", "streaming", "pipeline"],
        type_info=Types.STRING()
    )

    print("--- String Stream ---")
    str_stream.print()

    # ── Stream of structured records (ROW type) ────────────────────
    # Real data is rarely a single value — it's structured records.
    # Types.ROW() defines the schema of each record, like a DB row.
    #
    # Each tuple in the collection = one record (one "event").
    # Think of it as: sensor_id, temperature, location per event.
    #
    # Types.ROW([...]) takes a list of field types in order.
    # The order must match the tuple structure exactly.
    tuple_stream = env.from_collection(
        collection=[
            ("sensor-A1", 45.2, "zone-1"),   # one record
            ("sensor-B2", 82.7, "zone-2"),   # one record
            ("sensor-C3", 23.1, "zone-1"),   # one record
        ],
        type_info=Types.ROW([
            Types.STRING(),   # field 0: sensor_id
            Types.FLOAT(),    # field 1: temperature
            Types.STRING(),   # field 2: location
        ])
    )

    print("--- Tuple Stream ---")

    # ROW records print with +I prefix:
    # +I[sensor-A1, 45.2, zone-1]
    #
    # +I = "Insert" — a new record arriving in the stream.
    # This is Flink's changelog format. You'll also see:
    #   -U = Update Before (old value)
    #   +U = Update After  (new value)
    #   -D = Delete
    # For now only +I matters — we'll see the others in stateful steps.
    tuple_stream.print()

    # ── Important: two phases ──────────────────────────────────────
    # Everything above runs in Phase 1 (job graph construction).
    # The print("---") lines run on YOUR machine right now.
    # The stream data flows only in Phase 2 — after execute() below.
    # This is why headers appear before data in the output.

    # ── Execute — Phase 2 starts here ─────────────────────────────
    # Flink compiles the DAG, submits to cluster (or local JVM),
    # and records start flowing through the operators.
    env.execute("02 — DataStream Basics")


if __name__ == "__main__":
    main()