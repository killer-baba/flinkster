"""
Step 11 — Side Outputs (PyFlink compatible)
--------------------------------------------
PyFlink limitation: ctx.output() side outputs via ProcessFunction
are not supported in the Beam runner used by PyFlink 1.19.

The correct PyFlink approach:
  1. Parse + tag records in a single map() upstream
  2. Branch into multiple filter() streams downstream
  3. Each branch = one logical "side output"

The CONCEPT is identical to Java Flink side outputs:
  - One upstream computation shared by all branches
  - Multiple downstream named streams
  - Each stream handled independently

In production PyFlink: route to different Kafka topics per severity.
"""

import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types

KAFKA_BROKER = "kafka:29092"
INPUT_TOPIC  = "flink-fundamentals-input"
GROUP_ID     = "flink-side-output-group"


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

    # ── Parse once, tag with severity ─────────────────────────────
    # This runs ONCE per record — shared by all downstream branches.
    # Output format: "SEVERITY|sensor_id|temperature|location"
    # or "DEAD_LETTER|raw=...|error=..." for bad records.
    def parse_and_tag(json_str):
        try:
            data     = json.loads(json_str)
            temp     = float(data["temperature"])
            sensor   = data["sensor_id"]
            loc      = data.get("location", "unknown")
            severity = (
                "EMERGENCY" if temp > 100 else
                "CRITICAL"  if temp > 80  else
                "WARNING"   if temp > 65  else
                "NORMAL"
            )
            return f"{severity}|{sensor}|{temp}|{loc}"
        except Exception as e:
            return f"DEAD_LETTER|raw={json_str}|error={e}"

    tagged_stream = raw_stream.map(
        parse_and_tag,
        output_type=Types.STRING()
    )

    # ── Branch into named streams (logical side outputs) ──────────
    # Each filter() creates an independent downstream branch.
    # parse_and_tag() is NOT repeated — Flink shares the upstream.
    normal_stream    = tagged_stream.filter(lambda r: r.startswith("NORMAL|"))
    warning_stream   = tagged_stream.filter(lambda r: r.startswith("WARNING|"))
    critical_stream  = tagged_stream.filter(lambda r: r.startswith("CRITICAL|"))
    emergency_stream = tagged_stream.filter(lambda r: r.startswith("EMERGENCY|"))
    dead_letter      = tagged_stream.filter(lambda r: r.startswith("DEAD_LETTER|"))

    # ── Format for readability ─────────────────────────────────────
    def fmt(tagged):
        parts = tagged.split("|")
        return f"[{parts[0]}] {parts[1]} | {parts[2]}°C | {parts[3]}"

    # ── Handle each stream independently ──────────────────────────
    # In production: each sinks to a different Kafka topic
    normal_stream.map(fmt,    output_type=Types.STRING()).print()
    warning_stream.map(fmt,   output_type=Types.STRING()).print()
    critical_stream.map(fmt,  output_type=Types.STRING()).print()
    emergency_stream.map(fmt, output_type=Types.STRING()).print()
    dead_letter.print()

    # ══════════════════════════════════════════════════════════════
    # DAG Flink builds internally:
    #
    # Source → map(parse_and_tag) → tagged_stream
    #                                      │
    #         ┌───────────┬───────────┬────┴────────┬────────────┐
    #         ▼           ▼           ▼             ▼            ▼
    #    filter(NORMAL) filter(WARN) filter(CRIT) filter(EMRG) filter(DL)
    #         │           │           │             │            │
    #       print()    print()     print()        print()     print()
    #
    # parse_and_tag() runs ONCE — all branches share it.
    # ══════════════════════════════════════════════════════════════

    env.execute("11 — Side Outputs")


if __name__ == "__main__":
    main()