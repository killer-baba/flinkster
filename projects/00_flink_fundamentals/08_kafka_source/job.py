"""
Step 08 — Kafka Source
-----------------------
Goal: Read a real infinite stream from Kafka instead of from_collection().
      This is the first step that runs inside the Docker cluster.

Key concepts:
  - KafkaSource replaces from_collection() for real streaming
  - Each Flink subtask reads one Kafka partition directly
  - Unbounded stream — job runs forever until cancelled
  - Offset management — where to start reading
  - Consumer group — Kafka tracks reading progress per group
  - Deserialization — converting raw Kafka bytes into Flink records

Run this job inside Docker:
  docker exec jobmanager flink run \\
    --python /opt/flink/jobs/00_flink_fundamentals/08_kafka_source/job.py
"""

import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types


# ── CONFIG ─────────────────────────────────────────────────────────
# kafka:29092 = internal Docker network address
# Use localhost:9092 ONLY when running outside Docker
KAFKA_BROKER = "kafka:29092"
INPUT_TOPIC  = "flink-fundamentals-input"
GROUP_ID     = "flink-fundamentals-group"


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    # parallelism=4 to match our 4 Kafka partitions
    # Each subtask reads one partition directly — maximum parallelism
    env.set_parallelism(4)

    # ── 1. Define Kafka Source ─────────────────────────────────────
    # KafkaSource.builder() creates a source that reads from Kafka.
    #
    # set_bootstrap_servers: Kafka broker address (internal Docker network)
    # set_topics: which topic(s) to read from (can be multiple)
    # set_group_id: consumer group name — Kafka tracks offsets per group
    # set_starting_offsets: where to start reading
    #   earliest() → from the very beginning of the topic
    #   latest()   → only new messages from now onwards
    # set_value_only_deserializer: how to convert Kafka bytes → Flink records
    #   SimpleStringSchema() → treats each Kafka message as a UTF-8 string

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(INPUT_TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ── 2. Create stream from Kafka source ─────────────────────────
    # WatermarkStrategy.no_watermarks() = use processing time
    # We'll add event time watermarks in a later step when needed.
    # For now we just want to see Kafka messages flowing through.
    #
    # The third argument "kafka-sensor-source" is just a label
    # that appears in the Flink Web UI for this operator.
    raw_stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "kafka-sensor-source"
    )

    # At this point raw_stream is a DataStream<String>
    # Each element is one Kafka message as a raw JSON string like:
    # '{"sensor_id": "sensor-A1", "temperature": 45.2, "location": "zone-1"}'

    # ── 3. Parse JSON strings into structured records ──────────────
    # Each Kafka message is a JSON string — we parse it into a dict.
    # Then extract the fields we care about.
    #
    # We use flatMap instead of map so we can SKIP malformed messages
    # (yield nothing for bad JSON instead of crashing the whole job).
    def parse_sensor_event(json_str):
        try:
            data = json.loads(json_str)
            yield (
                data["sensor_id"],
                float(data["temperature"]),
                str(data.get("location", "unknown"))
            )
        except (json.JSONDecodeError, KeyError, ValueError):
            # Malformed message — skip it silently
            # In production you'd route these to a dead letter queue
            pass

    parsed_stream = raw_stream.flat_map(
        parse_sensor_event,
        output_type=Types.TUPLE([
            Types.STRING(),   # sensor_id
            Types.DOUBLE(),   # temperature
            Types.STRING(),   # location
        ])
    )

    # ── 4. Simple processing — filter and print ────────────────────
    # Filter: only keep readings above 65°C
    # Map: format as a readable string
    # Print: send to TaskManager stdout (visible in docker logs)
    alert_stream = (
        parsed_stream
        .filter(lambda r: r[1] > 65.0)
        .map(
            lambda r: f"[ALERT] {r[0]} | {r[1]}C | {r[2]}",
            output_type=Types.STRING()
        )
    )

    alert_stream.print()

    # Also print ALL readings (not just alerts) with a different prefix
    all_stream = parsed_stream.map(
        lambda r: f"[READ]  {r[0]} | {r[1]}C | {r[2]}",
        output_type=Types.STRING()
    )
    all_stream.print()

    # ── 5. Execute ─────────────────────────────────────────────────
    # Unlike from_collection() which finishes when list is exhausted,
    # this job runs FOREVER — Kafka is an unbounded source.
    # The job will only stop when you cancel it via:
    #   Flink UI → Running Jobs → Cancel
    #   OR: docker exec jobmanager flink cancel <job-id>
    env.execute("08 — Kafka Source")


if __name__ == "__main__":
    main()