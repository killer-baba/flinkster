"""
Step 09 — Kafka Sink
---------------------
Goal: Write processed Flink records back to Kafka topics.
      This completes the full Source → Process → Sink pipeline.

Key concepts:
  - KafkaSink replaces .print() for production output
  - Delivery guarantees: at-least-once vs exactly-once
  - Serialization: converting Flink records → Kafka bytes
  - Topic routing: sending different records to different topics
  - Two-phase commit (2PC) for exactly-once delivery

Run inside Docker:
  docker exec jobmanager flink run \\
    --python /opt/flink/jobs/00_flink_fundamentals/09_kafka_sink/job.py
"""

import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
    DeliveryGuarantee,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types

KAFKA_BROKER    = "kafka:29092"
INPUT_TOPIC     = "flink-fundamentals-input"
OUTPUT_NORMAL   = "flink-fundamentals-output"   # all readings
OUTPUT_ALERTS   = "flink-fundamentals-alerts"   # high temp only
GROUP_ID        = "flink-sink-group"


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)

    # ── 1. Kafka Source (same as Step 08) ─────────────────────────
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
        source,
        WatermarkStrategy.no_watermarks(),
        "kafka-source"
    )

    # ── 2. Parse and enrich ────────────────────────────────────────
    def parse_and_enrich(json_str):
        try:
            data = json.loads(json_str)
            temp = float(data["temperature"])
            severity = (
                "EMERGENCY" if temp > 100 else
                "CRITICAL"  if temp > 80  else
                "WARNING"   if temp > 65  else
                "NORMAL"
            )
            enriched = {
                "sensor_id" : data["sensor_id"],
                "temperature": temp,
                "location"  : data.get("location", "unknown"),
                "severity"  : severity,
                "timestamp" : data.get("timestamp", ""),
            }
            yield json.dumps(enriched)
        except (json.JSONDecodeError, KeyError, ValueError):
            pass

    enriched_stream = raw_stream.flat_map(
        parse_and_enrich,
        output_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # KAFKA SINK — Core Concepts
    # ══════════════════════════════════════════════════════════════
    #
    # KafkaSink has three main components:
    #
    # 1. set_bootstrap_servers — where is Kafka?
    #
    # 2. set_record_serializer — how to convert Flink record → Kafka bytes
    #    KafkaRecordSerializationSchema defines:
    #      - topic: which topic to write to
    #      - key serializer: optional, for partitioning
    #      - value serializer: the actual message content
    #
    # 3. set_delivery_guarantee — how strong is the delivery promise?
    #    AT_LEAST_ONCE: record written at least once, possible duplicates
    #                   faster, simpler, no checkpointing required
    #    EXACTLY_ONCE:  record written exactly once, no duplicates
    #                   requires checkpointing + 2-phase commit
    #                   slower but correct for financial/critical data
    #    NONE:          fire and forget, possible data loss
    #                   fastest, use only for non-critical metrics

    # ── 3. Sink 1: ALL readings → output topic ─────────────────────
    # AT_LEAST_ONCE — good enough for monitoring dashboards
    # Possible duplicate records in output but no data loss
    all_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_NORMAL)
            # SimpleStringSchema serializes String → UTF-8 bytes
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        # AT_LEAST_ONCE: fast, no checkpointing needed
        # Use for: dashboards, logs, non-critical analytics
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    enriched_stream.sink_to(all_sink)

    # ── 4. Sink 2: ALERTS ONLY → alerts topic ──────────────────────
    # Filter first, then sink to a separate topic
    # This demonstrates splitting one stream to multiple sinks
    #
    # Pattern: one source → multiple sinks
    # enriched_stream used TWICE — Flink fans it out automatically
    # No data is consumed twice — Flink shares the upstream computation

    def is_alert(json_str):
        try:
            data = json.loads(json_str)
            return data.get("severity") in ("WARNING", "CRITICAL", "EMERGENCY")
        except:
            return False

    alert_stream = enriched_stream.filter(is_alert)

    alerts_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_ALERTS)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    alert_stream.sink_to(alerts_sink)

    # ── 5. Also print for visibility ──────────────────────────────
    # In production you wouldn't print — but useful for learning
    enriched_stream.map(
        lambda s: f"[SINK→output] {s}",
        output_type=Types.STRING()
    ).print()

    alert_stream.map(
        lambda s: f"[SINK→alerts] {s}",
        output_type=Types.STRING()
    ).print()

    env.execute("09 — Kafka Sink")


if __name__ == "__main__":
    main()