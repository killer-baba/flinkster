"""
Flink Sensor Pipeline — DataStream API
---------------------------------------
Reads sensor readings from Kafka, enriches high-temp events
with a severity level, and forwards alerts to another Kafka topic.

Input  topic : sensor-readings
Output topic : temp-alerts

Severity levels:
  WARNING   → 66°C – 80°C
  CRITICAL  → 81°C – 100°C
  EMERGENCY → > 100°C
"""

import json
import os
import sys

# Tell Flink's JVM worker to use this exact Python interpreter
os.environ["PYFLINK_PYTHON"] = sys.executable

from pyflink.common import WatermarkStrategy, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
    DeliveryGuarantee,
)


# ──────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────
KAFKA_BROKER   = "kafka:29092"       # internal Docker network address
INPUT_TOPIC    = "sensor-readings"
OUTPUT_TOPIC   = "temp-alerts"
GROUP_ID       = "flink-sensor-group"
ALERT_THRESHOLD = 65.0               # °C — readings above this become alerts


def get_severity(temp: float) -> str:
    if temp > 100:
        return "EMERGENCY"
    elif temp > 80:
        return "CRITICAL"
    else:
        return "WARNING"


def enrich_alert(json_str: str) -> str | None:
    """
    Parse a sensor JSON string.
    Return an enriched alert JSON string if temp > threshold, else None.
    """
    try:
        event = json.loads(json_str)
        temp  = float(event["temperature"])

        if temp <= ALERT_THRESHOLD:
            return None                 # filter out normal readings

        alert = {
            "sensor_id"  : event["sensor_id"],
            "temperature": temp,
            "unit"       : event.get("unit", "celsius"),
            "location"   : event.get("location", "unknown"),
            "severity"   : get_severity(temp),
            "original_ts": event["timestamp"],
            "alert_msg"  : (
                f"[{get_severity(temp)}] {event['sensor_id']} "
                f"reported {temp}°C at {event['location']}"
            ),
        }
        return json.dumps(alert)

    except (json.JSONDecodeError, KeyError, ValueError):
        return None     # drop malformed messages silently


def main():
    # ── 1. Environment ────────────────────────────────────────────────
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)      # match number of Kafka partitions

    # ── 2. Kafka Source ───────────────────────────────────────────────
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(INPUT_TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ── 3. Read stream ────────────────────────────────────────────────
    raw_stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "kafka-sensor-source",
    )

    # ── 4. Filter + Enrich ────────────────────────────────────────────
    alert_stream = (
        raw_stream
        .map(enrich_alert, output_type=Types.STRING())
        .filter(lambda x: x is not None)
    )

    # ── 5. Kafka Sink ─────────────────────────────────────────────────
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    alert_stream.sink_to(sink)

    # ── 6. Execute ────────────────────────────────────────────────────
    print("Submitting Flink DataStream job...")
    env.execute("Sensor Alert Pipeline — DataStream")


if __name__ == "__main__":
    main()