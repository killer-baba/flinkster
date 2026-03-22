"""
Step 12 — Full Pipeline
------------------------
Goal: Combine everything learned in Steps 01-11 into one
      production-inspired pipeline.

Pipeline:
  Kafka Source (sensor readings)
    → Parse + validate (flatMap)
    → Enrich with severity (map)
    → Key by sensor_id (keyBy)
    → Stateful processing - track per-sensor history (KeyedProcessFunction)
        → detect temperature spikes vs baseline
        → track alert count per sensor
        → emit timer warning if sensor goes silent
    → Branch by severity (filter - PyFlink side output pattern)
        → normal readings  → flink-fundamentals-output topic
        → alerts           → flink-fundamentals-alerts topic
    → Window aggregation - avg temp per sensor per minute (countWindow)
        → flink-fundamentals-output topic

This demonstrates:
  ✅ KafkaSource (Step 08)
  ✅ KafkaSink (Step 09)
  ✅ Transformations: flatMap, map, filter (Step 03)
  ✅ KeyBy (Step 04)
  ✅ Windows + reduce (Step 05)
  ✅ Aggregations (Step 06)
  ✅ Stateful processing with KeyedProcessFunction (Step 10)
  ✅ Stream splitting — side output pattern (Step 11)

Run inside Docker:
  docker exec jobmanager flink run \\
    --python /opt/flink/jobs/00_flink_fundamentals/12_full_pipeline/job.py
"""

import json
import time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
    DeliveryGuarantee,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor, ListStateDescriptor
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types, Row

KAFKA_BROKER   = "kafka:29092"
INPUT_TOPIC    = "flink-fundamentals-input"
OUTPUT_TOPIC   = "flink-fundamentals-output"
ALERTS_TOPIC   = "flink-fundamentals-alerts"
GROUP_ID       = "flink-full-pipeline-group"


# ── Helper: build a KafkaSink ──────────────────────────────────────
def build_sink(topic):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)

    # ══════════════════════════════════════════════════════════════
    # STAGE 1: Source
    # ══════════════════════════════════════════════════════════════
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

    # ══════════════════════════════════════════════════════════════
    # STAGE 2: Parse + Validate
    # flatMap: skip malformed records (dead letter pattern)
    # ══════════════════════════════════════════════════════════════
    def parse(json_str):
        try:
            d    = json.loads(json_str)
            temp = float(d["temperature"])
            # Validate: temperature must be in realistic range
            if not -50 <= temp <= 200:
                return
            yield Row(
                d["sensor_id"],
                temp,
                str(d.get("location", "unknown")),
                str(d.get("timestamp", ""))
            )
        except (json.JSONDecodeError, KeyError, ValueError):
            pass   # silently drop malformed records

    parsed_stream = raw_stream.flat_map(
        parse,
        output_type=Types.ROW([
            Types.STRING(),   # sensor_id
            Types.DOUBLE(),   # temperature
            Types.STRING(),   # location
            Types.STRING(),   # timestamp
        ])
    )

    # ══════════════════════════════════════════════════════════════
    # STAGE 3: Enrich with severity
    # map: add severity level to each record
    # ══════════════════════════════════════════════════════════════
    def enrich(row):
        temp = row[1]
        severity = (
            "EMERGENCY" if temp > 100 else
            "CRITICAL"  if temp > 80  else
            "WARNING"   if temp > 65  else
            "NORMAL"
        )
        return Row(row[0], row[1], row[2], row[3], severity)

    enriched_stream = parsed_stream.map(
        enrich,
        output_type=Types.ROW([
            Types.STRING(),   # sensor_id
            Types.DOUBLE(),   # temperature
            Types.STRING(),   # location
            Types.STRING(),   # timestamp
            Types.STRING(),   # severity
        ])
    )

    # ══════════════════════════════════════════════════════════════
    # STAGE 4: KeyBy — partition by sensor_id
    # All records for same sensor → same subtask
    # Required for stateful processing and per-sensor windows
    # ══════════════════════════════════════════════════════════════
    keyed_stream = enriched_stream.key_by(
        lambda r: r[0],
        key_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # STAGE 5: Stateful processing per sensor
    # KeyedProcessFunction:
    #   - Track baseline temperature (avg of last 5 readings)
    #   - Detect spikes vs baseline
    #   - Count alerts per sensor
    #   - Timer: warn if sensor goes silent for 15s
    # ══════════════════════════════════════════════════════════════
    class SensorMonitor(KeyedProcessFunction):

        def open(self, runtime_context):
            # Last 5 readings for baseline calculation
            self.recent_state = runtime_context.get_list_state(
                ListStateDescriptor("recent", Types.DOUBLE())
            )
            # Total alert count for this sensor
            self.alert_count_state = runtime_context.get_state(
                ValueStateDescriptor("alert_count", Types.LONG())
            )
            # Last timer timestamp — to cancel old timers
            self.last_timer_state = runtime_context.get_state(
                ValueStateDescriptor("last_timer", Types.LONG())
            )

        def process_element(self, row, ctx):
            sensor_id = row[0]
            temp      = row[1]
            loc       = row[2]
            severity  = row[4]

            # ── Update recent readings ─────────────────────────────
            self.recent_state.add(temp)
            recent = list(self.recent_state.get())

            # Keep only last 5
            if len(recent) > 5:
                self.recent_state.clear()
                recent = recent[-5:]
                for r in recent:
                    self.recent_state.add(r)

            # ── Calculate baseline ─────────────────────────────────
            baseline = sum(recent) / len(recent) if recent else temp
            deviation = round(temp - baseline, 2)

            # ── Build enriched output record ───────────────────────
            output = {
                "sensor_id" : sensor_id,
                "temperature": temp,
                "location"  : loc,
                "severity"  : severity,
                "baseline"  : round(baseline, 2),
                "deviation" : deviation,
                "is_spike"  : abs(deviation) > 15,
            }

            # ── Track alerts ───────────────────────────────────────
            if severity != "NORMAL":
                count = (self.alert_count_state.value() or 0) + 1
                self.alert_count_state.update(count)
                output["alert_count"] = count

            yield json.dumps(output)

            # ── Cancel old timer, register new one ─────────────────
            # Each new record resets the 15s silence timer
            last_timer = self.last_timer_state.value()
            if last_timer is not None:
                ctx.timer_service().delete_processing_time_timer(last_timer)

            new_timer = ctx.timer_service().current_processing_time() + 15_000
            ctx.timer_service().register_processing_time_timer(new_timer)
            self.last_timer_state.update(new_timer)

        def on_timer(self, timestamp, ctx):
            sensor_id = ctx.get_current_key()
            recent    = list(self.recent_state.get())
            last_temp = recent[-1] if recent else None
            yield json.dumps({
                "sensor_id": sensor_id,
                "severity" : "SILENT",
                "message"  : f"No reading for 15s. Last temp: {last_temp}",
            })

    processed_stream = keyed_stream.process(
        SensorMonitor(),
        output_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # STAGE 6: Split into normal and alert streams
    # Side output pattern (PyFlink compatible)
    # ══════════════════════════════════════════════════════════════
    def is_alert(json_str):
        try:
            d = json.loads(json_str)
            return d.get("severity") not in ("NORMAL",)
        except:
            return False

    normal_stream = processed_stream.filter(lambda s: not is_alert(s))
    alert_stream  = processed_stream.filter(is_alert)

    # ══════════════════════════════════════════════════════════════
    # STAGE 7: Window aggregation on normal stream
    # Count window of 5: compute avg temp per sensor every 5 records
    # ══════════════════════════════════════════════════════════════
    def extract_temp_row(json_str):
        try:
            d = json.loads(json_str)
            return Row(d["sensor_id"], d["temperature"])
        except:
            return Row("unknown", 0.0)

    windowed_avg = (
        processed_stream
        .map(
            extract_temp_row,
            output_type=Types.ROW([Types.STRING(), Types.DOUBLE()])
        )
        .key_by(lambda r: r[0], key_type=Types.STRING())
        .count_window(5)
        .reduce(lambda a, b: Row(a[0], round(a[1] + b[1], 2)))
    )

    windowed_output = windowed_avg.map(
        lambda r: json.dumps({
            "sensor_id": r[0],
            "window_sum_5": r[1],
            "window_avg_5": round(r[1] / 5, 2),
            "type": "WINDOW_SUMMARY"
        }),
        output_type=Types.STRING()
    )

    # ══════════════════════════════════════════════════════════════
    # STAGE 8: Sink to Kafka
    # normal + window summaries → output topic
    # alerts → alerts topic
    # ══════════════════════════════════════════════════════════════
    normal_stream.sink_to(build_sink(OUTPUT_TOPIC))
    windowed_output.sink_to(build_sink(OUTPUT_TOPIC))
    alert_stream.sink_to(build_sink(ALERTS_TOPIC))

    # Also print for visibility
    normal_stream.map(
        lambda s: f"[OUTPUT] {s}", output_type=Types.STRING()
    ).print()
    alert_stream.map(
        lambda s: f"[ALERT]  {s}", output_type=Types.STRING()
    ).print()
    windowed_output.map(
        lambda s: f"[WINDOW] {s}", output_type=Types.STRING()
    ).print()

    env.execute("12 — Full Pipeline")


if __name__ == "__main__":
    main()