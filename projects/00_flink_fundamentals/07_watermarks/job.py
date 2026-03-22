"""
Step 07 — Watermarks & Event Time
-----------------------------------
Goal: Understand how Flink handles out-of-order events using
watermarks, and how event time windows differ from processing
time windows.

Key concepts:
  - Event time = timestamp IN the record (when event happened)
  - Processing time = Flink server clock (when record arrived)
  - Watermark = declaration of event time progress
    "all events with timestamp <= t have arrived"
  - Bounded out-of-orderness = how late events can be
  - Late data = events arriving after their window already fired

Why this matters:
  Mobile apps, IoT sensors, distributed systems all produce
  out-of-order events. Event time + watermarks give you
  CORRECT results regardless of network delays.
"""

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.common import WatermarkStrategy, Duration, Time, Row
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import TimestampAssigner


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # ── Source data with EXPLICIT timestamps ───────────────────────
    # Each record: (sensor_id, temperature, event_timestamp_ms)
    # Timestamps are in milliseconds since epoch.
    # Notice: records are OUT OF ORDER (t=3000 arrives before t=2000).
    # This simulates real-world network delays.
    #
    # Timeline of what actually happened (event time order):
    #   t=1000ms: sensor-A1 reads 45.2
    #   t=2000ms: sensor-A1 reads 55.3  ← arrives LATE (after t=3000)
    #   t=3000ms: sensor-A1 reads 62.1
    #   t=4000ms: sensor-A1 reads 71.4
    #   t=5000ms: sensor-A1 reads 48.9
    #
    # But Flink RECEIVES them in this order:
    #   t=1000, t=3000, t=2000(late!), t=4000, t=5000

    readings = env.from_collection(
        collection=[
            ("sensor-A1", 45.2, 1000),   # t=1s — arrives on time
            ("sensor-A1", 62.1, 3000),   # t=3s — arrives on time
            ("sensor-A1", 55.3, 2000),   # t=2s — arrives LATE (out of order)
            ("sensor-A1", 71.4, 4000),   # t=4s — arrives on time
            ("sensor-A1", 48.9, 5000),   # t=5s — arrives on time
            ("sensor-B2", 82.7, 1500),   # t=1.5s
            ("sensor-B2", 79.4, 2500),   # t=2.5s
            ("sensor-B2", 91.0, 3500),   # t=3.5s
            ("sensor-B2", 68.3, 4500),   # t=4.5s
        ],
        type_info=Types.ROW([Types.STRING(), Types.DOUBLE(), Types.LONG()])
    )

    # ══════════════════════════════════════════════════════════════
    # STEP 1: Assign timestamps and watermarks
    # ══════════════════════════════════════════════════════════════
    # Before using event time windows, you must tell Flink:
    # 1. WHERE in each record the event timestamp lives
    # 2. HOW MUCH out-of-orderness to tolerate
    #
    # WatermarkStrategy has two parts:
    #   a) Watermark generator: decides when/how to advance watermark
    #   b) Timestamp assigner: extracts timestamp from each record
    #
    # for_bounded_out_of_orderness(Duration.of_seconds(2)):
    #   Watermark = max_timestamp_seen - 2000ms
    #   Tells Flink: "events can arrive up to 2 seconds late"
    #   Window fires when watermark passes the window end time
    #
    # with_timestamp_assigner:
    #   Lambda that extracts the timestamp from each record
    #   record[2] = the third field = our event_timestamp_ms
    #   record_timestamp = previously assigned timestamp (ignored here)

    class SensorTimestampAssigner(TimestampAssigner):
        def extract_timestamp(self, value, record_timestamp):
            # value = the record (sensor_id, temp, timestamp_ms)
            # return the event timestamp in milliseconds
            return value[2]    # field index 2 = our timestamp

    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(2))
        .with_timestamp_assigner(SensorTimestampAssigner())
    )

    # Apply watermark strategy to the stream
    # From this point forward Flink tracks event time using our timestamps
    timestamped_stream = readings.assign_timestamps_and_watermarks(
        watermark_strategy
    )

    # ══════════════════════════════════════════════════════════════
    # STEP 2: Event time tumbling window
    # ══════════════════════════════════════════════════════════════
    # TumblingEventTimeWindows.of(Time.seconds(3)):
    #   Window 1: [0ms   – 3000ms)  covers t=0s to t=2.999s
    #   Window 2: [3000ms – 6000ms) covers t=3s to t=5.999s
    #
    # CRITICAL difference from processing time:
    #   Window closes when WATERMARK passes the window end time
    #   NOT when the server clock reaches that time
    #
    # With bounded_out_of_orderness of 2 seconds:
    #   Window 1 [0-3s] closes when watermark reaches 3000ms
    #   Watermark reaches 3000ms when we see event with t=5000ms
    #   (5000 - 2000 lag = 3000)
    #   So window 1 includes the late t=2000ms event ✅

    print("--- Event Time Tumbling Window (3 seconds) ---")
    print("--- Out-of-orderness tolerance: 2 seconds ---")

    event_time_stream = (
        timestamped_stream
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.seconds(3)))
        .reduce(
            # sum temperatures within each event time window
            lambda a, b: Row(a[0], a[1] + b[1], max(a[2], b[2]))
        )
    )

    event_time_stream.map(
        lambda r: f"EVENT_TIME_WINDOW | {r[0]} | sum={round(r[1],2)}",
        output_type=Types.STRING()
    ).print()

    # ══════════════════════════════════════════════════════════════
    # WHAT HAPPENS WITH THE OUT-OF-ORDER RECORD
    # ══════════════════════════════════════════════════════════════
    # Record (sensor-A1, 55.3, t=2000ms) arrives OUT OF ORDER
    # (after t=3000ms was already seen).
    #
    # Without watermarks (processing time):
    #   This record would go into whatever processing time window
    #   is currently active — WRONG window.
    #
    # With event time + 2s out-of-orderness:
    #   Watermark when t=3000 arrives: 3000 - 2000 = 1000ms
    #   Window [0-3s] has NOT fired yet (watermark=1000 < window_end=3000)
    #   Late record (t=2000) arrives: 2000 > watermark(1000) → accepted ✅
    #   Window [0-3s] includes records: t=1000, t=2000, t=3000 → CORRECT
    #
    # If out-of-orderness was 0 seconds (no tolerance):
    #   Watermark when t=3000 arrives: 3000 - 0 = 3000ms
    #   Window [0-3s] fires immediately (watermark=3000 = window_end)
    #   Late record (t=2000) arrives: 2000 < watermark(3000) → LATE, DROPPED ❌

    env.execute("07 — Watermarks & Event Time")


if __name__ == "__main__":
    main()