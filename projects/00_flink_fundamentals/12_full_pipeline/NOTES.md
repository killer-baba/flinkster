# Step 12 — Full Pipeline

## What This Step Is

This is the capstone — every concept from Steps 01-11 combined into one production-inspired pipeline. There are no new concepts here. The goal is to see how everything connects and reinforces each other.

---

## Complete Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    FULL PIPELINE — Step 12                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  [Kafka: flink-fundamentals-input]                               │
│         │                                                        │
│         ▼                                                        │
│  Stage 1: KafkaSource                                            │
│    Read raw JSON strings from Kafka                              │
│         │                                                        │
│         ▼                                                        │
│  Stage 2: flatMap — Parse + Validate                             │
│    JSON → structured Row                                         │
│    Drop malformed records silently                               │
│    Validate temperature in realistic range                       │
│         │                                                        │
│         ▼                                                        │
│  Stage 3: map — Enrich                                           │
│    Add severity level to each record                             │
│         │                                                        │
│         ▼                                                        │
│  Stage 4: keyBy(sensor_id)                                       │
│    All records for same sensor → same subtask                    │
│    Network shuffle happens here                                  │
│         │                                                        │
│         ▼                                                        │
│  Stage 5: KeyedProcessFunction — SensorMonitor                   │
│    Per-sensor state:                                             │
│      ListState: last 5 readings for baseline                     │
│      ValueState: total alert count                               │
│      ValueState: last timer timestamp                            │
│    Logic:                                                        │
│      Calculate deviation from baseline                           │
│      Detect spikes (deviation > 15°C)                            │
│      Count alerts per sensor                                     │
│      Timer: emit SILENT alert if no reading for 15s             │
│         │                                                        │
│         ▼                                                        │
│  Stage 6: Split streams (side output pattern)                    │
│    ├── normal_stream → filter(severity == NORMAL)               │
│    └── alert_stream  → filter(severity != NORMAL)               │
│         │                                                        │
│         ▼                                                        │
│  Stage 7: Window aggregation                                     │
│    count_window(5) per sensor                                    │
│    reduce: sum of 5 readings                                     │
│    map: compute avg, emit as WINDOW_SUMMARY                      │
│         │                                                        │
│  Stage 8: KafkaSink                                              │
│    normal + window → [flink-fundamentals-output]                 │
│    alerts          → [flink-fundamentals-alerts]                 │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Every Concept Used

| Step | Concept | Where in Pipeline |
|---|---|---|
| 08 | KafkaSource | Stage 1 |
| 03 | flatMap — parse + validate | Stage 2 |
| 03 | map — enrich | Stage 3 |
| 04 | keyBy | Stage 4 |
| 10 | KeyedProcessFunction + state | Stage 5 |
| 10 | ListState, ValueState | Stage 5 |
| 10 | Timers | Stage 5 |
| 11 | Stream splitting (side output pattern) | Stage 6 |
| 05 | count_window | Stage 7 |
| 05 | reduce inside window | Stage 7 |
| 09 | KafkaSink | Stage 8 |

---

## Sample Output Records

**Normal reading:**
```json
{
  "sensor_id": "sensor-A1",
  "temperature": 45.2,
  "location": "zone-A1",
  "severity": "NORMAL",
  "baseline": 43.8,
  "deviation": 1.4,
  "is_spike": false
}
```

**Alert:**
```json
{
  "sensor_id": "sensor-B2",
  "temperature": 82.7,
  "location": "zone-B2",
  "severity": "CRITICAL",
  "baseline": 45.1,
  "deviation": 37.6,
  "is_spike": true,
  "alert_count": 3
}
```

**Window summary (every 5 records per sensor):**
```json
{
  "sensor_id": "sensor-A1",
  "window_sum_5": 218.4,
  "window_avg_5": 43.68,
  "type": "WINDOW_SUMMARY"
}
```

**Silent timer alert:**
```json
{
  "sensor_id": "sensor-C3",
  "severity": "SILENT",
  "message": "No reading for 15s. Last temp: 23.1"
}
```

---

## Running This Step

```powershell
# Rebuild image
cd "c:\Users\KillerBaba\OneDrive\Documents\VS Code\flinkster"
docker-compose up -d --build

# Submit job
docker exec jobmanager flink run --python /opt/flink/jobs/00_flink_fundamentals/12_full_pipeline/job.py

# Start producer
cd projects/00_flink_fundamentals
python 08_kafka_source/producer.py

# Watch output
docker logs taskmanager-1 -f
```

---

## What to Observe

**In Flink UI (http://localhost:8081):**
- Job graph shows all 8 stages as connected operators
- Parallelism=4 with 4 subtasks per operator
- Records in/out per second per operator
- Backpressure indicators (should be green)

**In Kafka UI (http://localhost:8080):**
- `flink-fundamentals-output` receiving normal readings + window summaries
- `flink-fundamentals-alerts` receiving only severity > NORMAL
- Consumer group `flink-full-pipeline-group` showing lag per partition

---

## Congratulations

You have completed all 12 steps of `00_flink_fundamentals`:

```
✅ Step 01 — Execution Environment
✅ Step 02 — DataStream Basics
✅ Step 03 — Transformations
✅ Step 04 — KeyBy
✅ Step 05 — Windows
✅ Step 06 — Aggregations
✅ Step 07 — Watermarks & Event Time
✅ Step 08 — Kafka Source
✅ Step 09 — Kafka Sink
✅ Step 10 — Stateful Operations
✅ Step 11 — Side Outputs
✅ Step 12 — Full Pipeline
```

You now understand Flink from first principles — not just how to use it, but why it works the way it does. Every interview question about Flink connects back to something you've seen working in code.