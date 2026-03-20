# 01 — Sensor Alert Pipeline

A real-time sensor temperature monitoring pipeline built with Apache Flink and Apache Kafka, running fully inside a Docker cluster.

## Pipeline Flow

```
[sensor_producer.py]
        │
        ▼
[Kafka: sensor-readings]  ← 4 partitions
        │
        ▼
[Flink Job — inside Docker cluster]
  filter temp > 65°C
  enrich with severity level
        │
        ▼
[Kafka: temp-alerts]  ← enriched alert events
```

## Severity Levels

| Temperature | Severity |
|---|---|
| 66°C – 80°C | `WARNING` |
| 81°C – 100°C | `CRITICAL` |
| > 100°C | `EMERGENCY` |

## Directory Structure

```
01_sensor_pipeline/
├── .venv/                          # Python venv (Python 3.11, not committed to git)
├── setup_kafka.py                  # Run once to create Kafka topics
├── requirements.txt                # Combined dependencies for all components
├── producer/
│   └── sensor_producer.py          # Publishes fake sensor readings to Kafka
├── flink_job/
│   ├── sensor_job_table.py         # Flink job — Table API / SQL approach
│   └── sensor_job_datastream.py    # Flink job — DataStream API approach
└── data/
    └── sample_events.json          # Sample input events for reference
```

## Prerequisites

- Docker cluster running — see `docker-cluster/` at repo root
- Python 3.11 installed locally (for the producer only)

---

## Setup

### 1. Start the Docker cluster

From the repo root:

```powershell
cd path/to/Flink_Docker_Setup
docker-compose up -d
```

Verify at **http://localhost:8081** — should show 2 TaskManagers, 4 task slots.

### 2. Set up Python environment (for producer)

```powershell
cd projects/01_sensor_pipeline

& "C:\Users\...\Python311\python.exe" -m venv .venv
& ".venv\Scripts\python.exe" -m pip install --upgrade pip setuptools==65.5.0 wheel
& ".venv\Scripts\python.exe" -m pip install -r requirements.txt
```

### 3. Create Kafka topics

```powershell
python setup_kafka.py
```

Output should confirm:
```
✓ sensor-readings (4 partitions)
✓ temp-alerts (4 partitions)
```

> Run this again any time you do a full `docker-compose down` and restart.

---

## Running the Pipeline

### Step 1 — Submit the Flink job to the cluster

**Table API (SQL-based):**
```powershell
docker exec jobmanager flink run --python /opt/flink/jobs/01_sensor_pipeline/sensor_job_table.py
```

**DataStream API:**
```powershell
docker exec jobmanager flink run --python /opt/flink/jobs/01_sensor_pipeline/sensor_job_datastream.py
```

Verify the job is running at **http://localhost:8081** → Running Jobs.

### Step 2 — Start the producer

Open a new terminal:

```powershell
cd projects/01_sensor_pipeline
& ".venv\Scripts\python.exe" producer/sensor_producer.py
```

You will see output like:
```
[2026-03-20T14:51:19+00:00] sensor-A1 →  26.27°C
[2026-03-20T14:51:19+00:00] sensor-B2 →  72.85°C 🔥 SPIKE
[2026-03-20T14:51:19+00:00] sensor-C3 →  33.10°C
[2026-03-20T14:51:19+00:00] sensor-D4 → 105.50°C 🔥 SPIKE
```

---

## Viewing Output

### Kafka UI (Recommended)
Go to **http://localhost:8080** → Topics → `temp-alerts` → Messages tab.

You will see enriched alert events like:
```json
{
  "sensor_id": "sensor-B2",
  "temperature": 72.85,
  "unit": "celsius",
  "location": "zone-B2",
  "severity": "WARNING",
  "original_ts": "2026-03-20T14:51:19+00:00",
  "alert_msg": "[WARNING] sensor-B2 reported 72.85°C at zone-B2"
}
```

Only readings above 65°C appear here — everything else is filtered out by Flink.

### Kafka Console (Terminal)
```powershell
docker exec -it kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic temp-alerts --from-beginning
```

### Flink Web UI
Go to **http://localhost:8081** → click the running job → see live records read/written per second.

---

## Standard Workflow (After First Setup)

```
1. docker-compose up -d          ← start cluster
2. python setup_kafka.py         ← recreate topics (only needed after docker-compose down)
3. docker exec jobmanager flink run --python /opt/flink/jobs/01_sensor_pipeline/sensor_job_table.py
4. python producer/sensor_producer.py
```

---

## DataStream vs Table API

| | DataStream API | Table API |
|---|---|---|
| Style | Imperative (Python functions) | Declarative (SQL) |
| Control | Full control over every step | Flink optimizes the execution plan |
| Best for | Complex stateful logic, custom operators | ETL, filtering, aggregations |
| Code length | More verbose | More concise |

Both produce identical output for this pipeline.

---

## Stopping

```powershell
# Stop producer — Ctrl+C in producer terminal

# Cancel Flink job (from Flink UI or CLI)
docker exec jobmanager flink list
docker exec jobmanager flink cancel <job-id>

# Stop cluster
docker-compose stop      # keeps data
docker-compose down      # full wipe (topics will need to be recreated)
```