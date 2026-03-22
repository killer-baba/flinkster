# 00 — Flink Fundamentals

A guided, step-by-step learning project for understanding Apache Flink from the ground up. Each step covers one concept — written, explained, and run before moving to the next.

> **Goal:** Deep understanding of how Flink works internally, not just how to use it.

---

## How This Project Works

- Each step lives in its own folder (`01_environment/`, `02_datastream/` etc.)
- Every folder has a single `job.py` — the smallest possible working example of that concept
- Steps 01–07 run **locally** (no Docker needed) — fast feedback for learning
- Steps 08–12 run **inside the Docker cluster** — when we introduce Kafka

---

## Roadmap

| Step | Concept | Run Where | Status |
|---|---|---|---|
| 01 | Execution Environment | Local | ✅ Done |
| 02 | DataStream Basics | Local | 🔲 |
| 03 | Transformations — map, filter, flatMap | Local | 🔲 |
| 04 | KeyBy — partitioning | Local | 🔲 |
| 05 | Windows — tumbling, sliding, session | Local | 🔲 |
| 06 | Aggregations inside windows | Local | 🔲 |
| 07 | Watermarks & Event Time | Local | 🔲 |
| 08 | Kafka Source | Docker | 🔲 |
| 09 | Kafka Sink | Docker | 🔲 |
| 10 | Stateful Operations — ValueState, ListState | Docker | 🔲 |
| 11 | Side Outputs — splitting streams | Docker | 🔲 |
| 12 | Full Pipeline — everything together | Docker | 🔲 |

---

## Directory Structure

```
00_flink_fundamentals/
├── .venv/                      # Local Python venv (not committed)
├── requirements.txt            # PyFlink dependency
├── README.md                   # You are here
├── 01_environment/
│   └── job.py
├── 02_datastream/
│   └── job.py
├── 03_transformations/
│   └── job.py
├── 04_keyby/
│   └── job.py
├── 05_windows/
│   └── job.py
├── 06_aggregations/
│   └── job.py
├── 07_watermarks/
│   └── job.py
├── 08_kafka_source/
│   └── job.py
├── 09_kafka_sink/
│   └── job.py
├── 10_stateful/
│   └── job.py
├── 11_side_outputs/
│   └── job.py
└── 12_full_pipeline/
    └── job.py
```

---

## Local Setup (Steps 01–07)

Steps 01–07 run directly on your machine — no Docker needed.

### 1. Create the virtual environment

```powershell
cd "c:\Users\KillerBaba\OneDrive\Documents\VS Code\flinkster\projects\00_flink_fundamentals"

& "C:\Users\KillerBaba\AppData\Local\Programs\Python\Python311\python.exe" -m venv .venv
```

### 2. Activate the venv

```powershell
# Windows PowerShell — run this every time you open a new terminal
.venv\Scripts\Activate.ps1
```

> If you get a script execution error run this first (once):
> ```powershell
> Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
> ```

### 3. Install dependencies

```powershell
pip install --upgrade pip setuptools==65.5.0 wheel
pip install -r requirements.txt
```

### 4. Set PYFLINK_PYTHON (once per terminal session)

```powershell
$env:PYFLINK_PYTHON = "c:\Users\KillerBaba\OneDrive\Documents\VS Code\flinkster\projects\00_flink_fundamentals\.venv\Scripts\python.exe"
```

### 5. Run a step

```powershell
python 01_environment/job.py
```

---

## Docker Setup (Steps 08–12)

From Step 08 onwards jobs run inside the cluster.

### 1. Start the cluster

```powershell
cd "c:\Users\KillerBaba\OneDrive\Documents\VS Code\flinkster"
docker-compose up -d
```

### 2. Rebuild after adding new job files

```powershell
docker-compose up -d --build
```

### 3. Submit a job

```powershell
docker exec jobmanager flink run --python /opt/flink/jobs/00_flink_fundamentals/<step>/job.py
```

### 4. Create Kafka topics (Step 08 onwards)

```powershell
python setup_kafka.py
```

---

## Requirements

```
apache-flink==1.19.0
setuptools==65.5.0
```

---

## Key Concepts Cheatsheet

| Concept | One Line Summary |
|---|---|
| Execution Environment | Entry point — builds the job DAG, triggers execution |
| DataStream | Unbounded sequence of records flowing through operators |
| Transformation | Operation on a stream — produces a new stream |
| KeyBy | Partitions stream by key — same key always goes to same operator |
| Window | Groups infinite stream into finite buckets for aggregation |
| Watermark | Flink's way of tracking event time progress |
| State | Data an operator remembers across events |
| Side Output | Secondary stream emitted alongside the main stream |

---

## Notes

- Steps 01–07 use `from_collection()` as the source — a static list pretending to be a stream
- `env.execute()` is always the last line — nothing runs until this is called
- Parallelism is set to `1` for all local steps — easier to reason about output order
- From Step 08 parallelism increases to match Kafka partitions