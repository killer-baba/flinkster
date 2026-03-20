# Flink Docker Setup

A local Apache Flink + Apache Kafka development environment running fully in Docker. Designed for learning and experimenting with Flink at depth — multiple projects can be added under `projects/` sharing the same cluster.

---

## Stack

| Service | Image | Port |
|---|---|---|
| Apache Flink JobManager | `flink-custom:1.19.0` (custom build) | `8081` — Flink Web UI |
| Apache Flink TaskManager 1 | `flink-custom:1.19.0` | — |
| Apache Flink TaskManager 2 | `flink-custom:1.19.0` | — |
| Apache Kafka | `confluentinc/cp-kafka:7.6.0` | `9092` |
| Zookeeper | `confluentinc/cp-zookeeper:7.6.0` | — |
| Kafka UI | `provectuslabs/kafka-ui:latest` | `8080` — Kafka UI |

### What's baked into the custom Flink image
- Python 3.11
- PyFlink 1.19.0
- Flink SQL Kafka Connector JAR (`flink-sql-connector-kafka-3.2.0-1.19`)
- All project Flink jobs (copied into `/opt/flink/jobs/`)

### Cluster Capacity
- 2 TaskManagers × 2 slots each = **4 total task slots**
- Kafka topics support up to **4 partitions** to fully utilize all slots

---

## Repository Structure

```
Flink_Docker_Setup/
├── Dockerfile                          # Custom Flink image with Python + Kafka connector
├── docker-compose.yml                  # Full cluster definition
├── .gitignore
├── README.md                           # You are here
└── projects/
    └── 01_sensor_pipeline/             # Project 1
    └── 02_.../                         # Future projects
```

Each project under `projects/` is self-contained with its own:
- `.venv/` — Python virtual environment (not committed)
- `requirements.txt` — dependencies
- `setup_kafka.py` — creates required Kafka topics
- `flink_job/` — Flink job scripts (submitted to cluster)
- `producer/` — data producers

---

## Prerequisites

### 1. Windows 11 with WSL2

Open PowerShell as Administrator:

```powershell
wsl --install
```

Restart your computer. After restart complete the Ubuntu setup, then verify:

```powershell
wsl --status
# Expected: Default Version: 2
```

> **Note:** If you see a virtualization error, enable Intel VT-x / AMD-V in your BIOS before proceeding. On Lenovo laptops press F2 on startup → Configuration → Intel Virtualization Technology → Enabled → F10 to save.

### 2. Docker Desktop

Download from: **https://www.docker.com/products/docker-desktop/**

During installation keep **"Use WSL2 instead of Hyper-V"** checked. Restart when prompted.

Verify:

```powershell
docker --version
docker run hello-world
# Expected: Hello from Docker!
```

### 3. Python 3.11

Download from: **https://www.python.org/downloads/release/python-31110/**

Install the Windows 64-bit installer. During installation **uncheck "Add to PATH"** if you have another Python version as your system default.

---

## Installation

### 1. Clone the repository

```powershell
git clone https://github.com/your-username/your-repo-name.git
cd your-repo-name
```

### 2. Build and start the cluster

```powershell
docker-compose up -d --build
```

First run will take 5–10 minutes — it installs Python 3.11, PyFlink, and downloads the Kafka connector JAR inside the image.

Subsequent starts (no `--build`) are fast:

```powershell
docker-compose up -d
```

### 3. Verify the cluster is healthy

```powershell
docker ps
```

All 6 containers should show `Up` status.

Open **http://localhost:8081** — you should see:
- Available Task Slots: **4**
- Task Managers: **2**

---

## Daily Usage

### Start the cluster
```powershell
docker-compose up -d
```

### Stop the cluster (preserves data)
```powershell
docker-compose stop
```

### Full wipe (removes all data and topics)
```powershell
docker-compose down
```

> After `docker-compose down`, Kafka topics are lost. Run each project's `setup_kafka.py` before resubmitting jobs.

### View logs
```powershell
docker-compose logs -f jobmanager
docker-compose logs -f taskmanager-1
docker-compose logs -f kafka
```

### Restart a single service
```powershell
docker-compose restart taskmanager-1
```

---

## Submitting a Flink Job

Jobs run **inside the cluster** — not on your local machine:

```powershell
docker exec jobmanager flink run --python /opt/flink/jobs/<project>/<job_file>.py
```

List running jobs:
```powershell
docker exec jobmanager flink list
```

Cancel a job:
```powershell
docker exec jobmanager flink cancel <job-id>
```

---

## Adding a New Project

1. Create a folder under `projects/` following the existing structure
2. Add your Flink job scripts to `flink_job/` — they will be copied into the image at `/opt/flink/jobs/<project>/`
3. Rebuild the image so your new job files are included:
   ```powershell
   docker-compose up -d --build
   ```
4. Add a `setup_kafka.py` for your project's Kafka topics
5. Add a `requirements.txt` and set up a local `.venv` for any producers/consumers

---

## Web UIs

| UI | URL | Purpose |
|---|---|---|
| Flink Dashboard | http://localhost:8081 | Monitor jobs, task slots, throughput |
| Kafka UI | http://localhost:8080 | Browse topics, messages, consumer lag |

---

## Architecture

```
┌──────────────────────────────────────────────┐
│               Docker Network                  │
│                                              │
│  ┌─────────────┐     ┌───────────────────┐  │
│  │  Zookeeper  │────▶│   Kafka Broker    │  │
│  └─────────────┘     │   (port 9092)     │  │
│                      └───────────────────┘  │
│                              │               │
│                      ┌───────────────────┐  │
│                      │    Kafka UI        │  │
│                      │   (port 8080)      │  │
│                      └───────────────────┘  │
│                                              │
│  ┌──────────────────────────────────────┐   │
│  │         Flink JobManager             │   │
│  │           (port 8081)                │   │
│  └───────────────┬──────────────────────┘   │
│                  │                           │
│        ┌─────────┴──────────┐               │
│        ▼                    ▼               │
│  ┌───────────────┐  ┌───────────────┐       │
│  │TaskManager 1  │  │TaskManager 2  │       │
│  │  (2 slots)    │  │  (2 slots)    │       │
│  └───────────────┘  └───────────────┘       │
└──────────────────────────────────────────────┘
```

---

## Troubleshooting

**Flink UI shows 0 Task Managers**
```powershell
docker-compose restart taskmanager-1 taskmanager-2
```

**Kafka connection refused**
```powershell
docker-compose restart kafka
# Wait 15 seconds before retrying
```

**Port already in use (8081 or 8080)**

Change the left side of the port mapping in `docker-compose.yml`:
```yaml
ports:
  - "8082:8081"   # change left side only
```

**Job fails with `UnknownTopicOrPartitionException`**

Topics were wiped by `docker-compose down`. Run the project's setup script:
```powershell
cd projects/<project-name>
python setup_kafka.py
```

**Image changes not reflected after editing Dockerfile or job files**
```powershell
docker-compose up -d --build
```

---

## Projects

| # | Project | Description |
|---|---|---|
| 01 | [Sensor Alert Pipeline](projects/01_sensor_pipeline/) | Real-time temperature monitoring — filter and enrich sensor readings with severity levels |

---

## Resources

- [Apache Flink Documentation](https://flink.apache.org/docs/stable/)
- [PyFlink API](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/python/overview/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka UI GitHub](https://github.com/provectus/kafka-ui)