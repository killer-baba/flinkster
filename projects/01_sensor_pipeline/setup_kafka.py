#!/usr/bin/env python3
"""
Project Setup Script — 01_sensor_pipeline
------------------------------------------
Run this ONCE before starting the pipeline for the first time,
or after a full cluster restart (docker-compose down).

What it does:
  - Creates required Kafka topics with correct partition counts
  - Verifies topics are ready
"""

import subprocess
import sys
import time

TOPICS = [
    {"name": "sensor-readings", "partitions": 4},
    {"name": "temp-alerts",     "partitions": 4},
]

KAFKA_CONTAINER      = "kafka"
KAFKA_BOOTSTRAP      = "kafka:29092"
REPLICATION_FACTOR   = 1


def run(cmd: list[str]) -> tuple[int, str]:
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result.returncode, result.stdout + result.stderr


def create_topics():
    print("=" * 50)
    print("  01_sensor_pipeline — Kafka Setup")
    print("=" * 50)

    # Check Kafka is reachable
    print("\n[1/2] Checking Kafka is running...")
    code, out = run(["docker", "exec", KAFKA_CONTAINER,
                     "kafka-topics", "--bootstrap-server", KAFKA_BOOTSTRAP, "--list"])
    if code != 0:
        print(f"  ✗ Kafka not reachable. Is the cluster running?\n  Run: docker-compose up -d\n")
        sys.exit(1)
    print("  ✓ Kafka is up\n")

    # Create topics
    print("[2/2] Creating topics...")
    for topic in TOPICS:
        code, out = run([
            "docker", "exec", KAFKA_CONTAINER,
            "kafka-topics",
            "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--create",
            "--if-not-exists",
            "--topic", topic["name"],
            "--partitions", str(topic["partitions"]),
            "--replication-factor", str(REPLICATION_FACTOR),
        ])
        if code == 0:
            print(f"  ✓ {topic['name']} ({topic['partitions']} partitions)")
        else:
            print(f"  ✗ Failed to create {topic['name']}: {out}")
            sys.exit(1)

    # Verify
    print("\n  Topics in cluster:")
    _, out = run(["docker", "exec", KAFKA_CONTAINER,
                  "kafka-topics", "--bootstrap-server", KAFKA_BOOTSTRAP, "--list"])
    for line in out.strip().splitlines():
        print(f"    - {line}")

    print("\n✅ Setup complete! You can now submit the Flink job and start the producer.")
    print("\n  Submit job  : docker exec jobmanager flink run --python /opt/flink/jobs/01_sensor_pipeline/sensor_job_table.py")
    print("  Run producer: python producer/sensor_producer.py\n")


if __name__ == "__main__":
    create_topics()