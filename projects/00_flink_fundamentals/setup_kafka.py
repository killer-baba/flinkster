"""
Kafka Setup — 00_flink_fundamentals Steps 08-12
------------------------------------------------
Run this once after docker-compose up to create required topics.
Run again after docker-compose down (topics are wiped on full restart).
"""

import subprocess
import sys

KAFKA_CONTAINER = "kafka"
KAFKA_BOOTSTRAP = "kafka:29092"

TOPICS = [
    {"name": "flink-fundamentals-input",  "partitions": 4},
    {"name": "flink-fundamentals-output", "partitions": 4},
    {"name": "flink-fundamentals-alerts", "partitions": 4},
]


def run(cmd):
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result.returncode, result.stdout + result.stderr


def main():
    print("=" * 55)
    print("  00_flink_fundamentals — Kafka Setup (Steps 08-12)")
    print("=" * 55)

    print("\n[1/2] Checking Kafka is running...")
    code, out = run(["docker", "exec", KAFKA_CONTAINER,
                     "kafka-topics", "--bootstrap-server", KAFKA_BOOTSTRAP, "--list"])
    if code != 0:
        print("  ✗ Kafka not reachable. Is the cluster running?")
        print("  Run: docker-compose up -d")
        sys.exit(1)
    print("  ✓ Kafka is up\n")

    print("[2/2] Creating topics...")
    for topic in TOPICS:
        code, out = run([
            "docker", "exec", KAFKA_CONTAINER,
            "kafka-topics",
            "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--create", "--if-not-exists",
            "--topic", topic["name"],
            "--partitions", str(topic["partitions"]),
            "--replication-factor", "1",
        ])
        if code == 0:
            print(f"  ✓ {topic['name']} ({topic['partitions']} partitions)")
        else:
            print(f"  ✗ Failed: {out}")
            sys.exit(1)

    print("\n  Topics in cluster:")
    _, out = run(["docker", "exec", KAFKA_CONTAINER,
                  "kafka-topics", "--bootstrap-server", KAFKA_BOOTSTRAP, "--list"])
    for line in out.strip().splitlines():
        print(f"    - {line}")

    print("\n✅ Setup complete!")
    print("\nNext steps:")
    print("  1. Rebuild Docker image:")
    print("     docker-compose up -d --build")
    print("  2. Submit Flink job:")
    print("     docker exec jobmanager flink run --python /opt/flink/jobs/00_flink_fundamentals/08_kafka_source/job.py")
    print("  3. Produce test messages:")
    print("     python 08_kafka_source/producer.py")


if __name__ == "__main__":
    main()