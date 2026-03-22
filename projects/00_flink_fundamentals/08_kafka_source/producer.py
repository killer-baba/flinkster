"""
Step 08 — Test Producer
------------------------
Sends sensor JSON messages to Kafka so we can see
them flowing through the Flink job.

Run this locally (uses localhost:9092).
The Flink job runs inside Docker (uses kafka:29092).
"""

import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC        = "flink-fundamentals-input"
SENSORS      = ["sensor-A1", "sensor-B2", "sensor-C3", "sensor-D4"]


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print(f"Sending to topic '{TOPIC}'. Press Ctrl+C to stop.\n")

    try:
        while True:
            for sensor_id in SENSORS:
                # 20% chance of high temperature spike
                is_spike = random.random() < 0.2
                temp = round(
                    random.uniform(66, 105) if is_spike
                    else random.uniform(15, 65), 2
                )
                event = {
                    "sensor_id"  : sensor_id,
                    "temperature": temp,
                    "location"   : f"zone-{sensor_id[-2:]}",
                    "timestamp"  : datetime.now(timezone.utc).isoformat(),
                }
                producer.send(TOPIC, key=sensor_id, value=event)
                flag = " 🔥" if temp > 65 else ""
                print(f"{sensor_id} → {temp}°C{flag}")

            producer.flush()
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()