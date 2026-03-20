"""
Sensor Producer
---------------
Generates fake sensor temperature readings and publishes them to Kafka.

Topic  : sensor-readings
Format : JSON
Rate   : 1 message per second per sensor (configurable)
"""

import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# ──────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
TOPIC        = "sensor-readings"
SENSORS      = ["sensor-A1", "sensor-B2", "sensor-C3", "sensor-D4"]
INTERVAL_SEC = 1.0   # seconds between messages per sensor

# Temperature ranges (°C)
NORMAL_RANGE  = (15.0, 65.0)
SPIKE_RANGE   = (66.0, 120.0)
SPIKE_CHANCE  = 0.15   # 15% chance of a spike per reading


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )


def generate_reading(sensor_id: str) -> dict:
    is_spike = random.random() < SPIKE_CHANCE
    temp_range = SPIKE_RANGE if is_spike else NORMAL_RANGE
    temperature = round(random.uniform(*temp_range), 2)

    return {
        "sensor_id"  : sensor_id,
        "temperature": temperature,
        "unit"       : "celsius",
        "location"   : f"zone-{sensor_id[-2:]}",
        "timestamp"  : datetime.now(timezone.utc).isoformat(),
    }


def main():
    print(f"Connecting to Kafka at {KAFKA_BROKER}...")
    producer = create_producer()
    print(f"Connected. Publishing to topic '{TOPIC}'. Press Ctrl+C to stop.\n")

    try:
        while True:
            for sensor_id in SENSORS:
                reading = generate_reading(sensor_id)
                producer.send(
                    TOPIC,
                    key=sensor_id,          # partition key — same sensor → same partition
                    value=reading,
                )
                temp_str = f"{reading['temperature']:6.2f}°C"
                flag = " 🔥 SPIKE" if reading["temperature"] > 65 else ""
                print(f"[{reading['timestamp']}] {sensor_id} → {temp_str}{flag}")

            producer.flush()
            time.sleep(INTERVAL_SEC)

    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()