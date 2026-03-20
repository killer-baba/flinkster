"""
Flink Sensor Pipeline — Table API
-----------------------------------
Runs INSIDE the Flink cluster (submitted via JobManager container).
No local Python/JAR issues — everything is baked into the Docker image.

Input  topic : sensor-readings
Output topic : temp-alerts

Severity levels:
  WARNING   → 66°C – 80°C
  CRITICAL  → 81°C – 100°C
  EMERGENCY → > 100°C
"""

from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA_BROKER    = "kafka:29092"
INPUT_TOPIC     = "sensor-readings"
OUTPUT_TOPIC    = "temp-alerts"
ALERT_THRESHOLD = 65.0


def main():
    # ── 1. Environment ────────────────────────────────────────────────
    env_settings = EnvironmentSettings.in_streaming_mode()
    table_env    = TableEnvironment.create(env_settings)
    table_env.get_config().set("parallelism.default", "4")

    # ── 2. Kafka Source Table ─────────────────────────────────────────
    table_env.execute_sql(f"""
        CREATE TABLE sensor_readings (
            sensor_id   STRING,
            temperature DOUBLE,
            unit        STRING,
            location    STRING,
            `timestamp` STRING
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{INPUT_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id'          = 'flink-table-group',
            'scan.startup.mode'            = 'latest-offset',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true'
        )
    """)

    # ── 3. Kafka Sink Table ───────────────────────────────────────────
    table_env.execute_sql(f"""
        CREATE TABLE temp_alerts (
            sensor_id   STRING,
            temperature DOUBLE,
            unit        STRING,
            location    STRING,
            severity    STRING,
            original_ts STRING,
            alert_msg   STRING
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{OUTPUT_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'format'                       = 'json'
        )
    """)

    # ── 4. Filter + Enrich with SQL ───────────────────────────────────
    table_env.execute_sql(f"""
        INSERT INTO temp_alerts
        SELECT
            sensor_id,
            temperature,
            unit,
            location,
            CASE
                WHEN temperature > 100 THEN 'EMERGENCY'
                WHEN temperature > 80  THEN 'CRITICAL'
                ELSE                        'WARNING'
            END AS severity,
            `timestamp` AS original_ts,
            CONCAT(
                '[',
                CASE
                    WHEN temperature > 100 THEN 'EMERGENCY'
                    WHEN temperature > 80  THEN 'CRITICAL'
                    ELSE                        'WARNING'
                END,
                '] ',
                sensor_id,
                ' reported ',
                CAST(temperature AS STRING),
                '\u00b0C at ',
                location
            ) AS alert_msg
        FROM sensor_readings
        WHERE temperature > {ALERT_THRESHOLD}
    """)

    print("Sensor alert pipeline running...")


if __name__ == "__main__":
    main()