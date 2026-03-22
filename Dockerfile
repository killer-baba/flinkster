# Custom Flink image with Python 3.11 + PyFlink + Kafka connector
FROM apache/flink:1.19.0-scala_2.12-java11

# ── Install Python 3.11 ────────────────────────────────────────────
RUN apt-get update && apt-get install -y \
    python3.11 \
    python3.11-dev \
    python3-pip \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Set python3.11 as default python
RUN update-alternatives --install /usr/bin/python python /usr/bin/python3.11 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.11 1

# ── Install PyFlink ────────────────────────────────────────────────
RUN pip install apache-flink==1.19.0 setuptools==65.5.0

# ── Download Kafka SQL connector JAR ──────────────────────────────
RUN curl -L -o /opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar

# ── Copy Flink jobs into the image ────────────────────────────────
COPY projects/00_flink_fundamentals/ /opt/flink/jobs/00_flink_fundamentals/
COPY projects/01_sensor_pipeline/flink_job/ /opt/flink/jobs/01_sensor_pipeline/

# Set PYFLINK_PYTHON so Flink workers use the correct Python
ENV PYFLINK_PYTHON=/usr/bin/python3.1