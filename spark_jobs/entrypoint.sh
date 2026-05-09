#!/bin/bash
# =============================================================================
# Spark Streaming Entrypoint
# =============================================================================
# This script detects a fresh Kafka cluster by checking the committed offset
# marker file. If the marker is missing (fresh Kafka after down -v), it wipes
# the stale checkpoints so Spark starts clean.
# =============================================================================

set -e

CHECKPOINT_DIR="/opt/data/checkpoints"
KAFKA_MARKER="${CHECKPOINT_DIR}/.kafka_cluster_id"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"

echo "==> Checking Kafka cluster identity..."

# Wait for Kafka to be reachable first
for i in $(seq 1 30); do
    if kafka-topics.sh --bootstrap-server "${KAFKA_BOOTSTRAP}" --list > /dev/null 2>&1; then
        echo "==> Kafka is reachable."
        break
    fi
    echo "==> Waiting for Kafka... attempt $i/30"
    sleep 5
done

# Get current Kafka cluster ID
CURRENT_ID=$(kafka-cluster.sh cluster-id --bootstrap-server "${KAFKA_BOOTSTRAP}" 2>/dev/null | grep "Cluster ID:" | awk '{print $3}' || echo "unknown")
echo "==> Current Kafka cluster ID: ${CURRENT_ID}"

if [ -f "${KAFKA_MARKER}" ]; then
    STORED_ID=$(cat "${KAFKA_MARKER}")
    echo "==> Stored Kafka cluster ID: ${STORED_ID}"
    if [ "${CURRENT_ID}" != "${STORED_ID}" ]; then
        echo "==> ⚠️  Kafka cluster ID changed! Clearing stale checkpoints..."
        rm -rf "${CHECKPOINT_DIR}"
        echo "==> ✅ Checkpoints cleared."
    else
        echo "==> ✅ Kafka cluster ID matches. Keeping existing checkpoints."
    fi
else
    echo "==> No stored cluster ID found (fresh start). Clearing any leftover checkpoints..."
    rm -rf "${CHECKPOINT_DIR}"
fi

# Store the current cluster ID
mkdir -p "${CHECKPOINT_DIR}"
echo "${CURRENT_ID}" > "${KAFKA_MARKER}"
echo "==> Cluster ID stored."

echo "==> Starting Spark Streaming job..."
exec spark-submit \
    --master "spark://spark-master:7077" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1" \
    --jars "/opt/bitnami/spark/jars/postgresql-42.7.3.jar" \
    --conf "spark.sql.streaming.checkpointLocation=/opt/data/checkpoints" \
    /opt/spark_jobs/fraud_detection_stream.py
