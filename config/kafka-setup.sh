#!/bin/bash
# kafka-setup.sh
#
# Create Kafka topics for the db-course crowd packet system.
# Usage: ./kafka-setup.sh [bootstrap-server]
#   Default bootstrap-server: localhost:9092
#
# Topics:
#   track-raw   (16 partitions, RF=1) — Raw track events from Flume
#   track-clean ( 8 partitions, RF=1) — Cleaned/enriched events from Flink

set -euo pipefail

BOOTSTRAP_SERVER="${1:-localhost:9092}"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_TOPICS="${KAFKA_HOME}/bin/kafka-topics.sh"

if [ ! -x "${KAFKA_TOPICS}" ]; then
  # Fall back to PATH
  KAFKA_TOPICS="kafka-topics.sh"
fi

echo "============================================"
echo " Creating Kafka Topics"
echo " Bootstrap server : ${BOOTSTRAP_SERVER}"
echo " Kafka home       : ${KAFKA_HOME}"
echo "============================================"

# ------------------------------------------------------------------
# 1. track-raw — Raw track events ingested by Flume
#    16 partitions for high-throughput write from Flume
#    Replication factor 1 (single-broker dev environment)
# ------------------------------------------------------------------
echo ""
echo "[1/2] Creating topic: track-raw"
${KAFKA_TOPICS} --create \
  --topic track-raw \
  --partitions 16 \
  --replication-factor 1 \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config retention.bytes=107374182400 \
  --config compression.type=producer \
  2>&1 || echo "  (topic may already exist)"

# ------------------------------------------------------------------
# 2. track-clean — Cleaned/enriched events produced by Flink ETL
#    8 partitions, lower throughput than raw
#    Replication factor 1
# ------------------------------------------------------------------
echo ""
echo "[2/2] Creating topic: track-clean"
${KAFKA_TOPICS} --create \
  --topic track-clean \
  --partitions 8 \
  --replication-factor 1 \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --config cleanup.policy=delete \
  --config retention.ms=259200000 \
  --config retention.bytes=53687091200 \
  --config compression.type=snappy \
  2>&1 || echo "  (topic may already exist)"

# ------------------------------------------------------------------
# Verify
# ------------------------------------------------------------------
echo ""
echo "============================================"
echo " Verifying topics"
echo "============================================"
${KAFKA_TOPICS} --list --bootstrap-server "${BOOTSTRAP_SERVER}"

echo ""
echo "Topic details:"
${KAFKA_TOPICS} --describe \
  --topic track-raw \
  --bootstrap-server "${BOOTSTRAP_SERVER}"

${KAFKA_TOPICS} --describe \
  --topic track-clean \
  --bootstrap-server "${BOOTSTRAP_SERVER}"

echo ""
echo "Kafka topic setup complete."
