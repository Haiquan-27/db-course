#!/bin/bash
# kafka-setup.sh
#
# Create Kafka topics for the db-course 用户行为分析平台.
# Usage: ./kafka-setup.sh [bootstrap-server]
#   Default bootstrap-server: localhost:9092
#
# Topics:
#   track-raw   (16 partitions, RF=1) — 回放器落盘、Flume 采集上来的原始埋点
#   track-clean ( 8 partitions, RF=1) — Flink 清洗 + HBase id-mapping 富化后的事件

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
# 1. track-raw — 回放器写日志文件 → Flume TAILDIR 采集 → 这里
#    16 分区对应 Flink 并行度 16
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
# 2. track-clean — Flink 清洗 + HBase 维表盖章后的事件（给下游消费者/演示用）
#    注意：Parquet 落 ODS 是 Flink 作业里另一路 sink 直接写的，**不经过这个 topic**。
#    8 分区：下游只有一个 Flink 作业，吞吐低于 raw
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
