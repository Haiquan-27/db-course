#!/bin/bash
# shellcheck disable=SC1091
source ./.env
set -e
export PATH=/home/admin1/node-v20/bin:$PATH

DT=$(date +%F)
cd /opt/db-course/data-generator

# Generate track events directly into Kafka topic track-raw (no Flume needed).
# QPS is overridden so the demo profile completes in ~1 minute instead of ~96.
echo "=== Generating track events -> Kafka track-raw ==="
node master-coordinator.js \
  --profile demo --start-date "$DT" \
  --mode kafka --kafka-brokers n2:9092 --kafka-topic track-raw \
  --api-base http://n1:8080 \
  --qps 500 --mysql-host n1 --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD" --no-mysql
echo "Data generator completed (exit=$?)"
