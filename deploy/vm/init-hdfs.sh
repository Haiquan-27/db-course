#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
HDFS_URI="${HDFS_URI:-hdfs://n1:9000}"

echo "== creating HDFS dirs =="
hdfs dfs -mkdir -p "$HDFS_URI/warehouse/ods"
hdfs dfs -mkdir -p "$HDFS_URI/warehouse/dwd"
hdfs dfs -mkdir -p "$HDFS_URI/warehouse/dws"
hdfs dfs -mkdir -p "$HDFS_URI/warehouse/ads"
hdfs dfs -mkdir -p "$HDFS_URI/flink-checkpoints/track-etl"
hdfs dfs -mkdir -p "$HDFS_URI/flink-savepoints"
hdfs dfs -mkdir -p "$HDFS_URI/db-course/jars"
hdfs dfs -mkdir -p "$HDFS_URI/tmp" "$HDFS_URI/spark-logs" "$HDFS_URI/user/hive/warehouse"
hdfs dfs -chmod -R 777 "$HDFS_URI/warehouse" "$HDFS_URI/flink-checkpoints" "$HDFS_URI/flink-savepoints" "$HDFS_URI/db-course" "$HDFS_URI/tmp" "$HDFS_URI/spark-logs" 2>/dev/null || true
echo "== HDFS dirs ready =="
hdfs dfs -ls "$HDFS_URI/" | tail -20
