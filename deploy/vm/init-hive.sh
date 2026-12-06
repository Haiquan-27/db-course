#!/usr/bin/env bash
# Initialize Hive databases/tables for VM (HDFS warehouse). Idempotent.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_HOME="${SPARK_HOME:-/home/admin1/spark-3.5.9}"
export HIVE_HOME="${HIVE_HOME:-/home/admin1/hive-3.1.3}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$HIVE_HOME/bin:$PATH"

HDFS_URI="${HDFS_URI:-hdfs://n1:9000}"
WAREHOUSE_ROOT="${WAREHOUSE_ROOT:-hdfs://n1:9000/warehouse}"
DDL_SRC="$REPO_ROOT/config/hive-ddl.sql"
DDL_RENDERED="/tmp/db-course-hive-ddl.vm.sql"

[ -f "$DDL_SRC" ] || { echo "missing $DDL_SRC"; exit 1; }

# Render VM DDL: replace placeholder hdfs:///warehouse -> actual HDFS warehouse root
sed "s|hdfs:///warehouse|${WAREHOUSE_ROOT}|g" "$DDL_SRC" > "$DDL_RENDERED"

echo "== rendered DDL: $DDL_RENDERED =="
echo "== warehouse: $WAREHOUSE_ROOT =="

# Prefer spark-sql (available on VM spark install). Fallback to beeline.
if command -v spark-sql >/dev/null 2>&1; then
  spark-sql \
    --conf spark.hadoop.fs.defaultFS="$HDFS_URI" \
    --conf spark.sql.warehouse.dir="$WAREHOUSE_ROOT" \
    --conf spark.hadoop.hive.metastore.uris="${HIVE_METASTORE_URI:-thrift://n1:9083}" \
    -f "$DDL_RENDERED"
elif command -v beeline >/dev/null 2>&1; then
  beeline -u "${HIVE_JDBC_URL:-jdbc:hive2://n1:10000/default}" -f "$DDL_RENDERED"
else
  echo "need spark-sql or beeline" >&2
  exit 1
fi

echo "Hive DDL init done."
