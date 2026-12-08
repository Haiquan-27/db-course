#!/bin/bash
# Run one Spark stage on the 3-host VM (YARN/HDFS/Hive). No K8s.
# Usage:
#   bash scripts/jobs/vm-run-stage.sh <stage> [--dt-from D] [--dt-to D] [--dry-run] [-- extra spark args]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"

# env
for f in "$REPO_ROOT/deploy/vm/.env" "$REPO_ROOT/.env"; do
  if [ -f "$f" ]; then set -a; source "$f"; set +a; fi
done

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_HOME="${SPARK_HOME:-/home/admin1/spark-3.5.9}"
export HIVE_HOME="${HIVE_HOME:-/home/admin1/hive-3.1.3}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$HIVE_HOME/bin:$PATH"

HDFS_URI="${HDFS_URI:-hdfs://n1:9000}"
WAREHOUSE_ROOT="${WAREHOUSE_ROOT:-hdfs://n1:9000/warehouse}"
HIVE_METASTORE_URI="${HIVE_METASTORE_URI:-thrift://n1:9083}"
MYSQL_HOST="${MYSQL_HOST:-192.168.122.31}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DATABASE="${MYSQL_DATABASE:-db_course_analytics}"
MYSQL_USER="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-dbcourse123}"
MYSQL_URL="${MYSQL_URL:-jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DATABASE}?useUnicode=true&characterEncoding=utf-8&serverTimezone=UTC&useSSL=false&allowPublicKeyRetrieval=true}"
HBASE_ZK_QUORUM="${HBASE_ZK_QUORUM:-n3:2181}"
ZK_ZNODE_PARENT="${ZOOKEEPER_ZNODE_PARENT:-/hbase}"
DATA_ROOT="${DATA_ROOT:-/data/dining-user-behavior}"

SPARK_JAR="${SPARK_JAR:-$HDFS_URI/db-course/jars/db-course-spark.jar}"
LOCAL_SPARK_JAR="${LOCAL_SPARK_JAR:-$REPO_ROOT/db-course-spark/target/db-course-spark-1.0.0.jar}"

resolve_date() {
  local spec="$1"
  if [ -z "$spec" ]; then echo ""; return; fi
  if [ "$spec" = "today" ]; then date -u +%F; return; fi
  if [[ "$spec" =~ ^today-([0-9]+)$ ]]; then date -u -d "${BASH_REMATCH[1]} days ago" +%F; return; fi
  if [[ "$spec" =~ ^[0-9]{8}$ ]]; then echo "${spec:0:4}-${spec:4:2}-${spec:6:2}"; return; fi
  echo "$spec"
}

STAGE="${1:-}"; shift || true
[ -n "$STAGE" ] || { echo "usage: $0 <stage> [--dt-from D] [--dt-to D] [--dry-run] [-- ...]"; exit 1; }

DT_FROM=""; DT_TO=""; DRY_RUN=""; EXTRA=()
while [ $# -gt 0 ]; do
  case "$1" in
    --dt-from) DT_FROM="$(resolve_date "$2")"; shift 2 ;;
    --dt-to) DT_TO="$(resolve_date "$2")"; shift 2 ;;
    --dry-run) DRY_RUN="--dry-run"; shift ;;
    --) shift; EXTRA+=("$@"); break ;;
    *) EXTRA+=("$1"); shift ;;
  esac
done

# default 3-day smoke window if not provided
DT_TO="${DT_TO:-${REPLAY_DT_TO:-}}"
DT_FROM="${DT_FROM:-${REPLAY_DT_FROM:-$DT_TO}}"
[ -n "$DT_TO" ] || DT_TO="$(date -u -d '1 day ago' +%F)"
[ -n "$DT_FROM" ] || DT_FROM="$DT_TO"

MAIN_CLASS=""
APP_ARGS=()
SPARK_EXTRA=(--conf spark.sql.session.timeZone=UTC --conf spark.hadoop.fs.defaultFS="$HDFS_URI" --conf spark.sql.warehouse.dir="$WAREHOUSE_ROOT" --conf spark.hadoop.hive.metastore.uris="$HIVE_METASTORE_URI")

case "$STAGE" in
  dataset-to-ods)
    MAIN_CLASS="com.db.course.spark.DatasetToOdsJob"
    APP_ARGS=(--dataset-root "$DATA_ROOT" --ods-db ods)
    # DatasetToOdsJob takes dt-from/dt-to for events only; pass if provided
    [ -n "$DT_FROM" ] && APP_ARGS+=(--dt-from "$DT_FROM")
    [ -n "$DT_TO" ] && APP_ARGS+=(--dt-to "$DT_TO")
    ;;
  id-map)
    MAIN_CLASS="com.db.course.spark.IdMapBuildJob"
    APP_ARGS=(--ods-db ods --dwd-db dwd --dt-from "$DT_FROM" --dt-to "$DT_TO" --hbase-zk-quorum "$HBASE_ZK_QUORUM" --zookeeper-znode-parent "$ZK_ZNODE_PARENT" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  dim-to-hbase)
    MAIN_CLASS="com.db.course.spark.DimToHBaseJob"
    APP_ARGS=(--ods-db ods --hbase-zk-quorum "$HBASE_ZK_QUORUM" --zookeeper-znode-parent "$ZK_ZNODE_PARENT" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  dwd-build)
    MAIN_CLASS="com.db.course.spark.DwdBuildJob"
    APP_ARGS=(--ods-db ods --dwd-db dwd --dt-from "$DT_FROM" --dt-to "$DT_TO" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  dws-build)
    MAIN_CLASS="com.db.course.spark.DwsBuildJob"
    APP_ARGS=(--dwd-db dwd --dws-db dws --dt-from "$DT_FROM" --dt-to "$DT_TO" --as-of "$DT_TO" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  ads-build)
    MAIN_CLASS="com.db.course.spark.AdsBuildJob"
    APP_ARGS=(--dwd-db dwd --dws-db dws --ads-db ads --dt-from "$DT_FROM" --dt-to "$DT_TO" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  ads-to-mysql)
    MAIN_CLASS="com.db.course.spark.AdsToMySQLJob"
    APP_ARGS=(--ads-db ads --dt-from "$DT_FROM" --dt-to "$DT_TO" --mysql-url "$MYSQL_URL" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD")
    ;;
  *)
    echo "unknown stage: $STAGE" >&2
    echo "known: dataset-to-ods id-map dim-to-hbase dwd-build dws-build ads-build ads-to-mysql" >&2
    exit 1
    ;;
esac

[ -n "$DRY_RUN" ] && APP_ARGS+=("$DRY_RUN")
APP_ARGS+=("${EXTRA[@]}")

# Prefer HDFS jar; fall back to local jar.
JAR="$SPARK_JAR"
if ! hdfs dfs -test -e "$SPARK_JAR" 2>/dev/null; then
  if [ -f "$LOCAL_SPARK_JAR" ]; then
    JAR="$LOCAL_SPARK_JAR"
  fi
fi

echo "== stage: $STAGE =="
echo "== dt: $DT_FROM .. $DT_TO =="
echo "== jar: $JAR =="
echo "== main: $MAIN_CLASS =="
echo "== args: ${APP_ARGS[*]} =="

# dataset-to-ods reads raw parquet from N1-local /data (USB disk, not on N2/N3).
# Running it on YARN distributes tasks to N2/N3 executors that cannot see /data.
# Other stages read/write HDFS/Hive and keep using YARN.
MASTER="yarn"
DEPLOY_MODE_ARGS=(--deploy-mode client)
if [ "$STAGE" = "dataset-to-ods" ]; then
  MASTER="local[2]"
  DEPLOY_MODE_ARGS=()
  mkdir -p /data/spark-tmp
  SPARK_EXTRA+=(--conf "spark.local.dir=/data/spark-tmp")
  SPARK_EXTRA+=(--driver-memory 2g)
fi

set -x
spark-submit \
  --master "$MASTER" \
  "${DEPLOY_MODE_ARGS[@]}" \
  --name "db-course-${STAGE}" \
  --class "$MAIN_CLASS" \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  --conf spark.sql.hive.convertMetastoreOrc=true \
  "${SPARK_EXTRA[@]}" \
  "$JAR" \
  "${APP_ARGS[@]}"
