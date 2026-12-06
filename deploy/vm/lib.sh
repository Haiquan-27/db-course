#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Load local env files if present (gitignored)
if [ -f "$SCRIPT_DIR/.env" ]; then set -a; source "$SCRIPT_DIR/.env"; set +a; fi
if [ -f "$REPO_ROOT/.env" ]; then set -a; source "$REPO_ROOT/.env"; set +a; fi
source "$SCRIPT_DIR/hosts.env"

log() { echo "[$(date '+%F %T')] $*"; }
die() { echo "[ERROR] $*" >&2; exit 1; }

need_cmd() { command -v "$1" >/dev/null 2>&1 || die "missing command: $1"; }

ssh_cmd() {
  local host="$1"; shift
  local ip user
  case "$host" in
    n1|$N1_IP) ip="$N1_IP" ;;
    n2|$N2_IP) ip="$N2_IP" ;;
    n3|$N3_IP) ip="$N3_IP" ;;
    *) ip="$host" ;;
  esac
  user="${VM_USER:-admin1}"
  if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then
    SSHPASS="$VM_PASSWORD" sshpass -e ssh -n -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${user}@${ip}" "$@"
  else
    ssh -n -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${user}@${ip}" "$@"
  fi
}

scp_to() {
  local host="$1" src="$2" dst="$3"
  local ip
  case "$host" in
    n1|$N1_IP) ip="$N1_IP" ;;
    n2|$N2_IP) ip="$N2_IP" ;;
    n3|$N3_IP) ip="$N3_IP" ;;
    *) ip="$host" ;;
  esac
  if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then
    SSHPASS="$VM_PASSWORD" sshpass -e scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "$src" "${VM_USER}@${ip}:${dst}"
  else
    scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "$src" "${VM_USER}@${ip}:${dst}"
  fi
}

remote_env() {
  cat <<EOF
export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}
export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}
export HADOOP_CONF_DIR=\${HADOOP_CONF_DIR:-\$HADOOP_HOME/etc/hadoop}
export HIVE_HOME=\${HIVE_HOME:-/home/admin1/hive-3.1.3}
export SPARK_HOME=\${SPARK_HOME:-/home/admin1/spark-3.5.9}
export FLINK_HOME=\${FLINK_HOME:-/home/admin1/flink}
export KAFKA_HOME=\${KAFKA_HOME:-/home/admin1/kafka}
export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}
export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$SPARK_HOME/bin:\$HIVE_HOME/bin:\$FLINK_HOME/bin:\$KAFKA_HOME/bin:\$HBASE_HOME/bin:\$PATH
export HDFS_URI=${HDFS_URI:-hdfs://n1:9000}
export WAREHOUSE_ROOT=${WAREHOUSE_ROOT:-hdfs://n1:9000/warehouse}
export HIVE_METASTORE_URI=${HIVE_METASTORE_URI:-thrift://n1:9083}
EOF
}
