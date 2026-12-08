#!/usr/bin/env bash
# Stop infrastructure on 3-host VM cluster (best-effort, idempotent).
# Order: Analytics API(N1) -> Flink cluster(N2) -> Hive metastore(N1) -> Kafka(N2)
#        -> HBase(N3) -> YARN -> HDFS -> ZK(N2)
# MySQL/Redis/nginx are left running by default (system services). Use --all to stop them too.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

STOP_ALL=0
while [ $# -gt 0 ]; do
  case "$1" in
    --all) STOP_ALL=1; shift ;;
    -h|--help) echo "Usage: $0 [--all]"; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 1 ;;
  esac
done

run_ssh() { local host="$1"; shift; local ip; case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac; if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 else ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 fi; }

echo "== Analytics API (N1) =="
run_ssh n1 "set +e; pids=\$(pgrep -f 'db-course-analytics.*jar' || true); if [ -n \"\$pids\" ]; then echo \"stopping analytics: \$pids\"; kill \$pids 2>/dev/null || true; sleep 2; fi; pgrep -af 'db-course-analytics.*jar' || echo 'analytics stopped'"

echo "== Flink cluster (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=/home/admin1/hadoop-3.3.6; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$PATH; /home/admin1/flink/bin/stop-cluster.sh 2>&1 | tail -5 || true; sleep 1; jps | head -10"

echo "== Hive Metastore (N1) =="
run_ssh n1 "set +e; pids=\$(pgrep -f 'HiveMetaStore' || true); if [ -n \"\$pids\" ]; then echo \"stopping HiveMetaStore: \$pids\"; kill \$pids 2>/dev/null || true; sleep 2; fi; pgrep -af 'HiveMetaStore' || echo 'metastore stopped'"

echo "== Kafka (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export KAFKA_HOME=\${KAFKA_HOME:-/home/admin1/kafka}; if [ -x \"\$KAFKA_HOME/bin/kafka-server-stop.sh\" ]; then \"\$KAFKA_HOME/bin/kafka-server-stop.sh\" 2>/dev/null || true; fi; sleep 2; pids=\$(pgrep -f 'kafka\\.Kafka' || true); [ -n \"\$pids\" ] && kill \$pids 2>/dev/null || true; pgrep -af 'kafka\\.Kafka' || echo 'kafka stopped'"

echo "== HBase (N3) =="
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$PATH; \"\$HBASE_HOME/bin/stop-hbase.sh\" 2>/dev/null || true; sleep 2; jps | head -10"

echo "== YARN =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon stop nodemanager 2>/dev/null || true; \"\$HADOOP_HOME/bin/yarn\" --daemon stop resourcemanager 2>/dev/null || true; jps | head -10"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon stop nodemanager 2>/dev/null || true; jps | head -10"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon stop nodemanager 2>/dev/null || true; jps | head -10"

echo "== HDFS =="
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon stop datanode 2>/dev/null || true; jps | head -10"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon stop datanode 2>/dev/null || true; jps | head -10"
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon stop datanode 2>/dev/null || true; \"\$HADOOP_HOME/bin/hdfs\" --daemon stop namenode 2>/dev/null || true; jps | head -10"

echo "== ZooKeeper (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export ZK_HOME=\${ZK_HOME:-/home/admin1/zookeeper}; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" stop || true; sleep 1; jps | head -10"

if [ "$STOP_ALL" = "1" ]; then
  echo "== N1: MySQL/Redis/nginx (--all) =="
  run_ssh n1 "set +e; echo admin | sudo -S -p '' systemctl stop nginx mysql redis-server redis 2>/dev/null || true; echo admin | sudo -S -p '' systemctl is-active mysql redis-server redis nginx 2>/dev/null | head -6"
fi

echo "== quick status =="
run_ssh n1 "echo '--- n1 ---'; jps | sort | tr '\n' ' '; echo"
run_ssh n2 "echo '--- n2 ---'; jps | sort | tr '\n' ' '; echo"
run_ssh n3 "echo '--- n3 ---'; jps | sort | tr '\n' ' '; echo"

echo "Infra stop attempted."
