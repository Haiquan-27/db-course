#!/usr/bin/env bash
# Start base infrastructure on 3-host VM cluster (best-effort, idempotent).
# Order: ZK(N2) -> HDFS(N1+N2+N3) -> YARN(N1 RM + NMs optional) -> Hive metastore(N1) -> HBase(N3) -> Kafka(N2) -> Redis/MySQL(N1)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

run_ssh() { local host="$1"; shift; local ip; case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac; if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 else ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 fi; }

echo "== N1: MySQL/Redis =="
run_ssh n1 "set +e; echo admin | sudo -S -p '' systemctl start mysql 2>/dev/null || true; echo admin | sudo -S -p '' systemctl start redis-server 2>/dev/null || echo admin | sudo -S -p '' systemctl start redis 2>/dev/null || true; echo admin | sudo -S -p '' systemctl is-active mysql redis-server redis 2>/dev/null | head -5"

echo "== N2: ZooKeeper =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export ZK_HOME=\${ZK_HOME:-/home/admin1/zookeeper}; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" start || true; sleep 2; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" status || true"

echo "== HDFS =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/sbin/hadoop-daemon.sh\" start namenode; \"\$HADOOP_HOME/sbin/hadoop-daemon.sh\" start datanode; jps | head -10"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/sbin/hadoop-daemon.sh\" start datanode; jps | head -10"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/sbin/hadoop-daemon.sh\" start datanode; jps | head -10"

echo "== HDFS leave safemode =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$PATH; hdfs dfsadmin -safemode leave 2>/dev/null || true; hdfs dfsadmin -report 2>/dev/null | head -20"

echo "== Kafka (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export KAFKA_HOME=\${KAFKA_HOME:-/home/admin1/kafka}; nohup \"\$KAFKA_HOME/bin/kafka-server-start.sh\" \"\$KAFKA_HOME/config/server.properties\" > /tmp/kafka.log 2>&1 & sleep 3; jps | head -10"

echo "== HBase (N3) =="
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}; \"\$HBASE_HOME/bin/start-hbase.sh\" 2>/dev/null || true; sleep 3; jps | head -10"

echo "== Hive Metastore (N1, background) =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HIVE_HOME=\${HIVE_HOME:-/home/admin1/hive-3.1.3}; export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$HIVE_HOME/bin:\$PATH; pgrep -af HiveMetaStore >/dev/null || nohup \"\$HIVE_HOME/bin/hive\" --service metastore > /tmp/hive-metastore.log 2>&1 & sleep 5; pgrep -af HiveMetaStore | head -5"

echo "Infra start attempted. Check logs on each node for failures."
