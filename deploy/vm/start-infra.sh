#!/usr/bin/env bash
# Start base infrastructure on 3-host VM cluster (best-effort, idempotent).
# Order: MySQL/Redis/nginx(N1) -> ZK(N2) -> HDFS(N1+N2+N3) -> YARN -> HBase(N3)
#        -> Kafka(N2) -> Flink cluster(N2) -> Hive metastore(N1) -> Analytics API(N1)
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

# Local env values forwarded into remote analytics startup.
MYSQL_USER_VAL="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD_VAL="${MYSQL_PASSWORD:-dbcourse123}"
MYSQL_HOST_VAL="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT_VAL="${MYSQL_PORT:-3306}"
MYSQL_DATABASE_VAL="${MYSQL_DATABASE:-db_course_analytics}"
REDIS_HOST_VAL="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT_VAL="${REDIS_PORT:-6379}"

run_ssh() { local host="$1"; shift; local ip; case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac; local rc=0; if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" timeout 90 sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
   rc=$?; else timeout 90 ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
   rc=$?; fi; if [ "$rc" -ne 0 ]; then echo "[WARN] run_ssh $host failed (rc=$rc)"; fi; return 0; }

echo "== preflight: /data mount on N1 =="
run_ssh n1 "set +e; if mountpoint -q /data; then echo '/data mounted'; df -h /data | tail -1; else echo '[WARN] /data is NOT mounted (USB disk?)'; fi"

echo "== N1: MySQL/Redis/nginx =="
run_ssh n1 "set +e; echo admin | sudo -S -p '' systemctl start mysql 2>/dev/null || true; echo admin | sudo -S -p '' systemctl start redis-server 2>/dev/null || echo admin | sudo -S -p '' systemctl start redis 2>/dev/null || true; echo admin | sudo -S -p '' systemctl start nginx 2>/dev/null || true; echo admin | sudo -S -p '' systemctl is-active mysql redis-server redis nginx 2>/dev/null | head -6"

echo "== ZooKeeper (N1/N2/N3) =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export ZK_HOME=\${ZK_HOME:-/home/admin1/zookeeper}; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" start || true; sleep 1; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" status 2>/dev/null | tail -1 || true"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export ZK_HOME=\${ZK_HOME:-/home/admin1/zookeeper}; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" start || true; sleep 1; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" status 2>/dev/null | tail -1 || true"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export ZK_HOME=\${ZK_HOME:-/home/admin1/zookeeper}; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" start || true; sleep 1; [ -x \"\$ZK_HOME/bin/zkServer.sh\" ] && \"\$ZK_HOME/bin/zkServer.sh\" status 2>/dev/null | tail -1 || true"

echo "== HDFS =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon start namenode; \"\$HADOOP_HOME/bin/hdfs\" --daemon start datanode; jps | head -10"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon start datanode; jps | head -10"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/hdfs\" --daemon start datanode; jps | head -10"

echo "== HDFS leave safemode =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$PATH; hdfs dfsadmin -safemode leave 2>/dev/null || true; hdfs dfsadmin -safemode get 2>/dev/null || true; hdfs dfsadmin -report 2>/dev/null | head -12"

echo "== YARN =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon start resourcemanager; \"\$HADOOP_HOME/bin/yarn\" --daemon start nodemanager; jps | head -10"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon start nodemanager; jps | head -10"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH; \"\$HADOOP_HOME/bin/yarn\" --daemon start nodemanager; jps | head -10"

echo "== HBase (N3 master + N2/N3 regionservers) =="
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$HADOOP_HOME/bin:\$PATH; \"\$HBASE_HOME/bin/start-hbase.sh\" 2>/dev/null || true; sleep 8; if ! jps | grep -q HMaster; then echo '[WARN] HMaster not up, retrying once...'; \"\$HBASE_HOME/bin/start-hbase.sh\" 2>/dev/null || true; sleep 8; fi; jps | grep -E 'HMaster|HRegionServer|HQuorumPeer' || true"
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$PATH; jps | grep -q HRegionServer || \"\$HBASE_HOME/bin/hbase-daemon.sh\" start regionserver >/tmp/hbase-rs.log 2>&1 || true; sleep 2; jps | grep HRegionServer || echo '[WARN] N2 HRegionServer not up'"
run_ssh n3 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HBASE_HOME=\${HBASE_HOME:-/home/admin1/hbase}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$PATH; jps | grep -q HRegionServer || \"\$HBASE_HOME/bin/hbase-daemon.sh\" start regionserver >/tmp/hbase-rs.log 2>&1 || true; sleep 2; jps | grep HRegionServer || echo '[WARN] N3 HRegionServer not up'"

echo "== Kafka (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export KAFKA_HOME=\${KAFKA_HOME:-/home/admin1/kafka}; if pgrep -f kafka.Kafka >/dev/null 2>&1; then echo kafka already running; else setsid nohup \"\$KAFKA_HOME/bin/kafka-server-start.sh\" \"\$KAFKA_HOME/config/server.properties\" > /tmp/kafka.log 2>&1 < /dev/null & sleep 3; fi; pgrep -f kafka.Kafka >/dev/null 2>&1 && echo kafka_up || echo kafka_not_confirmed"

echo "== Flink cluster (N2) =="
run_ssh n2 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=/home/admin1/hadoop-3.3.6; export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop; export PATH=\$HADOOP_HOME/bin:\$PATH; /home/admin1/flink/bin/start-cluster.sh 2>&1 | tail -5; sleep 2; jps | head -10"

echo "== Hive Metastore (N1, background) =="
run_ssh n1 "set +e; export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export HIVE_HOME=\${HIVE_HOME:-/home/admin1/hive-3.1.3}; export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$HIVE_HOME/bin:\$PATH; if pgrep -f HiveMetaStore >/dev/null 2>&1; then echo metastore already running; else nohup \"\$HIVE_HOME/bin/hive\" --service metastore > /tmp/hive-metastore.log 2>&1 < /dev/null & disown || true; sleep 5; fi; pgrep -f HiveMetaStore >/dev/null 2>&1 && echo metastore_up || echo metastore_not_confirmed"

echo "== Analytics API (N1) =="
run_ssh n1 "set +e; if ss -ltn '( sport = :8081 )' | grep -q 8081; then echo 'analytics already listening on 8081'; else cd /home/admin1/db-course && MYSQL_USER='${MYSQL_USER_VAL}' MYSQL_PASSWORD='${MYSQL_PASSWORD_VAL}' MYSQL_HOST='${MYSQL_HOST_VAL}' MYSQL_PORT='${MYSQL_PORT_VAL}' MYSQL_DATABASE='${MYSQL_DATABASE_VAL}' REDIS_HOST='${REDIS_HOST_VAL}' REDIS_PORT='${REDIS_PORT_VAL}' setsid nohup java -jar db-course-analytics/target/db-course-analytics-1.0.0.jar --server.port=8081 > /tmp/analytics.log 2>&1 < /dev/null & sleep 8; fi; pgrep -f 'db-course-analytics.*jar' | head -1 >/dev/null && echo analytics_up || echo analytics_not_confirmed; curl --noproxy '*' -s --max-time 5 http://127.0.0.1:8081/actuator/health 2>/dev/null | head -c 200; echo"

echo "== quick status =="
run_ssh n1 "echo '--- n1 ---'; jps | sort | tr '\n' ' '; echo"
run_ssh n2 "echo '--- n2 ---'; jps | sort | tr '\n' ' '; echo"
run_ssh n3 "echo '--- n3 ---'; jps | sort | tr '\n' ' '; echo"

echo "Infra start attempted. Check logs on each node for failures."
