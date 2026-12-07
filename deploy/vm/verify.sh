#!/usr/bin/env bash
# Quick VM smoke checks (run from local machine or N1).
set +e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"
source "$SCRIPT_DIR/lib.sh"
set +eu
set +o pipefail

PASS=0; FAIL=0
ok(){ echo "[OK] $*"; PASS=$((PASS+1)); }
bad(){ echo "[FAIL] $*"; FAIL=$((FAIL+1)); }

check_http(){ local name="$1" url="$2"; code=$(curl --noproxy '*' -s -o /tmp/vm_verify_body -w '%{http_code}' --max-time 8 "$url"); if [ "$code" = "200" ]; then ok "$name ($code) $url"; else bad "$name ($code) $url"; fi; }

check_http "analytics-api health" "http://${N1_IP}:8081/api/health"
check_http "analytics-frontend" "http://${N1_IP}/" 

# MySQL
if ssh_cmd n1 "MYSQL_PWD='${MYSQL_PASSWORD}' mysql -u '${MYSQL_USER}' -N -B -e 'SELECT 1' >/dev/null 2>&1"; then ok "mysql query"; else bad "mysql query"; fi

# HDFS
if ssh_cmd n1 "export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; export HADOOP_HOME=/home/admin1/hadoop-3.3.6; export PATH=\$HADOOP_HOME/bin:\$PATH; hdfs dfs -ls / >/dev/null 2>&1"; then ok "hdfs ls /"; else bad "hdfs ls /"; fi

# Kafka topic
if ssh_cmd n2 "export KAFKA_HOME=/home/admin1/kafka; \$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server n2:9092 --list 2>/dev/null | grep -q track-raw"; then ok "kafka track-raw"; else bad "kafka track-raw"; fi

# Flink
flink_code=$(curl --noproxy '*' -s -o /tmp/flink_ov.json -w '%{http_code}' --max-time 5 "http://${N2_IP}:8081/jobs/overview")
if [ "$flink_code" = "200" ]; then ok "flink overview ($flink_code)"; else bad "flink overview ($flink_code)"; fi

echo "== SUMMARY =="
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
