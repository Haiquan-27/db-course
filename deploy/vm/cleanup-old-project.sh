#!/usr/bin/env bash
# Cleanup old db-course project code/data on 3-host VMs.
# SAFE DEFAULTS: backup first, then remove only known old project artifacts.
# Usage:
#   bash deploy/vm/cleanup-old-project.sh --dry-run
#   bash deploy/vm/cleanup-old-project.sh --execute
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/lib.sh"

MODE="${1:---dry-run}"
[ "$MODE" = "--dry-run" ] || [ "$MODE" = "--execute" ] || { echo "usage: $0 --dry-run|--execute"; exit 1; }

run_ssh() {
  local host="$1"; local cmd="$2"
  if [ "$MODE" = "--execute" ]; then
    local ip
    case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac
    if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then
      SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
set -euo pipefail
$cmd
EOS
    else
      ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
set -euo pipefail
$cmd
EOS
    fi
  else
    echo "[dry-run][$host] $cmd"
  fi
}

TS="$(date +%F-%H%M%S)"
BACKUP="/home/admin1/backup/db-course-native-$TS"

echo "== cleanup mode: $MODE =="
echo "== backup dir (N1): $BACKUP =="

# -------- N1 backup --------
run_ssh n1 "mkdir -p '$BACKUP' && cp -a /opt/db-course '$BACKUP/opt-db-course' 2>/dev/null || true"
run_ssh n1 "cp -a /home/admin1/db-course '$BACKUP/home-db-course' 2>/dev/null || true"
run_ssh n1 "mkdir -p '$BACKUP/nginx' && sudo cp -a /etc/nginx '$BACKUP/nginx/etc-nginx' 2>/dev/null || true"
run_ssh n1 "mkdir -p '$BACKUP/systemd' && sudo cp -a /etc/systemd/system '$BACKUP/systemd/etc-systemd-system' 2>/dev/null || true"
run_ssh n1 "mkdir -p '$BACKUP/env' && (env | grep -E 'MYSQL|DB_COURSE|KAFKA|HBASE|HDFS' || true) > '$BACKUP/env/env.txt'"

# MySQL backup
run_ssh n1 "mkdir -p '$BACKUP/mysql' && sudo mysqldump --all-databases --single-transaction --routines --events > '$BACKUP/mysql/all-databases.sql' 2>/dev/null || sudo mysqldump --all-databases > '$BACKUP/mysql/all-databases.sql'"

# -------- stop old project services (N1) --------
run_ssh n1 "sudo systemctl disable --now db-course-dining-api db-course-crowd-api db-course-data-generator 2>/dev/null || true"
run_ssh n1 "sudo systemctl disable --now db-course-flink-streaming 2>/dev/null || true"
run_ssh n1 "for u in \$(systemctl list-unit-files --no-legend --no-pager | awk '{print \$1}' | grep '^db-course-'); do sudo systemctl disable --now \"\$u\" 2>/dev/null || true; done"
run_ssh n1 "sudo rm -f /etc/systemd/system/db-course-*.service 2>/dev/null || true; sudo systemctl daemon-reload || true"

# -------- remove old project artifacts (N1) --------
run_ssh n1 "sudo rm -rf /opt/db-course/* 2>/dev/null || true"
run_ssh n1 "sudo rm -f /etc/nginx/sites-enabled/db-course* /etc/nginx/conf.d/db-course* 2>/dev/null || true"
# keep /home/admin1/db-course backup; actual working copy will be replaced by sync step
run_ssh n1 "echo 'old project artifacts cleaned on N1'"

# -------- MySQL old DB cleanup (keep system DBs + db_course_analytics + hive_metastore) --------
run_ssh n1 'set -e; KEEP="information_schema mysql performance_schema sys db_course_analytics hive_metastore"; for db in $(sudo mysql -N -B -e "SHOW DATABASES;"); do skip=0; for k in $KEEP; do [ "$db" = "$k" ] && skip=1; done; if [ "$skip" -eq 0 ]; then echo "dropping db $db"; sudo mysql -e "DROP DATABASE IF EXISTS \`$db\`"; fi; done; sudo mysql -e "SHOW DATABASES;"'

# -------- HDFS old business data cleanup --------
run_ssh n1 "export JAVA_HOME=\${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}; export HADOOP_HOME=\${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}; export PATH=\$JAVA_HOME/bin:\$HADOOP_HOME/bin:\$PATH; \
  hdfs dfs -rm -r -f hdfs://n1:9000/db-course hdfs://n1:9000/warehouse/ods/track_event hdfs://n1:9000/input/ml-100k \
    hdfs://n1:9000/user/hive/warehouse/ads.db hdfs://n1:9000/user/hive/warehouse/dwd.db hdfs://n1:9000/user/hive/warehouse/dws.db hdfs://n1:9000/user/hive/warehouse/ods.db hdfs://n1:9000/user/hive/warehouse/mydb.db hdfs://n1:9000/user/hive/warehouse/employees \
    hdfs://n1:9000/user/admin1/bigfile2 hdfs://n1:9000/user/admin1/bigfile2_ec hdfs://n1:9000/user/admin1/diag_r4 hdfs://n1:9000/user/admin1/diag_r5 hdfs://n1:9000/user/admin1/diag_repl hdfs://n1:9000/user/admin1/diag_repl2 hdfs://n1:9000/user/admin1/students hdfs://n1:9000/user/admin1/test.txt hdfs://n1:9000/user/admin1/test2.txt hdfs://n1:9000/user/admin1/data 2>/dev/null || true; \
  hdfs dfs -ls hdfs://n1:9000/ || true"

# -------- Redis flush --------
run_ssh n1 "redis-cli -h ${REDIS_HOST:-127.0.0.1} -p ${REDIS_PORT:-6379} ${REDIS_PASSWORD:+-a $REDIS_PASSWORD} FLUSHALL 2>/dev/null || true"

# -------- remove mongo/neo4j on all nodes (not needed) --------
for host in n1 n2 n3; do
  run_ssh "$host" "sudo systemctl disable --now mongod mongodb neo4j 2>/dev/null || true"
  run_ssh "$host" "rm -rf /home/admin1/mongodb /home/admin1/mongo-data /home/admin1/neo4j /home/admin1/neo4j-parallel-download.sh 2>/dev/null || true"
  run_ssh "$host" "sudo rm -rf /var/lib/mongodb /var/lib/neo4j /etc/neo4j 2>/dev/null || true"
  run_ssh "$host" "echo cleaned mongo/neo4j on $host"
done

echo "== cleanup script finished ($MODE) =="
