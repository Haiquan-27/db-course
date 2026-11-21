#!/bin/bash
# One-key boot for the native 3-VM cluster. RUN ON N1 as admin1:
#   cd /home/admin1/db-course && bash deploy/native/boot.sh
#
# Starts every service (middleware + applications) and runs idempotent
# initialization (MySQL/Hive/HBase tables, Flink ETL job). systemd units are
# explicitly DISABLED so nothing autostarts on VM reboot - run this script
# instead, in a controlled order. Re-running is safe.
set -euo pipefail

REPO=/home/admin1/db-course
# shellcheck disable=SC1091
source "$REPO/.env"
# shellcheck disable=SC1091
source "$REPO/deploy/native/hosts.env"

J8=/usr/lib/jvm/java-8-openjdk-amd64
J17=/usr/lib/jvm/java-17-openjdk-amd64
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=15"

log() { echo "[$(date '+%F %T')] $*"; }

# on <n1|n2|n3> <command-string>: n1 runs locally, others over passwordless ssh.
on() {
  local node="$1" cmd="$2"
  case "$node" in
    n1) bash -c "$cmd" ;;
    n2) ssh $SSH_OPTS "${VM_USER}@${N2}" "$cmd" ;;
    n3) ssh $SSH_OPTS "${VM_USER}@${N3}" "$cmd" ;;
    *) echo "unknown node $node" >&2; return 1 ;;
  esac
}

# Detect a Java process by class/name fragment via jps (falls back to pgrep).
jps_has() { on "$1" "export JAVA_HOME=$J8; jps -l 2>/dev/null | grep -q '$2'"; }

# start_jar <node> <jps-fragment> <label> <start-command> [java-home]
start_java() {
  local node="$1" frag="$2" label="$3" cmd="$4" jhome="${5:-$J8}"
  if jps_has "$node" "$frag"; then
    log "$label already up on $node"
    return 0
  fi
  log "starting $label on $node"
  on "$node" "export JAVA_HOME=$jhome; $cmd"
}

# ── systemd units: keep DISABLED (no boot autostart) ───────────────────────
log "=== disabling systemd units (no boot autostart) ==="
echo "$VM_PASSWORD" | sudo -S -p "" bash -c "systemctl disable mysql nginx dining-api crowd-api 2>/dev/null || true"
on n2 "echo '${VM_PASSWORD}' | sudo -S -p '' bash -c 'systemctl disable redis-server 2>/dev/null || true'"

# ── MySQL on N1 ────────────────────────────────────────────────────────────
log "=== MySQL on N1 ==="
echo "$VM_PASSWORD" | sudo -S -p "" systemctl start mysql

# ── ZooKeeper ──────────────────────────────────────────────────────────────
log "=== ZooKeeper on n1/n2/n3 ==="
for node in n1 n2 n3; do
  start_java "$node" "QuorumPeerMain" ZooKeeper "~/zookeeper/bin/zkServer.sh start >/dev/null 2>&1"
done

# ── HDFS + YARN on N1 ──────────────────────────────────────────────────────
log "=== HDFS + YARN on N1 ==="
if jps_has n1 "NameNode"; then
  log "HDFS already up on n1"
else
  on n1 "export JAVA_HOME=$J8; export PDSH_RCMD_TYPE=ssh; ~/hadoop-3.3.6/sbin/start-dfs.sh >/dev/null 2>&1"
fi
if jps_has n1 "ResourceManager"; then
  log "YARN already up on n1"
else
  on n1 "export JAVA_HOME=$J8; export PDSH_RCMD_TYPE=ssh; ~/hadoop-3.3.6/sbin/start-yarn.sh >/dev/null 2>&1"
fi

# ── Hive Metastore on N1 ───────────────────────────────────────────────────
log "=== Hive Metastore on N1 ==="
if on n1 "pgrep -f 'hive.*metastore' >/dev/null"; then
  log "Hive Metastore already up on n1"
else
  on n1 "export JAVA_HOME=$J8; nohup ~/hive-3.1.3/bin/hive --service metastore >~/hive-metastore.log 2>&1 &"
fi

# ── Kafka on N2 ────────────────────────────────────────────────────────────
log "=== Kafka on N2 ==="
start_java n2 "kafka.Kafka" Kafka "~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/server.properties"

# ── Redis on N2 ────────────────────────────────────────────────────────────
log "=== Redis on N2 ==="
on n2 "echo '${VM_PASSWORD}' | sudo -S -p '' systemctl start redis-server"

# ── HBase master (N2) + regionservers (N2/N3) ──────────────────────────────
log "=== HBase (master N2, regionservers N2/N3) ==="
start_java n2 "HMaster" HBaseMaster "~/hbase/bin/hbase-daemon.sh start master >/dev/null 2>&1"
for node in n2 n3; do
  start_java "$node" "HRegionServer" HBaseRegionServer "~/hbase/bin/hbase-daemon.sh start regionserver >/dev/null 2>&1"
done

# ── Flink (JobManager + TaskManager on N2) ─────────────────────────────────
# start-cluster.sh starts JM + all workers' TM and is idempotent; it also
# recovers the TaskManager that a VM reboot otherwise leaves down.
log "=== Flink (JobManager + TaskManager on N2) ==="
on n2 "export JAVA_HOME=$J8; ~/flink/bin/start-cluster.sh >/dev/null 2>&1 || true"
sleep 5
TM_COUNT=$(on n2 "curl -sf http://localhost:8081/overview 2>/dev/null" | python3 -c "import sys, json; print(json.load(sys.stdin).get('taskmanagers', 0))" 2>/dev/null || echo 0)
if [ "$TM_COUNT" = "0" ]; then
  log "Flink TaskManager missing - starting it explicitly"
  on n2 "export JAVA_HOME=$J8; cd ~/flink && nohup bin/taskmanager.sh start >/dev/null 2>&1"
  sleep 8
else
  log "Flink TaskManager already up ($TM_COUNT)"
fi

# ── Neo4j + MongoDB on N3 ──────────────────────────────────────────────────
log "=== Neo4j + MongoDB on N3 ==="
if on n3 "pgrep -f 'neo4j' >/dev/null"; then
  log "Neo4j already up on n3"
else
  on n3 "export JAVA_HOME=$J17; ~/neo4j/bin/neo4j start >/dev/null 2>&1"
fi
if on n3 "pgrep -f 'mongod' >/dev/null"; then
  log "MongoDB already up on n3"
else
  on n3 "~/mongodb/bin/mongod --config ~/mongodb/mongod.conf --fork >/dev/null 2>&1"
fi

# ── Application services on N1 ─────────────────────────────────────────────
log "=== application services on N1 ==="
echo "$VM_PASSWORD" | sudo -S -p "" systemctl restart dining-api crowd-api nginx

# ── Idempotent initialization: MySQL schemas/tables ────────────────────────
log "=== idempotent initialization: MySQL schemas/tables ==="
mkdir -p /tmp/opencode
TMP_SQL="$(mktemp /tmp/opencode/boot-mysql.XXXXXX.sql)"
cat > "$TMP_SQL" <<SQL
CREATE DATABASE IF NOT EXISTS db_course_dining DEFAULT CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS db_course_crowd DEFAULT CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS hive_metastore DEFAULT CHARACTER SET utf8mb4;
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'%' IDENTIFIED BY '${MYSQL_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO '${MYSQL_USER}'@'%' WITH GRANT OPTION;
CREATE USER IF NOT EXISTS '${HIVE_METASTORE_USER}'@'%' IDENTIFIED BY '${HIVE_METASTORE_PASSWORD}';
GRANT ALL PRIVILEGES ON hive_metastore.* TO '${HIVE_METASTORE_USER}'@'%';
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED WITH mysql_native_password BY '${MYSQL_ROOT_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;
SQL
echo "$VM_PASSWORD" | sudo -S -p "" mysql < "$TMP_SQL"
echo "$VM_PASSWORD" | sudo -S -p "" mysql db_course_dining < "$REPO/deploy/native/schema/dining.sql"
echo "$VM_PASSWORD" | sudo -S -p "" mysql db_course_crowd < "$REPO/deploy/native/schema/crowd.sql"
rm -f "$TMP_SQL"

# ── Idempotent initialization: Hive + HBase tables ─────────────────────────
log "=== idempotent initialization: Hive + HBase tables ==="
cd "$REPO"
bash scripts/jobs/init-hive-tables-init_hive.sh >/tmp/opencode/boot-hive.log 2>&1 || log "WARN: Hive table init had errors (see /tmp/opencode/boot-hive.log)"
bash scripts/jobs/init-hbase-tables-init_hbase.sh >/tmp/opencode/boot-hbase.log 2>&1 || log "WARN: HBase table init had errors (see /tmp/opencode/boot-hbase.log)"

# ── Flink ETL job (cancel stale + submit) ──────────────────────────────────
log "=== Flink TrackEventEtlJob (cancel stale + submit) ==="
STALE=$(curl -sf http://n2:8081/jobs/overview 2>/dev/null | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    for j in d.get('jobs', []):
        if j.get('state') in ('RUNNING', 'RESTARTING', 'CREATED'):
            print(j['jid'])
except Exception:
    pass
" || true)
for jid in $STALE; do
  log "cancelling Flink job $jid"
  curl -sf -X PATCH "http://n2:8081/jobs/$jid?mode=cancel" >/dev/null 2>&1 || true
done
sleep 5
bash scripts/jobs/flink-streaming-etl-submit_flink_etl_job.sh >/tmp/opencode/boot-flink.log 2>&1 || log "WARN: Flink job submit failed (see /tmp/opencode/boot-flink.log)"
tail -3 /tmp/opencode/boot-flink.log || true

log "=== boot complete ==="
