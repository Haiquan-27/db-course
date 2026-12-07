#!/usr/bin/env bash
# Submit the Flink TrackEventEtlJob to the standalone cluster on N2.
#
# Prerequisites:
#   1. Build the shaded jar on N1 (the Flink module is Java 8 bytecode):
#        cd /home/admin1/db-course
#        JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
#          mvn -pl db-course-flink -am package -DskipTests
#   2. Copy it to N2:
#        scp db-course-flink/target/db-course-flink-1.0.0.jar \
#          admin1@192.168.122.32:/tmp/db-course-flink-1.0.0.jar
#
# Env overrides:
#   FLINK_JAR=/tmp/db-course-flink-1.0.0.jar
#   GROUP_ID=flink-track-etl
#   START_POSITION=latest|earliest
#   PARALLELISM=1
#   REDIS_HOST=192.168.122.31
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

FLINK_JAR="${FLINK_JAR:-/tmp/db-course-flink-1.0.0.jar}"
GROUP_ID="${GROUP_ID:-flink-track-etl}"
START_POSITION="${START_POSITION:-latest}"
PARALLELISM="${PARALLELISM:-1}"
REDIS_HOST="${REDIS_HOST:-$N1_IP}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-n2:9092}"
HBASE_ZK_QUORUM="${HBASE_ZK_QUORUM:-n3:2181}"
MYSQL_URL="${MYSQL_URL:-jdbc:mysql://n1:3306/db_course_analytics?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC}"
MYSQL_USER="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-dbcourse123}"
OUTPUT_PATH="${OUTPUT_PATH:-hdfs://n1:9000/warehouse/ods/track_stream}"

run_ssh() { local host="$1"; shift; local ip; case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac; if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 else ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 fi; }

if ! ssh_cmd n2 "test -f '$FLINK_JAR'"; then
  die "Flink jar not found on N2: $FLINK_JAR (build/copy it first, see header)"
fi

REMOTE_SCRIPT=$(cat <<EOS
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=/home/admin1/hadoop-3.3.6
export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop
export PATH=\$HADOOP_HOME/bin:\$PATH
/home/admin1/flink/bin/flink run -d -p $PARALLELISM \\
  -c com.db.course.flink.TrackEventEtlJob '$FLINK_JAR' \\
  --bootstrap-servers '$KAFKA_BOOTSTRAP' \\
  --group-id '$GROUP_ID' \\
  --start-position '$START_POSITION' \\
  --mysql-url '$MYSQL_URL' \\
  --mysql-user '$MYSQL_USER' \\
  --mysql-password '$MYSQL_PASSWORD' \\
  --redis-host '$REDIS_HOST' \\
  --hbase-zk-quorum '$HBASE_ZK_QUORUM' \\
  --output-path '$OUTPUT_PATH'
EOS
)

echo "== N2: submit Flink TrackEventEtlJob (group=$GROUP_ID start=$START_POSITION p=$PARALLELISM) =="
run_ssh n2 "$REMOTE_SCRIPT"

sleep 5
echo "== N2: Flink jobs =="
curl --noproxy '*' -s --max-time 8 "http://${N2_IP}:8081/jobs/overview" | head -c 2000
echo
