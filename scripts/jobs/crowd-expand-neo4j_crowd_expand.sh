#!/bin/bash
# shellcheck disable=SC1091
source ./.env
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
DT=$(date +%Y%m%d)

# --- local artifact helper (no CI) ---
ci_pull() {
  local artifact_path="$1" job_name="$2" output="$3"
  local src="/opt/db-course/jars/$(basename "$artifact_path")"
  if [ -f "$src" ]; then cp -f "$src" "$output"; else echo "WARN: $src not found" >&2; return 1; fi
}
hdfs_put() {
  local local_file="$1" hdfs_path="$2"
  hdfs dfs -mkdir -p "$(dirname "$hdfs_path")" && hdfs dfs -put -f "$local_file" "$hdfs_path"
}
# --- end helpers ---



NEO4J_JAR=/tmp/db-course-neo4j.jar
ci_pull "db-course-neo4j/target/db-course-neo4j-1.0.0.jar" "backend-build" "$NEO4J_JAR"

# t_crowd_meta lives in the crowd db (CrowdComputeJob writes it there).
CROWD_ID=$(mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_crowd -N -e \
  "SELECT crowd_id FROM t_crowd_meta WHERE storage_type='hbase' ORDER BY gen_time DESC LIMIT 1" 2>/dev/null)

if [ -z "$CROWD_ID" ]; then
  echo "No crowd_id found in db_course_crowd.t_crowd_meta. Skipping crowd expand."
  exit 0
fi

OUTPUT_ID="crowd_expand_co_visit_${DT}_$((RANDOM % 65536))"

echo "=== Running CrowdExpandProcedure ==="
echo "  Source crowd: $CROWD_ID"
echo "  Output crowd: $OUTPUT_ID"

$JAVA_HOME/bin/java -cp $NEO4J_JAR \
  com.db.course.neo4j.job.CrowdExpandProcedure \
  "$CROWD_ID" 2 co_visit 500000 "$OUTPUT_ID" \
  --hbase-table crowd:crowd_packet \
  --hbase-zk-quorum n1:2181 \
  --neo4j-uri bolt://n3:7687 \
  --neo4j-user neo4j \
  --neo4j-password "$NEO4J_PASSWORD"

echo "CrowdExpandProcedure completed (exit=$?)"
