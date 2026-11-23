#!/bin/bash
# shellcheck disable=SC1091
source ./.env
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64

FLINK_JM="http://n2:8081"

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



FLINK_JAR=/tmp/db-course-flink.jar
ci_pull "db-course-flink/target/db-course-flink-1.0.0.jar" "backend-build" "$FLINK_JAR"

echo "=== Uploading JAR to Flink cluster ==="
UPLOAD_RESP=$(curl -sf -X POST "$FLINK_JM/jars/upload" \
  -F "jarfile=@$FLINK_JAR" 2>/dev/null)
echo "Upload response: $UPLOAD_RESP"

JAR_ID=$(echo "$UPLOAD_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('filename','').split('/')[-1])" 2>/dev/null)
if [ -z "$JAR_ID" ]; then
  echo "ERROR: Failed to upload JAR"
  exit 1
fi
echo "JAR uploaded: $JAR_ID"

echo "=== Submitting Flink TrackEventEtlJob ==="
# NOTE: inside double quotes '&' is literal; escaping it as '\&' would pass a
# stray backslash to the MySQL driver and break allowPublicKeyRetrieval.
PROGRAM_ARGS="--bootstrap-servers n2:9092 --topic track-raw --sink-topic track-clean --output-path hdfs://n1:9000/warehouse/ods/track_event --start-position group-offsets --group-id flink-track-etl --mysql-url jdbc:mysql://n1:3306/db_course_dining?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai --mysql-user $MYSQL_USER --mysql-password $MYSQL_PASSWORD"
PAYLOAD=$(PROGRAM_ARGS="$PROGRAM_ARGS" python3 -c 'import json,os; print(json.dumps({"entryClass":"com.db.course.flink.TrackEventEtlJob","programArgs":os.environ["PROGRAM_ARGS"],"parallelism":2,"allowNonRestoredState":True}))')
SUBMIT_RESP=$(curl -sf -X POST "$FLINK_JM/jars/$JAR_ID/run" \
  -H "Content-Type: application/json" \
  -d "$PAYLOAD" 2>/dev/null)
echo "Submit response: $SUBMIT_RESP"

JOB_ID=$(echo "$SUBMIT_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('jobid',''))" 2>/dev/null)
if [ -z "$JOB_ID" ]; then
  echo "ERROR: Failed to submit job"
  exit 1
fi

echo "Job submitted: $JOB_ID"
sleep 10

# Verify job is running
STATUS=$(curl -sf "$FLINK_JM/jobs/$JOB_ID" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('state',''))" 2>/dev/null || echo "UNKNOWN")
echo "Job state: $STATUS"
if [ "$STATUS" = "RUNNING" ]; then
  echo "Flink TrackEventEtlJob is running!"
else
  echo "WARNING: Job state is $STATUS, check Flink UI at $FLINK_JM"
fi
