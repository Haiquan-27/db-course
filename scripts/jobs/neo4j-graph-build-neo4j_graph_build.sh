#!/bin/bash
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

echo "=== Running GraphBuildJob for dt=$DT ==="
# NOTE: GraphBuildJob reads dining tables from the student's MySQL db.
# Neo4j node-level student isolation (label/property) is handled inside the
# Neo4j jobs themselves — out of scope here; we only point GraphBuildJob at
# the right MySQL database name.
$JAVA_HOME/bin/java -jar $NEO4J_JAR \
  --dt $DT \
  --neo4j-uri bolt://n3:7687 \
  --neo4j-user neo4j \
  --neo4j-password password \
  --mysql-url "jdbc:mysql://n1:3306/db_course_dining?user=dbcourse&password=dbcourse123&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
echo "GraphBuildJob completed (exit=$?)"
