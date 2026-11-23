#!/bin/bash
# Run on N1 (via ssh) after sync.sh: build all jars and frontends.
set -euo pipefail
cd /home/admin1/db-course
# shellcheck disable=SC1091
source ./.env
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="/home/admin1/node-v20/bin:$JAVA_HOME/bin:$PATH"

if [ ! -d /opt/db-course ]; then
  echo "$VM_PASSWORD" | sudo -S -p "" mkdir -p /opt/db-course
  echo "$VM_PASSWORD" | sudo -S -p "" chown -R admin1:admin1 /opt/db-course
fi
mkdir -p /opt/db-course/jars

log() { echo "[build] $*"; }

# Use a fast mirror when Maven Central is slow; keep existing cache/settings intact.
if [ ! -f "$HOME/.m2/settings.xml" ]; then
  mkdir -p "$HOME/.m2"
  cat > "$HOME/.m2/settings.xml" <<'SETTINGS'
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0 https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <mirrors>
    <mirror>
      <id>aliyun-public</id>
      <mirrorOf>central</mirrorOf>
      <url>https://maven.aliyun.com/repository/public</url>
    </mirror>
  </mirrors>
</settings>
SETTINGS
fi

log "Maven clean package (skip tests)"
mvn -q -DskipTests clean package

log "collecting jars"
cp -f db-course-crowd/target/db-course-crowd-1.0.0.jar /opt/db-course/jars/
cp -f db-course-dining/target/db-course-dining-1.0.0.jar /opt/db-course/jars/
cp -f db-course-spark/target/db-course-spark-1.0.0.jar /opt/db-course/jars/
cp -f db-course-flink/target/db-course-flink-1.0.0.jar /opt/db-course/jars/
cp -f db-course-neo4j/target/db-course-neo4j-1.0.0.jar /opt/db-course/jars/

log "building frontends"
for fe in db-course-crowd-frontend db-course-dining-frontend; do
  (cd "$fe" && npm install --no-audit --no-fund && npm run build)
  rm -rf "/opt/db-course/$fe"
  mkdir -p "/opt/db-course/$fe"
  cp -r "$fe/dist/." "/opt/db-course/$fe/"
done

log "installing data generator"
rm -rf /opt/db-course/data-generator
mkdir -p /opt/db-course/data-generator
cp -r scripts/data-generator/. /opt/db-course/data-generator/
(cd /opt/db-course/data-generator && npm install --omit=dev --no-audit --no-fund)

log "uploading Spark/Flink jars to HDFS"
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
~/hadoop-3.3.6/bin/hdfs dfs -mkdir -p /db-course/jars
~/hadoop-3.3.6/bin/hdfs dfs -put -f /opt/db-course/jars/db-course-spark-1.0.0.jar /db-course/jars/
~/hadoop-3.3.6/bin/hdfs dfs -put -f /opt/db-course/jars/db-course-flink-1.0.0.jar /db-course/jars/

log "build complete"
