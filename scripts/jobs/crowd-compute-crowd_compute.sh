#!/bin/bash
# shellcheck disable=SC1091
source ./.env
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export SPARK_HOME=/home/admin1/spark-3.5.9
export HADOOP_CONF_DIR=/home/admin1/hadoop-3.3.6/etc/hadoop
DT=$(date +%Y%m%d)

# --- Spark log4j override (disable Kafka appender on DS worker) ---
if [ ! -f /tmp/spark-log4j2.properties ]; then
cat > /tmp/spark-log4j2.properties << 'LOG4JEOF'
rootLogger.level=INFO
rootLogger.appenderRef.console.ref=ConsoleAppender
appender.console.name=ConsoleAppender
appender.console.type=CONSOLE
appender.console.layout.type=PatternLayout
appender.console.layout.pattern=%d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n
logger.kafka.name=org.apache.kafka
logger.kafka.level=WARN
LOG4JEOF
fi
# --- end log4j override ---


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



SPARK_JAR=hdfs://n1:9000/db-course/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

SPARK_YARN_BASE=" \
  --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=768m \
  --conf spark.driver.cores=1 \
  --conf spark.driver.memory=768m \
  --conf spark.hadoop.fs.defaultFS=hdfs://n1:9000 \
  --conf spark.hadoop.yarn.resourcemanager.address=n1:8032 \
  --conf spark.hadoop.hive.metastore.uris=thrift://n1:9083 \
  --conf spark.sql.warehouse.dir=hdfs://n1:9000/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:///tmp/spark-log4j2.properties \
  --conf spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:///tmp/spark-log4j2.properties \
  --files /tmp/spark-log4j2.properties \
  --conf spark.hadoop.hbase.zookeeper.quorum=n1:2181 \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase"

echo "=== Running CrowdComputeJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.CrowdComputeJob \
  $SPARK_JAR --dt ${DT} \
  --hbase-namespace crowd --hbase-table crowd_packet \
  --hbase-zookeeper-quorum n1,n2,n3:2181 --zookeeper-znode-parent /hbase \
  --mysql-url "jdbc:mysql://n1:3306/db_course_crowd?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai" --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASSWORD" \
  --hive-db dws --ads-db ads 
echo "CrowdComputeJob completed (exit=$?)"
