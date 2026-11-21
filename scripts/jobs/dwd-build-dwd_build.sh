#!/bin/bash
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


SPARK_JAR=hdfs://n1:9000/db-course/jars/db-course-spark-1.0.0.jar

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
  --files /tmp/spark-log4j2.properties"

echo "=== Running DwdJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.DwdJob \
  $SPARK_JAR \
  --dt $DT --ods-db ods --dwd-db dwd 
echo "DwdJob completed (exit=$?)"
