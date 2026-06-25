#!/bin/bash
# Common entrypoint for Flink JobManager and TaskManager with Hadoop HDFS support
# Called with either "jobmanager" or "taskmanager" as argument

set -e

ROLE="${1:-jobmanager}"

# Copy Flink config from ConfigMap mount
cp /opt/flink-config/flink-conf.yaml /opt/flink/conf/flink-conf.yaml

# Setup Hadoop config
mkdir -p /opt/flink/hadoop-conf
cp /opt/flink-config/core-site.xml /opt/flink/hadoop-conf/core-site.xml
if [ -f /opt/flink-config/hdfs-site.xml ]; then
  cp /opt/flink-config/hdfs-site.xml /opt/flink/hadoop-conf/hdfs-site.xml
fi

# Copy Hadoop JARs to Flink lib
cp /opt/flink/hadoop-libs/*.jar /opt/flink/lib/ 2>/dev/null || true

export HADOOP_CONF_DIR=/opt/flink/hadoop-conf

echo "Hadoop JARs in Flink lib: $(ls /opt/flink/lib/hadoop-*.jar 2>/dev/null | wc -l)"

case "$ROLE" in
  jobmanager)
    exec /opt/flink/bin/jobmanager.sh start-foreground
    ;;
  taskmanager)
    exec /opt/flink/bin/taskmanager.sh start-foreground
    ;;
  *)
    echo "Usage: $0 {jobmanager|taskmanager}"
    exit 1
    ;;
esac
