#!/bin/bash
# Start every service with the final heap distribution. Run from the local machine.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

log "starting MySQL on N1"
remote n1 'echo __SUDO_PW__ | sudo -S -p "" systemctl start mysql'

log "starting ZooKeeper on n1/n2/n3"
for node in n1 n2 n3; do
  remote "$node" 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/zookeeper/bin/zkServer.sh start'
done

log "starting HDFS + YARN from N1"
remote n1 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; export PDSH_RCMD_TYPE=ssh; ~/hadoop-3.3.6/sbin/start-dfs.sh && ~/hadoop-3.3.6/sbin/start-yarn.sh'

log "starting Hive Metastore on N1"
remote n1 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; (pgrep -f "hive.*metastore" >/dev/null || nohup ~/hive-3.1.3/bin/hive --service metastore >~/hive-metastore.log 2>&1 &)'

log "starting Kafka on N2"
remote n2 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; export KAFKA_HEAP_OPTS="-Xmx384m -Xms384m"; ~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/server.properties'

log "starting Redis on N2"
remote n2 'echo __SUDO_PW__ | sudo -S -p "" systemctl start redis-server'

log "starting HBase (master N2, regionservers N2/N3)"
remote n2 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hbase/bin/hbase-daemon.sh start master'
for node in n2 n3; do
  remote "$node" 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hbase/bin/hbase-daemon.sh start regionserver'
done

log "starting Flink on N2"
remote n2 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/flink/bin/start-cluster.sh'

log "starting Neo4j + MongoDB on N3"
remote n3 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ~/neo4j/bin/neo4j start'
remote n3 '~/mongodb/bin/mongod --config ~/mongodb/mongod.conf'

log "starting application services on N1"
remote n1 'echo __SUDO_PW__ | sudo -S -p "" bash -c "systemctl daemon-reload; systemctl start dining-api crowd-api nginx; systemctl restart nginx"'

log "all services started"
