#!/bin/bash
# Stop all native services (reverse order). Run from the local machine.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

log "stopping application services on N1"
remote n1 'echo __SUDO_PW__ | sudo -S -p "" systemctl stop nginx crowd-api dining-api || true'

log "stopping Neo4j + MongoDB on N3"
remote n3 '~/neo4j/bin/neo4j stop || true; ~/mongodb/bin/mongod --config ~/mongodb/mongod.conf --shutdown || true'

log "stopping Flink on N2"
remote n2 '~/flink/bin/stop-cluster.sh || true'

log "stopping HBase"
remote n2 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hbase/bin/stop-master.sh || true'
for node in n2 n3; do
  remote "$node" 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hbase/bin/stop-regionserver.sh || true'
done

log "stopping Kafka + Redis on N2"
remote n2 '~/kafka/bin/kafka-server-stop.sh || true; echo __SUDO_PW__ | sudo -S -p "" systemctl stop redis-server || true'

log "stopping Hive Metastore on N1"
remote n1 'pkill -f "hive.*metastore" || true'

log "stopping HDFS + YARN"
remote n1 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hadoop-3.3.6/sbin/stop-yarn.sh || true; ~/hadoop-3.3.6/sbin/stop-dfs.sh || true'

log "stopping ZooKeeper"
for node in n1 n2 n3; do
  remote "$node" 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/zookeeper/bin/zkServer.sh stop || true'
done

log "all services stopped"
