#!/bin/bash
# Install native middleware on the three Ubuntu VMs.
# Safe to re-run: downloads are skipped when the tarball already exists.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

ARCHIVE=https://mirrors.huaweicloud.com/apache

log "installing common packages on all nodes"
remote_all 'echo __SUDO_PW__ | sudo -S -p "" env DEBIAN_FRONTEND=noninteractive apt-get update -qq'
remote_all 'echo __SUDO_PW__ | sudo -S -p "" env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl wget unzip netcat-openbsd'

log "installing Redis on N2, nginx on N1, JDK17 on N3"
remote n2 'echo __SUDO_PW__ | sudo -S -p "" env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq redis-server'
remote n1 'echo __SUDO_PW__ | sudo -S -p "" env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nginx'
remote n3 'echo __SUDO_PW__ | sudo -S -p "" env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq openjdk-17-jdk-headless'

fetch() {
  local node="$1" url="$2" file="$3"
  remote "$node" "mkdir -p ~/downloads && if [ ! -s ~/downloads/$file ]; then curl -fsSL --retry 3 -o ~/downloads/$file '$url'; fi && echo '$file ok'"
}

# Some downloads (Neo4j) are geo-blocked from the VMs but reachable via the
# host proxy at 192.168.122.1:7890.
fetch_proxy() {
  local node="$1" url="$2" file="$3"
  remote "$node" "mkdir -p ~/downloads && if [ ! -s ~/downloads/$file ]; then http_proxy=http://192.168.122.1:7890 https_proxy=http://192.168.122.1:7890 curl -fsSL --retry 3 -o ~/downloads/$file '$url'; fi && echo '$file ok'"
}

log "downloading middleware tarballs"
fetch n1 "$ARCHIVE/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz" apache-zookeeper-3.8.4-bin.tar.gz
fetch n2 "$ARCHIVE/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz" apache-zookeeper-3.8.4-bin.tar.gz
fetch n1 "https://nodejs.org/dist/v20.18.1/node-v20.18.1-linux-x64.tar.xz" node-v20.18.1-linux-x64.tar.xz
# Spark job JARs are compiled against Scala 2.13 (see root pom.xml), so install
# the Scala 2.13 binary build rather than the default 2.12 one.
fetch n1 "$ARCHIVE/spark/spark-3.5.9/spark-3.5.9-bin-hadoop3-scala2.13.tgz" spark-3.5.9-bin-hadoop3-scala2.13.tgz
fetch n2 "$ARCHIVE/kafka/3.6.1/kafka_2.13-3.6.1.tgz" kafka_2.13-3.6.1.tgz
fetch n2 "$ARCHIVE/hbase/2.5.5/hbase-2.5.5-bin.tar.gz" hbase-2.5.5-bin.tar.gz
fetch n2 "$ARCHIVE/flink/flink-1.13.6/flink-1.13.6-bin-scala_2.12.tgz" flink-1.13.6-bin-scala_2.12.tgz
fetch n3 "$ARCHIVE/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz" apache-zookeeper-3.8.4-bin.tar.gz
fetch n3 "$ARCHIVE/hbase/2.5.5/hbase-2.5.5-bin.tar.gz" hbase-2.5.5-bin.tar.gz
# Neo4j's official download is geo-blocked from the VMs; use the local HTTP proxy
# reachable at 192.168.122.1:7890 (or pre-stage the tarball in ~/downloads/).
if remote n3 '[ -s ~/downloads/neo4j-community-5.26.0-unix.tar.gz ]'; then
  log "Neo4j tarball already staged on N3"
else
  fetch_proxy n3 "https://dist.neo4j.org/neo4j-community-5.26.0-unix.tar.gz" neo4j-community-5.26.0-unix.tar.gz
fi
fetch n3 "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2004-6.0.14.tgz" mongodb-linux-x86_64-ubuntu2004-6.0.14.tgz

log "extracting"
remote_all 'cd ~ && for f in downloads/*.tar.gz downloads/*.tgz; do [ -e "$f" ] || continue; case "$f" in *zookeeper*) if [ ! -d zookeeper ]; then tar -xzf "$f" && mv apache-zookeeper-3.8.4-bin zookeeper; fi;; esac; done'
remote n1 'cd ~ && [ -d node-v20 ] || (tar -xJf downloads/node-v20.18.1-linux-x64.tar.xz && mv node-v20.18.1-linux-x64 node-v20)'
# Spark JARs compile against Scala 2.13; replace any 2.12-based install.
remote n1 'cd ~ && if [ ! -f spark-3.5.9/jars/scala-library-2.13.8.jar ]; then rm -rf spark-3.5.9 && tar -xzf downloads/spark-3.5.9-bin-hadoop3-scala2.13.tgz && mv spark-3.5.9-bin-hadoop3-scala2.13 spark-3.5.9; fi'
remote n2 'cd ~ && [ -d kafka ] || (tar -xzf downloads/kafka_2.13-3.6.1.tgz && mv kafka_2.13-3.6.1 kafka)'
remote n2 'cd ~ && [ -d hbase ] || (tar -xzf downloads/hbase-2.5.5-bin.tar.gz && mv hbase-2.5.5 hbase)'
remote n2 'cd ~ && [ -d flink ] || (tar -xzf downloads/flink-1.13.6-bin-scala_2.12.tgz && mv flink-1.13.6 flink)'
remote n3 'cd ~ && [ -d hbase ] || (tar -xzf downloads/hbase-2.5.5-bin.tar.gz && mv hbase-2.5.5 hbase)'
if remote n3 '[ "$(stat -c %s ~/downloads/neo4j-community-5.26.0-unix.tar.gz 2>/dev/null || echo 0)" = 158822080 ]'; then
  remote n3 'cd ~ && [ -d neo4j ] || (tar -xzf downloads/neo4j-community-5.26.0-unix.tar.gz && mv neo4j-community-5.26.0 neo4j)'
fi
remote n3 'cd ~ && [ -d mongodb ] || (tar -xzf downloads/mongodb-linux-x86_64-ubuntu2004-6.0.14.tgz && mv mongodb-linux-x86_64-ubuntu2004-6.0.14 mongodb)'

log "Flink needs a Hadoop filesystem shim for HDFS checkpoints"
remote n2 'cd ~/flink/lib && if ! ls flink-shaded-hadoop* >/dev/null 2>&1; then curl -fsSL -o flink-shaded-hadoop-2-uber-2.8.3-10.0.jar https://repo.maven.apache.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar; fi'

log "install complete"
