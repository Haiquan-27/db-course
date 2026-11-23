#!/bin/bash
# Write native cluster configs to the VMs. Requires install.sh to have run first.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

TMP="$(mktemp -d /tmp/opencode/native-conf.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT

# ------------------------- ZooKeeper -------------------------
cat > "$TMP/zoo.cfg" <<'EOF'
tickTime=2000
initLimit=10
syncLimit=5
dataDir=/home/admin1/zk-data
clientPort=2181
admin.enableServer=false
maxClientCnxns=120
autopurge.snapRetainCount=3
autopurge.purgeInterval=24
server.1=n1:2888:3888
server.2=n2:2888:3888
server.3=n3:2888:3888
EOF
for node in n1 n2 n3; do
  put "$TMP/zoo.cfg" "$node" "~/zookeeper/conf/zoo.cfg"
done
remote n1 'mkdir -p ~/zk-data && echo 1 > ~/zk-data/myid'
remote n2 'mkdir -p ~/zk-data && echo 2 > ~/zk-data/myid'
remote n3 'mkdir -p ~/zk-data && echo 3 > ~/zk-data/myid'

# ------------------------- Kafka (N2) -------------------------
cat > "$TMP/server.properties" <<'EOF'
broker.id=2
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://n2:9092
zookeeper.connect=n1:2181,n2:2181,n3:2181
log.dirs=/home/admin1/kafka-logs
num.partitions=2
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=48
log.segment.bytes=1073741824
EOF
put "$TMP/server.properties" n2 '~/kafka/config/server.properties'
remote n2 'mkdir -p ~/kafka-logs'

# ------------------------- HBase -------------------------
cat > "$TMP/hbase-site.xml" <<'EOF'
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>hbase.rootdir</name><value>hdfs://n1:9000/hbase</value></property>
  <property><name>hbase.cluster.distributed</name><value>true</value></property>
  <property><name>hbase.zookeeper.quorum</name><value>n1,n2,n3</value></property>
  <property><name>hbase.zookeeper.property.clientPort</name><value>2181</value></property>
  <property><name>zookeeper.znode.parent</name><value>/hbase</value></property>
  <property><name>hbase.regionserver.handler.count</name><value>20</value></property>
  <property><name>hbase.hregion.memstore.flush.size</name><value>67108864</value></property>
  <property><name>hbase.regionserver.global.memstore.size</name><value>0.35</value></property>
  <property><name>hfile.block.cache.size</name><value>0.35</value></property>
</configuration>
EOF
cat > "$TMP/regionservers" <<'EOF'
n2
n3
EOF
for node in n2 n3; do
  put "$TMP/hbase-site.xml" "$node" '~/hbase/conf/hbase-site.xml'
  put "$TMP/regionservers" "$node" '~/hbase/conf/regionservers'
  remote "$node" "mkdir -p ~/hbase/conf && grep -q HBASE_HEAPSIZE ~/hbase/conf/hbase-env.sh || cat >> ~/hbase/conf/hbase-env.sh <<'EOB'
export JAVA_HOME=$JAVA8
export HBASE_HEAPSIZE=768
export HBASE_MASTER_OPTS=\"-Xmx384m -Xms384m\"
export HBASE_REGIONSERVER_OPTS=\"-Xmx768m -Xms768m\"
export HBASE_MANAGES_ZK=false
EOB"
done

# ------------------------- Flink (N2) -------------------------
cat > "$TMP/flink-conf.yaml" <<'EOF'
jobmanager.rpc.address: n2
jobmanager.rpc.port: 6123
jobmanager.memory.process.size: 640m
taskmanager.memory.process.size: 896m
taskmanager.memory.framework.heap.size: 64m
taskmanager.memory.framework.off-heap.size: 64m
taskmanager.memory.managed.size: 128m
taskmanager.memory.network.min: 64m
taskmanager.numberOfTaskSlots: 2
parallelism.default: 2
rest.address: n2
rest.port: 8081
state.backend: filesystem
state.checkpoints.dir: hdfs://n1:9000/flink-checkpoints
state.savepoints.dir: hdfs://n1:9000/flink-savepoints
execution.checkpointing.interval: 120000
EOF
put "$TMP/flink-conf.yaml" n2 '~/flink/conf/flink-conf.yaml'

# ------------------------- Redis (N2) -------------------------
remote n2 'echo __SUDO_PW__ | sudo -S -p "" bash -c "sed -i \"s/^bind .*/bind 0.0.0.0/; s/^protected-mode .*/protected-mode no/\" /etc/redis/redis.conf; grep -q \"^maxmemory 96mb\" /etc/redis/redis.conf || echo \"maxmemory 96mb\" >> /etc/redis/redis.conf"'

# ------------------------- Neo4j (N3) -------------------------
cat > "$TMP/neo4j.conf" <<'EOF'
server.default_listen_address=0.0.0.0
server.bolt.enabled=true
server.bolt.listen_address=:7687
server.http.enabled=true
server.http.listen_address=:7474
server.memory.heap.initial_size=512m
server.memory.heap.max_size=512m
server.memory.pagecache.size=256m
dbms.security.auth_enabled=false
EOF
put "$TMP/neo4j.conf" n3 '~/neo4j/conf/neo4j.conf'

# ------------------------- MongoDB (N3) -------------------------
cat > "$TMP/mongod.conf" <<'EOF'
storage:
  dbPath: /home/admin1/mongo-data
  wiredTiger:
    engineConfig:
      cacheSizeGB: 0.3
net:
  bindIp: 0.0.0.0
  port: 27017
processManagement:
  fork: true
systemLog:
  destination: file
  path: /home/admin1/mongo-data/mongod.log
  logAppend: true
EOF
put "$TMP/mongod.conf" n3 '~/mongodb/mongod.conf'
remote n3 'mkdir -p ~/mongo-data'

# ------------------------- Hive Metastore (N1) -------------------------
cat > "$TMP/hive-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name><value>jdbc:mysql://n1:3306/hive_metastore?createDatabaseIfNotExist=true&amp;useSSL=false&amp;allowPublicKeyRetrieval=true&amp;serverTimezone=UTC</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name><value>com.mysql.cj.jdbc.Driver</value></property>
  <property><name>javax.jdo.option.ConnectionUserName</name><value>${HIVE_METASTORE_USER}</value></property>
  <property><name>javax.jdo.option.ConnectionPassword</name><value>${HIVE_METASTORE_PASSWORD}</value></property>
  <property><name>hive.metastore.uris</name><value>thrift://n1:9083</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>/user/hive/warehouse</value></property>
</configuration>
EOF
for node in n1 n2 n3; do
  put "$TMP/hive-site.xml" "$node" '~/hive-3.1.3/conf/hive-site.xml'
  remote "$node" "sed -i '/# DB course native/,/# DBCOURSE_HADOOP_HOME/d' ~/hive-3.1.3/conf/hive-env.sh 2>/dev/null || true; grep -q DBCOURSE_HADOOP_HOME ~/hive-3.1.3/conf/hive-env.sh 2>/dev/null || printf '\\n# DB course native\\nexport HADOOP_HOME=/home/admin1/hadoop-3.3.6\\nexport HIVE_CONF_DIR=/home/admin1/hive-3.1.3/conf\\n# DBCOURSE_HADOOP_HOME\\n' >> ~/hive-3.1.3/conf/hive-env.sh"
done

# ------------------------- Hadoop heap / YARN -------------------------
remote n1 "grep -q DBCOURSE_HEAP ~/hadoop-3.3.6/etc/hadoop/hadoop-env.sh || cat >> ~/hadoop-3.3.6/etc/hadoop/hadoop-env.sh <<'EOH'
# DB course native heap limits
export JAVA_HOME=$JAVA8
export HADOOP_NAMENODE_OPTS=\"-Xmx640m -Xms640m\"
export HADOOP_DATANODE_OPTS=\"-Xmx384m -Xms384m\"
export YARN_RESOURCEMANAGER_OPTS=\"-Xmx384m -Xms384m\"
export YARN_NODEMANAGER_OPTS=\"-Xmx192m -Xms192m\"
EOH"
for node in n2 n3; do
  remote "$node" "grep -q DBCOURSE_HEAP ~/hadoop-3.3.6/etc/hadoop/hadoop-env.sh || cat >> ~/hadoop-3.3.6/etc/hadoop/hadoop-env.sh <<'EOH'
# DB course native heap limits
export JAVA_HOME=$JAVA8
export HADOOP_DATANODE_OPTS=\"-Xmx384m -Xms384m\"
export YARN_NODEMANAGER_OPTS=\"-Xmx192m -Xms192m\"
EOH"
done

for node in n1 n2 n3; do
  mem=1536
  [ "$node" = n1 ] && mem=1024
  remote "$node" "python3 - <<'PY'
from pathlib import Path
p = Path.home() / 'hadoop-3.3.6/etc/hadoop/yarn-site.xml'
s = p.read_text()
import re
s = re.sub(r'(<name>yarn\.nodemanager\.resource\.memory-mb</name><value>)\d+(</value>)', r'\g<1>$mem\g<2>', s)
s = re.sub(r'(<name>yarn\.scheduler\.maximum-allocation-mb</name><value>)\d+(</value>)', r'\g<1>$mem\g<2>', s)
if 'vmem-check-enabled' not in s:
    s = s.replace('</configuration>', '  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>\n</configuration>')
p.write_text(s)
PY"
done

log "configuration written"
