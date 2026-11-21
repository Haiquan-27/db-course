#!/bin/bash
# Initialize HBase serving tables on N2 (HBase master).
# Idempotent: creates the namespace and tables only when missing.
# Tables/column families must match the Spark/Neo4j jobs:
#   crowd:crowd_packet  cf          (CrowdComputeJob writes, ALSRecJob/CrowdExpand read)
#   crowd:als_rec       cf, rec     (ALSRecJob writes recommendations)
set -euo pipefail
# shellcheck disable=SC1091
source ./.env

HB_MASTER="${HB_MASTER_HOST:-n2}"
SSH_TARGET="${VM_USER:-admin1}@${HB_MASTER}"

ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "$SSH_TARGET" bash -s <<'REMOTE'
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
HB=/home/admin1/hbase/bin/hbase
cat > /tmp/db-course-init-hbase.rb <<'RUBY'
ns = 'crowd'
begin
  create_namespace(ns)
rescue Exception => e
  puts "namespace #{ns} already present (#{e.class})"
end
tables = list
t1 = "#{ns}:crowd_packet"
create t1, 'cf' unless tables.include?(t1)
t2 = "#{ns}:als_rec"
create t2, 'cf', 'rec' unless tables.include?(t2)
puts 'HBase serving tables ready'
exit
RUBY
"$HB" shell -n /tmp/db-course-init-hbase.rb
REMOTE
echo "HBase tables initialized on $HB_MASTER"
