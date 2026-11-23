#!/bin/bash
# Smoke-check the native cluster from the local machine.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

check_http() {
  local url="$1"
  printf '%-55s ' "$url"
  if curl -fsS --noproxy '*' --max-time 5 -o /dev/null "$url"; then echo OK; else echo FAIL; fi
}

check_port() {
  local host="$1" port="$2"
  printf '%-55s ' "$host:$port"
  if timeout 3 bash -c "cat < /dev/null > /dev/tcp/$host/$port" 2>/dev/null; then echo OK; else echo FAIL; fi
}

check_http "http://${N1}:9870"
check_http "http://${N1}:8088"
check_port "$N2" 9092
check_http "http://${N2}:8081"
check_http "http://${N3}:7474"
check_http "http://${N1}:8080/actuator/health"
check_http "http://${N1}:8081/api/health"
check_http "http://${N1}:8082"
check_http "http://${N1}:8083"

log "checking HDFS"
remote n1 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; ~/hadoop-3.3.6/bin/hdfs dfs -ls / | head -20'

log "checking HBase table"
remote n2 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64; echo "list" | ~/hbase/bin/hbase shell -n | grep -E "crowd|TABLE" | head -10'
