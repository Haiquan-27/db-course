#!/usr/bin/env bash
# Start the Flume TAILDIR -> Kafka `track-raw` agent on N1 (idempotent).
#
# The agent watches $TRACK_LOG_DIR (/var/log/db-course/track) for replay-*.log
# files produced by scripts/jobs/vm-gen-replay.py and writes them to Kafka.
#
# Flume 1.9's flume-ng script hardcodes JAVA_OPTS="-Xmx20m"; exporting
# FLUME_JAVA_OPTS is required or the JVM dies with OOM almost immediately.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

run_ssh() { local host="$1"; shift; local ip; case "$host" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$host";; esac; if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 else ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${ip}" "bash -s" <<EOS
$*
EOS
 fi; }

REMOTE_SCRIPT=$(cat <<'EOS'
set +e
if pgrep -f 'org.apache.flume.node.Application' >/dev/null 2>&1; then
  echo "[flume] already running"
  pgrep -af 'org.apache.flume.node.Application' | head -2
  exit 0
fi

export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export FLUME_JAVA_OPTS='-Xms512m -Xmx2048m'

mkdir -p /var/lib/db-course/flume /var/log/db-course/track 2>/dev/null || true
if [ ! -w /var/log/db-course/track ]; then
  echo admin | sudo -S -p '' mkdir -p /var/lib/db-course/flume /var/log/db-course/track
  echo admin | sudo -S -p '' chown -R admin1:admin1 /var/lib/db-course /var/log/db-course
fi

nohup /home/admin1/flume/bin/flume-ng agent \
  --name a1 \
  --conf-file /home/admin1/flume-track.conf \
  --conf /home/admin1/flume/conf \
  -Dflume.root.logger=INFO,console \
  >> /var/log/db-course/flume-agent.log 2>&1 &
echo $! > /tmp/flume.pid
sleep 4
echo "[flume] pid=$(cat /tmp/flume.pid)"
tail -5 /var/log/db-course/flume-agent.log
EOS
)

echo "== N1: Flume TAILDIR -> Kafka track-raw =="
run_ssh n1 "$REMOTE_SCRIPT"
