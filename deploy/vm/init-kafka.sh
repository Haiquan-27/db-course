#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"

export KAFKA_HOME="${KAFKA_HOME:-/home/admin1/kafka}"
export PATH="$KAFKA_HOME/bin:$PATH"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-n2:9092}"
KT="${KAFKA_HOME}/bin/kafka-topics.sh"
[ -x "$KT" ] || KT="kafka-topics.sh"

echo "== Kafka topics on $BOOTSTRAP =="
$KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic track-raw --partitions 16 --replication-factor 1 \
  --config cleanup.policy=delete --config retention.ms=604800000 --config retention.bytes=107374182400 --config compression.type=producer || true
$KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic track-clean --partitions 8 --replication-factor 1 \
  --config cleanup.policy=delete --config retention.ms=259200000 --config retention.bytes=53687091200 --config compression.type=snappy || true
$KT --bootstrap-server "$BOOTSTRAP" --list
