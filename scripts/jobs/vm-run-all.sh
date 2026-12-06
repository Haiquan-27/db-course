#!/bin/bash
# Run all VM Spark stages in dependency order.
# Usage:
#   bash scripts/jobs/vm-run-all.sh --dt-from 2026-11-23 --dt-to 2026-11-25
#   bash scripts/jobs/vm-run-all.sh --from dwd-build --dt-from ... --dt-to ...
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ALL_STAGES=(dataset-to-ods id-map dim-to-hbase dwd-build dws-build ads-build ads-to-mysql)
FROM=""; SKIP=(); PASS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --from) FROM="$2"; shift 2 ;;
    --skip) SKIP+=("$2"); shift 2 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) PASS+=("$1"); shift ;;
  esac
done
if [ -n "$FROM" ]; then
  found=0; for s in "${ALL_STAGES[@]}"; do [ "$s" = "$FROM" ] && found=1; done
  [ "$found" = "1" ] || { echo "unknown --from: $FROM" >&2; exit 1; }
fi
running=0; [ -z "$FROM" ] && running=1
for s in "${ALL_STAGES[@]}"; do
  [ "$s" = "$FROM" ] && running=1
  [ "$running" = "1" ] || continue
  for k in ${SKIP+"${SKIP[@]}"}; do [ "$k" = "$s" ] && { echo "skip $s"; continue 2; }; done
  echo ""; echo "########################  $s  ########################"
  bash "$HERE/vm-run-stage.sh" "$s" ${PASS+"${PASS[@]}"}
done
echo "ALL STAGES DONE"
