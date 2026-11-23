#!/bin/bash
set -e
echo "=== Cancelling existing Flink ETL job (if any) ==="
FLINK_JM="http://n2:8081"

# Get running jobs
RUNNING=$(curl -sf "$FLINK_JM/jobs/overview" 2>/dev/null | python3 -c "
import sys, json
data = json.load(sys.stdin)
jobs = data.get('jobs', [])
for j in jobs:
    if j.get('state') == 'RUNNING' and 'Track Event ETL' in j.get('name', ''):
        print(j['jid'])
" 2>/dev/null || echo "")

if [ -n "$RUNNING" ]; then
  for JID in $RUNNING; do
    echo "Cancelling job $JID..."
    curl -sf -X PATCH "$FLINK_JM/jobs/$JID?mode=cancel" 2>/dev/null && echo "Cancelled" || echo "Cancel failed (may already be stopped)"
    sleep 5
  done
else
  echo "No running ETL job found."
fi
echo "Cancel step completed."
