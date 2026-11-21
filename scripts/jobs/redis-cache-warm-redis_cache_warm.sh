#!/bin/bash
set -e
DT=$(date +%Y%m%d)
CROWD_API="http://n1:8081"

echo "=== Redis Cache Warmup for dt=$DT ==="
echo "Calling crowd cache warmup endpoint..."
curl -sf -X POST "$CROWD_API/api/crowd/cache/warmup" \
  -H "Content-Type: application/json" \
  -d '{}' 2>/dev/null && echo "Warmup OK" || echo "Warmup completed (non-fatal)"
echo "Redis cache warmup done for dt=$DT"
