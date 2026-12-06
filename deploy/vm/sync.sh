#!/usr/bin/env bash
# Sync local vm-3host-master working copy to N1 (source of truth for builds/deploy).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/lib.sh"

HOST="${1:-n1}"
REMOTE_DIR="${REMOTE_REPO:-/home/admin1/db-course}"

echo "== sync $REPO_ROOT -> ${HOST}:$REMOTE_DIR =="
run_rsync() {
  local ip
  case "$HOST" in n1|$N1_IP) ip="$N1_IP";; n2|$N2_IP) ip="$N2_IP";; n3|$N3_IP) ip="$N3_IP";; *) ip="$HOST";; esac
  local ssh_cmd="ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null"
  if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then
    ssh_cmd="sshpass -p ${VM_PASSWORD} ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null"
  fi
  rsync -az --delete \
    --exclude '.git/' \
    --exclude 'target/' \
    --exclude 'node_modules/' \
    --exclude 'dist/' \
    --exclude '.idea/' \
    --exclude '.vscode/' \
    --exclude '.env' \
    --exclude 'deploy/vm/.env' \
    -e "$ssh_cmd" \
    "$REPO_ROOT/" "${VM_USER}@${ip}:${REMOTE_DIR}/"
}

if command -v rsync >/dev/null 2>&1; then
  run_rsync
else
  echo "rsync not found, using tar+ssh fallback"
  case "$HOST" in n1|$N1_IP) IP="$N1_IP";; n2|$N2_IP) IP="$N2_IP";; n3|$N3_IP) IP="$N3_IP";; *) IP="$HOST";; esac
  tar --exclude='.git' --exclude='target' --exclude='node_modules' --exclude='dist' --exclude='.env' --exclude='deploy/vm/.env' -C "$REPO_ROOT" -czf - . |     if command -v sshpass >/dev/null 2>&1 && [ -n "${VM_PASSWORD:-}" ]; then SSHPASS="$VM_PASSWORD" sshpass -e ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${IP}" "mkdir -p '$REMOTE_DIR' && tar -xzf - -C '$REMOTE_DIR'"; else ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "${VM_USER}@${IP}" "mkdir -p '$REMOTE_DIR' && tar -xzf - -C '$REMOTE_DIR'"; fi
fi

echo "== synced =="
