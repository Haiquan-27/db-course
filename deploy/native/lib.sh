#!/bin/bash
# Shared helpers for native deployment scripts. Source this file, do not execute it.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/hosts.env"

ssh_cmd=(sshpass -p "$VM_PASSWORD" ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=15)
scp_cmd=(sshpass -p "$VM_PASSWORD" scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)

# Run a command on one node: remote <n1|n2|n3> 'bash -c ...'
remote() {
  local host="$1"; shift
  case "$host" in
    n1) ip="$N1" ;; n2) ip="$N2" ;; n3) ip="$N3" ;; *) echo "unknown node $host" >&2; return 1 ;;
  esac
  "${ssh_cmd[@]}" "${VM_USER}@${ip}" "$@"
}

# Run the same command on all three nodes.
remote_all() {
  remote n1 "$@" & remote n2 "$@" & remote n3 "$@" & wait
}

# Copy a local file to one node.
put() {
  local src="$1" host="$2" dst="$3"
  case "$host" in
    n1) ip="$N1" ;; n2) ip="$N2" ;; n3) ip="$N3" ;; *) echo "unknown node $host" >&2; return 1 ;;
  esac
  "${scp_cmd[@]}" "$src" "${VM_USER}@${ip}:${dst}"
}

log() { echo "[$(date '+%H:%M:%S')] $*"; }
