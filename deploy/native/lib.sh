#!/bin/bash
# Shared helpers for native deployment scripts. Source this file, do not execute it.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck disable=SC1091
source "$HERE/hosts.env"
# shellcheck disable=SC1091
source "$REPO_ROOT/.env"

# From the local machine use sshpass (password auth). From N1 there is no
# sshpass, but N1 -> N2/N3 passwordless SSH is already configured, so fall
# back to plain ssh/scp.
# -n keeps ssh from consuming the caller's stdin (important when these helpers
# are used inside a piped/heredoc script, and for parallel remote_all).
if command -v sshpass >/dev/null 2>&1; then
  ssh_cmd=(sshpass -p "$VM_PASSWORD" ssh -n -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=15)
  scp_cmd=(sshpass -p "$VM_PASSWORD" scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)
else
  ssh_cmd=(ssh -n -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=15)
  scp_cmd=(scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)
fi

# Run a command on one node: remote <n1|n2|n3> 'bash -c ...'
# The token __SUDO_PW__ in the command is replaced with the sudo password from
# .env, so no plaintext password appears in tracked scripts.
remote() {
  local host="$1"; shift
  case "$host" in
    n1) ip="$N1" ;; n2) ip="$N2" ;; n3) ip="$N3" ;; *) echo "unknown node $host" >&2; return 1 ;;
  esac
  local cmd
  printf -v cmd '%s' "${1//__SUDO_PW__/$VM_PASSWORD}"
  shift
  "${ssh_cmd[@]}" "${VM_USER}@${ip}" "$cmd" "$@"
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
