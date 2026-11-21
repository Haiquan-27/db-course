#!/bin/bash
# Run on the local machine: copy the working tree to N1 (excluding .git / node_modules).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

SRC="$(cd "$HERE/../.." && pwd)"
ARCHIVE=/tmp/opencode/db-course-src.tgz
mkdir -p "$(dirname "$ARCHIVE")"
tar -czf "$ARCHIVE" --exclude=.git --exclude=node_modules --exclude=dist -C "$SRC" .
"${scp_cmd[@]}" "$ARCHIVE" "${VM_USER}@${N1}:/tmp/db-course-src.tgz"
remote n1 'rm -rf ~/db-course && mkdir -p ~/db-course && tar -xzf /tmp/db-course-src.tgz -C ~/db-course'
log "source synced to ${VM_USER}@${N1}:${REMOTE_DIR}"
