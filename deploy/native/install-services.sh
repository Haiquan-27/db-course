#!/bin/bash
# Install the systemd units and nginx config on N1.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

for unit in "$HERE"/systemd/*.service; do
  put "$unit" n1 "/tmp/$(basename "$unit")"
done
put "$HERE/nginx.conf" n1 /tmp/db-course-nginx.conf

remote n1 'echo __SUDO_PW__ | sudo -S -p "" bash -c "mkdir -p /var/log/db-course/track; chown -R admin1:admin1 /var/log/db-course; cp /tmp/*.service /etc/systemd/system/; cp /tmp/db-course-nginx.conf /etc/nginx/sites-available/db-course; rm -f /etc/nginx/sites-enabled/default; ln -sf /etc/nginx/sites-available/db-course /etc/nginx/sites-enabled/db-course; systemctl daemon-reload"'
log "systemd units and nginx config installed on N1"
