#!/bin/bash
set -e
export PATH=/home/admin1/node-v20/bin:$PATH

DT=$(date +%F)
cd /opt/db-course/data-generator

# Load business seed + bulk data (restaurants, menus, advertisers, campaigns,
# users, id mappings, orders, order items) directly into MySQL.
# This MUST run before mysql-to-ods-dim so dimension sync sees populated tables.
echo "=== Injecting business seed + bulk data (demo: 1000 users / 3 days) ==="
node inject-data.js \
  --users 1000 --days 3 --start-date "$DT" \
  --mysql-host n1 --mysql-user dbcourse --mysql-password dbcourse123
echo "Business data injected (exit=$?)"
