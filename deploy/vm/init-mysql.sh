#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"

MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-${MYSQL_PASSWORD:-dbcourse123}}"
MYSQL_USER="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-dbcourse123}"
MYSQL_DATABASE="${MYSQL_DATABASE:-db_course_analytics}"
HIVE_METASTORE_DB="${HIVE_METASTORE_DB:-hive_metastore}"
HIVE_METASTORE_USER="${HIVE_METASTORE_USER:-hive}"
HIVE_METASTORE_PASSWORD="${HIVE_METASTORE_PASSWORD:-$MYSQL_PASSWORD}"

mysql_exec() {
  mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N -B -e "$1"
}

echo "== init mysql users/dbs =="
mysql_exec "CREATE DATABASE IF NOT EXISTS \`$MYSQL_DATABASE\` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
mysql_exec "CREATE DATABASE IF NOT EXISTS \`$HIVE_METASTORE_DB\` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"

# app user
mysql_exec "CREATE USER IF NOT EXISTS '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PASSWORD';"
mysql_exec "ALTER USER '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PASSWORD';"
mysql_exec "GRANT ALL PRIVILEGES ON \`$MYSQL_DATABASE\`.* TO '$MYSQL_USER'@'%';"

# hive metastore user
mysql_exec "CREATE USER IF NOT EXISTS '$HIVE_METASTORE_USER'@'%' IDENTIFIED BY '$HIVE_METASTORE_PASSWORD';"
mysql_exec "ALTER USER '$HIVE_METASTORE_USER'@'%' IDENTIFIED BY '$HIVE_METASTORE_PASSWORD';"
mysql_exec "GRANT ALL PRIVILEGES ON \`$HIVE_METASTORE_DB\`.* TO '$HIVE_METASTORE_USER'@'%';"
mysql_exec "FLUSH PRIVILEGES;"

# apply analytics schema (idempotent)
if [ -f "$REPO_ROOT/deploy/vm/schema/analytics.sql" ]; then
  echo "== apply analytics schema =="
  mysql -uroot -p"$MYSQL_ROOT_PASSWORD" "$MYSQL_DATABASE" < "$REPO_ROOT/deploy/vm/schema/analytics.sql"
fi

echo "== mysql init done =="
mysql_exec "SHOW DATABASES;" | grep -E "(${MYSQL_DATABASE}|${HIVE_METASTORE_DB})" || true
