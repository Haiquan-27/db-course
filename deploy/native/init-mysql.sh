#!/bin/bash
# Keep MySQL only on N1; stop and disable it on N2/N3 to free ~500 MiB each.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/lib.sh"

TMP="$(mktemp -d /tmp/opencode/mysql-init.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT

cat > "$TMP/init.sql" <<SQL
CREATE DATABASE IF NOT EXISTS db_course_dining DEFAULT CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS db_course_crowd DEFAULT CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS hive_metastore DEFAULT CHARACTER SET utf8mb4;
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'%' IDENTIFIED BY '${MYSQL_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO '${MYSQL_USER}'@'%' WITH GRANT OPTION;
CREATE USER IF NOT EXISTS '${HIVE_METASTORE_USER}'@'%' IDENTIFIED BY '${HIVE_METASTORE_PASSWORD}';
GRANT ALL PRIVILEGES ON hive_metastore.* TO '${HIVE_METASTORE_USER}'@'%';
-- TCP root account retained for tooling compatibility; localhost root stays on
-- socket auth so sudo mysql (used by this script) keeps working on re-runs.
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED WITH mysql_native_password BY '${MYSQL_ROOT_PASSWORD}';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;
SQL

log "stopping MySQL on N2/N3"
for node in n2 n3; do
  remote "$node" 'echo __SUDO_PW__ | sudo -S -p "" bash -c "systemctl stop mysql 2>/dev/null || true; systemctl disable mysql 2>/dev/null || true"'
done

log "opening MySQL on N1 and creating schemas/users"
put "$TMP/init.sql" n1 /tmp/db-course-mysql-init.sql
remote n1 'echo __SUDO_PW__ | sudo -S -p "" bash -c "sed -i \"s/^bind-address.*/bind-address = 0.0.0.0/\" /etc/mysql/mysql.conf.d/mysqld.cnf && systemctl restart mysql && mysql < /tmp/db-course-mysql-init.sql"'

log "loading MySQL table schemas"
put "$HERE/schema/dining.sql" n1 /tmp/db-course-dining-schema.sql
put "$HERE/schema/crowd.sql" n1 /tmp/db-course-crowd-schema.sql
remote n1 'echo __SUDO_PW__ | sudo -S -p "" bash -c "mysql db_course_dining < /tmp/db-course-dining-schema.sql && mysql db_course_crowd < /tmp/db-course-crowd-schema.sql"'

log "MySQL ready on N1 (schemas: db_course_dining, db_course_crowd, hive_metastore)"
