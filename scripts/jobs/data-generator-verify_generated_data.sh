#!/bin/bash
# shellcheck disable=SC1091
source ./.env
set -e

echo "=== Verifying generated data ==="

mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining -e "
SELECT 'restaurants' AS tbl, COUNT(*) AS cnt FROM t_restaurant
UNION ALL
SELECT 'menu_items', COUNT(*) FROM t_menu_item
UNION ALL
SELECT 'users', COUNT(*) FROM t_user
UNION ALL
SELECT 'orders', COUNT(*) FROM t_order
UNION ALL
SELECT 'track_events', COUNT(*) FROM t_track_event;
" 2>/dev/null

echo "Data verification completed."
