#!/bin/bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export SPARK_HOME=/home/admin1/spark-3.5.9

# Recreate <hive_ods>.t_menu_item with meal_time_tag column.
# ALTER TABLE ADD COLUMNS doesn't support AFTER in Hive, and positional
# INSERT INTO would misalign if we just append the column at the end.
# Dropping and recreating is safe because mysql-to-ods-dim will immediately
# repopulate the table via INSERT OVERWRITE.
HIVE_ODS=ods
echo "=== Migrating Hive schema: recreating $HIVE_ODS.t_menu_item with meal_time_tag ==="
$SPARK_HOME/bin/spark-sql --master local[2] \
  --conf spark.hadoop.fs.defaultFS=hdfs://n1:9000 \
  --conf spark.hadoop.hive.metastore.uris=thrift://n1:9083 \
  --conf spark.sql.warehouse.dir=hdfs://n1:9000/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  -e "DROP TABLE IF EXISTS $HIVE_ODS.t_menu_item; CREATE TABLE $HIVE_ODS.t_menu_item (dish_id STRING, restaurant_id STRING, name STRING, taste_tags STRING, cuisine_tag STRING, meal_time_tag STRING, scene_tag STRING, tags STRING, price DOUBLE) STORED AS ORC LOCATION 'hdfs://n1:9000/user/hive/warehouse/$HIVE_ODS.db/t_menu_item';"
echo "Schema migration completed (exit=$?)"
