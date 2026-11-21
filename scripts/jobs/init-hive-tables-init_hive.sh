#!/bin/bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export SPARK_HOME=/home/admin1/spark-3.5.9

HDFS="hdfs://n1:9000"
WH="$HDFS/user/hive/warehouse"

# Shared Hive databases (single instance).
ODS="ods"
DWS="dws"
ADS="ads"

$SPARK_HOME/bin/spark-sql --master local[4] \
  --conf spark.hadoop.fs.defaultFS=$HDFS \
  --conf spark.hadoop.hive.metastore.uris=thrift://n1:9083 \
  --conf spark.sql.warehouse.dir=$WH \
  --conf spark.sql.catalogImplementation=hive \
  -e "
DROP DATABASE IF EXISTS $ODS CASCADE;
DROP DATABASE IF EXISTS $DWS CASCADE;
DROP DATABASE IF EXISTS $ADS CASCADE;
CREATE DATABASE $ODS LOCATION '$WH/$ODS.db';
CREATE DATABASE $DWS LOCATION '$WH/$DWS.db';
CREATE DATABASE $ADS LOCATION '$WH/$ADS.db';

CREATE TABLE IF NOT EXISTS $ODS.ods_track_event (
  event_id STRING, device_id STRING, user_id STRING, event_type STRING,
  page_url STRING, element_id STRING, restaurant_id STRING, duration_ms INT,
  city STRING, district STRING, device_type STRING, os_type STRING,
  extra_data STRING, event_time STRING, ip STRING, user_agent STRING
) PARTITIONED BY (dt STRING, hour STRING) STORED AS ORC
LOCATION '$WH/$ODS.db/ods_track_event';

CREATE TABLE IF NOT EXISTS $ODS.t_restaurant (
  restaurant_id STRING, name STRING, cuisine_type STRING, price_level INT,
  city STRING, district STRING, tags STRING, avg_rating DOUBLE
) STORED AS ORC LOCATION '$WH/$ODS.db/t_restaurant';

CREATE TABLE IF NOT EXISTS $ODS.t_menu_item (
  dish_id STRING, restaurant_id STRING, name STRING, taste_tags STRING,
  cuisine_tag STRING, meal_time_tag STRING, scene_tag STRING, tags STRING, price DOUBLE
) STORED AS ORC LOCATION '$WH/$ODS.db/t_menu_item';

CREATE TABLE IF NOT EXISTS $ODS.t_order (
  order_id STRING, user_id STRING, device_id STRING, restaurant_id STRING,
  total_amount DOUBLE, actual_amount DOUBLE, status STRING, create_time STRING
) STORED AS ORC LOCATION '$WH/$ODS.db/t_order';

CREATE TABLE IF NOT EXISTS $DWS.dws_user_tag (
  user_id STRING, device_id STRING, cuisine_tags STRING, taste_tags STRING,
  active_meal STRING, price_level INT, order_freq STRING, meal_scene STRING,
  device_type STRING, os_type STRING, total_events_30d BIGINT,
  total_orders_30d BIGINT, total_spend_30d DOUBLE, avg_order_value DOUBLE,
  city STRING, district STRING, tag_gen_date STRING
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$DWS.db/dws_user_tag';

CREATE TABLE IF NOT EXISTS $ADS.ads_crowd_packet (
  crowd_id STRING, user_id STRING, device_id STRING, crowd_name STRING,
  tags STRING, add_time TIMESTAMP
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_crowd_packet';

CREATE TABLE IF NOT EXISTS $ADS.ads_als_rec (
  user_id STRING, device_id STRING, restaurant_id STRING,
  predicted_score DOUBLE, rank INT
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_als_rec';
"
echo "Hive tables created/verified for $ODS/$DWS/$ADS."
