#!/bin/bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export SPARK_HOME=/home/admin1/spark-3.5.9

HDFS="hdfs://n1:9000"
WH="$HDFS/user/hive/warehouse"

# Shared Hive databases (single instance).
ODS="ods"
DWD="dwd"
DWS="dws"
ADS="ads"

# ---------------------------------------------------------------------------
# Schema is aligned with the Spark jobs (and config/hive-ddl.sql):
#   - ods_track_event : 21 columns, ORC, dt/hour partitions (KafkaToOdsJob)
#   - dwd_track_event : 21 columns, event_time TIMESTAMP, dt partition (DwdJob)
#   - dws_user_tag    : 44 columns, dt partition (TagExtractionJob)
#   - ads_crowd_packet: 7 columns, dt partition (CrowdComputeJob)
#   - ads_als_rec     : 5 columns, dt partition (ALSRecJob)
# INSERT ... SELECT is POSITIONAL, so column order here must exactly match the
# SELECT list in each job. See DwdJob / TagExtractionJob / CrowdComputeJob.
# ---------------------------------------------------------------------------
$SPARK_HOME/bin/spark-sql --master local[4] \
  --conf spark.hadoop.fs.defaultFS=$HDFS \
  --conf spark.hadoop.hive.metastore.uris=thrift://n1:9083 \
  --conf spark.sql.warehouse.dir=$WH \
  --conf spark.sql.catalogImplementation=hive \
  -e "
-- Do NOT DROP here: boot.sh calls this script on every start and dropping
-- would wipe the Hive tables (and all intermediate data) each time.
CREATE DATABASE IF NOT EXISTS $ODS LOCATION '$WH/$ODS.db';
CREATE DATABASE IF NOT EXISTS $DWD LOCATION '$WH/$DWD.db';
CREATE DATABASE IF NOT EXISTS $DWS LOCATION '$WH/$DWS.db';
CREATE DATABASE IF NOT EXISTS $ADS LOCATION '$WH/$ADS.db';

-- ===================== ODS layer =====================
CREATE TABLE IF NOT EXISTS $ODS.ods_track_event (
  event_id STRING, device_id STRING, user_id STRING, session_id STRING,
  event_type STRING, page_url STRING, element_id STRING, restaurant_id STRING,
  duration_ms INT, city STRING, district STRING, device_type STRING,
  os_type STRING, extra_data STRING, event_time STRING, ip STRING,
  user_agent STRING, referrer STRING, utm_source STRING, utm_medium STRING,
  utm_campaign STRING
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

-- ===================== DWD layer =====================
-- Cleaned/deduped event fact table. Column order == DwdJob INSERT SELECT.
CREATE TABLE IF NOT EXISTS $DWD.dwd_track_event (
  event_id STRING, device_id STRING, user_id STRING, session_id STRING,
  event_type STRING, page_url STRING, element_id STRING, restaurant_id STRING,
  duration_ms INT, city STRING, district STRING, device_type STRING,
  os_type STRING, extra_data STRING, event_time TIMESTAMP, ip STRING,
  user_agent STRING, referrer STRING, utm_source STRING, utm_medium STRING,
  utm_campaign STRING
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$DWD.db/dwd_track_event';

-- ===================== DWS layer =====================
-- 44 data columns; order == TagExtractionJob INSERT SELECT list.
CREATE TABLE IF NOT EXISTS $DWS.dws_user_tag (
  user_id STRING, device_id STRING, cuisine_tags STRING, taste_tags STRING,
  active_meal STRING, price_level INT, order_freq STRING, meal_scene STRING,
  device_type STRING, os_type STRING,
  total_events_30d BIGINT, total_orders_30d BIGINT, total_spend_30d DOUBLE,
  avg_order_value DOUBLE, city STRING, district STRING,
  recency_days INT, frequency_30d INT, monetary_30d DOUBLE,
  r_score INT, f_score INT, m_score INT, rfm_segment STRING,
  lifecycle_stage STRING, days_since_last_event INT, days_since_last_order INT,
  days_since_first_event INT, search_count INT, detail_count INT, cart_count INT,
  order_count INT, pay_count INT,
  search_to_detail_rate DOUBLE, detail_to_cart_rate DOUBLE,
  cart_to_order_rate DOUBLE, order_to_pay_rate DOUBLE,
  overall_conversion_rate DOUBLE, weekend_pct DOUBLE, temporal_pattern STRING,
  device_switch_count INT, neighbor_count INT, influence_score DOUBLE,
  graph_segment STRING, tag_gen_date STRING
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$DWS.db/dws_user_tag';

-- ===================== ADS layer =====================
-- Order == CrowdComputeJob INSERT SELECT (freshness_score before tags).
CREATE TABLE IF NOT EXISTS $ADS.ads_crowd_packet (
  crowd_id STRING, user_id STRING, device_id STRING, crowd_name STRING,
  freshness_score DOUBLE, tags STRING, add_time TIMESTAMP
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_crowd_packet';

-- Order == ALSRecJob INSERT SELECT.
CREATE TABLE IF NOT EXISTS $ADS.ads_als_rec (
  user_id STRING, device_id STRING, restaurant_id STRING,
  predicted_score DOUBLE, rank INT
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_als_rec';
"
echo "Hive tables created/verified for $ODS/$DWD/$DWS/$ADS."
