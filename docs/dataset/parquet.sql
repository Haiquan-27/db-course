-- Parquet form of the dining-user-behavior v1 dataset.
--
-- Source: file:///data
-- Target: file:///data/parquet
-- Days:   2025-11-26 .. 2026-11-25 (365)
--
-- Reproduce with the S3A jars on the classpath:
--   spark-sql -f parquet.sql
--
-- Parquet is written with zstd. The tables live in the in-memory session
-- catalog — the data files go to an explicit LOCATION and nothing is registered in
-- the shared Hive metastore.

-- The dataset is UTC end to end; this must not depend on the driver JVM default.
SET spark.sql.session.timeZone=UTC;
SET spark.sql.parquet.compression.codec=zstd;

-- Output file count and size are decided per table, from the byte counts in
-- manifest.json: files target 256 MB. The hint on each INSERT is
-- what caps it — AQE coalescing does not apply to these write plans (measured: a
-- 256 MB advisory target plus parallelismFirst=false still wrote 32 files of 30 KB).

-- ══ users ══  (1,000,000 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_users (
  user_id STRING,
  phone STRING,
  nickname STRING,
  gender STRING,
  birth_year INT,
  city STRING,
  province STRING,
  district STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  register_time TIMESTAMP,
  register_channel STRING,
  device_type STRING,
  os_type STRING,
  price_level INT,
  cuisine_pref_top STRING,
  activity_tier STRING,
  is_anonymous BOOLEAN,
  last_active_time TIMESTAMP
) USING csv OPTIONS (path 'file:///data/users', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_users (
  user_id STRING,
  phone STRING,
  nickname STRING,
  gender STRING,
  birth_year INT,
  city STRING,
  province STRING,
  district STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  register_time TIMESTAMP,
  register_channel STRING,
  device_type STRING,
  os_type STRING,
  price_level INT,
  cuisine_pref_top STRING,
  activity_tier STRING,
  is_anonymous BOOLEAN,
  last_active_time TIMESTAMP
) USING parquet LOCATION 'file:///data/parquet/users';

INSERT OVERWRITE TABLE parquet_users
  SELECT /*+ COALESCE(1) */ user_id, phone, nickname, gender, birth_year, city, province, district, latitude, longitude, register_time, register_channel, device_type, os_type, price_level, cuisine_pref_top, activity_tier, is_anonymous, last_active_time FROM csv_users;

-- ══ restaurants ══  (20,945 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_restaurants (
  restaurant_id STRING,
  restaurant_name STRING,
  brand_name STRING,
  is_chain BOOLEAN,
  cuisine STRING,
  price_level INT,
  city STRING,
  province STRING,
  district STRING,
  address STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  avg_rating DOUBLE,
  rating_count INT,
  monthly_sales INT,
  delivery_fee DECIMAL(10,2),
  min_order_amount DECIMAL(10,2),
  avg_delivery_minutes INT,
  open_date DATE,
  business_hours STRING,
  meal_tags STRING,
  scene_tags STRING,
  status STRING
) USING csv OPTIONS (path 'file:///data/restaurants', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_restaurants (
  restaurant_id STRING,
  restaurant_name STRING,
  brand_name STRING,
  is_chain BOOLEAN,
  cuisine STRING,
  price_level INT,
  city STRING,
  province STRING,
  district STRING,
  address STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  avg_rating DOUBLE,
  rating_count INT,
  monthly_sales INT,
  delivery_fee DECIMAL(10,2),
  min_order_amount DECIMAL(10,2),
  avg_delivery_minutes INT,
  open_date DATE,
  business_hours STRING,
  meal_tags STRING,
  scene_tags STRING,
  status STRING
) USING parquet LOCATION 'file:///data/parquet/restaurants';

INSERT OVERWRITE TABLE parquet_restaurants
  SELECT /*+ COALESCE(1) */ restaurant_id, restaurant_name, brand_name, is_chain, cuisine, price_level, city, province, district, address, latitude, longitude, avg_rating, rating_count, monthly_sales, delivery_fee, min_order_amount, avg_delivery_minutes, open_date, business_hours, meal_tags, scene_tags, status FROM csv_restaurants;

-- ══ menu_items ══  (418,975 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_menu_items (
  item_id STRING,
  restaurant_id STRING,
  cuisine STRING,
  category STRING,
  item_name STRING,
  description STRING,
  price DECIMAL(10,2),
  original_price DECIMAL(10,2),
  taste_tags STRING,
  meal_time_tag STRING,
  scene_tag STRING,
  is_signature BOOLEAN,
  is_available BOOLEAN,
  sales_count INT,
  sort_order INT
) USING csv OPTIONS (path 'file:///data/menu_items', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_menu_items (
  item_id STRING,
  restaurant_id STRING,
  cuisine STRING,
  category STRING,
  item_name STRING,
  description STRING,
  price DECIMAL(10,2),
  original_price DECIMAL(10,2),
  taste_tags STRING,
  meal_time_tag STRING,
  scene_tag STRING,
  is_signature BOOLEAN,
  is_available BOOLEAN,
  sales_count INT,
  sort_order INT
) USING parquet LOCATION 'file:///data/parquet/menu_items';

INSERT OVERWRITE TABLE parquet_menu_items
  SELECT /*+ COALESCE(1) */ item_id, restaurant_id, cuisine, category, item_name, description, price, original_price, taste_tags, meal_time_tag, scene_tag, is_signature, is_available, sales_count, sort_order FROM csv_menu_items;

-- ══ orders ══  (59,408,526 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_orders (
  order_id STRING,
  user_id STRING,
  device_id STRING,
  restaurant_id STRING,
  city STRING,
  district STRING,
  status STRING,
  item_count INT,
  total_amount DECIMAL(10,2),
  discount_amount DECIMAL(10,2),
  delivery_fee DECIMAL(10,2),
  actual_amount DECIMAL(10,2),
  payment_method STRING,
  coupon_code STRING,
  create_time TIMESTAMP,
  pay_time TIMESTAMP,
  complete_time TIMESTAMP,
  cancel_time TIMESTAMP,
  cancel_reason STRING,
  refund_time TIMESTAMP,
  remark STRING
) USING csv OPTIONS (path 'file:///data/orders', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_orders (
  order_id STRING,
  user_id STRING,
  device_id STRING,
  restaurant_id STRING,
  city STRING,
  district STRING,
  status STRING,
  item_count INT,
  total_amount DECIMAL(10,2),
  discount_amount DECIMAL(10,2),
  delivery_fee DECIMAL(10,2),
  actual_amount DECIMAL(10,2),
  payment_method STRING,
  coupon_code STRING,
  create_time TIMESTAMP,
  pay_time TIMESTAMP,
  complete_time TIMESTAMP,
  cancel_time TIMESTAMP,
  cancel_reason STRING,
  refund_time TIMESTAMP,
  remark STRING
) USING parquet LOCATION 'file:///data/parquet/orders';

INSERT OVERWRITE TABLE parquet_orders
  SELECT /*+ COALESCE(7) */ order_id, user_id, device_id, restaurant_id, city, district, status, item_count, total_amount, discount_amount, delivery_fee, actual_amount, payment_method, coupon_code, create_time, pay_time, complete_time, cancel_time, cancel_reason, refund_time, remark FROM csv_orders;

-- ══ order_items ══  (148,523,988 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_order_items (
  order_item_id STRING,
  order_id STRING,
  item_id STRING,
  item_name STRING,
  spec_name STRING,
  quantity INT,
  unit_price DECIMAL(10,2),
  subtotal DECIMAL(10,2)
) USING csv OPTIONS (path 'file:///data/order_items', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_order_items (
  order_item_id STRING,
  order_id STRING,
  item_id STRING,
  item_name STRING,
  spec_name STRING,
  quantity INT,
  unit_price DECIMAL(10,2),
  subtotal DECIMAL(10,2)
) USING parquet LOCATION 'file:///data/parquet/order_items';

INSERT OVERWRITE TABLE parquet_order_items
  SELECT /*+ COALESCE(8) */ order_item_id, order_id, item_id, item_name, spec_name, quantity, unit_price, subtotal FROM csv_order_items;

-- ══ reviews ══  (16,987,444 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_reviews (
  review_id STRING,
  order_id STRING,
  user_id STRING,
  restaurant_id STRING,
  rating INT,
  review_text STRING,
  review_time TIMESTAMP,
  reply_text STRING,
  reply_time TIMESTAMP,
  is_anonymous BOOLEAN,
  image_count INT,
  useful_count INT,
  tags STRING
) USING csv OPTIONS (path 'file:///data/reviews', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_reviews (
  review_id STRING,
  order_id STRING,
  user_id STRING,
  restaurant_id STRING,
  rating INT,
  review_text STRING,
  review_time TIMESTAMP,
  reply_text STRING,
  reply_time TIMESTAMP,
  is_anonymous BOOLEAN,
  image_count INT,
  useful_count INT,
  tags STRING
) USING parquet LOCATION 'file:///data/parquet/reviews';

INSERT OVERWRITE TABLE parquet_reviews
  SELECT /*+ COALESCE(2) */ review_id, order_id, user_id, restaurant_id, rating, review_text, review_time, reply_text, reply_time, is_anonymous, image_count, useful_count, tags FROM csv_reviews;

-- ══ ad_impressions ══  (1,161,395,367 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_ad_impressions (
  impression_id STRING,
  ad_id STRING,
  campaign_id STRING,
  advertiser_id STRING,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  placement STRING,
  city STRING,
  district STRING,
  device_type STRING,
  impression_time TIMESTAMP
) USING csv OPTIONS (path 'file:///data/ad_impressions', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_ad_impressions (
  impression_id STRING,
  ad_id STRING,
  campaign_id STRING,
  advertiser_id STRING,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  placement STRING,
  city STRING,
  district STRING,
  device_type STRING,
  impression_time TIMESTAMP
) USING parquet LOCATION 'file:///data/parquet/ad_impressions';

INSERT OVERWRITE TABLE parquet_ad_impressions
  SELECT /*+ COALESCE(53) */ impression_id, ad_id, campaign_id, advertiser_id, user_id, device_id, session_id, placement, city, district, device_type, impression_time FROM csv_ad_impressions;

-- ══ ad_clicks ══  (31,918,629 rows)
CREATE OR REPLACE TEMPORARY VIEW csv_ad_clicks (
  click_id STRING,
  impression_id STRING,
  ad_id STRING,
  campaign_id STRING,
  advertiser_id STRING,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  placement STRING,
  city STRING,
  district STRING,
  device_type STRING,
  click_time TIMESTAMP,
  click_x INT,
  click_y INT,
  viewport_width INT,
  viewport_height INT,
  cost DECIMAL(10,2)
) USING csv OPTIONS (path 'file:///data/ad_clicks', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

CREATE TABLE parquet_ad_clicks (
  click_id STRING,
  impression_id STRING,
  ad_id STRING,
  campaign_id STRING,
  advertiser_id STRING,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  placement STRING,
  city STRING,
  district STRING,
  device_type STRING,
  click_time TIMESTAMP,
  click_x INT,
  click_y INT,
  viewport_width INT,
  viewport_height INT,
  cost DECIMAL(10,2)
) USING parquet LOCATION 'file:///data/parquet/ad_clicks';

INSERT OVERWRITE TABLE parquet_ad_clicks
  SELECT /*+ COALESCE(4) */ click_id, impression_id, ad_id, campaign_id, advertiser_id, user_id, device_id, session_id, placement, city, district, device_type, click_time, click_x, click_y, viewport_width, viewport_height, cost FROM csv_ad_clicks;

-- ══ events ══  (1,692,021,160 rows)
-- Partitioned by event_date; each day mirrors the CSV `dt=` partition of the same
-- name, so a reader can prune to a day on both forms identically.
CREATE TABLE parquet_events (
  event_id STRING,
  event_name STRING,
  event_time TIMESTAMP,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  page_name STRING,
  page_url STRING,
  element_id STRING,
  restaurant_id STRING,
  item_id STRING,
  duration_ms INT,
  referrer STRING,
  utm_source STRING,
  utm_medium STRING,
  utm_campaign STRING,
  city STRING,
  province STRING,
  district STRING,
  device_type STRING,
  os_type STRING,
  app_version STRING,
  properties STRING
) USING parquet PARTITIONED BY (event_date DATE) LOCATION 'file:///data/parquet/events';

-- One view over the whole events tree. `dt` is not a column of the CSV — it is the
-- directory name — but Spark infers it as a partition column from the path (verified
-- on this cluster: `SELECT dt, count(*) … GROUP BY dt` over 2.4 M events, 6 s), and
-- prunes on it, so a statement that names a batch of days reads only those days.
CREATE OR REPLACE TEMPORARY VIEW csv_events (
  event_id STRING,
  event_name STRING,
  event_date DATE,
  event_time TIMESTAMP,
  user_id STRING,
  device_id STRING,
  session_id STRING,
  page_name STRING,
  page_url STRING,
  element_id STRING,
  restaurant_id STRING,
  item_id STRING,
  duration_ms INT,
  referrer STRING,
  utm_source STRING,
  utm_medium STRING,
  utm_campaign STRING,
  city STRING,
  province STRING,
  district STRING,
  device_type STRING,
  os_type STRING,
  app_version STRING,
  properties STRING
) USING csv OPTIONS (path 'file:///data/events', header 'true', quote '"', escape '"', multiLine 'true', mode 'FAILFAST', encoding 'UTF-8');

-- Dynamic, because each statement below covers a batch of days: the default (static)
-- mode needs a partition spec naming one day, and one statement per day is ~40-70 s
-- of overhead each (see the note at the top of this script). Dynamic mode overwrites
-- exactly the partitions the statement's own data contains, so a batch stays
-- re-runnable on its own.
SET spark.sql.sources.partitionOverwriteMode=dynamic;

-- 2025-11-26 … 2026-01-12 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2025-11-26', '2025-11-27', '2025-11-28', '2025-11-29', '2025-11-30', '2025-12-01', '2025-12-02', '2025-12-03', '2025-12-04', '2025-12-05', '2025-12-06', '2025-12-07', '2025-12-08', '2025-12-09', '2025-12-10', '2025-12-11', '2025-12-12', '2025-12-13', '2025-12-14', '2025-12-15', '2025-12-16', '2025-12-17', '2025-12-18', '2025-12-19', '2025-12-20', '2025-12-21', '2025-12-22', '2025-12-23', '2025-12-24', '2025-12-25', '2025-12-26', '2025-12-27', '2025-12-28', '2025-12-29', '2025-12-30', '2025-12-31', '2026-01-01', '2026-01-02', '2026-01-03', '2026-01-04', '2026-01-05', '2026-01-06', '2026-01-07', '2026-01-08', '2026-01-09', '2026-01-10', '2026-01-11', '2026-01-12');

-- 2026-01-13 … 2026-03-01 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-01-13', '2026-01-14', '2026-01-15', '2026-01-16', '2026-01-17', '2026-01-18', '2026-01-19', '2026-01-20', '2026-01-21', '2026-01-22', '2026-01-23', '2026-01-24', '2026-01-25', '2026-01-26', '2026-01-27', '2026-01-28', '2026-01-29', '2026-01-30', '2026-01-31', '2026-02-01', '2026-02-02', '2026-02-03', '2026-02-04', '2026-02-05', '2026-02-06', '2026-02-07', '2026-02-08', '2026-02-09', '2026-02-10', '2026-02-11', '2026-02-12', '2026-02-13', '2026-02-14', '2026-02-15', '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-21', '2026-02-22', '2026-02-23', '2026-02-24', '2026-02-25', '2026-02-26', '2026-02-27', '2026-02-28', '2026-03-01');

-- 2026-03-02 … 2026-04-18 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-03-02', '2026-03-03', '2026-03-04', '2026-03-05', '2026-03-06', '2026-03-07', '2026-03-08', '2026-03-09', '2026-03-10', '2026-03-11', '2026-03-12', '2026-03-13', '2026-03-14', '2026-03-15', '2026-03-16', '2026-03-17', '2026-03-18', '2026-03-19', '2026-03-20', '2026-03-21', '2026-03-22', '2026-03-23', '2026-03-24', '2026-03-25', '2026-03-26', '2026-03-27', '2026-03-28', '2026-03-29', '2026-03-30', '2026-03-31', '2026-04-01', '2026-04-02', '2026-04-03', '2026-04-04', '2026-04-05', '2026-04-06', '2026-04-07', '2026-04-08', '2026-04-09', '2026-04-10', '2026-04-11', '2026-04-12', '2026-04-13', '2026-04-14', '2026-04-15', '2026-04-16', '2026-04-17', '2026-04-18');

-- 2026-04-19 … 2026-06-05 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-04-19', '2026-04-20', '2026-04-21', '2026-04-22', '2026-04-23', '2026-04-24', '2026-04-25', '2026-04-26', '2026-04-27', '2026-04-28', '2026-04-29', '2026-04-30', '2026-05-01', '2026-05-02', '2026-05-03', '2026-05-04', '2026-05-05', '2026-05-06', '2026-05-07', '2026-05-08', '2026-05-09', '2026-05-10', '2026-05-11', '2026-05-12', '2026-05-13', '2026-05-14', '2026-05-15', '2026-05-16', '2026-05-17', '2026-05-18', '2026-05-19', '2026-05-20', '2026-05-21', '2026-05-22', '2026-05-23', '2026-05-24', '2026-05-25', '2026-05-26', '2026-05-27', '2026-05-28', '2026-05-29', '2026-05-30', '2026-05-31', '2026-06-01', '2026-06-02', '2026-06-03', '2026-06-04', '2026-06-05');

-- 2026-06-06 … 2026-07-23 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-06-06', '2026-06-07', '2026-06-08', '2026-06-09', '2026-06-10', '2026-06-11', '2026-06-12', '2026-06-13', '2026-06-14', '2026-06-15', '2026-06-16', '2026-06-17', '2026-06-18', '2026-06-19', '2026-06-20', '2026-06-21', '2026-06-22', '2026-06-23', '2026-06-24', '2026-06-25', '2026-06-26', '2026-06-27', '2026-06-28', '2026-06-29', '2026-06-30', '2026-07-01', '2026-07-02', '2026-07-03', '2026-07-04', '2026-07-05', '2026-07-06', '2026-07-07', '2026-07-08', '2026-07-09', '2026-07-10', '2026-07-11', '2026-07-12', '2026-07-13', '2026-07-14', '2026-07-15', '2026-07-16', '2026-07-17', '2026-07-18', '2026-07-19', '2026-07-20', '2026-07-21', '2026-07-22', '2026-07-23');

-- 2026-07-24 … 2026-09-09 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-07-24', '2026-07-25', '2026-07-26', '2026-07-27', '2026-07-28', '2026-07-29', '2026-07-30', '2026-07-31', '2026-08-01', '2026-08-02', '2026-08-03', '2026-08-04', '2026-08-05', '2026-08-06', '2026-08-07', '2026-08-08', '2026-08-09', '2026-08-10', '2026-08-11', '2026-08-12', '2026-08-13', '2026-08-14', '2026-08-15', '2026-08-16', '2026-08-17', '2026-08-18', '2026-08-19', '2026-08-20', '2026-08-21', '2026-08-22', '2026-08-23', '2026-08-24', '2026-08-25', '2026-08-26', '2026-08-27', '2026-08-28', '2026-08-29', '2026-08-30', '2026-08-31', '2026-09-01', '2026-09-02', '2026-09-03', '2026-09-04', '2026-09-05', '2026-09-06', '2026-09-07', '2026-09-08', '2026-09-09');

-- 2026-09-10 … 2026-10-27 (48 days, ~6453 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-09-10', '2026-09-11', '2026-09-12', '2026-09-13', '2026-09-14', '2026-09-15', '2026-09-16', '2026-09-17', '2026-09-18', '2026-09-19', '2026-09-20', '2026-09-21', '2026-09-22', '2026-09-23', '2026-09-24', '2026-09-25', '2026-09-26', '2026-09-27', '2026-09-28', '2026-09-29', '2026-09-30', '2026-10-01', '2026-10-02', '2026-10-03', '2026-10-04', '2026-10-05', '2026-10-06', '2026-10-07', '2026-10-08', '2026-10-09', '2026-10-10', '2026-10-11', '2026-10-12', '2026-10-13', '2026-10-14', '2026-10-15', '2026-10-16', '2026-10-17', '2026-10-18', '2026-10-19', '2026-10-20', '2026-10-21', '2026-10-22', '2026-10-23', '2026-10-24', '2026-10-25', '2026-10-26', '2026-10-27');

-- 2026-10-28 … 2026-11-25 (29 days, ~3898 MB as Parquet)
INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)
  SELECT /*+ COALESCE(25) */ event_id, event_name, event_time, user_id, device_id, session_id, page_name, page_url, element_id, restaurant_id, item_id, duration_ms, referrer, utm_source, utm_medium, utm_campaign, city, province, district, device_type, os_type, app_version, properties, event_date FROM csv_events
  WHERE dt IN ('2026-10-28', '2026-10-29', '2026-10-30', '2026-10-31', '2026-11-01', '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06', '2026-11-07', '2026-11-08', '2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13', '2026-11-14', '2026-11-15', '2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20', '2026-11-21', '2026-11-22', '2026-11-23', '2026-11-24', '2026-11-25');

-- Done. Row counts should match manifest.json table for table (events are split
-- across partitions, so compare the sum).
