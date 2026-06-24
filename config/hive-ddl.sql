-- =============================================================================
-- Hive DDL — db-course Crowd Packet System
-- Data Warehouse Layered Architecture: ODS -> DWD -> DWS -> ADS
--
-- Usage:
--   hive -f hive-ddl.sql
--
-- Note:
--   ODS  stores raw/flattened track events (Parquet, dt+hour partitions)
--   DWD  stores cleaned/deduped event and behavior fact tables (ORC, dt)
--   DWS  stores user tag wide table  (ORC, dt)
--   ADS  stores crowd packet results  (ORC, dt)
-- =============================================================================

-- =============================================================================
-- ODS Layer — Operational Data Store (raw data)
-- =============================================================================

-- Drop existing table if re-running
DROP TABLE IF EXISTS ods_track_event;

-- Flink ETL writes Parquet files to HDFS; this external table maps them.
-- Partitions: dt (yyyyMMdd) + hour (HH) — aligned with Flink DateTimeBucketAssigner
CREATE EXTERNAL TABLE ods_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
    session_id      STRING,
    event_type      STRING,
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING,
    duration_ms     INT,
    city            STRING,
    district        STRING,
    device_type     STRING,
    os_type         STRING,
    extra_data      STRING,
    event_time      STRING,
    ip              STRING,
    user_agent      STRING,
    referrer        STRING,
    utm_source      STRING,
    utm_medium      STRING,
    utm_campaign    STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs:///warehouse/ods/track_event'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'external.table.purge' = 'true'
);

DESCRIBE ods_track_event;

-- =============================================================================
-- DWD Layer — Detail Warehouse Data (cleaned fact tables)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- dwd_track_event — Cleaned track event fact table
-- One row per validated event, duplicates removed, NULL event_type filtered
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS dwd_track_event;

CREATE EXTERNAL TABLE dwd_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
    session_id      STRING,
    event_type      STRING,
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING,
    duration_ms     INT,
    city            STRING,
    district        STRING,
    device_type     STRING,
    os_type         STRING,
    extra_data      STRING,
    event_time      TIMESTAMP,
    ip              STRING,
    user_agent      STRING,
    referrer        STRING,
    utm_source      STRING,
    utm_medium      STRING,
    utm_campaign    STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION 'hdfs:///warehouse/dwd/track_event'
TBLPROPERTIES (
    'orc.compress' = 'SNAPPY',
    'orc.create.index' = 'true',
    'external.table.purge' = 'true'
);

DESCRIBE dwd_track_event;

-- ---------------------------------------------------------------------------
-- dwd_user_behavior — Aggregated daily user behavior fact table
-- One row per user per day, summarizing page views, clicks, searches, orders
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS dwd_user_behavior;

CREATE EXTERNAL TABLE dwd_user_behavior (
    device_id           STRING,
    user_id             STRING,
    action_date         STRING,
    hour                INT,
    pv                  INT,
    click_count         INT,
    search_count        INT,
    order_count         INT,
    total_duration      BIGINT,
    viewed_restaurants  STRING,   -- JSON array of restaurant_ids
    search_keywords     STRING    -- JSON array of search keywords
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION 'hdfs:///warehouse/dwd/user_behavior'
TBLPROPERTIES (
    'orc.compress' = 'SNAPPY',
    'external.table.purge' = 'true'
);

DESCRIBE dwd_user_behavior;

-- =============================================================================
-- DWS Layer — Data Warehouse Service (light aggregation / user tags)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- dws_user_tag — User tag wide table
-- One row per user, combining demographic, preference, behavior, and device tags
-- Populated by Spark TagExtractionJob
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_user_tag;

CREATE EXTERNAL TABLE dws_user_tag (
    device_id           STRING,
    user_id             STRING,
    -- 基础属性 (Basic attributes)
    city                STRING,
    district            STRING,
    -- 偏好标签 (Preference tags — format: tag_id:weight, comma separated)
    cuisine_tags        STRING,   -- "火锅:0.8,川菜:0.6,日料:0.3"
    taste_tags          STRING,   -- "辣:0.9,甜:0.2,清淡:0.4"
    -- 行为标签 (Behavior tags)
    active_meal         STRING,   -- "dinner,lunch" (active meal periods)
    price_level         INT,      -- Average order price level (1-5)
    order_freq          STRING,   -- "high|medium|low|churn"
    -- 场景标签 (Scene tags)
    meal_scene          STRING,   -- "family,business" (dining scenes)
    -- 设备 (Device info)
    device_type         STRING,   -- "mobile|desktop|tablet"
    os_type             STRING,   -- "ios|android|windows|mac"
    -- 统计指标 (Aggregated metrics)
    total_orders_30d    INT,
    total_spend_30d     DECIMAL(10,2),
    avg_order_value     DECIMAL(8,2),
    -- RFM segmentation
    recency_days        INT,       -- Days since last order
    frequency_30d       INT,       -- Number of orders in 30 days
    monetary_30d        DECIMAL(10,2),  -- Total spend in 30 days
    r_score             INT,       -- Recency score (1-5)
    f_score             INT,       -- Frequency score (1-5)
    m_score             INT,       -- Monetary score (1-5)
    rfm_segment         STRING,    -- champions|loyal|new_promising|potential_loyal|at_risk|cant_lose|lost|average
    -- User lifecycle
    lifecycle_stage     STRING,    -- new|active|dormant|lost
    days_since_last_event  INT,
    days_since_last_order  INT,
    days_since_first_event INT,
    -- Funnel conversion
    search_count            INT,
    detail_count            INT,
    cart_count              INT,
    order_count             INT,
    pay_count               INT,
    search_to_detail_rate   DECIMAL(5,4),
    detail_to_cart_rate     DECIMAL(5,4),
    cart_to_order_rate      DECIMAL(5,4),
    order_to_pay_rate       DECIMAL(5,4),
    overall_conversion_rate DECIMAL(5,4),
    -- Temporal patterns
    weekend_pct         DECIMAL(5,2),  -- Percentage of weekend events
    temporal_pattern    STRING,        -- weekend_oriented|weekday_oriented|balanced
    -- Device behavior
    device_switch_count INT,           -- Number of distinct device types used
    -- Graph-enriched dimensions
    neighbor_count      INT,           -- Neo4j graph neighbor count
    influence_score     DOUBLE,        -- Social influence score
    graph_segment       STRING,        -- social_influencer|community_hub|isolated|null
    tag_gen_date        STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION 'hdfs:///warehouse/dws/user_tag'
TBLPROPERTIES (
    'orc.compress' = 'SNAPPY',
    'orc.bloom.filter.columns' = 'user_id,device_id,city',
    'external.table.purge' = 'true'
);

DESCRIBE dws_user_tag;

-- =============================================================================
-- ADS Layer — Application Data Store (crowd packet results)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- ads_crowd_packet — Crowd packet wide table
-- One row per user-crowd membership, with all tags that triggered inclusion
-- Populated by Spark CrowdComputeJob
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_crowd_packet;

CREATE EXTERNAL TABLE ads_crowd_packet (
    crowd_id        STRING,
    user_id         STRING,
    device_id       STRING,
    crowd_name      STRING,
    tags            STRING,    -- Hit crowd tags (JSON array)
    freshness_score DOUBLE,    -- Time-decay freshness (1.0 = fresh, decays to ~0)
    add_time        TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ads/crowd_packet'
TBLPROPERTIES (
    'orc.compress' = 'SNAPPY',
    'orc.bloom.filter.columns' = 'crowd_id,user_id',
    'external.table.purge' = 'true'
);

DESCRIBE ads_crowd_packet;

-- ---------------------------------------------------------------------------
-- ads_als_rec — ALS personalized recommendation results
-- One row per (user, restaurant, rank), with data provenance tracking.
-- Populated by Spark ALSRecJob
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_als_rec;

CREATE EXTERNAL TABLE ads_als_rec (
    user_id           STRING,
    restaurant_id     STRING,
    predicted_rating  DOUBLE,
    rank              INT,
    data_source       STRING,   -- 'behavior', 'crowd_aug', 'mixed'
    model_version     STRING,
    rec_gen_date      STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ads/als_rec'
TBLPROPERTIES (
    'orc.compress' = 'SNAPPY',
    'orc.bloom.filter.columns' = 'user_id,restaurant_id',
    'external.table.purge' = 'true'
);

DESCRIBE ads_als_rec;

-- =============================================================================
-- Post-DDL verification
-- =============================================================================
SHOW TABLES;
