-- =============================================================================
-- Hive DDL — db-course 用户行为分析平台
-- 分层：ODS → DWD → DWS → ADS
--
-- 用法：
--   spark-sql -i hive-ddl.sql          （或 hive -f hive-ddl.sql）
--   集群里由 scripts/jobs/init-hive-tables.sh 调起（helm hook 也会跑一次）
--
-- ⚠️ 这个文件有两份，必须**逐字节一致**：
--     config/hive-ddl.sql
--     deploy/helm/db-course/files/hive/hive-ddl.sql
--   CI 的 guard-no-legacy-refs 里有一条 diff 检查，改了这里忘了那里会红。
--
-- 存储基座：hdfs:///warehouse —— 注意这是**占位形状**，不是最终地址。
--   数仓实际落在 NFS 共享盘上，最终 URI 由 chart 的 storage.warehouse.uri 给出
--   （values.yaml 的 storage 一节写了为什么数仓不在 S3 上）。
--   这里写成 hdfs:///... 而不是直接写 file:///...，是为了让同一份 DDL 既能在集群里
--   跑（hooks/hive-init.yaml 把这段前缀 sed 成 storage.warehouse.uri），也能在本地
--   docker-compose 上跑（hdfs:///path 会落到 fs.defaultFS 指向的 namenode）。
--   结论：**换基座只改 chart 一处**，下面十处 LOCATION 不动。
--
--   ODS 是 EXTERNAL 外表 —— 文件由 Spark 作业写出，表只描述位置与格式。
--   'external.table.purge'='false' ⇒ DROP TABLE 不删文件。默认值是 true，
--   那是"drop 顺手把 71GB 数据一起抹掉"的经典事故现场，这里显式关掉。
--
-- 数据来源（两腿汇到同一个 ODS）：
--   批腿  数据集 parquet（PVC /data/parquet，只读）→ DatasetToOdsJob → ORC
--   实时腿 回放器 → Flume → Kafka → Flink + HBase id-mapping → ods.track_stream
--   下游 DWD 把两腿按 event_id 去重合并（批腿是权威副本，实时腿补当天增量）。
--
-- 时间口径：数据集全程 UTC。所有 dt/event_date 都是 UTC 日期；
--   Spark 侧固定 SET spark.sql.session.timeZone=UTC，否则整体偏 8 小时。
-- =============================================================================

CREATE DATABASE IF NOT EXISTS ods;
CREATE DATABASE IF NOT EXISTS dwd;
CREATE DATABASE IF NOT EXISTS dws;
CREATE DATABASE IF NOT EXISTS ads;

-- =============================================================================
-- ODS 层 —— 贴源，列名就是数据集的公开列名
-- =============================================================================
-- 为什么直接用数据集的列名（event_name / properties / item_id / page_name），
-- 而不是换成内部那套（event_type / extra_data / dish_id）：
--   贴源层的价值就在于"能和原始数据逐列对上"。中间加一层改名，等于每次对数
--   都要在脑子里做一次翻译，出了问题也说不清是采集错了还是改名错了。
--   改名只发生在一处 —— 回放器：它把 event_name 写成 Flink 认得的事件类型，
--   因为实时腿的 schema 是 Flink DTO 定的。
--
-- 列定义与 dataset 的 parquet.sql 逐列对齐（类型也一致），这样
--   CREATE EXTERNAL TABLE … LOCATION '/data/parquet/<table>'
-- 可以直接跑通、直接和 DatasetToOdsJob 的产出对账。改动这里必须同时改
-- docs/dataset/parquet.sql 的参照说明。
-- =============================================================================

-- ---------- ods.users（1,000,000 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.users (
    user_id           STRING      COMMENT 'u_ 前缀的定长文本，不是数字',
    phone             STRING      COMMENT '11 位手机号；游客账号为空',
    nickname          STRING,
    gender            STRING      COMMENT 'male/female',
    birth_year        INT         COMMENT '约 8% 为空',
    city              STRING,
    province          STRING,
    district          STRING,
    latitude          DOUBLE,
    longitude         DOUBLE,
    register_time     TIMESTAMP   COMMENT 'UTC',
    register_channel  STRING      COMMENT 'app_store/wechat_mini/h5/web/friend_invite',
    device_type       STRING      COMMENT 'mobile/desktop/tablet',
    os_type           STRING      COMMENT 'android/ios/windows/mac',
    price_level       INT         COMMENT '习惯消费档位 1-5',
    cuisine_pref_top  STRING,
    activity_tier     STRING      COMMENT 'very_active/active/casual/dormant',
    is_anonymous      BOOLEAN     COMMENT '游客账号（未绑手机）',
    last_active_time  TIMESTAMP   COMMENT 'UTC'
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/users'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.restaurants（20,945 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.restaurants (
    restaurant_id       STRING    COMMENT 'r_ 前缀',
    restaurant_name     STRING,
    brand_name          STRING    COMMENT '连锁品牌；独立店为空',
    is_chain            BOOLEAN,
    cuisine             STRING,
    price_level         INT,
    city                STRING,
    province            STRING,
    district            STRING,
    address             STRING,
    latitude            DOUBLE,
    longitude           DOUBLE,
    avg_rating          DOUBLE    COMMENT '约 3% 为空',
    rating_count        INT,
    monthly_sales       INT       COMMENT '近 30 天订单量',
    delivery_fee        DECIMAL(10,2),
    min_order_amount    DECIMAL(10,2),
    avg_delivery_minutes INT,
    open_date           DATE,
    business_hours      STRING,
    meal_tags           STRING    COMMENT '逗号分隔的供餐时段',
    scene_tags          STRING    COMMENT '逗号分隔的用餐场景',
    status              STRING    COMMENT 'open/paused/closed'
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/restaurants'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.menu_items（418,975 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.menu_items (
    item_id         STRING      COMMENT 'dish_ 前缀',
    restaurant_id   STRING,
    cuisine         STRING      COMMENT '菜系（数据集里冗余了一份）',
    category        STRING      COMMENT '菜品分类',
    item_name       STRING,
    description     STRING,
    price           DECIMAL(10,2),
    original_price  DECIMAL(10,2),
    taste_tags      STRING,
    meal_time_tag   STRING,
    scene_tag       STRING,
    is_signature    BOOLEAN,
    is_available    BOOLEAN,
    sales_count     INT,
    sort_order      INT
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/menu_items'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.orders（59,408,526 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.orders (
    order_id        STRING,
    user_id         STRING,
    device_id       STRING,
    restaurant_id   STRING,
    city            STRING,
    district        STRING,
    status          STRING      COMMENT 'pending/paid/cooking/delivering/completed/cancelled/refunded',
    item_count      INT,
    total_amount    DECIMAL(10,2) COMMENT '折前合计',
    discount_amount DECIMAL(10,2),
    delivery_fee    DECIMAL(10,2),
    actual_amount   DECIMAL(10,2) COMMENT '实付；退款单为负数',
    payment_method  STRING      COMMENT 'alipay/wechat/card；未支付为空',
    coupon_code     STRING      COMMENT '约 70% 为空',
    create_time     TIMESTAMP   COMMENT 'UTC，下单时间',
    pay_time        TIMESTAMP   COMMENT 'UTC，支付时间；这是"支付"口径的依据',
    complete_time   TIMESTAMP   COMMENT 'UTC',
    cancel_time     TIMESTAMP   COMMENT 'UTC，取消单才有',
    cancel_reason   STRING,
    refund_time     TIMESTAMP   COMMENT 'UTC，退款单才有',
    remark          STRING      COMMENT '约 80% 为空'
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/orders'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.order_items（148,523,988 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.order_items (
    order_item_id   STRING,
    order_id        STRING,
    item_id         STRING,
    item_name       STRING      COMMENT '下单时的菜名（冗余）',
    spec_name       STRING      COMMENT '小份/中份/大份',
    quantity        INT,
    unit_price      DECIMAL(10,2),
    subtotal        DECIMAL(10,2)
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/order_items'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.reviews（16,987,444 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.reviews (
    review_id       STRING,
    order_id        STRING,
    user_id         STRING,
    restaurant_id   STRING,
    rating          INT       COMMENT '1-5 星',
    review_text     STRING,
    review_time     TIMESTAMP COMMENT 'UTC',
    reply_text      STRING    COMMENT '约 60% 无商家回复',
    reply_time      TIMESTAMP,
    is_anonymous    BOOLEAN,
    image_count     INT,
    useful_count    INT,
    tags            STRING
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/reviews'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.ad_impressions（1,161,395,367 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ad_impressions (
    impression_id   STRING,
    ad_id           STRING,
    campaign_id     STRING,
    advertiser_id   STRING,
    user_id         STRING      COMMENT '匿名会话为空',
    device_id       STRING,
    session_id      STRING,
    placement       STRING      COMMENT 'home_banner/home_recommend/search_top/order_success',
    city            STRING,
    district        STRING,
    device_type     STRING,
    impression_time TIMESTAMP   COMMENT 'UTC'
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/ad_impressions'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.ad_clicks（31,918,629 行）----------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ad_clicks (
    click_id        STRING,
    impression_id   STRING,
    ad_id           STRING,
    campaign_id     STRING,
    advertiser_id   STRING,
    user_id         STRING,
    device_id       STRING,
    session_id      STRING,
    placement       STRING,
    city            STRING,
    district        STRING,
    device_type     STRING,
    click_time      TIMESTAMP   COMMENT 'UTC',
    click_x         INT         COMMENT 'CSS 像素；热力图要除以 viewport_width 归一化',
    click_y         INT,
    viewport_width  INT,
    viewport_height INT,
    cost            DECIMAL(10,2) COMMENT '这次点击的 CPC 花费（元）'
)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/ad_clicks'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.events（1,692,021,160 行）----------
-- 按 UTC 日期分区，一天一个 dt=。源 parquet 也是按 event_date 分区、天数一致，
-- 所以两边都能按天裁剪。分区列叫 dt（不是 event_date）以便和 DWD/DWS 统一。
CREATE EXTERNAL TABLE IF NOT EXISTS ods.events (
    event_id        STRING,
    event_name      STRING      COMMENT 'page_view/click/scroll/search/filter_change/add_to_cart/form_submit/pay/refund/js_error；派生事件 login/order 在 dwd_event，不在这里（ODS 保持数据集原貌）',
    event_time      TIMESTAMP   COMMENT 'UTC',
    user_id         STRING      COMMENT '约 15% 的匿名会话为空，device_id 一定有；DWD 用 dwd_id_map 按设备补回',
    device_id       STRING,
    session_id      STRING,
    page_name       STRING      COMMENT '逻辑页面名（home/search/restaurant_detail/menu…）',
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING      COMMENT '未选中餐厅时为空',
    item_id         STRING      COMMENT '菜品交互事件才有',
    duration_ms     INT         COMMENT '停留时长；点击类为 0',
    referrer        STRING      COMMENT '约 50% 为空',
    utm_source      STRING      COMMENT '约 60% 为空',
    utm_medium      STRING,
    utm_campaign    STRING,
    city            STRING,
    province        STRING,
    district        STRING,
    device_type     STRING,
    os_type         STRING,
    app_version     STRING,
    properties      STRING      COMMENT '事件特有载荷，JSON 字符串'
)
PARTITIONED BY (dt DATE)
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/events'
TBLPROPERTIES ('external.table.purge'='false');

-- ---------- ods.track_stream（实时腿，Flink 直写）----------
-- 与 ods.events **同 23 列**，后面追加 5 个 HBase id-mapping 富化列和 1 个身份归一列 ——
-- 这样 DWD 可以把两腿直接 union 起来按 event_id 去重，不用为实时腿单写一套逻辑。
--   user_city / user_gender / user_price_level / register_channel ← dim:user
--   restaurant_cuisine                                            ← dim:restaurant
--   user_id_mapped                                                ← dim:id_map（按 device_id 补回 user_id）
-- 批腿这几列是 NULL，DWD 里用 join 维表 / dwd_id_map 补上（两腿最终形状一致）。
--
-- ⚠️ user_id_mapped 加在**最后一列**（29 列）。这列是表建好之后才加的：已有集群上
--    CREATE IF NOT EXISTS 不会改表，必须手工 ALTER（外部分区表，文件不动）：
--      ALTER TABLE ods.track_stream ADD COLUMNS (user_id_mapped STRING);
--    或 DROP TABLE 后由 hive-init hook 重建。位置必须与 TrackEventRow 的字段顺序一致。
--
-- 格式必须与 Flink sink 实际写出的格式一致：这里是 PARQUET，Flink 侧就必须是
-- Parquet bulk sink。历史坑：表声明 PARQUET 而作业写的是 JSON 文本，查询直接
-- 报 "not a Parquet file"，而且是等到有人查这张表才暴露。
-- 若集群上 Parquet bulk sink 仍不可用，退路是把这里改成
--   ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
-- 并把 Flink 侧退回文本 sink —— 两边一起改，不允许只改一边。
--
-- event_time 在这里是 STRING（批腿的 ods.events 是 TIMESTAMP），这不是笔误：
--   Flink 侧 Parquet 里存的就是文本（TrackEventRow.event_time 是 String）。
--   Spark 读 Parquet 时**以文件 schema 为准**，会把 metastore 里声明的 TIMESTAMP
--   顶掉 —— 声明成 TIMESTAMP 只是让这里好看，实际读出来还是 string，
--   不如老实声明成 STRING，让"声明 = 文件"这件事成立。
--   两腿统一由 DWD 层显式 cast 成 timestamp（dwd_event.event_time）。
--
-- 写完分区目录后要跑一次 MSCK REPAIR TABLE ods.track_stream，
-- 否则新落下的 dt= 分区不会被 metastore 认出来（外表不自动发现分区）。
CREATE EXTERNAL TABLE IF NOT EXISTS ods.track_stream (
    event_id            STRING,
    event_name          STRING,
    event_time          STRING      COMMENT 'UTC，形如 2025-11-26T12:34:42.000；DWD 层 cast 成 timestamp',
    user_id             STRING,
    device_id           STRING,
    session_id          STRING,
    page_name           STRING,
    page_url            STRING,
    element_id          STRING,
    restaurant_id       STRING,
    item_id             STRING,
    duration_ms         INT,
    referrer            STRING,
    utm_source          STRING,
    utm_medium          STRING,
    utm_campaign        STRING,
    city                STRING,
    province            STRING,
    district            STRING,
    device_type         STRING,
    os_type             STRING,
    app_version         STRING,
    properties          STRING,
    user_city           STRING      COMMENT 'HBase dim:user 盖章',
    user_gender         STRING      COMMENT 'HBase dim:user 盖章',
    user_price_level    INT         COMMENT 'HBase dim:user 盖章',
    register_channel    STRING      COMMENT 'HBase dim:user 盖章',
    restaurant_cuisine  STRING      COMMENT 'HBase dim:restaurant 盖章',
    user_id_mapped      STRING      COMMENT 'Flink 按 device_id 查 dim:id_map 补出的 user_id；DWD 用 COALESCE(user_id, user_id_mapped)'
)
PARTITIONED BY (dt DATE)
STORED AS PARQUET
LOCATION 'hdfs:///warehouse/ods/track_stream'
TBLPROPERTIES ('external.table.purge'='false');

-- =============================================================================
-- 下游层（DWD / DWS / ADS-Hive）的表壳不在这里
-- =============================================================================
-- DWD/DWS/ADS 的表由各自的 Spark 作业用 CREATE TABLE IF NOT EXISTS 自己建
-- （见 db-course-spark 里各 Job 的 ensureTable）。原因：
--   这些表的列就是作业 SELECT 列表的镜像，写在这里等于同一份 schema 维护两处，
--   而 Spark 的 INSERT 是**位置**匹配 —— 两处一漂移，插进去的就是错位的列，
--   而且不报错。放在作业里，改列只能改一个地方。
-- 这里只固定 ODS，因为 ODS 是"外部文件 + 表定义"的关系，表必须先于作业存在。
-- =============================================================================
