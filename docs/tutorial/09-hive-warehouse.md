# 教程 9: Hive 数据仓库 — ODS/DWD/DWS/ADS 四层架构

> 目标: 理解数据仓库的四层分层设计、各层表的用途、分区策略、存储格式选择，以及如何通过 SQL 查询各层数据。

---

## 1. 四层架构总览

```
Flink ETL Job (实时写入)
    │
    ▼
┌───────────────────────────────────────────────────────┐
│  ODS (操作数据存储层)                                    │
│  ods_track_event — 埋点事件原始数据 (Parquet, dt+hour)  │
│  Flink 直接写入 HDFS, Hive 外部表映射                     │
└───────────────────────┬───────────────────────────────┘
                        │ Spark 读取 ODS → 清洗/聚合
                        ▼
┌───────────────────────────────────────────────────────┐
│  DWD (明细数据层)                                       │
│  ├── dwd_track_event   — 埋点事件明细 (ORC, dt)         │
│  └── dwd_user_behavior — 用户行为汇总 (ORC, dt)         │
└───────────────────────┬───────────────────────────────┘
                        │ Spark 读取 DWD → 标签计算
                        ▼
┌───────────────────────────────────────────────────────┐
│  DWS (汇总数据层)                                       │
│  dws_user_tag — 用户标签宽表 (ORC, dt)                 │
│  包含: 口味偏好、活跃餐段、价格等级、场景标签              │
└───────────────────────┬───────────────────────────────┘
                        │ Spark 读取 DWS → 人群计算
                        ▼
┌───────────────────────────────────────────────────────┐
│  ADS (应用数据层)                                       │
│  ads_crowd_packet — 人群包结果 (ORC, dt)              │
│  用于: 与 HBase 结果对比验证                             │
└───────────────────────────────────────────────────────┘
```

### 各层职责

| 层级 | 全称 | 职责 | 数据粒度 | 来源 |
|------|------|------|---------|------|
| ODS | Operational Data Store | 原始数据存储，与源系统结构一致 | 每条埋点事件 | Flink 直接写入 Parquet |
| DWD | Data Warehouse Detail | 明细数据，轻度清洗去重 | 每条埋点事件 (清洗后) | Spark 从 ODS 读取生成 |
| DWS | Data Warehouse Summary | 轻度汇总，用户标签宽表 | 每个用户一条 | Spark 从 DWD 聚合生成 |
| ADS | Application Data Store | 应用层，人群包结果 | 每个用户在每个包中一条 | Spark 从 DWS 计算生成 |

---

## 2. ODS 层 — 操作数据存储

### 2.1 表结构

```sql
-- 与 config/hive-ddl.sql 保持一致
CREATE EXTERNAL TABLE ods_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
    session_id      STRING,
    event_type      STRING,       -- page_view/click/scroll/search/order/form_submit
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING,
    duration_ms     INT,
    city            STRING,
    district        STRING,
    device_type     STRING,       -- mobile/desktop/tablet
    os_type         STRING,       -- ios/android/windows/mac
    extra_data      STRING,       -- JSON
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
```

> 注：`LOCATION 'hdfs:///warehouse/...'` 用裸路径，由 `fs.defaultFS=hdfs://10.100.1.114:9000` 解析，与 `config/hive-ddl.sql` 一致。

### 2.2 特点

- **外部表**: Hive 不管理数据, Flink 直接写 HDFS
- **双层分区**: `dt=YYYYMMDD/hour=HH`
- **Parquet 格式**: 列存, 压缩比高
- **无清洗**: 保留原始数据, 用于回溯

### 2.3 查询示例

```sql
-- 查看某小时的事件量和事件类型分布
SELECT dt, hour, event_type, COUNT(*) AS cnt
FROM ods_track_event
WHERE dt = '20260605' AND hour = '18'
GROUP BY dt, hour, event_type
ORDER BY cnt DESC;

-- 查看各城市活跃度 Top 10
SELECT city, COUNT(DISTINCT device_id) AS active_users
FROM ods_track_event
WHERE dt = '20260605'
GROUP BY city
ORDER BY active_users DESC
LIMIT 10;

-- 查看下单事件最多的餐厅
SELECT restaurant_id, COUNT(*) AS order_cnt
FROM ods_track_event
WHERE dt = '20260605' AND event_type = 'order'
GROUP BY restaurant_id
ORDER BY order_cnt DESC
LIMIT 10;
```

---

## 3. DWD 层 — 明细数据

### 3.1 表结构

```sql
-- 埋点事件明细表 (与 config/hive-ddl.sql 一致)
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

-- 用户行为明细表 (每日按用户聚合)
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
```

### 3.2 DWD vs ODS 区别

| 维度 | ODS | DWD |
|------|-----|-----|
| 数据量 | 原始行数 (~1亿/天) | 去重后行数 (略少于ODS) |
| 分区 | dt + hour | 仅 dt |
| 格式 | Parquet | ORC |
| 字段 | 全量字段 + 待补全 | 清洗后的规范字段 |
| event_time | STRING | TIMESTAMP |
| 用途 | 数据回溯, 问题排查 | 日常分析, 聚合计算 |

### 3.3 查询示例

```sql
-- 查看每个用户的日均行为
SELECT device_id, user_id,
       SUM(pv) AS total_pv,
       SUM(click_count) AS total_clicks,
       SUM(search_count) AS total_searches,
       SUM(order_count) AS total_orders
FROM dwd_user_behavior
WHERE dt = '20260605'
GROUP BY device_id, user_id
ORDER BY total_pv DESC
LIMIT 20;

-- 用户活跃时段分析
SELECT hour, COUNT(DISTINCT device_id) AS active_users
FROM dwd_user_behavior
WHERE dt = '20260605'
GROUP BY hour
ORDER BY hour;
```

---

## 4. DWS 层 — 用户标签宽表

### 4.1 表结构

```sql
-- 与 config/hive-ddl.sql 完整一致
CREATE EXTERNAL TABLE dws_user_tag (
    device_id           STRING,
    user_id             STRING,
    -- 基础属性
    city                STRING,
    district            STRING,
    -- 偏好标签 (格式: tag_id:weight, 逗号分隔)
    cuisine_tags        STRING,   -- "火锅:0.8,川菜:0.6,日料:0.3"
    taste_tags          STRING,   -- "辣:0.9,甜:0.2,清淡:0.4"
    -- 行为标签
    active_meal         STRING,   -- "dinner,lunch"
    price_level         INT,      -- 平均客单价等级 1~5
    order_freq          STRING,   -- high/medium/low/churn
    -- 场景标签
    meal_scene          STRING,   -- "family,business"
    -- 设备
    device_type         STRING,   -- mobile/desktop/tablet
    os_type             STRING,   -- ios/android/windows/mac
    -- 统计指标
    total_orders_30d    INT,
    total_spend_30d     DECIMAL(10,2),
    avg_order_value     DECIMAL(8,2),
    -- RFM 分群
    recency_days        INT,       -- 距上次下单天数
    frequency_30d       INT,       -- 30 天内下单数
    monetary_30d        DECIMAL(10,2),  -- 30 天内消费总额
    r_score             INT,       -- Recency 评分 (1-5)
    f_score             INT,       -- Frequency 评分 (1-5)
    m_score             INT,       -- Monetary 评分 (1-5)
    rfm_segment         STRING,    -- champions|loyal|new_promising|...|lost|average
    -- 生命周期
    lifecycle_stage     STRING,    -- new|active|dormant|lost
    days_since_last_event  INT,
    days_since_last_order  INT,
    days_since_first_event INT,
    -- 漏斗转化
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
    -- 时序模式
    weekend_pct         DECIMAL(5,2),  -- 周末事件占比
    temporal_pattern    STRING,        -- weekend_oriented|weekday_oriented|balanced
    -- 设备行为
    device_switch_count INT,           -- 使用过的不同设备类型数
    -- 图扩展维度 (Neo4j 反向回填)
    neighbor_count      INT,           -- Neo4j 图邻居数
    influence_score     DOUBLE,        -- 社交影响力分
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
```

> 注：DWS 不再有 `recent_actions` 列（已从 `config/hive-ddl.sql` 删除），改由 RFM/生命周期/漏斗/时序/图扩展等结构化列承载行为画像。

### 4.2 每用户一条记录

DWS 层是**按用户聚合**的宽表，每个用户一条记录，包含从 ODS/DWD 提取的所有标签。这是 Spark 人群计算的主要数据源。

```sql
-- 查询某用户的完整标签
SELECT *
FROM dws_user_tag
WHERE dt = '20260605' AND device_id = 'd_A3F2B9C01D04';

-- 统计各口味偏好的用户数
SELECT dt,
       CASE
           WHEN taste_tags LIKE '%辣%' THEN '辣味偏好'
           WHEN taste_tags LIKE '%甜%' THEN '甜味偏好'
           WHEN taste_tags LIKE '%清淡%' THEN '清淡偏好'
           ELSE '其他'
       END AS taste_group,
       COUNT(DISTINCT device_id) AS user_count
FROM dws_user_tag
WHERE dt = '20260605'
GROUP BY dt,
       CASE
           WHEN taste_tags LIKE '%辣%' THEN '辣味偏好'
           WHEN taste_tags LIKE '%甜%' THEN '甜味偏好'
           WHEN taste_tags LIKE '%清淡%' THEN '清淡偏好'
           ELSE '其他'
       END;

-- 查询价格敏感度分布
SELECT price_level, COUNT(*) AS user_count
FROM dws_user_tag
WHERE dt = '20260605'
GROUP BY price_level
ORDER BY price_level;

-- 查询流失用户 (30天内0订单)
SELECT city, COUNT(*) AS churn_count
FROM dws_user_tag
WHERE dt = '20260605' AND order_freq = 'churn'
GROUP BY city
ORDER BY churn_count DESC;
```

---

## 5. ADS 层 — 人群包结果

### 5.1 表结构

```sql
-- 与 config/hive-ddl.sql 一致
CREATE EXTERNAL TABLE ads_crowd_packet (
    crowd_id        STRING,
    user_id         STRING,
    device_id       STRING,
    crowd_name      STRING,
    tags            STRING,    -- 命中的人群标签 (JSON array)
    freshness_score DOUBLE,    -- 时间衰减新鲜度 (1.0 = fresh, decays to ~0)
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
```

### 5.2 ALS 推荐结果表 (第 6 张表，常被遗漏)

`config/hive-ddl.sql` 共定义 **6 张表**。除上面 ODS/DWD/DWS + `ads_crowd_packet` 外，还有 Spark `ALSRecJob` 写入的 ALS 推荐结果表：

```sql
-- 与 config/hive-ddl.sql 一致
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
```

### 5.3 用途

ADS 层存储人群包计算的最终结果，用于:
1. 与 HBase 中的人群包结果做交叉验证
2. 通过 Hive SQL 直接查看人群包包含的用户
3. 作为数据导出的备选来源

```sql
-- 查看某人群包中的用户
SELECT COUNT(*) AS user_count
FROM ads_crowd_packet
WHERE dt = '20260605' AND crowd_id = 'crowd_dinner_spicy_20260605_a3f2';

-- 查看用户命中的人群包
SELECT device_id, user_id, COLLECT_LIST(crowd_id) AS crowd_packets
FROM ads_crowd_packet
WHERE dt = '20260605' AND device_id = 'd_A3F2B9C01D04'
GROUP BY device_id, user_id;
```

---

## 6. 数据流向: Flink → ODS → Spark → DWD/DWS/ADS

```
Flink (实时)
  │  写 Parquet
  ▼
ODS (原始数据) ──────────────────────────────────→ Spark (CrowdComputeJob)
  │                                                  │
  │ Spark (TagExtractionJob)                         │
  ▼                                                  ▼
DWD (明细/去重) ──→ DWS (用户标签) ──→ ADS (人群包)
```

### Spark 作业的执行逻辑

`TagExtractionJob`（Scala，`db-course-spark`）通过 **DataFrame 变换** 计算标签，不是 Hive UDF——没有 `compute_cuisine_tags` / `compute_taste_tags` / `compute_active_meal` 这类 UDF。它读取 Hive `ods_track_event`（必要时 join MySQL `t_order` / `t_menu_item` 拿到口味、菜系维度），构建 per-user 标签 DataFrame，最后 `insertInto("dws.dws_user_tag")` 写回 Hive：

```scala
// TagExtractionJob — DataFrame 变换 (非 Hive UDF)
val ods = spark.table("ods_track_event").filter($"dt" === dt)

// 1) 菜系/口味偏好: 从下单餐厅的 cuisine_type / taste_tags 聚合归一化
val prefs = ods.join(restaurantDim, Seq("restaurant_id"), "left")
  .groupBy($"user_id", $"device_id")
  .agg(
    concat_ws(",", collect_list(concat_ws(":", $"cuisine_type", lit("0.8")))) as "cuisine_tags",
    concat_ws(",", collect_list(concat_ws(":", $"taste",    lit("0.9"))))     as "taste_tags"
  )

// 2) 活跃餐段: 从 event_time 抽 hour 分布
val activeMeal = ods.groupBy($"user_id").agg(
  array_distinct(collect_list(date_format($"event_time", "a"))) as "active_meal")

// 3) RFM / 生命周期 / 漏斗 / 时序 ... 同样用 groupBy + agg 算出结构化列

val tagDF = prefs.join(activeMeal, Seq("user_id")) /* + 更多维度 */

tagDF.write
  .format("orc")
  .mode("overwrite")
  .insertInto("dws.dws_user_tag")   // 分区 dt 自动写入
```

---

## 7. 分区策略

```
ODS:  PARTITIONED BY (dt STRING, hour STRING)
  → 按天+小时分区, 粒度细, 便于回溯
  → 每个分区 ~300MB-1GB Parquet 文件

DWD:  PARTITIONED BY (dt STRING)
  → 按天分区, 粒度适中
  → 每个分区 ~200MB ORC 文件

DWS:  PARTITIONED BY (dt STRING)
  → 按天分区, 每用户一行
  → 每个分区 ~500MB-2GB ORC 文件

ADS:  PARTITIONED BY (dt STRING)
  → 按天分区
  → 每个分区 ~100MB ORC 文件
```

```bash
# 查看分区
hive -e "SHOW PARTITIONS ods_track_event;" | head -10
# 输出:
# dt=20260605/hour=18
# dt=20260605/hour=19
# dt=20260605/hour=20
# ...

# 查看分区目录大小
hdfs dfs -du -h /warehouse/ods/track_event/dt=20260605/
```

---

## 8. ORC vs Parquet 格式比较

| 特性 | ORC | Parquet |
|------|-----|---------|
| 行组大小 | 默认 10,000 行 | 默认 128MB |
| 压缩比 (TPC-DS) | ~2.5x | ~2.1x |
| 写入速度 | 较快 | 稍慢 |
| 读取速度 | 相近 | 相近 |
| ACID 支持 | 支持 (Hive) | 不支持 |
| 嵌套数据处理 | 一般 | 优秀 |
| 适用场景 | DWD/DWS/ADS (Hive 原生) | ODS (Flink 写入, Spark 读取) |

**本项目选择**:
- ODS 层用 **Parquet**: Flink 原生支持 Parquet Sink, 与 Avro 序列化配合好
- DWD/DWS/ADS 层用 **ORC**: Hive 原生格式, 查询性能优, 支持 ACID

---

## 9. 从 Spark 查询 Hive

```scala
// Spark 读取 Hive 外部表 (YARN Cluster 模式)
// - LOCATION 用裸 hdfs:/// 路径，由 fs.defaultFS 解析 (与 config/hive-ddl.sql 一致)
// - hive metastore 必须用 FQDN (driver 在公用 YARN，跨 ns 解析需全名)
val spark = SparkSession.builder()
  .appName("CrowdQuery")
  .config("spark.sql.warehouse.dir", "hdfs:///user/hive/warehouse")
  .config("hive.metastore.uris",
          "thrift://hive-metastore-svc.bigdata-infra-mxk.svc.sspu.local:9083")
  .config("spark.hadoop.fs.defaultFS", "hdfs://10.100.1.114:9000")
  .enableHiveSupport()
  .getOrCreate()

// 直接从 Hive 表读取
val odsDF = spark.sql("SELECT * FROM ods_track_event WHERE dt = '20260605'")

// 直接写 Hive 表
odsDF.createOrReplaceTempView("events")
spark.sql("""
  INSERT OVERWRITE TABLE dwd_user_behavior PARTITION (dt = '20260605')
  SELECT device_id, user_id, ... FROM events GROUP BY device_id, user_id
""")
```

---

## 10. 实用运维命令

```bash
# 修复所有分区
hive -e "MSCK REPAIR TABLE ods_track_event;"

# 添加单个分区
hive -e "ALTER TABLE ods_track_event ADD PARTITION (dt='20260605', hour='18');"

# 查看表结构
hive -e "DESCRIBE FORMATTED dws_user_tag;"

# 查看分区数
hive -e "SHOW PARTITIONS ods_track_event;" | wc -l

# 删除旧分区 (释放空间)
hive -e "ALTER TABLE ods_track_event DROP PARTITION (dt < '20260501');"
hdfs dfs -rm -r /warehouse/ods/track_event/dt=20260501/

# 查看 ORC 文件信息
hive --orcfiledump /warehouse/dwd/track_event/dt=20260605/000000_0

# 查看 Parquet 文件 schema
parquet-tools schema /warehouse/ods/track_event/dt=20260605/hour=18/part-*.parquet
```

---

## 11. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| `MSCK REPAIR TABLE` 找不到分区 | Flink 写入的目录结构不匹配 | 检查 HDFS 目录: `hdfs dfs -ls /warehouse/ods/track_event/` |
| Hive 查询慢 | 分区未裁剪 | 始终在 WHERE 中加 dt 过滤 |
| ORC 文件读取错误 | Spark 和 Hive 的 ORC 版本不兼容 | 统一使用同一版本 |
| Parquet schema 不匹配 | Flink 写入的字段顺序变化 | 用 `parquet-tools schema` 检查 |

---

## 下一步

完成数据仓库后，进入 [教程 4: Spark 人群计算](04-spark-crowd.md) 学习如何从 Hive 读取数据并计算人群包。
