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
CREATE EXTERNAL TABLE ods_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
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
    event_time      STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs://10.100.1.114:9000/warehouse/ods/track_event';
```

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
-- 埋点事件明细表
CREATE EXTERNAL TABLE dwd_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
    event_type      STRING,
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING,
    duration_ms     INT,
    city            STRING,
    district        STRING,
    extra_data      STRING,
    event_time      TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

-- 用户行为明细表 (每小时聚合)
CREATE EXTERNAL TABLE dwd_user_behavior (
    device_id       STRING,
    user_id         STRING,
    action_date     STRING,
    hour            INT,
    pv              INT,
    click_count     INT,
    search_count    INT,
    order_count     INT,
    total_duration  BIGINT,
    viewed_restaurants  STRING,   -- JSON数组
    search_keywords     STRING    -- JSON数组
)
PARTITIONED BY (dt STRING)
STORED AS ORC;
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
CREATE EXTERNAL TABLE dws_user_tag (
    device_id       STRING,
    user_id         STRING,

    -- 基础属性
    city            STRING,
    district        STRING,

    -- 偏好标签 (格式: tag_id:weight, 逗号分隔)
    cuisine_tags    STRING,   -- "火锅:0.8,川菜:0.6,日料:0.3"
    taste_tags      STRING,   -- "辣:0.9,甜:0.2,清淡:0.4"

    -- 行为标签
    active_meal     STRING,   -- "dinner,lunch"
    price_level     INT,      -- 平均客单价等级 1~5
    order_freq      STRING,   -- high/medium/low/churn

    -- 场景标签
    meal_scene      STRING,   -- "family,business"

    -- 近期行为 (近7天)
    recent_actions  STRING,   -- JSON

    -- 设备
    device_type     STRING,   -- mobile/desktop/tablet
    os_type         STRING,   -- ios/android/windows/mac

    -- 统计指标
    total_orders_30d    INT,
    total_spend_30d     DECIMAL(10,2),
    avg_order_value     DECIMAL(8,2),
    tag_gen_date        STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC;
```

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
CREATE EXTERNAL TABLE ads_crowd_packet (
    crowd_id        STRING,
    user_id         STRING,
    device_id       STRING,
    crowd_name      STRING,
    tags            STRING,   -- 命中的人群标签
    add_time        TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS ORC;
```

### 5.2 用途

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

```scala
// TagExtractionJob — 从 ODS 提取标签, 写入 DWS
spark.sql("""
  INSERT OVERWRITE TABLE dws_user_tag PARTITION (dt = '${dt}')
  SELECT
    device_id, user_id,
    MAX(city) AS city,
    -- 菜系偏好: 统计各菜系浏览/下单频次归一化
    compute_cuisine_tags(device_id) AS cuisine_tags,
    -- 口味偏好: 从浏览的菜品 taste_tags 中提取
    compute_taste_tags(device_id) AS taste_tags,
    -- 活跃餐段: 按事件时间分布计算
    compute_active_meal(device_id) AS active_meal,
    ...更多标签
  FROM ods_track_event
  WHERE dt = '${dt}'
  GROUP BY device_id, user_id
""")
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
val spark = SparkSession.builder()
  .appName("CrowdQuery")
  .config("spark.sql.warehouse.dir", "hdfs://10.100.1.114:9000/user/hive/warehouse")
  .config("hive.metastore.uris", "thrift://hive-metastore-svc:9083")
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
