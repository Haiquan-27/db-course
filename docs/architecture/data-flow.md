# 大数据管道数据流转图

> 本页描述系统的完整大数据处理流程：数据如何从点餐平台产生，经过流处理（Flink）和批处理（Spark）两条链路，最终落地到各类存储供服务层查询。

---

## 数据流转总览

```
                         ┌─────────────┐
                         │ data-generator│  (Node.js, 灌测试数据)
                         └──────┬──────┘
                            HTTP│
                                ▼
                    ┌────────────────────┐
                    │    dining-api       │  (Spring Boot, 系统A)
                    │  点餐平台 REST API   │
                    └────┬────────┬──────┘
                         │        │
                    写 MySQL   写 track.log
                         │        │
                         ▼        ▼
              ┌──────────────┐  ┌──────────────┐
              │  MySQL       │  │  Flume       │  (sidecar)
              │  db_course_  │  │  采集日志     │
              │  dining      │  └──────┬───────┘
              │              │         │ 写
              │ • t_restaurant│         ▼
              │ • t_menu_item │  ┌──────────────┐
              │ • t_order     │  │  Kafka       │
              │ • t_user      │  │  track-raw   │
              │ • t_track_event│ │  (34M+ 消息)  │
              └──────┬───────┘  └──────┬───────┘
                     │                 │
        ┌────────────┘                 │
        │ 维表同步                      │
        │ (MySQLToOdsJob)              │
        │                              │
        │    ┌─────────────────────────┘
        │    │
        │    │  ╔═══════════════════════════════════════════════════╗
        │    │  ║          实时流处理 (Flink on YARN)                ║
        │    │  ║          TrackEventEtlJob                         ║
        │    │  ║                                                   ║
        │    │  ║  消费 Kafka track-raw → 清洗/富化 → 5 个 Sink:     ║
        │    │  ║                                                   ║
        │    │  ║  ① Kafka track-clean (清洗后事件)                 ║
        │    │  ║  ② HDFS /warehouse/ods/track_event (JSON→Hive)   ║
        │    │  ║  ③ Redis 实时计数器 (PV/UV/在线设备 HLL)          ║
        │    │  ║  ④ MySQL t_heatmap_grid + t_heatmap_element      ║
        │    │  ║  ⑤ MySQL t_track_stats_daily (5min 窗口聚合)     ║
        │    │  ╚═══════════════════════════════════════════════════╝
        │    │
        ▼    ▼
  ┌──────────────────────────────────────────────────────────┐
  │                   Hive 数据仓库                          │
  │                                                          │
  │  ODS 层 (原始数据)                                       │
  │  ├── ods_track_event     ← Flink 实时写入 (主路径)       │
  │  │                          + Spark KafkaToOdsJob 补数   │
  │  ├── t_restaurant        ← Spark MySQLToOdsJob (维表)   │
  │  ├── t_menu_item         ← Spark MySQLToOdsJob (维表)   │
  │  └── t_order             ← Spark MySQLToOdsJob (维表)   │
  │                                                          │
  │  DWS 层 (汇总)                                           │
  │  └── dws_user_tag        ← Spark TagExtractionJob       │
  │      (用户画像: 菜系/口味/价格/频次/场景/设备...)          │
  │                                                          │
  │  ADS 层 (应用)                                           │
  │  ├── ads_crowd_packet    ← Spark CrowdComputeJob        │
  │  └── ads_als_rec         ← Spark ALSRecJob              │
  └──────────────────────────────────────────────────────────┘
        │                                          │
        ▼                                          ▼
  ┌───────────┐    ┌───────────┐    ┌───────────┐  ┌───────────┐
  │   HBase   │    │  MySQL    │    │   Neo4j   │  │  MongoDB  │
  │           │    │           │    │           │  │           │
  │ crowd:    │    │t_crowd_   │    │ User-     │  │ad_creative│
  │  <id>_    │    │  user     │    │ Restaurant│  │  s        │
  │  packet   │    │t_crowd_   │    │ 图谱      │  │           │
  │           │    │  meta     │    │           │  │           │
  │ als_rec   │    │als_als_rec│    │           │  │           │
  └─────┬─────┘    └─────┬─────┘    └─────┬─────┘  └─────┬─────┘
        │                │                │              │
        └────────┬───────┴────────┬───────┘              │
                 │                │                      │
                 ▼                ▼                      ▼
     ┌───────────────────────────────────────────────────────┐
     │              crowd-api (Spring Boot, 系统B)            │
     │                                                       │
     │  @Profile("hbase")        → CrowdQueryServiceHBaseImpl │
     │  @Profile("mysql")        → CrowdQueryServiceMysqlImpl │
     │  @Profile("neo4j")        → GraphQueryServiceNeo4jImpl │
     │  @Profile("mysql-graph")  → GraphQueryServiceMysqlImpl │
     │  @Profile("mongo")        → AdCreativeReadMongoImpl    │
     │  @Profile("mysql-json")   → AdCreativeReadMysqlImpl    │
     └─────────────────────┬─────────────────────────────────┘
                           │
                           ▼
     ┌───────────────────────────────────────────────────────┐
     │              crowd-frontend (Vue 3)                    │
     │                                                       │
     │  数据库后端选择器: HBase⚡ / MySQL🐢 / Neo4j / Mongo   │
     │  → X-DB-Backend header → nginx 路由 → 对比延迟差异     │
     └───────────────────────────────────────────────────────┘
```

---

## 任务 1：实时流处理 (Flink)

**作业**: `TrackEventEtlJob` (Java, 提交到 YARN: `flink run -m yarn-cluster`)

**输入**:

| 来源 | 格式 | 说明 |
|------|------|------|
| Kafka `track-raw` | JSON (一行一条) | 埋点事件，含 event_id / device_id / user_id / event_type / page_url / restaurant_id / duration_ms / city / district 等 21 个字段 |

**输出 (5 个 Sink)**:

| Sink | 目标 | 格式 | Schema |
|------|------|------|--------|
| ① Kafka `track-clean` | Kafka topic | JSON | 同输入，经清洗去重 |
| ② HDFS `/warehouse/ods/track_event/{dt}/{hour}/` | HDFS 文件 | JSON (行式) | 同输入，按日期+小时分桶 |
| ③ Redis 计数器 | Redis | String/SortedSet/HLL | `track:counter:total:<dt>` (总事件数)<br>`track:counter:<event_type>:<dt>` (按类型)<br>`track:online:<dt><hour>` (在线设备 HLL) |
| ④ MySQL `t_heatmap_grid` + `t_heatmap_element` | MySQL | 行 | 热力图网格点击坐标 + 元素排行 (5min 窗口) |
| ⑤ MySQL `t_track_stats_daily` | MySQL | 行 | dt + page_url + event_type + event_count + unique_devices + avg_duration_ms (5min 窗口聚合) |

**学生编写内容**: Flink DataStream 作业（Kafka source → 清洗/富化 → 多 sink），提交到公用 YARN。

---

## 任务 2：维表同步 (Spark 批处理)

**作业**: `MySQLToOdsJob` (Scala, 提交到 YARN: `spark-submit --master yarn`)

**输入**:

| 来源 | 表 | Schema |
|------|------|--------|
| MySQL `db_course_dining` | `t_restaurant` | restaurant_id, name, cuisine_type, price_level, city, district, tags, avg_rating |
| MySQL `db_course_dining` | `t_menu_item` | dish_id, restaurant_id, name, taste_tags, cuisine_tag, meal_time_tag, scene_tag, price |
| MySQL `db_course_dining` | `t_order` | order_id, user_id, device_id, restaurant_id, total_amount, actual_amount, status, create_time |

**输出**:

| 目标 | 表 | 格式 |
|------|------|------|
| Hive `<id>_ods` | `t_restaurant` | ORC + SNAPPY |
| Hive `<id>_ods` | `t_menu_item` | ORC + SNAPPY |
| Hive `<id>_ods` | `t_order` | ORC + SNAPPY |

**学生编写内容**: Spark JDBC 读 MySQL → 写 Hive ODS 维表。

---

## 任务 3：补数 (Spark 批处理)

**作业**: `KafkaToOdsJob` (Scala, 提交到 YARN)

**用途**: Flink 实时写的是 JSON 格式到 HDFS；本作业将 Kafka 消息转为 ORC 格式写入 Hive ODS 表（补数 / 历史数据回填）。当 Flink 实时链路中断或数据丢失时，用 Spark 从 Kafka 重新消费补齐。

**输入**:

| 来源 | 格式 | 说明 |
|------|------|------|
| Kafka `track-raw` | JSON | 同任务 1 输入（`.limit(maxOffsets)` 限制读取量） |

**输出**:

| 目标 | 表 | 格式 | Schema |
|------|------|------|--------|
| Hive `<id>_ods` | `ods_track_event` | ORC + SNAPPY, 按 dt+hour 分区 | event_id, device_id, user_id, event_type, page_url, element_id, restaurant_id, duration_ms(INT), city, district, device_type, os_type, extra_data, event_time, ip, user_agent |

> 注：Kafka JSON 有 21 字段（含 session_id / referrer / utm_*），Hive 表只保留 16 个核心字段。

**学生编写内容**: Spark Structured Streaming / Batch 从 Kafka 读 → 写 Hive ODS。

---

## 任务 4：标签提取 (Spark 批处理)

**作业**: `TagExtractionJob` (Scala, 提交到 YARN)

**输入**:

| 来源 | 表 | 说明 |
|------|------|------|
| Hive `<id>_ods` | `ods_track_event` | 埋点事件 (按 dt 分区) |
| Hive `<id>_ods` | `t_restaurant` | 餐厅维表 (菜系标签) |
| Hive `<id>_ods` | `t_menu_item` | 菜品维表 (口味标签) |
| Hive `<id>_ods` | `t_order` | 订单维表 (消费行为) |

**输出**:

| 目标 | 表 | 格式 | Schema (17 列) |
|------|------|------|------|
| Hive `<id>_dws` | `dws_user_tag` | ORC + SNAPPY, 按 dt 分区 | user_id, device_id, cuisine_tags, taste_tags, active_meal, price_level(INT), order_freq, meal_scene, device_type, os_type, total_events_30d(BIGINT), total_orders_30d(BIGINT), total_spend_30d(DOUBLE), avg_order_value(DOUBLE), city, district, tag_gen_date |

**处理逻辑**: 从 ODS 原始事件 + 维表中，为每个用户提取画像标签（偏好菜系、口味、就餐时段、消费水平、订单频次、设备类型等），输出到 DWS 层供下游人群计算使用。

**学生编写内容**: Spark SQL / DataFrame 从 ODS 读取 → 计算用户画像 → 写 DWS。

---

## 任务 5：人群包计算 (Spark 批处理) ⭐ 核心任务

**作业**: `CrowdComputeJob` (Scala, 提交到 YARN)

**输入**:

| 来源 | 表 | 说明 |
|------|------|------|
| Hive `<id>_dws` | `dws_user_tag` | 用户画像标签 (任务 4 产出) |

**输出 (多后端并行写入)**:

| 目标 | 表/位置 | Schema | 说明 |
|------|---------|--------|------|
| Hive `<id>_ads` | `ads_crowd_packet` | crowd_id, user_id, device_id, crowd_name, tags, add_time, dt | ADS 层人群包明细 |
| HBase (公用) | `crowd:<id>_packet` | RowKey: `反转(crowd_id)+\x00+反转(user_id)`<br>CF: cf<br>列: crowd_name, tags | 高吞吐人群包查询 (Scan 毫秒级) |
| MySQL `<id>_crowd` | `t_crowd_user` | crowd_id(VARCHAR), user_id(VARCHAR), device_id, tags, add_time | MySQL 分页查询对比 (LIMIT/OFFSET 秒级) |
| MySQL `<id>_crowd` | `t_crowd_meta` | crowd_id(PK), name, storage_type, user_count(INT), gen_time | 人群包元数据 |

**人群包规则示例** (38 种):

| 人群包 | 规则 |
|--------|------|
| budget_diner | price_level ≤ 2 |
| geo_same_city | city = '上海' |
| churn_risk | days_since_last_event > 7 |
| lifecycle_new | total_orders_30d ≤ 1 |
| breakfast_lover | active_meal 包含 'breakfast' |

**学生编写内容**: Spark 从 DWS 读取用户标签 → 定义人群包规则 → 过滤输出 → 写多存储（HBase / MySQL / Hive）。

---

## 任务 6：图构建 (Java 批处理)

**作业**: `GraphBuildJob` (Java, 提交到 YARN 或本地)

**输入**:

| 来源 | 表 | 说明 |
|------|------|------|
| MySQL `db_course_dining` | `t_order` | 订单数据 (用户-餐厅关系) |
| MySQL `db_course_dining` | `t_menu_item` | 菜品口味 (用户口味向量) |

**输出**:

| 目标 | 位置 | Schema | 说明 |
|------|------|--------|------|
| Neo4j (公用) | 节点: `:User` `:Restaurant`<br>边: `VIEWED` `ORDERED` `CO_VISIT` `CO_TASTE` | 节点: user_id, student_id<br>边: weight, count, last_time | 图数据库 (MATCH 遍历毫秒级) |
| MySQL `<id>_crowd` | `t_user_graph_edge` | user_a, user_b, relationship_type, weight, dt | 邻接表 (MySQL 递归 CTE 对比用) |

**学生编写内容**: 从订单数据构建用户-餐厅图 → 写 Neo4j + MySQL 邻接表。

---

## 任务 7：ALS 推荐 (Spark 批处理)

**作业**: `ALSRecJob` (Scala, 提交到 YARN)

**输入**:

| 来源 | 表 | 说明 |
|------|------|------|
| Hive `<id>_ods` | `ods_track_event` | 30 天行为数据 (浏览/点击/下单) |
| Hive `<id>_ods` | `t_order` | 订单明细 |
| HBase (公用) | `crowd:<id>_packet` | 人群包数据 (增强推荐) |

**输出**:

| 目标 | 表 | Schema |
|------|------|--------|
| Hive `<id>_ads` | `ads_als_rec` | user_id, restaurant_id, predicted_score(DOUBLE), rank(INT), dt |
| HBase (公用) | `crowd:<id>_als_rec` | RowKey: user_id, CF: rec (restaurant_id + score) |
| MySQL `<id>_crowd` | `ads_als_rec` | user_id, restaurant_id, predicted_rating(DOUBLE), rank(INT), data_source, model_version, rec_gen_date, dt |

**学生编写内容**: Spark MLlib ALS 隐反馈模型训练 → Top-N 推荐 → 写多存储。

---

## 服务层：多后端对比

```
前端选择后端 → X-DB-Backend header → nginx 路由
                                      │
                 ┌────────────────────┼────────────────────┐
                 ▼                    ▼                    ▼
     crowd-api-hbase       crowd-api-mysql       crowd-api-mysql-graph
     (prod,hbase,neo4j,    (prod,mysql,neo4j,   (prod,hbase,
      mysql-graph,mongo)    mysql-graph,mongo)   mysql-graph,mongo)
                 │                    │                    │
                 ▼                    ▼                    ▼
     HBase Scan           MySQL LIMIT/OFFSET     MySQL WITH RECURSIVE
     (~10ms)              (~2000ms)              (~5000ms)
```

| 对比维度 | 快 (专用数据库) | 慢 (MySQL 通用) | 延迟差 |
|---------|-----------------|-----------------|--------|
| 人群包查询 | HBase rowkey 前缀 Scan | MySQL LIMIT/OFFSET 分页 | ~200× |
| 图扩展 | Neo4j MATCH 变长路径 | MySQL WITH RECURSIVE CTE | ~50× |
| 广告创意 | MongoDB 文档一次读出 | MySQL JSON_EXTRACT 解析 | ~10× |

---

## 数据隔离 (全公用 + 按 `<id>` 命名)

| 存储 | 隔离方式 | 示例 (id=t01) |
|------|---------|--------------|
| HDFS | 目录前缀 | `/db-course/t01/` |
| Kafka | 共享 topic | `track-raw` (所有学生读同一 topic) |
| HBase | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 库名 | `db_course_crowd_t01` |
| Hive | 库名 | `t01_ods` / `t01_dws` / `t01_ads` |
| Redis | key 前缀 | `track:counter:total:t01:<dt>` |
| Neo4j | 节点属性 | `n.student_id = 't01'` |
| DolphinScheduler | project 名 | `db-course-t01` |
