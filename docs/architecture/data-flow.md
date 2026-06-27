# 数据流全景

> 本页描述系统的完整数据流转：从用户浏览点餐平台产生埋点，到 Flink 实时处理、Spark 批处理计算人群包，再到推荐/广告/看板等 API 消费数据。每一步都标注输入输出的数据 Schema。

---

## 全景图

```
┌───────────────────────────── 用户侧 ─────────────────────────────┐
│                                                                   │
│  用户浏览器                                                       │
│  ├── dining-frontend (点餐平台)                                   │
│  │   ├── 浏览餐厅/菜单/下单                                       │
│  │   ├── 看到：推荐餐厅 (ALS)                                     │
│  │   ├── 看到：广告横幅 (AdBanner)                                │
│  │   └── SDK dine-tracker.js 自动采集行为                         │
│  │       page_view / click / scroll / order / search              │
│  │       批量上报 (5s/10条)                                       │
│  │                                                                │
│  └── crowd-frontend (广告后台/看板)                               │
│      ├── 人群包查询 (切后端对比延迟)                               │
│      ├── 图扩展可视化                                             │
│      ├── 实时数据看板 (Dashboard)                                 │
│      └── 我的数据量 (data-volume-api)                             │
│                                                                   │
└───────────┬─────────────────────────────────┬───────────────────┘
            │ POST /api/v1/track/batch        │ GET /api/rec/{userId}
            │ POST /api/v1/track/event        │ GET /api/ad/creative/{adId}
            │ GET /api/v1/restaurants         │ GET /api/dashboard/stats
            │ POST /api/v1/orders             │ GET /api/crowd/{crowdId}
            ▼                                 ▼
┌──────────────────────┐         ┌──────────────────────────────────┐
│   dining-api (系统A)  │         │   crowd-api (系统B)               │
│   Spring Boot :8080   │         │   Spring Boot :8081               │
│                       │         │                                  │
│  ┌─────────────────┐  │         │  按 X-DB-Backend header 路由:    │
│  │ TrackController │  │         │                                  │
│  │ POST /track/    │  │         │  hbase → HBase Scan              │
│  │   event         │  │         │  mysql → MySQL LIMIT/OFFSET      │
│  │ POST /track/    │  │         │  neo4j → Neo4j MATCH             │
│  │   batch         │  │         │  mysql-graph → MySQL 递归CTE     │
│  │                 │  │         │  mongo → MongoDB find            │
│  │ 写 track.log    │  │         │  mysql-json → MySQL JSON_EXTRACT │
│  │ (Logback AOP)   │  │         │                                  │
│  └────────┬────────┘  │         │  RecommendController             │
│           │             │         │  GET /api/rec/{userId}           │
│  ┌────────┴────────┐  │         │  → RecQueryService              │
│  │ RestaurantCtrl  │  │         │    (HBase als_rec / MySQL)      │
│  │ OrderController │  │         │                                  │
│  │ → MySQL         │  │         │  AdController                    │
│  │ → Redis 缓存    │  │         │  GET /api/ad/creative/{adId}     │
│  └─────────────────┘  │         │  → AdCreativeReadService         │
│                       │         │    (MongoDB / MySQL JSON)        │
└───────┬───────┬───────┘         │                                  │
        │       │                  │  DashboardController             │
   写 MySQL  写 track.log          │  GET /api/dashboard/stats        │
        │       │                  │  → DashboardService              │
        ▼       ▼                  │    (MySQL t_track_stats_daily   │
┌──────────┐ ┌──────────┐          │     + Redis 计数器)             │
│  MySQL   │ │  Flume   │          └──────────────────────────────────┘
│ (共享)    │ │ (sidecar)│                       │
│          │ └────┬─────┘                       │
│ db_course│      │ 写                           │
│ _dining  │      ▼                              │
│          │ ┌──────────┐                        │
│ t_restau-│ │  Kafka   │                        │
│ rant     │ │ track-raw│                        │
│ t_menu_  │ │ (34M+)   │                        │
│ item     │ └────┬─────┘                        │
│ t_order  │      │                              │
│ t_user   │      │                              │
│ t_track_ │      │                              │
│ event    │      │                              │
│          │      │                              │
│ t_track_ │      │                              │
│ stats_   │      │                              │
│ daily ←───┼──────┼──────────────────────────────┼─── Flink Sink ⑤
│          │      │                              │
│ t_heatmap│      │                              │
│ _grid ←──┼──────┼──────────────────────────────┼─── Flink Sink ④
│          │      │                              │
└──────────┘      │                              │
                  │                              │
    ╔═════════════╧══════════════════════════════╧═══════════╗
    ║   实时流处理 (Flink on YARN) — TrackEventEtlJob         ║
    ║                                                          ║
    ║   消费 Kafka track-raw → 清洗/去重/富化 → 5 个 Sink:     ║
    ║                                                          ║
    ║   ① → Kafka track-clean (清洗后事件, 供下游消费)         ║
    ║   ② → HDFS /warehouse/ods/track_event/{dt}/{hour}/      ║
    ║      (JSON 行式, Hive 外部表映射)                        ║
    ║   ③ → Redis 实时计数器                                   ║
    ║      track:counter:total:<dt> (PV)                      ║
    ║      track:counter:<event_type>:<dt> (按类型)           ║
    ║      track:online:<dt><hour> (UV, HyperLogLog)         ║
    ║   ④ → MySQL t_heatmap_grid + t_heatmap_element          ║
    ║      (页面热力图, 5min 窗口)                             ║
    ║   ⑤ → MySQL t_track_stats_daily                         ║
    ║      (dt + page_url + event_type + event_count          ║
    ║       + unique_devices, 5min 窗口聚合)                   ║
    ╚══════════════════════════════════════════════════════════╝
                  │
                  │ Flink 实时写 HDFS (JSON)
                  │
    ╔═════════════╧═══════════════════════════════════════════╗
    ║   批处理 (Spark on YARN) — DolphinScheduler 调度         ║
    ║                                                          ║
    ║   任务 A: KafkaToOdsJob (补数)                           ║
    ║     Kafka track-raw → Hive ODS ods_track_event (ORC)    ║
    ║     (Flink 写 JSON 格式; Spark 补 ORC 格式供批处理用)    ║
    ║                                                          ║
    ║   任务 B: MySQLToOdsJob (维表同步)                       ║
    ║     MySQL t_restaurant/menu_item/t_order                 ║
    ║     → Hive ODS 同名维表 (ORC)                            ║
    ║                                                          ║
    ║   任务 C: TagExtractionJob (标签提取)                     ║
    ║     Hive ODS (事件+维表) → DWS dws_user_tag              ║
    ║     (用户画像: 菜系/口味/价格/频次/场景/设备)              ║
    ║                                                          ║
    ║   任务 D: CrowdComputeJob (人群包计算) ⭐                 ║
    ║     DWS dws_user_tag → 多后端并行写入:                    ║
    ║     ├── HBase crowd:<id>_packet (高吞吐 Scan)            ║
    ║     ├── MySQL t_crowd_user (分页对比)                    ║
    ║     ├── MySQL t_crowd_meta (元数据)                      ║
    ║     └── Hive ADS ads_crowd_packet                        ║
    ║                                                          ║
    ║   任务 E: ALSRecJob (推荐)                               ║
    ║     Hive ODS 行为数据 + HBase 人群包                      ║
    ║     → ALS 模型训练 → Top-N 推荐                           ║
    ║     ├── HBase crowd:<id>_als_rec                         ║
    ║     ├── MySQL ads_als_rec                                ║
    ║     └── Hive ADS ads_als_rec                             ║
    ║                                                          ║
    ║   任务 F: GraphBuildJob (图构建)                          ║
    ║     MySQL 订单+菜品 → 用户-餐厅图                        ║
    ║     ├── Neo4j (User-Restaurant 节点+边)                  ║
    ║     └── MySQL t_user_graph_edge (邻接表, 递归CTE 对比)   ║
    ║                                                          ║
    ╚══════════════════════════════════════════════════════════╝
                  │
                  ▼
┌──────────────────────────────────────────────────────────────┐
│                      存储层 (全公用)                          │
│                                                              │
│  HDFS: /db-course/<id>/ + /warehouse/                       │
│  HBase: crowd:<id>_tag / _packet / _als_rec                 │
│  MySQL: db_course_dining (共享) + db_course_crowd_<id>       │
│  Kafka: track-raw / track-clean                             │
│  Redis: track:counter:* 计数器                              │
│  Neo4j: User-Restaurant 图 (student_id 属性隔离)            │
│  MongoDB: ad_creatives (广告创意文档)                        │
└──────────────────────────────────────────────────────────────┘
```

---

## 埋点数据流 (用户行为 → Kafka)

这是整个管道的数据源头。用户在点餐平台的每一次操作都被采集。

```
用户浏览/点击/下单
    │
    ▼
dine-tracker.js (前端 SDK)
    │ 自动采集: page_view, click, scroll, order, search
    │ 批量缓冲: 5秒 或 10条 触发一次
    │ POST /api/v1/track/batch
    ▼
dining-api → TrackController
    │
    ├── @TrackEventLog AOP 切面 → Logback 写 track.log (JSON/行)
    │
    ▼
track.log (/var/log/db-course/track/events.log)
    │
    ▼
Flume (dining-api sidecar)
    │ TAILDIR source → Kafka sink
    │
    ▼
Kafka topic: track-raw
```

**埋点事件 Schema** (JSON, 21 字段):

| 字段 | 类型 | 说明 |
|------|------|------|
| event_id | STRING | 事件唯一 ID |
| device_id | STRING | 设备指纹 |
| user_id | STRING | 用户 ID |
| session_id | STRING | 会话 ID |
| event_type | STRING | page_view / click / scroll / order / search |
| page_url | STRING | 页面 URL |
| element_id | STRING | 点击元素 ID |
| restaurant_id | STRING | 餐厅 ID |
| duration_ms | INT | 停留时长 |
| city | STRING | 城市 |
| district | STRING | 区 |
| device_type | STRING | mobile / desktop / tablet |
| os_type | STRING | android / ios / windows |
| extra_data | STRING(JSON) | 扩展字段 |
| event_time | STRING | 事件时间 |
| ip | STRING | IP |
| user_agent | STRING | UA |
| referrer | STRING | 来源 |
| utm_source | STRING | UTM 渠道 |
| utm_medium | STRING | UTM 媒介 |
| utm_campaign | STRING | UTM 活动 |

---

## Flink 实时处理 (主路径)

**作业**: `TrackEventEtlJob` (Java)

**输入**: Kafka `track-raw` (消费组 `flink-track-etl-<id>`)

**输出**: 5 个 Sink

| Sink | 目标 | Schema |
|------|------|--------|
| ① Kafka `track-clean` | 清洗后事件 | 同输入（去重、补全、格式校验后） |
| ② HDFS `/warehouse/ods/track_event/` | JSON 文件, 按 dt/hour 分桶 | 同输入 JSON |
| ③ Redis | 计数器 | `track:counter:total:<id>:<dt>` = INT<br>`track:counter:<id>:<event_type>:<dt>` = ZSET(hour, count)<br>`track:online:<id>:<dt><hour>` = HLL |
| ④ MySQL `t_heatmap_grid` | 热力图网格 | page_url, click_x(INT), click_y(INT), dt, count(INT) |
| ④ MySQL `t_heatmap_element` | 元素排行 | page_url, element_id, click_count(INT), dt |
| ⑤ MySQL `t_track_stats_daily` | 日统计聚合 | dt(DATE), page_url, event_type, event_count(BIGINT), unique_devices(INT), avg_duration_ms(INT) |

**用途**: 实时仪表盘（DashboardController 读 Redis ③ + MySQL ⑤）、页面热力图（HeatmapBoard 读 ④）

---

## Spark 批处理 (离线计算)

### 任务 1: 补数 — KafkaToOdsJob

**输入**: Kafka `track-raw` (`.limit(maxOffsets)` 限制量)

**输出**:

| 目标 | 表 | Schema (16 列) |
|------|------|------|
| Hive `<id>_ods` | `ods_track_event` | event_id, device_id, user_id, event_type, page_url, element_id, restaurant_id, duration_ms(INT), city, district, device_type, os_type, extra_data, event_time, ip, user_agent — 分区: dt, hour |

> Flink 写 JSON 到 HDFS，Spark 转 ORC 到 Hive 表（补数 + 格式转换）。

### 任务 2: 维表同步 — MySQLToOdsJob

**输入**: MySQL `db_course_dining` 的 3 张维表

**输出**: Hive `<id>_ods` 同名表（ORC）

| 表 | 关键列 |
|----|--------|
| t_restaurant | restaurant_id, name, cuisine_type, price_level, city, tags, avg_rating |
| t_menu_item | dish_id, restaurant_id, name, taste_tags, cuisine_tag, price |
| t_order | order_id, user_id, restaurant_id, total_amount, status, create_time |

### 任务 3: 标签提取 — TagExtractionJob

**输入**: Hive ODS (事件 + 维表)

**输出**: Hive `<id>_dws.dws_user_tag` (17 列, 按 dt 分区)

| 列 | 类型 | 说明 |
|----|------|------|
| user_id | STRING | 用户 ID |
| device_id | STRING | 设备 |
| cuisine_tags | STRING | 偏好菜系 (逗号分隔) |
| taste_tags | STRING | 口味标签 |
| active_meal | STRING | 活跃就餐时段 |
| price_level | INT | 消费水平 (1-5) |
| order_freq | STRING | 下单频率 |
| meal_scene | STRING | 就餐场景 |
| device_type | STRING | 设备类型 |
| os_type | STRING | 操作系统 |
| total_events_30d | BIGINT | 30 天事件数 |
| total_orders_30d | BIGINT | 30 天订单数 |
| total_spend_30d | DOUBLE | 30 天消费总额 |
| avg_order_value | DOUBLE | 客单价 |
| city | STRING | 城市 |
| district | STRING | 区 |
| tag_gen_date | STRING | 标签生成日期 |

### 任务 4: 人群包计算 — CrowdComputeJob ⭐

**输入**: Hive DWS `dws_user_tag`

**输出**: 多后端并行写入

| 目标 | 表 | Schema | 用途 |
|------|------|--------|------|
| HBase | `crowd:<id>_packet` | RowKey: `反转(crowd_id)+\x00+反转(user_id)`<br>CF: cf → crowd_name, tags | 高吞吐人群包查询 |
| MySQL `<id>_crowd` | `t_crowd_user` | crowd_id, user_id, device_id, tags, add_time | MySQL 分页对比 |
| MySQL `<id>_crowd` | `t_crowd_meta` | crowd_id(PK), name, storage_type, user_count(INT), gen_time | 人群包元数据 |
| Hive `<id>_ads` | `ads_crowd_packet` | crowd_id, user_id, crowd_name, tags, dt | ADS 明细 |

### 任务 5: ALS 推荐 — ALSRecJob

**输入**: Hive ODS 行为数据 + HBase 人群包

**输出**: Top-N 餐厅推荐

| 目标 | 表 | Schema |
|------|------|--------|
| HBase | `crowd:<id>_als_rec` | RowKey: user_id → restaurant_id + score |
| MySQL `<id>_crowd` | `ads_als_rec` | user_id, restaurant_id, predicted_rating(DOUBLE), rank(INT), data_source, model_version, rec_gen_date, dt |
| Hive `<id>_ads` | `ads_als_rec` | user_id, restaurant_id, predicted_score(DOUBLE), rank(INT), dt |

### 任务 6: 图构建 — GraphBuildJob

**输入**: MySQL 订单 + 菜品数据

**输出**:

| 目标 | Schema |
|------|--------|
| Neo4j 节点 `:User` | user_id, student_id |
| Neo4j 节点 `:Restaurant` | restaurant_id, cuisine_type |
| Neo4j 边 `ORDERED` | User→Restaurant, count, total_spend |
| Neo4j 边 `CO_VISIT` | User→User, common_restaurant, count |
| Neo4j 边 `CO_TASTE` | User→User, similarity |
| MySQL `t_user_graph_edge` | user_a, user_b, relationship_type, weight, dt |

---

## 服务层 API

### 推荐 API (用户侧)

```
dining-frontend
  ├── GET /api/v1/restaurants/recommendations → dining-api → Redis 缓存
  │   (热门推荐, 无个性化)
  │
  └── GET /api/rec/{userId} → crowd-api → RecommendController
      → RecQueryService
          ├── @Profile("hbase") → HBase als_rec 表 (按 user_id Get)
          └── @Profile("mysql") → MySQL ads_als_rec (WHERE user_id=?)
      → 返回 Top-N 餐厅列表
```

### 广告创意 API (用户侧)

```
dining-frontend AdBanner 组件
  └── GET /api/ad/creative/{adId} → crowd-api → AdController
      → AdCreativeReadService
          ├── @Profile("mongo")      → MongoDB ad_creatives.find({ad_id})
          └── @Profile("mysql-json") → MySQL t_ad_creative (JSON_EXTRACT)
      → 返回广告创意 (title, content, targeting, stats)
```

**广告创意 Schema** (MongoDB 文档 / MySQL JSON 列):

| 字段 | 类型 | 说明 |
|------|------|------|
| ad_id | STRING | 广告 ID |
| advertiser_id | STRING | 广告主 |
| campaign_id | STRING | 投放计划 |
| title | STRING | 广告标题 |
| content.type | STRING | text / image / video |
| content.text | STRING | 文案 |
| content.images | ARRAY | 图片列表 [{url, width, height}] |
| targeting.crowd_ids | ARRAY | 投向人群 |
| targeting.cities | ARRAY | 投向城市 |
| stats.impressions | INT | 展示数 |
| stats.clicks | INT | 点击数 |
| stats.ctr | DOUBLE | 点击率 |

### 人群包查询 API (后台侧)

```
crowd-frontend
  └── GET /api/crowd/{crowdId} → crowd-api → CrowdController
      → CrowdQueryService
          ├── @Profile("hbase") → HBase Scan (rowkey 前缀, ~10ms) ⚡
          └── @Profile("mysql") → MySQL LIMIT/OFFSET (~2000ms) 🐢
      → 返回人群包用户列表
```

### 实时看板 API (后台侧)

```
crowd-frontend Dashboard
  ├── GET /api/dashboard/stats
  │   → DashboardService
  │     → MySQL t_track_stats_daily (today_events, active_devices)
  │     → MySQL t_crowd_meta (crowd_count)
  │
  ├── GET /api/dashboard/event-trend
  │   → MySQL t_track_event (近 24h 按小时聚合)
  │
  └── GET /api/dashboard/top-crowds
      → MySQL t_crowd_meta (ORDER BY user_count DESC LIMIT 10)
```

### 热力图 API (后台侧)

```
crowd-frontend HeatmapBoard
  └── dining-api GET /api/v1/heatmap/*
      → HeatmapService
      → MySQL t_heatmap_grid + t_heatmap_element (Flink 实时写入)
```

---

## 多后端延迟对比

学生在前端切换后端，对同一查询感受延迟差异：

| 查询 | 快 (专用) | 慢 (MySQL) | 倍数 |
|------|----------|-----------|------|
| 人群包用户列表 | HBase Scan (~10ms) | MySQL LIMIT/OFFSET (~2000ms) | ~200× |
| N 度图扩展 | Neo4j MATCH (~5ms) | MySQL WITH RECURSIVE (~500ms) | ~100× |
| 广告创意读取 | MongoDB find (~2ms) | MySQL JSON_EXTRACT (~20ms) | ~10× |
| 个性化推荐 | HBase Get (~2ms) | MySQL WHERE (~50ms) | ~25× |

---

## 数据隔离 (全公用 + `<id>` 命名)

| 存储 | 隔离方式 | 示例 (id=t01) |
|------|---------|--------------|
| HDFS | 目录前缀 | `/db-course/t01/` |
| Kafka | 共享 topic | `track-raw` |
| HBase | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 库名 | `db_course_crowd_t01` |
| Hive | 库名 | `t01_ods` / `t01_dws` / `t01_ads` |
| Redis | key 前缀 | `track:counter:total:t01:<dt>` |
| Neo4j | 节点属性 | `n.student_id = 't01'` |
| DolphinScheduler | project 名 | `db-course-t01` |
