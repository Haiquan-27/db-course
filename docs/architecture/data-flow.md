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
│  ┌─────────────────┐  │         │  单实例, 拦截器按 header 路由:   │
│  │ TrackController │  │         │                                  │
│  │ POST /track/    │  │         │  X-Crowd-Backend → hbase / mysql │
│  │   event         │  │         │  X-Graph-Backend → neo4j /       │
│  │ POST /track/    │  │         │                    mysql-graph   │
│  │   batch         │  │         │  X-Ad-Backend    → mongo /       │
│  │                 │  │         │                    mysql-json    │
│  │ 写 track.log    │  │         │  (每响应回写 X-Backend /         │
│  │ (Logback AOP)   │  │         │   X-Latency-Ms)                  │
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
    ║   ② → HDFS /db-course/<id>/warehouse/ods/track_event/    ║
    ║      {dt}/{hour}/ (JSON 行式, 独立落盘目录)              ║
    ║   ③ → Redis 实时计数器（key 带 <id> 前缀）              ║
    ║      track:counter:total:<id>:<dt> (PV)                 ║
    ║      track:counter:<id>:<event_type>:<dt> (按类型)      ║
    ║      track:online:<id>:<dt><hour> (UV, HyperLogLog)     ║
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
    ║     Kafka track-raw → Hive ODS <id>_ods.ods_track_event  ║
    ║     (ORC, 16 列；Flink 另写 JSON 到 /db-course/<id>/...) ║
    ║                                                          ║
    ║   任务 B: MySQLToOdsJob (维表同步)                       ║
    ║     共享 MySQL t_restaurant/menu_item/t_order            ║
    ║     → Hive ODS 同名维表 (ORC)                            ║
    ║                                                          ║
    ║   任务 B2: DwdJob (明细清洗 ODS→DWD)                     ║
    ║     Hive ODS ods_track_event → DWD dwd_track_event       ║
    ║     (去重 event_id + 校验 + event_time→TIMESTAMP)        ║
    ║     ⚠ 需要 21 列 ODS + 手工建 <id>_dwd（见实验 5）       ║
    ║                                                          ║
    ║   任务 C: TagExtractionJob (标签提取)                     ║
    ║     Hive DWD 明细 + ODS 维表 → DWS <id>_dws.dws_user_tag ║
    ║     (用户画像: 菜系/口味/价格/频次/场景/设备)              ║
    ║                                                          ║
    ║   任务 D: CrowdComputeJob (人群包计算) ⭐                 ║
    ║     DWS <id>_dws.dws_user_tag → 多后端并行写入:          ║
    ║     ├── HBase default:<id>_packet (高吞吐 Scan)          ║
    ║     ├── MySQL db_course_crowd_<id>.t_crowd_user (分页)   ║
    ║     ├── MySQL db_course_crowd_<id>.t_crowd_meta (元数据) ║
    ║     └── Hive <id>_ads.ads_crowd_packet                   ║
    ║                                                          ║
    ║   任务 E: ALSRecJob (推荐)                               ║
    ║     Hive ODS 行为数据 + HBase 人群包                      ║
    ║     → ALS 模型训练 → Top-N 推荐                           ║
    ║     ├── HBase default:<id>_als_rec                       ║
    ║     ├── MySQL db_course_crowd_<id>.ads_als_rec           ║
    ║     └── Hive <id>_ads.ads_als_rec                        ║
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
│  HDFS: /db-course/<id>/ + /user/hive/warehouse/             │
│  HBase: default:<id>_tag / <id>_packet / <id>_als_rec       │
│  MySQL: db_course_dining (共享) + db_course_crowd_<id>       │
│  Kafka: track-raw / track-clean (共享)                      │
│  Redis: track:counter:* 计数器（key 带 <id> 前缀）          │
│  Neo4j: User-Restaurant 图（公用实例，当前无 per-student    │
│         隔离属性；不要依赖 student_id）                     │
│  MongoDB: db_course_crowd.ad_creatives (共享)               │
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
    ├── @TrackEventLog AOP 切面 → Logback 写 events.log (JSON/行)
    │
    ▼
events.log (/var/log/db-course/track/events.log)
    │
    ▼
Flume (dining-api sidecar)
    │ K8s 部署：TAILDIR Source 跟踪活跃 events.log
    │ 本地 Compose：Spooldir Source 抓取 track/ 目录下的归档文件
    │ (Logback 用 FixedWindow + 64MB 滚动；见 config/flume-track.conf)
    │
    ▼
Kafka topic: track-raw（共享，16 分区）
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
| ② HDFS `/db-course/<id>/warehouse/ods/track_event/` | JSON 文件, 按 dt/hour 分桶 | 同输入 JSON |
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

> Flink 写 JSON 到独立目录 `/db-course/<id>/warehouse/ods/track_event/`；`KafkaToOdsJob` 是**从 Kafka 重新消费**并写 ORC 表（补数路径），不是把 Flink 的 JSON 文件转格式。两条路的目录/格式都不同，见实验 4。

### 任务 2: 维表同步 — MySQLToOdsJob

**输入**: MySQL `db_course_dining` 的 3 张维表

**输出**: Hive `<id>_ods` 同名表（ORC）

| 表 | 关键列 |
|----|--------|
| t_restaurant | restaurant_id, name, cuisine_type, price_level, city, tags, avg_rating |
| t_menu_item | dish_id, restaurant_id, name, taste_tags, cuisine_tag, price |
| t_order | order_id, user_id, restaurant_id, total_amount, status, create_time |

### 任务 3: 标签提取 — TagExtractionJob

**输入**: Hive DWD 明细（`<id>_dwd.dwd_track_event`）+ ODS 维表

**输出**: Hive `<id>_dws.dws_user_tag`（job 的 `INSERT` 显式列出 **44 个非分区列**，按 dt 分区）

> **表结构差异**：`init-hive-tables` 内嵌 DDL 只有 17 列，`config/hive-ddl.sql` 是 43 列（缺 `total_events_30d`，且列顺序不同），而 job 写 44 列。Spark 对 Hive 表的 `INSERT OVERWRITE` 按位置匹配，所以不能只补列数；要按 job 的 44 列顺序重建表，或同时调整 job 与 DDL，详见实验 6。下表只列核心列，完整列见 `config/hive-ddl.sql`。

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
| HBase | `default:<id>_packet` | RowKey: `反转(crowd_id)+\x00+反转(user_id)`<br>CF: cf → crowd_name, tags | 高吞吐人群包查询 |
| MySQL `db_course_crowd_<id>` | `t_crowd_user` | crowd_id, user_id, device_id, tags, add_time | MySQL 分页对比 |
| MySQL `db_course_crowd_<id>` | `t_crowd_meta` | crowd_id(PK), name, storage_type, user_count(INT), gen_time | 人群包元数据 |
| Hive `<id>_ads` | `ads_crowd_packet` | crowd_id, user_id, crowd_name, tags, freshness_score, add_time, dt | ADS 明细 |

### 任务 5: ALS 推荐 — ALSRecJob

**输入**: Hive ODS 行为数据 + HBase 人群包

**输出**: Top-N 餐厅推荐

| 目标 | 表 | Schema |
|------|------|--------|
| HBase | `default:<id>_als_rec` | RowKey: `0x02 + 反转(user_id)`；CF=rec → restaurant_ids/scores/... (JSON 数组) |
| MySQL `db_course_crowd_<id>` | `ads_als_rec` | user_id, restaurant_id, predicted_rating(DOUBLE), rank(INT), data_source, model_version, rec_gen_date, dt |
| Hive `<id>_ads` | `ads_als_rec` | user_id, device_id, restaurant_id, predicted_score(DOUBLE), rank(INT), dt |

### 任务 6: 图构建 — GraphBuildJob

**输入**: MySQL 订单 + 菜品数据

**输出**:

| 目标 | Schema |
|------|--------|
| Neo4j 节点 `:User` | user_id（公用实例，**没有** per-student `student_id` 属性；不要依赖它做隔离） |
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
          ├── @StorageBackend("hbase") → HBase default:<id>_als_rec (按 0x02+reverse(user_id) Get)
          └── @StorageBackend("mysql") → MySQL db_course_crowd_<id>.ads_als_rec (WHERE user_id=?)
      → 返回 Top-N 餐厅列表
```

### 广告创意 API (用户侧)

```
dining-frontend AdBanner 组件
  └── GET /api/ad/creative/{adId} → crowd-api → AdController
      → AdCreativeReadService
          ├── @StorageBackend("mongo")      → MongoDB ad_creatives.find({ad_id})
          └── @StorageBackend("mysql-json") → MySQL t_ad_creative (JSON_EXTRACT)
      → 返回广告创意 (title, content, targeting, stats)
```

### 定向广告投放 API (用户侧闭环 + 计费)

> 详见 [定向广告投放与存储策略对比](targeted-ad.md)。这是把"人群/图/广告创意"三个库
> 串成真实投放链路、并用 polyglot vs mysql 两种存储策略对比的核心特性。

```
食客带 userId 打开首页
  └── GET /api/v1/homepage/ads?userId=X&city=上海&mealTime=dinner
      → dining-api HomePageController
          ├── userId 非空 → RestTemplate → crowd-api GET /api/ad/serve/{userId}
          └── userId 空   → fallback 通用 Top-N (按 budget 排序)

crowd-api GET /api/ad/serve/{userId}  ← X-Targeting-Backend 头选策略
  → TargetedAdRouter → TargetedAdService (两套实现跑同一逻辑)
      ① findActiveByContext(city, mealTime)   找候选广告(创意库)
      ② isMember(userId, crowdId)             成员判定(人群库,正向点查)
      ③ similarUsers(userId, depth=2)         不命中→图扩展找相似(图库)
      ④ 取 bid_price 最高的命中广告
      ⑤ recordImpression(adId)                计费(展示数 +1)
  → 返回 ServedAdVO (ad_id, matched_crowd_id, lookalike, backend)

点击:POST /api/ad/click {ad_id} → recordClick (clicks+1, spend+=bid_price,
    campaign.budget -= bid_price, advertiser.balance -= bid_price)
```

两种存储策略(压测对比的核心):
- **polyglot**(`X-Targeting-Backend: polyglot`):HBase 成员判定 + Neo4j 图扩展 + Mongo 创意+计费
- **mysql**(`X-Targeting-Backend: mysql`):MySQL 成员判定(索引) + MySQL 递归 CTE + MySQL JSON 创意 + MySQL 计费

压测:`POST /api/benchmark/stress` 带 `X-Storage-Backend: targeted-ad-polyglot` /
`targeted-ad-mysql`,各跑 N 次全链路,Grafana `cdp-storage-benchmark` dashboard 的
"定向投放 p95: polyglot vs mysql" 面板直观对比(图扩展段 Neo4j ~1ms vs MySQL CTE ~26ms)。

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
          ├── @StorageBackend("hbase") → HBase Scan (rowkey 前缀, ~10ms) ⚡
          └── @StorageBackend("mysql") → MySQL LIMIT/OFFSET (~2000ms) 🐢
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

## 技术栈

| 类别 | 技术 |
|------|------|
| 后端 | Java 17 / Spring Boot 3.2 / MyBatis / Lombok |
| 前端 | Vue 3 / Vite / Pinia / Axios |
| 大数据计算 | Spark 3.5（Scala）/ Flink（Java，on YARN；pom 与运行镜像均为 1.13.6） |
| 消息 | Kafka |
| 存储 | HDFS / HBase / Hive / MySQL / MongoDB / Redis / Neo4j |
| 调度 | DolphinScheduler |
| 部署 | Kubernetes（RKE2 / Rancher）/ Helm |
| 监控 | Prometheus / Grafana（集群级） |
| CI/CD | GitLab CI → `harbor.bbt.sspu.edu.cn` |

---

## 部署拓扑（全公用架构）

本平台为**全公用架构（命名隔离多租户）**：所有中间件与前后端部署一次、全集群共享于 namespace `bigdata-infra-mxk`；学生 onboarding 时**不创建 namespace、不部署独立中间件**，而是在公用层内按学生 ID（`<id>`）分配带前缀的命名隔离资源。Spark / Flink 作业提交到公用 YARN，driver 在公用节点运行，须用 FQDN 连接各服务。

```mermaid
flowchart LR
  subgraph Shared["公用层 bigdata-infra-mxk (部署 1 次, 全集群共享)"]
    direction TB
    FE["dining-fe / crowd-fe / assets"]
    DINING["dining-api + flume"]
    NGINX["nginx 网关 (仅转发)"]
    CROWD["crowd-api (单一实例, 全后端 bean 同载)"]
    MYSQL[(MySQL)]
    REDIS[(Redis)]
    MONGO[(MongoDB)]
    NEO[(Neo4j)]
    HDFS[HDFS]
    KAFKA[Kafka]
    HBASE[HBase]
    ZK[ZooKeeper]
    DS[DolphinScheduler]
  end
  subgraph Student["学生资源 (公用 ns 内, 按 <id> 命名隔离)"]
    direction TB
    SD["db_course_dining（共享）/ db_course_crowd_<id>"]
    SH["default:<id>_tag / default:<id>_packet"]
    SK["track-raw（共享）/ /db-course/<id>/"]
  end
  subgraph Compute["计算层 (公用 YARN 10.100.1.114:8032)"]
    SPARK[spark 作业]
    FLINK[flink 作业]
  end

  FE -->|"X-Crowd/X-Graph/X-Ad-Backend header"| NGINX
  NGINX --> CROWD
  CROWD --> REDIS
  CROWD -->|按解析后端命中 bean| HBASE
  CROWD -->|按解析后端命中 bean| MYSQL
  CROWD -.graph 维度.-> NEO
  CROWD -.ad 维度.-> MONGO
  DINING --> MYSQL
  DINING --> REDIS
  DINING -.track-log.-> KAFKA
  KAFKA --> SPARK
  KAFKA --> FLINK
  SPARK --> HDFS
  SPARK --> HBASE
```

**关键约束：**

- **公用层**（`bigdata-infra-mxk`，教师部署 1 次）：前端、共享后端 dining-api、**单一 crowd-api 实例**（全后端 bean 同时加载，运行时由应用层拦截器按 header/学生默认/兜底路由）、大数据中间件（HDFS / YARN / Kafka / HBase / ZooKeeper / DolphinScheduler）、MySQL / Redis / MongoDB / Neo4j、nginx 网关（仅做透明转发，不再做 `X-DB-Backend` map）、监控。全租户共享。
- **学生资源**（公用 namespace 内，按 `<id>` 命名隔离）：不另建 namespace，靠目录 / 表 / 库前缀做逻辑隔离（`/db-course/<id>/`、`default:<id>_tag` / `default:<id>_packet`、`db_course_crowd_<id>`）。**Kafka `track-raw` / `track-clean` 是共享 topic，不按学生隔离**；`db_course_dining` 也是共享库。Neo4j / MongoDB 为公用实例，多学生共用。
- **计算层**：Spark / Flink 不单独部署集群，提交到公用 YARN（`spark-submit --master yarn` / `flink run -m yarn-cluster`，RM `10.100.1.114:8032`）。driver 在公用节点，**必须用 FQDN 连接所有服务**（DNS 后缀为 `svc.sspu.local`，**非** Kubernetes 默认 `cluster.local`），例如 `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000`，否则 DNS 解析失败。

---

## 后端切换机制（单实例 + 三维 header + 应用层拦截器）

crowd-api **只部署一个实例**（Helm 部署，全后端 bean 同时加载），nginx 仅做透明转发。后端选择**不下沉到 nginx**，而是由应用层 `StorageBenchmarkInterceptor`（`HandlerInterceptor`）在每次请求时解析，并把命中后端与延迟写回响应头。原先的「4 个 crowd-api 实例 + `X-DB-Backend` nginx map」方案已废弃，`crowd-api-backends.yaml` 已删除。

服务实现用 **`@StorageBackend("...")`** 激活（而非 `@Profile`；`@Profile` 仅残留在 Javadoc 历史注释里）。crowd-api 共暴露 **3 个对比维度**，每维 2 个后端标识：

| 维度 | 后端标识 | 接口 | 干什么 |
|------|---------|------|--------|
| crowd | `hbase` | `CrowdQueryService` | HBase Scan 人群包用户列表（快路径） |
| crowd | `mysql` | `CrowdQueryService` | MySQL LIMIT/OFFSET 分页（慢对比） |
| graph | `neo4j` | `GraphQueryService` | Neo4j MATCH 做 N 度图扩展（快路径） |
| graph | `mysql-graph` | `GraphQueryService` | MySQL `WITH RECURSIVE` 递归 CTE（慢对比） |
| ad | `mongo` | `AdCreativeReadService` | MongoDB `find` 读广告创意（快路径） |
| ad | `mysql-json` | `AdCreativeReadService` | MySQL `JSON_EXTRACT` 读 JSON 列（慢对比） |

> 此外 `RecQueryService` 有 `hbase` / `mysql` 两实现，属推荐维度的对比，未列入前端三维选择器。

**三维独立 header**（每维互不影响，可同时只切某一维做 A/B）：

- `X-Crowd-Backend: hbase | mysql`
- `X-Graph-Backend: neo4j | mysql-graph`
- `X-Ad-Backend: mongo | mysql-json`

**header 解析优先级**（`StorageBenchmarkInterceptor` 依次回退）：

1. **显式请求头**：`X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`（最高优先级，前端切换器即写这三类 header）。
2. **学生默认**：携带 `X-Student-Id: <sid>` 时，读 Redis `storage:default:<sid>:<dim>`（每生每维一份，由 crowd 前端选择器 `POST /api/admin/storage-default` 写入）。
3. **公共默认**：读 Redis `storage:default:<dim>`（教师级回退）。
4. **兜底**：crowd=`hbase` / graph=`neo4j` / ad=`mongo`（专用存储作快路径基线）。

解析结果写入线程局部 `StorageContext`，下游 Service 按 `@StorageBackend` 标识命中对应实现。**每个响应**带两个回显头供前端展示：

- `X-Backend`：本次命中的后端标识（如 `hbase` / `mysql` / `neo4j` / ...）。
- `X-Latency-Ms`：本次请求处理耗时（毫秒）。

学生端切默认后端走 `POST /api/admin/storage-default`（crowd-api，带 `X-Student-Id`），由 `DefaultBackendService` 写入 Redis；点餐前端顶栏的公共默认走 `POST /api/v1/admin/storage-default`（dining-api）。之后该生所有请求在不带显式 header 时自动走其默认值。

> crowd-api 端点**无 `/api/v1` 前缀**（如 `/api/crowd`、`/api/ad`、`/api/rec`、`/api/crowd/graph`、`/api/benchmark`）；dining-api 的端点才带 `/api/v1`。

---

## 中间件角色

| 中间件 | 在本系统干什么 |
|--------|--------------|
| MySQL | 业务存储（dining）+ 多后端对比基线（crowd：分页 / 递归 CTE / JSON 列） |
| Redis | 缓存 + 实时计数器（Flink 写入 PV / UV-HLL / 类型计数） |
| Flume | dining-api sidecar；K8s 部署用 TAILDIR Source 跟踪活跃 `events.log`，本地 Compose 用 Spooldir Source 抓取归档文件，推送到 Kafka |
| Kafka | 埋点消息缓冲，**共享** topic `track-raw`（16 分区）/ `track-clean`（8 分区） |
| Flink | 实时 ETL（精确一次），清洗 / 去重 / 富化，5 个 Sink |
| HDFS | 分布式存储底座，Flink 流式落盘 + Hive 数仓数据源 |
| Hive | ODS / DWD / DWS / ADS 数仓分层，Spark SQL 计算入口 |
| Spark | 批处理（6 个作业：Kafka 补数 / 维表同步 / DWD 清洗 / 标签 / 人群包 / ALS） |
| HBase | 人群包主存储（`default:<id>_packet`）+ ALS 推荐（`default:<id>_als_rec`） |
| Neo4j | 图关系主存储（User-Restaurant 图，N 度扩展对比基准） |
| MongoDB | 广告创意文档存储（嵌套 content / targeting / stats） |
| DolphinScheduler | 批处理调度（每日 02:00 触发 Spark DAG，独立 workflow 可重跑） |
| YARN | 公用资源调度（Spark / Flink 作业提交到此，`10.100.1.114:8032`） |

---

## 数据隔离 (全公用 + `<id>` 命名)

| 存储 | 隔离方式 | 示例 (id=student01) |
|------|---------|--------------|
| HDFS | 目录前缀 | `/db-course/student01/` |
| Kafka | 共享 topic | `track-raw` |
| HBase | 表前缀 | `default:student01_tag` / `default:student01_packet` |
| MySQL | 库名 | `db_course_crowd_student01`（dining 共享 `db_course_dining`） |
| Hive | 库名 | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads` |
| Redis | key 前缀 | `track:counter:total:student01:<dt>` |
| Neo4j | **无 per-student 隔离** | 公用 `:User{user_id}`；不要再写 `student_id`，当前代码/图构建没有这个属性 |
| DolphinScheduler | project 名 | `db-course-student01` |
