# 餐饮广告人群包计算与导出系统 — 设计规格

> 版本: v1.0 | 日期: 2026-06-05 | 教学项目

---

## 1. 项目概述

### 1.1 两大系统

本项目由 **两个独立系统** 组成，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系）：

```
┌─────────────────────────────────────────────────────────────────┐
│  系统A: 餐饮点餐平台 (Business System)                            │
│  ┌──────────┐     ┌──────────────────┐     ┌────────────────┐   │
│  │ Vue 前端  │ ←→  │ SpringBoot API   │ ←→  │ MySQL + Redis  │   │
│  │ (点餐页面) │     │ (餐厅/菜单/订单)   │     │ (业务数据)      │   │
│  └──────────┘     └────────┬─────────┘     └────────────────┘   │
│       │                    │                                     │
│       │ [dine-tracker.js]  │ [异步写日志]                          │
│       │ 埋点SDK嵌入点餐页面  │                                     │
└───────┼────────────────────┼─────────────────────────────────────┘
        │                    │
        ▼                    ▼  (唯一的跨系统连接: 日志文件)
┌─────────────────────────────────────────────────────────────────┐
│  系统B: 人群包广告平台 (Analytics & Ad System)                     │
│                                                                  │
│  [DolphinScheduler 调度]                                          │
│         ↓                                                        │
│  [Flume] → [Kafka] → [Flink] → [HDFS/Hive外部表]                  │
│                                               ↓                   │
│                                        [Spark 批量计算]            │
│                                         ↓          ↓              │
│                              [HBase 人群包]   [Neo4j 图扩展]        │
│                                   ↓               ↓               │
│  [SpringBoot查询API] ← [Redis导出缓存]    [MongoDB广告创意]         │
│         ↓                                                        │
│  [广告主后台 + 数据看板 Dashboard]                                  │
└─────────────────────────────────────────────────────────────────┘
```

**关键原则**：
- 系统A（点餐平台）单独可运行，有完整的餐厅浏览、菜单查看、下单功能
- 系统B（人群包平台）从系统A产生的日志中消费数据，完全解耦
- 两个系统共享同一个用户 ID 体系（device_id + user_id）
- 数据生成器（Playwright）通过浏览器自动化访问系统A，自然产生海量埋点日志

### 1.2 教学目标

- 对比 **12 种数据存储与计算中间件**（MySQL、Redis、Flume、Kafka、Flink、HDFS、Hive、Spark、HBase、Neo4j、MongoDB、DolphinScheduler）在不同场景下的优劣
- 通过 `@Profile` 注解切换存储层实现，让学生直观感受性能差异
- 模拟 **千万级** 数据规模（~5000万用户，~1亿日埋点事件），充分体现分布式中间件的优势
- 展示 **业务系统与分析系统解耦** 的经典大数据架构

### 1.3 各系统技术栈

**系统A — 点餐平台**

| 层级 | 技术 | 用途 |
|------|------|------|
| 前端 | Vue 3 + Element Plus + ECharts | 餐厅浏览、菜单、下单、个人中心 |
| 业务API | SpringBoot | 餐厅/菜单/订单/用户 CRUD |
| 业务存储 | MySQL | 用户、餐厅、菜单、订单、ID-Mapping |
| 缓存 | Redis | Session、热门餐厅、验证码 |
| 埋点SDK | 自研 dine-tracker.js | 嵌入点餐页面，自动+手动埋点 |

**系统B — 人群包广告平台**

| 层级 | 技术 | 用途 |
|------|------|------|
| 埋点接入 | SpringBoot | 接收埋点事件、写日志、写MySQL基线 |
| 日志收集 | Flume | Spooldir Source → Kafka Sink |
| 消息队列 | Kafka | 日志缓冲、削峰填谷、多消费者订阅 |
| 流式计算 | Flink | 实时消费Kafka → 清洗/解析 → 落地HDFS外部表 |
| 数据存储 | HDFS + Hive | Hive外部表映射HDFS文件，ODS/DWD/DWS/ADS四层 |
| 批量计算 | Spark | 从Hive外部表读取，标签提取、人群交并差 |
| 图计算 | Neo4j | 图关系人群扩展、协同过滤 |
| 广告存储 | MongoDB | 广告创意文档、用户行为快照 |
| 人群包存储 | HBase（主）/ MySQL（对比） | 人群包结果、@Profile 切换 |
| 任务调度 | DolphinScheduler | 编排 Spark/Neo4j 批处理 DAG、定时/依赖触发 |
| 缓存加速 | Redis | 导出缓存、实时计数、频控 |
| 查询API | SpringBoot | 人群包查询、图扩展、Benchmark |
| 前端 | Vue 3 | 广告主后台、实时数据看板 |

---

## 2. 系统A — 餐饮点餐平台

### 2.1 功能概述

点餐平台是独立运行的业务系统，提供完整的在线点餐体验。它是**埋点数据的唯一生产者**——所有用户行为都在此产生。

```
用户旅程:
  首页(推荐餐厅) → 搜索 → 餐厅列表 → 餐厅详情 → 菜单浏览 → 加购物车 → 下单 → 订单历史
                    │               │           │          │
                    └─ 每步都触发 ──→ dine-tracker.js ──→ POST /api/track/event ──→ 系统B
```

### 2.2 菜单数据模型

```sql
-- 菜品分类表
CREATE TABLE t_menu_category (
    category_id    VARCHAR(32)  PRIMARY KEY,
    restaurant_id  VARCHAR(32)  NOT NULL,
    name           VARCHAR(64),          -- 如: 招牌菜、主食、小吃、饮品、套餐
    sort_order     INT DEFAULT 0,
    INDEX idx_rest (restaurant_id)
);

-- 菜品表 (菜单核心)
CREATE TABLE t_menu_item (
    dish_id        VARCHAR(32)  PRIMARY KEY,
    restaurant_id  VARCHAR(32)  NOT NULL,
    category_id    VARCHAR(32),
    name           VARCHAR(128) NOT NULL,  -- 菜品名
    image_url      VARCHAR(256),
    price          DECIMAL(8,2) NOT NULL,  -- 现价
    original_price DECIMAL(8,2),           -- 原价 (用于展示划线价)
    description    TEXT,                   -- 菜品描述
    tags           VARCHAR(256),           -- "招牌,辣,销量冠军"
    taste_tags     VARCHAR(128),           -- "辣,麻,鲜"
    cuisine_tag    VARCHAR(32),            -- 川菜/粤菜/火锅/日料
    meal_time_tag  VARCHAR(64),            -- "breakfast,lunch,dinner,latenight"
    scene_tag      VARCHAR(64),            -- "solo,family,business,date"
    sales_count    INT DEFAULT 0,          -- 累计销量
    like_count     INT DEFAULT 0,          -- 点赞数
    is_recommended TINYINT DEFAULT 0,      -- 是否推荐
    is_available   TINYINT DEFAULT 1,      -- 是否可售
    sort_order     INT DEFAULT 0,
    INDEX idx_rest (restaurant_id),
    INDEX idx_category (category_id),
    INDEX idx_cuisine (cuisine_tag),
    INDEX idx_taste (taste_tags),
    INDEX idx_meal (meal_time_tag),
    INDEX idx_price (price)
);

-- 菜品规格表 (如: 大份/中份/小份, 微辣/中辣/特辣)
CREATE TABLE t_menu_sku (
    sku_id         VARCHAR(32)  PRIMARY KEY,
    dish_id        VARCHAR(32)  NOT NULL,
    spec_name      VARCHAR(64),           -- "大份", "微辣"
    price_delta    DECIMAL(6,2) DEFAULT 0,-- 价格浮动
    INDEX idx_dish (dish_id)
);
```

### 2.3 订单数据模型

```sql
-- 订单主表
CREATE TABLE t_order (
    order_id       VARCHAR(32)  PRIMARY KEY,
    user_id        VARCHAR(32)  NOT NULL,
    device_id      VARCHAR(32),
    restaurant_id  VARCHAR(32)  NOT NULL,
    total_amount   DECIMAL(8,2) NOT NULL,
    discount_amount DECIMAL(8,2) DEFAULT 0,
    actual_amount  DECIMAL(8,2) NOT NULL,
    status         VARCHAR(16) DEFAULT 'pending',  -- pending/paid/cooking/delivering/completed/cancelled
    remark         TEXT,
    create_time    DATETIME(3),
    pay_time       DATETIME(3),
    INDEX idx_user (user_id),
    INDEX idx_user_time (user_id, create_time),
    INDEX idx_rest (restaurant_id),
    INDEX idx_status (status),
    INDEX idx_create (create_time)
);

-- 订单明细表
CREATE TABLE t_order_item (
    item_id        VARCHAR(32)  PRIMARY KEY,
    order_id       VARCHAR(32)  NOT NULL,
    dish_id        VARCHAR(32)  NOT NULL,
    dish_name      VARCHAR(128),
    sku_id         VARCHAR(32),
    spec_desc      VARCHAR(64),           -- "大份/微辣"
    quantity       INT DEFAULT 1,
    unit_price     DECIMAL(8,2),
    INDEX idx_order (order_id),
    INDEX idx_dish (dish_id)
);
```

### 2.4 点餐平台 API 设计

以下 API 属于 **系统A (点餐平台)**，部署在独立端口或 context-path。

```
基础路径: /api/v1

# ================ 餐厅 API ================

GET    /restaurants
  参数: ?page=1&size=20&cuisine=火锅&city=上海&district=浦东新区
        &sort=sales|rating|distance&keyword=海底捞&meal_time=dinner
        &price_min=30&price_max=200&taste=辣
  响应: { code, data: { total, list: [RestaurantVO] } }

GET    /restaurants/{id}
  响应: { code, data: { restaurant: RestaurantDetailVO } }
        包含: 基本信息、标签、评分、今日营业状态

GET    /restaurants/{id}/menu
  参数: ?category_id=xxx
  响应: { code, data: { categories: [...], items: [MenuItemVO...] } }

GET    /restaurants/recommendations
  参数: ?city=上海&meal_time=dinner&limit=20
  响应: { code, data: [RestaurantVO] }   // 个性化推荐(简单规则)

GET    /restaurants/search/suggestions
  参数: ?keyword=火
  响应: { code, data: ["火锅", "火宫殿", "火焰牛排"] }

# ================ 菜单 API ================

GET    /menu/items/{dishId}
  响应: { code, data: { dish: MenuItemDetailVO, skus: [...] } }

GET    /menu/items/hot
  参数: ?city=上海&limit=50
  响应: { code, data: [MenuItemVO] }   // 热门菜品排行

# ================ 订单 API ================

POST   /orders
  Body: {
    restaurant_id, device_id,
    items: [{ dish_id, sku_id, quantity }],
    remark, address_id
  }
  响应: { code, data: { order_id, actual_amount, create_time } }

GET    /orders/{id}
  响应: { code, data: { order: OrderDetailVO, items: [...] } }

GET    /orders/user/current
  参数: ?page=1&size=20&status=completed
  Header: Authorization: Bearer <token>
  响应: { code, data: { total, list: [OrderVO] } }

PUT    /orders/{id}/cancel
  响应: { code, data: { status: "cancelled" } }

# ================ 用户 API ================

POST   /auth/register
  Body: { phone, password, nickname, city, district }
  响应: { code, data: { user_id, token } }

POST   /auth/login
  Body: { phone, password }
  响应: { code, data: { user_id, token, nickname } }

GET    /users/me
  Header: Authorization: Bearer <token>
  响应: { code, data: { user_id, nickname, city, district, preferences } }

PUT    /users/me/preferences
  Body: { cuisine_tags: ["火锅","川菜"], taste_tags: ["辣"], meal_scenes: ["family"] }
  响应: { code, data: "ok" }

GET    /users/me/behavior
  响应: { code, data: { recent_views: [...], recent_searches: [...], order_stats: {...} } }

# ================ 埋点 API (dine-tracker.js 调用) ================

POST   /track/event
POST   /track/batch
  (详见系统B的埋点API定义)

# ================ 设备 API ================

GET    /track/device-id
  响应: { code, data: { device_id: "d_A3F2B9C01D04" } }
  说明: 前端首次访问时调用，服务端生成雪花ID返回，前端存 LocalStorage
```

### 2.5 页面路由与埋点覆盖

```
点餐平台页面路由 (Vue Router):

/                            首页
  ├─ 搜索框 (track: search)
  ├─ 热门餐厅推荐卡片 (track: page_view, click)
  ├─ 菜系分类导航 (track: click)
  └─ 广告Banner位 (track: impression, click)    ← 系统B返回的广告
       ↓
/search?kw=火锅&city=上海
  ├─ 搜索结果列表 (track: page_view)
  └─ 筛选器交互 (track: click)
       ↓
/restaurant/:id
  ├─ 餐厅信息 (track: page_view, scroll)
  ├─ 菜品列表 /restaurant/:id/menu (track: click tab, scroll)
  ├─ 菜品详情弹窗 (track: click)
  └─ 下单按钮 (track: click → 跳转下单)
       ↓
/order/confirm?restaurant_id=xxx
  ├─ 订单确认页 (track: page_view)
  ├─ 菜品加减 (track: click)
  └─ 提交订单 (track: form_submit → order)
       ↓
/order/:id
  └─ 订单详情 (track: page_view)

/login                        登录 (track: form_submit)
/profile                      个人中心 (track: page_view)
/profile/orders               订单历史 (track: page_view)
```

### 2.6 埋点SDK与点餐平台的嵌入关系

```javascript
// Vue main.js — 点餐平台入口
import { createApp } from 'vue';
import { DineTracker } from './sdk/dine-tracker';

const app = createApp(App);

// 初始化埋点SDK (唯一与系统B的关联点)
const tracker = new DineTracker({
  apiBase: '/api/v1',          // 点餐平台自己的 API
  trackEndpoint: '/api/v1/track/event',  // 埋点事件发到同域，由 SpringBoot 转发
  autoTrack: true,             // 自动埋点: PV/click/scroll/duration
  batchSize: 10,
  flushInterval: 5000,
});

app.provide('$tracker', tracker);
app.mount('#app');
```

**关键**：dine-tracker.js 是点餐平台的内部 SDK，负责捕获所有用户行为。点餐平台本身**不感知**人群包、Hive、Spark 等系统B组件——它只管产生数据。

---

## 3. ID 设计方案

### 3.1 UserId 设计（双ID体系）

```
┌─────────────────────────────────────────────────────────┐
│  device_id (匿名ID)                                      │
│  ┌──────────────────────────────────────────────────┐   │
│  │ d_<timestamp_41bit><machine_10bit><seq_12bit>     │   │
│  │ 例: d_A3F2B9C01D04                               │   │
│  │ 生成: 前端SDK → 雪花算法 → 存 Cookie/LocalStorage  │   │
│  └──────────────────────────────────────────────────┘   │
│                                                          │
│  user_id (登录ID)                                        │
│  ┌──────────────────────────────────────────────────┐   │
│  │ u_<timestamp_41bit><machine_10bit><seq_12bit>     │   │
│  │ 例: u_B4E3A1D02C05                               │   │
│  │ 生成: 服务端 → 雪花算法 → 注册/登录时分配           │   │
│  └──────────────────────────────────────────────────┘   │
│                                                          │
│  ID-Mapping 表 (MySQL)                                   │
│  ┌──────────┬──────────┬──────────────────┐             │
│  │ device_id│ user_id  │ first_login_time │             │
│  ├──────────┼──────────┼──────────────────┤             │
│  │ d_A3F... │ u_B4E... │ 2026-01-15 10:30 │             │
│  └──────────┴──────────┴──────────────────┘             │
└─────────────────────────────────────────────────────────┘
```

### 3.2 Crowd ID 设计（人群包ID）

```
crowd_<category>_<timestamp>_<hash>

例: crowd_dinner_spicy_20260605_a3f2

字段说明:
- crowd_: 固定前缀
- category: 人群分类标签 (dinner/lunch/breakfast/latenight/spicy/sweet/family/business/...)
- timestamp: 生成日期 YYYYMMDD
- hash: 4位随机hex
```

### 3.3 Ad ID 设计（广告ID）

```
ad_<advertiser>_<campaign>_<seq>

例: ad_hdl_hotpot_promo_001

字段说明:
- ad_: 固定前缀
- advertiser: 广告主缩写 (hdl=海底捞, xbx=西贝莜面村, ...)
- campaign: 营销活动标识
- seq: 序号
```

---

## 4. 数据库表结构设计

### 4.1 MySQL — 业务基础数据

```sql
-- 用户表 (登录用户基础信息)
CREATE TABLE t_user (
    user_id       VARCHAR(32)  PRIMARY KEY,
    phone         VARCHAR(11),
    nickname      VARCHAR(64),
    avatar_url    VARCHAR(256),
    city          VARCHAR(32),
    district      VARCHAR(64),
    register_time DATETIME,
    INDEX idx_city (city),
    INDEX idx_district (district)
);

-- ID-Mapping 表 (device_id ↔ user_id)
CREATE TABLE t_id_mapping (
    device_id        VARCHAR(32) PRIMARY KEY,
    user_id          VARCHAR(32),
    first_seen       DATETIME,
    first_login_time DATETIME,
    last_active_time DATETIME,
    INDEX idx_user_id (user_id)
);

-- 餐厅表
CREATE TABLE t_restaurant (
    restaurant_id   VARCHAR(32)  PRIMARY KEY,
    name            VARCHAR(128),
    cuisine_type    VARCHAR(32),   -- 火锅/川菜/粤菜/日料/西餐/...
    price_level     TINYINT,       -- 1~5 (人均)
    city            VARCHAR(32),
    district        VARCHAR(64),
    address         VARCHAR(256),
    tags            VARCHAR(256),  -- 逗号分隔: "辣,聚会,夜宵"
    avg_rating      DECIMAL(2,1),
    INDEX idx_cuisine (cuisine_type),
    INDEX idx_city_district (city, district)
);

-- 广告主表
CREATE TABLE t_advertiser (
    advertiser_id   VARCHAR(32)  PRIMARY KEY,
    name            VARCHAR(128),
    brand           VARCHAR(64),
    restaurant_ids  TEXT,          -- JSON数组: 关联的餐厅
    balance         DECIMAL(12,2), -- 账户余额
    status          TINYINT DEFAULT 1
);

-- 广告投放计划表
CREATE TABLE t_ad_campaign (
    campaign_id     VARCHAR(32)  PRIMARY KEY,
    advertiser_id   VARCHAR(32),
    ad_id           VARCHAR(32),
    crowd_id        VARCHAR(32),   -- 目标人群包ID
    title           VARCHAR(256),
    content_type    VARCHAR(16),   -- text/image/video
    budget          DECIMAL(10,2),
    start_time      DATETIME,
    end_time        DATETIME,
    status          TINYINT DEFAULT 0,
    INDEX idx_advertiser (advertiser_id),
    INDEX idx_crowd (crowd_id),
    INDEX idx_status_time (status, start_time, end_time)
);

-- 人群包元数据表
CREATE TABLE t_crowd_meta (
    crowd_id        VARCHAR(32)  PRIMARY KEY,
    name            VARCHAR(128),
    description     TEXT,
    dimensions      TEXT,          -- JSON: 标签维度定义
    user_count      BIGINT,        -- 预估人数
    gen_time        DATETIME,
    expire_time     DATETIME,
    storage_type    VARCHAR(16),   -- hbase/mysql
    INDEX idx_gen_time (gen_time),
    INDEX idx_storage (storage_type)
);

-- 埋点事件表 (作为对比基线)
CREATE TABLE t_track_event (
    event_id        VARCHAR(32)  PRIMARY KEY,
    device_id       VARCHAR(32),
    user_id         VARCHAR(32),
    event_type      VARCHAR(32),   -- page_view/click/scroll/search/order/form_submit
    page_url        VARCHAR(256),
    element_id      VARCHAR(64),
    restaurant_id   VARCHAR(32),
    duration_ms     INT,           -- 停留时长
    extra_data      TEXT,          -- JSON
    event_time      DATETIME(3),
    INDEX idx_device_time (device_id, event_time),
    INDEX idx_user_time (user_id, event_time),
    INDEX idx_event_time (event_time),
    INDEX idx_restaurant (restaurant_id)
) ENGINE=InnoDB;
```

### 4.2 Hive — 数据仓库分层

```sql
-- ==================== ODS 层 (原始数据) ====================

-- 埋点事件外部表 (映射 Flink 写入的 Parquet 文件)
-- Flink ETL Job 已做解析+清洗，ODS 层直接是结构化数据
CREATE EXTERNAL TABLE ods_track_event (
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
    device_type     STRING,
    os_type         STRING,
    extra_data      STRING,
    event_time      STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs:///warehouse/ods/track_event';
-- 注意: 外部表不管理数据, 删除表不会删除 HDFS 文件
-- 分区由 Flink Job 自动注册或定时执行: MSCK REPAIR TABLE ods_track_event;

-- ==================== DWD 层 (明细数据) ====================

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

-- 用户行为明细表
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
    viewed_restaurants  STRING,  -- JSON数组
    search_keywords     STRING   -- JSON数组
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

-- ==================== DWS 层 (轻度汇总) ====================

-- 用户标签宽表
CREATE EXTERNAL TABLE dws_user_tag (
    device_id       STRING,
    user_id         STRING,
    -- 基础属性
    city            STRING,
    district        STRING,
    -- 偏好标签 (格式: tag_id:weight, 逗号分隔)
    cuisine_tags    STRING,  -- "火锅:0.8,川菜:0.6,日料:0.3"
    taste_tags      STRING,  -- "辣:0.9,甜:0.2,清淡:0.4"
    -- 行为标签
    active_meal     STRING,  -- "dinner,lunch" (活跃餐段)
    price_level     INT,     -- 平均客单价等级
    order_freq      STRING,  -- high/medium/low/churn
    -- 场景标签
    meal_scene      STRING,  -- "family,business" (就餐场景)
    -- 近期行为 (近7天)
    recent_actions  STRING,  -- JSON: [{action,restaurant_id,timestamp}...]
    -- 设备
    device_type     STRING,  -- mobile/desktop/tablet
    os_type         STRING,  -- ios/android/windows/mac
    -- 统计指标
    total_orders_30d    INT,
    total_spend_30d     DECIMAL(10,2),
    avg_order_value     DECIMAL(8,2),
    tag_gen_date        STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

-- ==================== ADS 层 (应用指标) ====================

-- 人群包宽表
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

### 4.3 HBase — 人群包结果存储

```java
// Row Key 设计:
// crowd_id (反转) + user_id  →  便于按人群包范围扫描
//   例: \x01dnuorc_a3f2\x00u_B4E3A1D02C05

// 列族: cf
//   - cf:device_id    设备ID
//   - cf:tags         命中标签 (JSON)
//   - cf:add_time     加入时间
//   - cf:expire_time  过期时间

// HBase 表:
//   namespace: crowd
//   table:     crowd_packet
//   column family: cf

// 建表语句:
// create 'crowd:crowd_packet', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
// 预分区: split on ['\x02', '\x04', '\x06', '\x08', '\x0a']
```

### 4.4 Neo4j — 图关系模型

```cypher
// 节点类型
(:User       {user_id, device_id, city, cuisine_prefs})
(:Restaurant {restaurant_id, name, cuisine_type, price_level})
(:Cuisine    {name})       // 菜系节点
(:Taste      {name})       // 口味节点
(:Scene      {name})       // 场景节点

// 关系类型
(:User)-[:VIEWED   {count, last_time}]->(:Restaurant)
(:User)-[:ORDERED  {count, total_spend, last_time}]->(:Restaurant)
(:User)-[:PREFERS  {weight}]->(:Cuisine)
(:User)-[:LIKES    {weight}]->(:Taste)
(:User)-[:CO_VISIT {common_restaurant, count}]->(:User)    // 同店消费
(:User)-[:CO_TASTE {taste, similarity}]->(:User)           // 相似口味
(:Restaurant)-[:BELONGS_TO]->(:Cuisine)
(:Restaurant)-[:HAS_TASTE]->(:Taste)
```

### 4.5 MongoDB — 广告创意与行为快照

```javascript
// 集合: ad_creatives
{
  _id: ObjectId,
  ad_id: "ad_hdl_hotpot_promo_001",
  advertiser_id: "adv_001",
  campaign_id: "camp_001",
  title: "海底捞火锅季 · 满200减50",
  content: {
    type: "image",           // text / image / video
    images: [
      { url: "https://cdn.example.com/banner_1080x720.jpg",
        width: 1080, height: 720 },
      { url: "https://cdn.example.com/banner_750x1334.jpg",
        width: 750, height: 1334 }
    ],
    text: "冬日火锅狂欢，全场菜品8折起",
    video: null,
    landing_url: "https://m.example.com/promo/hdl/hotpot"
  },
  targeting: {
    crowd_ids: ["crowd_dinner_spicy_20260605_a3f2"],
    cities: ["上海", "北京", "深圳"],
    meal_times: ["dinner", "latenight"],
    budget_type: "CPC",
    bid_price: 2.5
  },
  stats: {
    impressions: 1250000,
    clicks: 38000,
    orders: 1200,
    spend: 95000.00,
    ctr: 0.0304
  },
  status: "running",          // draft/running/paused/ended
  create_time: ISODate("2026-06-01T00:00:00Z"),
  update_time: ISODate("2026-06-05T12:00:00Z")
}

// 集合: user_behavior_snapshots
{
  _id: ObjectId,
  user_id: "u_B4E3A1D02C05",
  device_id: "d_A3F2B9C01D04",
  snapshot_date: "2026-06-05",
  window_days: 30,
  behavior_sequence: [
    { ts: ISODate("2026-06-05T18:30:00Z"), type: "search", kw: "火锅" },
    { ts: ISODate("2026-06-05T18:32:00Z"), type: "view", restaurant_id: "r_001", duration_ms: 45000 },
    { ts: ISODate("2026-06-05T18:35:00Z"), type: "click", element: "coupon_btn" },
    { ts: ISODate("2026-06-05T19:10:00Z"), type: "order", restaurant_id: "r_001", amount: 238.00 }
  ],
  aggregated: {
    viewed_restaurant_ids: ["r_001", "r_015", "r_042"],
    search_keywords: ["火锅", "辣", "聚餐"],
    favorite_hours: [18, 19, 20],
    total_orders: 3,
    total_spend: 586.50
  }
}
```

### 4.6 Redis — 缓存与实时计数

```
# 实时事件计数 (Sorted Set)
Key:   track:counter:<event_type>:<YYYYMMDD>
Member: <YYYYMMDDHH>
Score:  计数
例:    track:counter:page_view:20260605 → { "2026060518": 125000, "2026060519": 98000 }
TTL:   7天

# 实时在线设备 (HyperLogLog)
Key:   track:online:<YYYYMMDDHH>
例:    track:online:2026060518 → 约230万
TTL:   24小时

# 人群包导出缓存 (String, Gzip压缩的JSON)
Key:   crowd:export:<crowd_id>
Value: Gzip(user_id_list_json)
TTL:   30分钟

# 热门人群包 (Sorted Set)
Key:   crowd:hot
Member: <crowd_id>
Score:  被查询次数
TTL:   永久，Top 1000

# 广告投放频控 (String)
Key:   ad:freq:<user_id>:<ad_id>:<YYYYMMDD>
Value: 当日展示次数
TTL:   次日凌晨
```

---

## 5. 接口定义

### 5.1 埋点 API (SpringBoot)

```
POST /api/track/event
Content-Type: application/json

Request:
{
  "device_id": "d_A3F2B9C01D04",
  "user_id": "u_B4E3A1D02C05",        // 可选
  "event_type": "page_view",           // page_view/click/scroll/search/order/form_submit
  "page_url": "/restaurant/detail?id=r_001",
  "element_id": "coupon_btn",
  "restaurant_id": "r_001",
  "duration_ms": 45000,
  "city": "上海",
  "district": "浦东新区",
  "device_type": "mobile",
  "os_type": "ios",
  "extra_data": "{\"source\":\"ad_banner\"}",
  "event_time": "2026-06-05T18:30:00.000Z"
}

Response: { "code": 0, "event_id": "e_<snowflake>" }

后端行为:
  1. 生成 event_id (雪花算法)
  2. 写 MySQL t_track_event (用于基线对比)
  3. 异步写本地日志文件 (Flume 采集源)
  4. 更新 Redis 实时计数器 (INCR/ZADD/PFADD)
  5. 若 user_id 为空且 device_id 首次出现 → 插 ID-Mapping
```

### 5.2 人群包查询 API (主接口)

```
GET /api/crowd/{crowd_id}?page=1&size=100

Response:
{
  "code": 0,
  "data": {
    "crowd_id": "crowd_dinner_spicy_20260605_a3f2",
    "name": "晚餐辣味偏好人群",
    "user_count": 3800000,
    "users": [
      {
        "user_id": "u_B4E3A1D02C05",
        "device_id": "d_A3F2B9C01D04",
        "tags": ["dinner", "spicy", "hotpot"],
        "add_time": "2026-06-05T02:00:00Z"
      }
    ]
  },
  "page": 1,
  "size": 100,
  "total": 3800000,
  "backend": "hbase"          // ← 标注当前使用的存储后端
}
```

### 5.3 人群包导出 API

```
POST /api/crowd/export
{
  "crowd_id": "crowd_dinner_spicy_20260605_a3f2",
  "format": "csv"             // csv / json
}

Response:
{
  "code": 0,
  "download_url": "/api/crowd/download/e_<export_id>.csv",
  "user_count": 3800000,
  "file_size_bytes": 286000000,
  "backend": "hbase+cache"    // 命中Redis缓存则标注cache
}

内部逻辑:
  1. 查 Redis: crowd:export:<crowd_id>
  2. 若命中 → 直接返回缓存的导出文件
  3. 若未命中 → 从 HBase scan crowd_id 前缀的所有行
  4. 生成 CSV 文件，Gzip 压缩 → 写 Redis → 返回下载URL
```

### 5.4 图关系人群扩展 API

```
POST /api/crowd/graph/expand
{
  "seed_crowd_id": "crowd_dinner_spicy_20260605_a3f2",
  "expand_depth": 2,           // N度扩展
  "expand_type": "co_visit",   // co_visit / co_taste / both
  "limit": 500000
}

Response:
{
  "code": 0,
  "data": {
    "expanded_crowd_id": "crowd_expand_co_visit_20260605_b7e1",
    "seed_user_count": 3800000,
    "expanded_user_count": 7200000,
    "expansion_ratio": 1.89,
    "users": [...],
    "backend": "neo4j"
  }
}
```

### 5.5 性能对比 API (教学专用)

```
GET /api/benchmark/crowd-query?crowd_id=crowd_dinner_spicy_20260605_a3f2

Response:
{
  "code": 0,
  "benchmarks": [
    {
      "backend": "hbase",
      "operation": "get_crowd_by_id",
      "page": 1,
      "size": 1000,
      "latency_ms": 12,
      "status": "success"
    },
    {
      "backend": "mysql",
      "operation": "get_crowd_by_id",
      "page": 1,
      "size": 1000,
      "latency_ms": 2340,
      "status": "success"
    }
  ],
  "summary": {
    "hbase_vs_mysql_speedup": "195x"
  }
}
```

---

## 6. Vue 前端设计

### 6.1 页面结构

```
├── /                         首页 (推荐餐厅列表)
├── /restaurant/:id           餐厅详情页
├── /restaurant/:id/menu      菜品详情
├── /login                    登录/注册
├── /profile                  个人中心 (行为历史)
├── /admin                    广告主后台
│   ├── /admin/campaigns      广告投放管理
│   ├── /admin/campaign/new   创建广告 (选人群包)
│   └── /admin/reports        投放数据报表
└── /dashboard                实时数据看板
    ├── 埋点事件趋势图 (ECharts 折线图)
    ├── 人群包分布图 (ECharts 柱状图)
    └── 存储对比性能面板 (实时刷新)
```

### 6.2 埋点 SDK 设计

```javascript
// tracker.js — 前端埋点 SDK
class DineTracker {
  constructor(options) {
    this.deviceId = this.getOrCreateDeviceId();
    this.userId = this.getUserId();        // 从 Cookie/JWT 读取
    this.apiBase = options.apiBase;
    this.batchSize = 10;                   // 批量上报大小
    this.flushInterval = 5000;             // 定时上报间隔(ms)
    this.eventQueue = [];
    this.initAutoTrack();                  // 自动埋点
    this.startFlushTimer();
  }

  // 自动埋点
  initAutoTrack() {
    // 页面浏览: pushState/popState 拦截
    this.patchHistory();
    // 元素点击: document.addEventListener('click', ...)
    this.trackClicks();
    // 页面停留时长: visibilitychange + beforeunload
    this.trackDuration();
    // 滚动深度: scroll event + throttle
    this.trackScrollDepth();
  }

  // 手动埋点 API
  track(eventType, data) { /* 入队 */ }

  // 批量上报
  flush() {
    // POST /api/track/batch
    // [{event_type, ...}, {event_type, ...}, ...]
  }

  getOrCreateDeviceId() {
    // 1. 查 LocalStorage
    // 2. 若无 → 调用 /api/track/device-id 获取雪花ID
    // 3. 存 LocalStorage
  }
}

// 初始化
window.dineTracker = new DineTracker({
  apiBase: '/api'
});
```

### 6.3 技术选型

| 层 | 技术 | 说明 |
|----|------|------|
| 框架 | Vue 3 + Vite | 构建工具 |
| UI库 | Element Plus | 组件库 |
| 图表 | ECharts 5 | 数据看板 |
| 状态 | Pinia | 状态管理 |
| 路由 | Vue Router 4 | 页面路由 |
| HTTP | Axios | API 请求 |
| 埋点 | 自研 SDK (dine-tracker.js) | 教学展示用 |

---

## 7. Flume → Kafka → Flink → HDFS 数据管道

### 7.1 管道总览

```
SpringBoot         Flume            Kafka             Flink              HDFS/Hive
本地日志文件 ──→ Spooldir Source ──→ Kafka Sink ──→ 消息队列 ──→ Flink Job ──→ Hive 外部表
                                                      │
                                                      ├── Topic: track-raw  (原始日志)
                                                      ├── Topic: track-clean(清洗后JSON, 可选)
                                                      └── 多分区, 并行消费
```

**设计要点**：
- Flume 不再直接写 HDFS，改为推送到 Kafka，实现**采集与处理解耦**
- Kafka 作为缓冲层，提供**削峰填谷**能力（用餐高峰期 5万 QPS 不丢数据）
- Flink 从 Kafka 实时消费，做**流式 ETL**（解析、去重、补全）后按分区落地 HDFS
- Hive 建**外部表**，直接映射 Flink 写入的 HDFS 目录，Spark 可通过 Hive 或直接读 HDFS 文件

### 7.2 Flume 配置 (Spooldir → Kafka)

```properties
# flume-track.conf
# Agent: a1
# Source: 监听 SpringBoot 本地日志文件
# Channel: File Channel (崩溃不丢数据)
# Sink: Kafka

a1.sources = r1
a1.sources.r1.type = spooldir
a1.sources.r1.spoolDir = /var/log/db-course/track/
a1.sources.r1.fileHeader = false
a1.sources.r1.batchSize = 1000
a1.sources.r1.inputCharset = UTF-8

a1.channels = c1
a1.channels.c1.type = file
a1.channels.c1.checkpointDir = /var/lib/flume/checkpoint
a1.channels.c1.dataDirs = /var/lib/flume/data
a1.channels.c1.capacity = 1000000
a1.channels.c1.transactionCapacity = 5000

a1.sinks.k1.type = org.apache.flume.sink.kafka.KafkaSink
a1.sinks.k1.kafka.topic = track-raw
a1.sinks.k1.kafka.bootstrap.servers = localhost:9092
a1.sinks.k1.kafka.producer.acks = 1
a1.sinks.k1.kafka.producer.compression.type = snappy
a1.sinks.k1.kafka.producer.batch.size = 16384
a1.sinks.k1.kafka.producer.linger.ms = 5
a1.sinks.k1.flumeBatchSize = 1000

a1.sources.r1.channels = c1
a1.sinks.k1.channel = c1
```

### 7.3 Kafka 主题设计

```bash
# 创建 Topic
kafka-topics.sh --create --topic track-raw \
  --partitions 16 --replication-factor 1 \
  --bootstrap-server localhost:9092

# 分区策略: 按小时分区键路由, 保证同一小时数据有序
# Key: YYYYMMDDHH (如 2026060518)
```

```
Topic: track-raw (16 partitions)

每条消息:
{
  "device_id": "d_A3F2B9C01D04",
  "user_id": "u_B4E3A1D02C05",
  "event_type": "page_view",
  "page_url": "/restaurant/r_001",
  "restaurant_id": "r_001",
  "duration_ms": 45000,
  "city": "上海",
  "device_type": "mobile",
  "event_time": "2026-06-05T18:30:00.000Z"
}

Kafka 优势 (vs Flume 直写 HDFS):
  - 削峰填谷: 晚餐高峰 5万QPS → Kafka 缓冲 → Flink 匀速消费
  - 多消费者: Flink 消费做 ETL, 同时另一个 Consumer 可做实时监控告警
  - 回溯重放: 按 offset 回溯, Flink 计算逻辑变更后可重新消费历史数据
```

### 7.4 Flink 流式 ETL Job

```java
// TrackEventEtlJob.java — Flink DataStream Job
// 功能: 消费 Kafka → 解析/清洗/补全 → 写 HDFS (Parquet) → Hive 外部表可见

public class TrackEventEtlJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpoint 配置 (精确一次语义)
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointingMode(
            CheckpointingMode.EXACTLY_ONCE);

        // === Source: Kafka ===
        KafkaSource<TrackEvent> source = KafkaSource.<TrackEvent>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics("track-raw")
            .setGroupId("flink-track-etl")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setDeserializer(new TrackEventDeserializer())
            .build();

        DataStream<TrackEvent> stream = env
            .fromSource(source, WatermarkStrategy.noWatermarks(),
                        "Kafka Source");

        // === Transform: 清洗 + 补全 ===
        DataStream<TrackEvent> cleaned = stream
            .filter(e -> e.getEventType() != null)   // 过滤空事件
            .map(new EnrichmentFunction())             // 补全: IP→城市, UA→设备
            .filter(e -> e.getCity() != null);

        // === Sink: HDFS (Parquet 格式, Hive 外部表可直接读) ===
        // 按 dt + hour 分区, 与 Hive 外部表分区对齐
        String outputPath = "hdfs:///warehouse/ods/track_event";

        final StreamingFileSink<TrackEvent> sink = StreamingFileSink
            .forBulkFormat(
                new Path(outputPath),
                ParquetAvroWriters.forReflectRecord(TrackEvent.class))
            .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
            .withRollingPolicy(
                DefaultRollingPolicy.builder()
                    .withRolloverInterval(Duration.ofMinutes(10))
                    .withInactivityInterval(Duration.ofMinutes(5))
                    .withMaxPartSize(MemorySize.ofMebiBytes(128))
                    .build())
            .build();

        cleaned.addSink(sink).name("HDFS Sink");

        // === 实时计数器 Sink (Redis) ===
        cleaned.map(new ToCounterFunction())
               .addSink(new RedisCounterSink()).name("Redis Counter");

        env.execute("Track Event ETL Job");
    }

    // 补全函数: 从 IP 解析城市, 从 UA 解析设备/OS
    static class EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent> {
        @Override
        public TrackEvent map(TrackEvent event) {
            // 1. 如果前端已上报 city/device_type, 直接透传
            // 2. 否则通过 IP 库 / UA 库补全
            if (event.getCity() == null && event.getIp() != null) {
                event.setCity(Ip2CityResolver.resolve(event.getIp()));
            }
            return event;
        }
    }
}
```

### 7.5 Hive 外部表映射

```sql
-- Flink 写入 HDFS 的文件对 Hive 来说就是外部表
-- Hive 不管理数据生命周期, 只做元数据映射

CREATE EXTERNAL TABLE ods_track_event (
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
    device_type     STRING,
    os_type         STRING,
    extra_data      STRING,
    event_time      STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs:///warehouse/ods/track_event';

-- Flink 写入新分区后, 自动或定时添加分区
-- 方式1: Flink Job 内通过 HiveCatalog 自动 addPartition
-- 方式2: 定时脚本 msck repair table ods_track_event;
```

### 7.6 SpringBoot 日志配置

```xml
<!-- logback-spring.xml — 埋点日志输出到本地文件, Flume Spooldir 监控 -->
<appender name="TRACK_FILE" class="ch.qos.logback.core.rolling.RollingFileAppender">
    <file>/var/log/db-course/track/events.log</file>
    <rollingPolicy class="ch.qos.logback.core.rolling.TimeBasedRollingPolicy">
        <fileNamePattern>/var/log/db-course/track/events.%d{yyyyMMdd_HHmm}.log</fileNamePattern>
    </rollingPolicy>
    <encoder>
        <pattern>%msg%n</pattern>
    </encoder>
</appender>

<logger name="TRACK_LOGGER" level="INFO" additivity="false">
    <appender-ref ref="TRACK_FILE"/>
</logger>
```

### 7.7 管道中的中间件角色总结

```
SpringBoot 日志 ──Flume──→ Kafka ──Flink──→ HDFS/Hive ──Spark──→ HBase/Neo4j
  (生产者)     (采集)     (缓冲)   (流式ETL)  (仓库)     (批量计算)   (服务)
                 │          │         │
                 不可靠?    削峰填谷   精确一次
                 小文件合并  多消费者   微批写入
```

| 环节 | 中间件 | 解决的痛点 |
|------|--------|-----------|
| 采集 | Flume | 日志文件分散、格式不统一 |
| 缓冲 | Kafka | 高峰期 QPS 波峰, 下游处理不过来 |
| 流式ETL | Flink | 实时清洗、解析、分区落地, 比 Flume Interceptor 灵活 |
| 存储 | HDFS+Parquet | 列存压缩, Spark 直接读, 比文本文件查询效率高10x+ |
| 外部表 | Hive | 元数据管理, SQL 查询入口, 与 Spark 共享 schema |

---

## 8. DolphinScheduler 批处理任务调度

### 8.1 为什么需要 DolphinScheduler

在人群包系统中，多个批处理任务存在依赖关系：

```
每日凌晨调度链 (DAG):
                                ┌──────────────────┐
                    ┌──────────→│ Neo4j 图数据导入   │──┐
                    │           └──────────────────┘  │
                    │                                 ↓
┌──────────────┐   ┌┴─────────────────────┐   ┌──────────────────┐
│ Flink ETL    │   │ Spark 用户标签提取     │   │ Spark 人群交并差   │
│ (常驻运行)    │   │ (依赖 Hive ODS 分区)   │──→│ (依赖标签+图数据)   │
└──────────────┘   └──────────────────────┘   └────────┬─────────┘
                                                       ↓
                                              ┌──────────────────┐
                                              │ HBase 人群包写入   │
                                              └────────┬─────────┘
                                                       ↓
                                              ┌──────────────────┐
                                              │ Redis 导出缓存预热 │
                                              └──────────────────┘
```

**DolphinScheduler 的核心价值**：
- DAG 可视化编排：学生通过 Web UI 拖拽构建任务流，直观理解批处理依赖
- 定时 + 依赖触发：每日凌晨 Flink checkpoint 完成后自动触发 Spark 作业
- 失败重试 + 告警：任务失败自动重试 3 次，邮件/钉钉通知
- 补数回溯：修改计算逻辑后可选择历史日期"补跑"数据

### 8.2 调度 DAG 设计

```yaml
# DolphinScheduler DAG: crowd-daily-batch
# 每日凌晨 02:00 触发 (等 Flink 完成前一天数据落地)

project: db-course-crowd
dag:
  name: crowd-daily-batch
  schedule: "0 2 * * *"              # 每天凌晨2点
  timeout: 7200                       # 超时2小时
  global_params:
    biz_date: ${system.biz.date}     # 调度日期 yyyyMMdd
    hive_ods_db: ods
    hive_dws_db: dws
    hbase_table: crowd:crowd_packet

  tasks:
    # ====== 阶段1: 数据就绪检查 ======
    - id: check_ods_partition
      type: SQL
      desc: "检查 Hive ODS 分区是否就绪"
      sql: |
        SELECT COUNT(*) FROM ods_track_event
        WHERE dt = '${biz_date}';
      expect_rows_gt: 0                # 无数据则报警 (Flink 可能异常)

    # ====== 阶段2: 标签计算 (并行) ======
    - id: spark_tag_extraction
      type: SPARK
      desc: "Spark 用户标签提取"
      depends: [check_ods_partition]
      deploy_mode: cluster
      main_class: com.db.course.spark.TagExtractionJob
      main_jar: hdfs:///jars/spark-tag-extraction.jar
      args: "--dt ${biz_date} --hive-db ${hive_dws_db}"
      driver_memory: 4g
      executor_memory: 8g
      executor_cores: 4
      num_executors: 20

    - id: neo4j_graph_build
      type: SHELL
      desc: "Neo4j 图数据导入 (CO_VISIT, CO_TASTE)"
      depends: [check_ods_partition]
      script: |
        java -jar /opt/db-course/neo4j-graph-build.jar \
          --dt ${biz_date} \
          --neo4j-uri bolt://localhost:7687

    # ====== 阶段3: 人群计算 (依赖标签+图) ======
    - id: spark_crowd_compute
      type: SPARK
      desc: "Spark 人群交并差 + HBase BulkLoad"
      depends: [spark_tag_extraction, neo4j_graph_build]
      main_class: com.db.course.spark.CrowdComputeJob
      main_jar: hdfs:///jars/spark-crowd-compute.jar
      args: "--dt ${biz_date} --hbase-table ${hbase_table}"
      driver_memory: 4g
      executor_memory: 8g
      executor_cores: 4
      num_executors: 30
      conf:
        spark.hbase.bulkload.enabled: true

    # ====== 阶段4: 缓存预热 ======
    - id: redis_cache_warm
      type: SHELL
      desc: "热门人群包预热到 Redis 导出缓存"
      depends: [spark_crowd_compute]
      script: |
        curl -X POST http://localhost:8081/api/crowd/cache/warmup \
          -d '{"top_n": 20}'

    # ====== 阶段5: Neo4j 图关系更新 (基于最新人群包) ======
    - id: neo4j_crowd_expand
      type: SHELL
      desc: "用 Neo4j 对 Top 10 人群包做图扩展"
      depends: [spark_crowd_compute]
      script: |
        curl -X POST http://localhost:8081/api/crowd/graph/expand-batch \
          -d '{"crowd_ids": [...top10...], "depth": 2}'

  # 失败策略
  failure_strategy: CONTINUE         # 非关键节点失败后继续
  alert:
    - type: EMAIL
      receivers: [admin@db-course.edu]
```

### 8.3 DolphinScheduler Web UI 教学视角

学生通过 DolphinScheduler 的 Web UI 可以看到：

```
┌─────────────────────────────────────────────────────┐
│  DolphinScheduler — crowd-daily-batch                │
├─────────────────────────────────────────────────────┤
│                                                      │
│  [Workflow 可视化 DAG]                                │
│                                                      │
│  check_ods ──┬──→ spark_tag ──→ spark_crowd ──→ redis│
│              │                         ↓             │
│              └──→ neo4j_build ────────┘              │
│                                                      │
│  [运行历史]                                           │
│  2026-06-05 02:00 ✓ 总耗时 18min                      │
│  2026-06-04 02:00 ✓ 总耗时 17min                      │
│  2026-06-03 02:00 ✗ spark_crowd 失败 (重试2次后跳过)   │
│                                                      │
│  [任务详情] spark_crowd_compute                       │
│  ├── Spark Application: app-20260605-020530-0001     │
│  ├── Stage 进度: 45/45 completed                     │
│  ├── Shuffle Write: 128.5 GB                         │
│  └── 日志: [Click to view]                            │
└─────────────────────────────────────────────────────┘
```

**教学要点**：
- DAG 依赖可视化，学生直观理解批处理管线
- 对比手动执行 vs DolphinScheduler 编排的效率差异
- 失败重试机制演示分布式任务的容错性
- Spark 作业的资源使用监控（executor/内存/shuffle）

---

## 9. @Profile 切换机制设计

### 9.1 存储层切换架构

```java
// ============ 接口定义 ============

// 人群包查询接口
public interface CrowdQueryService {
    CrowdPacketVO getCrowdById(String crowdId, int page, int size);
    List<String> exportCrowdUsers(String crowdId);
    CrowdMetaVO getCrowdMeta(String crowdId);
}

// 图查询接口
public interface GraphQueryService {
    CrowdPacketVO expandCrowd(ExpandRequest request);
    List<String> similarUsers(String userId, int depth, int limit);
}

// 广告创意读取接口
public interface AdCreativeReadService {
    AdCreativeVO getCreative(String adId);
    List<AdCreativeVO> listByAdvertiser(String advertiserId, int page, int size);
}

// ============ @Profile 实现切换 ============

@Service
@Profile("hbase")                    // ← 激活条件
public class CrowdQueryServiceHBaseImpl implements CrowdQueryService {
    // HBase scan + page filter 实现
    // RowKey: crowd_id_rev + user_id → 范围扫描极快
}

@Service
@Profile("mysql")
public class CrowdQueryServiceMysqlImpl implements CrowdQueryService {
    // MySQL JOIN t_crowd_meta + t_crowd_user 实现
    // 千万级数据下性能明显落后于 HBase
}

@Service
@Profile("neo4j")
public class GraphQueryServiceNeo4jImpl implements GraphQueryService {
    // Cypher: MATCH (u:User)-[:CO_VISIT*1..N]-(similar)
    // N度遍历，原生图数据库优势
}

@Service
@Profile("mysql-graph")
public class GraphQueryServiceMysqlImpl implements GraphQueryService {
    // MySQL WITH RECURSIVE 递归CTE 实现图遍历
    // 递归深度增加时性能急剧下降
}

@Service
@Profile("mongo")
public class AdCreativeReadServiceMongoImpl implements AdCreativeReadService {
    // MongoDB find by ad_id → 嵌套文档一次读出
}

@Service
@Profile("mysql-json")
public class AdCreativeReadServiceMysqlImpl implements AdCreativeReadService {
    // MySQL JSON_EXTRACT → 需要解析JSON列
}
```

### 9.2 配置文件示例

```yaml
# application-hbase.yml
spring:
  profiles: hbase
crowd:
  storage: hbase
  query-service: crowdQueryServiceHBaseImpl

---
# application-mysql.yml
spring:
  profiles: mysql
crowd:
  storage: mysql
  query-service: crowdQueryServiceMysqlImpl

---
# application-neo4j.yml
spring:
  profiles: neo4j
graph:
  engine: neo4j
  query-service: graphQueryServiceNeo4jImpl

---
# application-mongo.yml
spring:
  profiles: mongo
ad:
  creative-store: mongo
  read-service: adCreativeReadServiceMongoImpl
```

### 9.3 性能对比拦截器

```java
@Component
public class StorageBenchmarkInterceptor implements HandlerInterceptor {

    // 记录每次请求的存储后端和耗时
    // 写入 ThreadLocal → Controller 响应时拼接 "backend" 字段

    @Override
    public boolean preHandle(HttpServletRequest request,
                             HttpServletResponse response,
                             Object handler) {
        StorageContext.setBackend(EnvUtils.getActiveProfile());
        StorageContext.startTimer();
        return true;
    }

    @Override
    public void afterCompletion(...) {
        long elapsed = StorageContext.stopTimer();
        // 可异步写入性能统计表，供 Dashboard 展示
    }
}
```

---

## 10. 数据生成方案 — 真实性优先

### 10.1 数据真实性原则

教学项目的数据如果全是随机字符串（"用户A1B2C3"、"菜品X001"），学生无法建立直觉，中间件性能对比也缺乏说服力。**数据必须"读起来像真的"**。

| 维度 | 随机数据（不可取） | 真实数据（目标） |
|------|-------------------|-----------------|
| 餐厅名 | "Restaurant_00001" | "海底捞火锅(朝阳大悦城店)" |
| 菜品名 | "Dish_12345" | "招牌虾滑"、"秘制酸梅汤" |
| 用户名 | "User_A1B2C3" | "张伟"、"李娜" |
| 城市 | 均匀分布 | 按真实人口比例分布 |
| 价格 | 随机 1-999 | 火锅人均 80-150，快餐 15-35 |
| 行为序列 | 随机跳转 | 搜索→浏览列表→点详情→下单 |
| 口味偏好 | 独立随机 | 爱辣→川菜+火锅；爱甜→粤菜+本帮菜 |

**核心方法**：种子数据（真实名录）+ 统计模型（相关性约束）+ 浏览器回放（走 API 全链路）。

### 10.2 种子数据体系

所有基础数据由预制的 **种子文件** 驱动，不使用纯随机生成。

```
scripts/data-generator/seed/
├── restaurants/                       # 餐厅种子
│   ├── chains.yml                     # 连锁品牌 500个
│   ├── independent.yml                # 独立餐厅模板
│   └── city_distribution.csv          # 各城市餐厅密度 (基于人口)
├── dishes/                            # 菜品种子
│   ├── hotpot.yml                     # 火锅菜品 150道
│   ├── sichuan.yml                    # 川菜菜品 200道
│   ├── cantonese.yml                  # 粤菜菜品 180道
│   ├── japanese.yml                   # 日料菜品 120道
│   ├── western.yml                    # 西餐菜品 100道
│   ├── fastfood.yml                   # 快餐菜品 80道
│   ├── bbq.yml                        # 烧烤菜品 100道
│   ├── hotpot_broth.yml               # 火锅锅底
│   └── drinks.yml                     # 酒水饮品 100种
├── users/                             # 用户种子
│   ├── surnames.txt                   # 百家姓 (504个) + 频率
│   ├── given_names_male.txt           # 男性常用名 5000个
│   ├── given_names_female.txt         # 女性常用名 5000个
│   └── phone_prefix.csv               # 各城市手机号段
├── geo/                               # 地理数据
│   ├── cities.csv                     # 338个城市 + 人口 + 人均GDP
│   ├── districts.csv                  # 各区县 + 商圈名
│   └── city_cuisine_affinity.csv      # 城市-菜系亲和度矩阵
└── behavior/                          # 行为模型
    ├── meal_time_weights.csv          # 各城市用餐时段分布
    ├── user_journey_templates.json    # 行为序列模板 (马尔可夫链)
    └── price_sensitivity.csv          # 价格敏感度分布
```

**种子文件示例**：

```yaml
# seed/dishes/hotpot.yml
cuisine: 火锅
dishes:
  - name: "招牌毛肚"
    category: "荤菜"
    price: [38, 68]          # [min, max] 按餐厅定位浮动
    popularity: 0.95          # 热门程度 (影响推荐概率)
    tags: ["招牌", "辣"]
    description: "新鲜空运毛肚，七上八下15秒"
    image: "/img/dishes/hotpot/maodu.jpg"

  - name: "鲜鸭血"
    category: "荤菜"
    price: [18, 32]
    popularity: 0.82
    tags: ["鲜", "嫩"]
    description: "当日新鲜鸭血，入口即化"

  - name: "虾滑"
    category: "海鲜"
    price: [32, 58]
    popularity: 0.88
    tags: ["招牌", "鲜"]
    description: "手打虾滑，Q弹爽滑"

  - name: "红糖糍粑"
    category: "小吃"
    price: [12, 22]
    popularity: 0.75
    tags: ["甜", "小吃"]
    description: "外酥里糯，红糖浇汁"
  # ... 共 150 道火锅菜品
```

```yaml
# seed/restaurants/chains.yml
chains:
  - brand: "海底捞"
    cuisine: "火锅"
    price_level: 3           # 人均 80-150
    cities: [北京,上海,深圳,广州,成都,杭州,...]  # 实际开店城市
    store_count_per_city: [8,12,6,5,5,4,...]
    avg_rating: 4.6
    menu_style: "standard"   # 标准化菜单 (所有店统一)
    scene_tags: [family, business, date]
    meal_tags: [lunch, dinner, latenight]
    signature_dishes: ["招牌虾滑", "捞派毛肚", "番茄锅底"]

  - brand: "西贝莜面村"
    cuisine: "西北菜"
    price_level: 2           # 人均 50-90
    cities: [北京,上海,深圳,广州,天津,...]
    store_count_per_city: [15,10,6,4,4,...]
    avg_rating: 4.3
    menu_style: "standard"
    scene_tags: [family, business]
    meal_tags: [lunch, dinner]
    signature_dishes: ["莜面鱼鱼", "烤羊排", "黄米凉糕"]

  - brand: "太二酸菜鱼"
    cuisine: "川菜"
    price_level: 2           # 人均 60-100
    # ...
  # 共 500 个连锁品牌 + 覆盖 300 个城市
```

### 10.3 餐厅与菜单生成 (有约束的多样性)

```
每座城市的餐厅生成逻辑:

1. 城市 → 菜系亲和度 (基于种子数据 geo/city_cuisine_affinity.csv)
   ┌──────────┬──────┬──────┬──────┬──────┬──────┐
   │ 城市     │ 火锅  │ 川菜  │ 粤菜  │ 日料  │ 本帮菜│
   ├──────────┼──────┼──────┼──────┼──────┼──────┤
   │ 成都     │ 0.18 │ 0.28 │ 0.05 │ 0.08 │ 0.02 │
   │ 广州     │ 0.10 │ 0.08 │ 0.30 │ 0.12 │ 0.02 │
   │ 上海     │ 0.12 │ 0.10 │ 0.12 │ 0.15 │ 0.18 │
   │ 北京     │ 0.15 │ 0.12 │ 0.08 │ 0.12 │ 0.05 │
   └──────────┴──────┴──────┴──────┴──────┴──────┘

2. 餐厅名生成: [品牌名][菜系类型]([商圈/路名]店)
   例: 海底捞火锅(朝阳大悦城店), 西贝莜面村(五角场店)

3. 菜单生成 (每家餐厅 ~20 道菜):
   ├── 从对应菜系的菜品种子库中随机抽取
   ├── 保持合理结构: 荤菜40% + 素菜20% + 海鲜15% + 小吃15% + 饮品10%
   ├── 价格 = 种子基础价 × 城市系数 × 品牌系数 × (1±10%随机浮动)
   │   例: 毛肚 北京海底捞 = 48 × 1.0 × 1.2 = 57.6 ≒ 58元
   │        毛肚 三线城市小店 = 38 × 0.7 × 1.0 = 26.6 ≒ 27元
   └── 必须有 signature_dishes (招牌菜标记)
```

### 10.4 用户画像生成 (人口统计 + 偏好关联)

```python
# 用户生成的核心约束逻辑 (伪代码)

def generate_user():
    # === 1. 地理解析 (按真实人口比例抽样) ===
    city = weighted_sample(cities, weights=city_population)
    district = weighted_sample(city.districts, weights=district_population)

    # === 2. 姓名 (按百家姓频率 + 性别) ===
    gender = "男" if random() < 0.51 else "女"
    surname = weighted_sample(surnames, weights=surname_freq)
    given = weighted_sample(male_names if gender=="男" else female_names)

    # === 3. 口味偏好 (城市-菜系亲和度 + 个人变异) ===
    city_cuisine_affinity = load(f"geo/city_cuisine_affinity.csv")[city]
    personal_variation = gaussian(0, 0.1)  # 个人差异
    cuisine_prefs = softmax(city_cuisine_affinity + personal_variation)
    #  例: 成都人 → 川菜0.30 火锅0.20 串串0.12 ...
    #       成都人(变异) → 川菜0.25 火锅0.22 日料0.15 ... (个人偏好不同)

    # === 4. 口味与菜系的正向关联 ===
    #  偏好辣 → 菜系偏好中川菜/火锅/湘菜/江西菜权重大
    #  偏好甜 → 菜系偏好中粤菜/本帮菜/浙菜权重大
    taste_prefs = infer_taste_from_cuisine(cuisine_prefs)

    # === 5. 价格敏感度 (与城市人均GDP相关) ===
    city_gdp_rank = city.gdp_per_capita_rank
    price_level = max(1, min(5, round(gaussian(city_gdp_rank / 60, 1))))
    # 一线城市倾向 price_level 3-4, 三四线城市 1-2

    # === 6. 活跃餐段 (城市文化 + 个人习惯) ===
    meal_weights = load("behavior/meal_time_weights.csv")[city]
    #  广州: 早茶8%, 午餐28%, 下午茶15%, 晚餐32%, 夜宵17%
    #  北京: 早餐6%, 午餐35%, 下午茶5%, 晚餐40%, 夜宵14%

    # === 7. 就餐场景倾向 ===
    # 年龄25-35 + 已婚 → family 场景权重高
    # 年龄20-28 + 单身 → date 场景权重高
    # 年龄35+ → business 场景权重高
    age = sample_age_distribution(city)
    marital_status = sample_marital(city, age)
    scene_prefs = infer_scene(age, marital_status)

    return User(city, name, gender, age, cuisine_prefs, taste_prefs,
                price_level, meal_weights, scene_prefs, ...)
```

**5000万用户的关键分布特征**：

| 属性 | 分布 | 说明 |
|------|------|------|
| 城市人口 | 一线15% → 新一线28% → 二线22% → 三四线35% | 基于七普数据 |
| 性别 | 男51% / 女49% | 自然比例 |
| 年龄 | 18-25: 25%, 26-35: 35%, 36-45: 22%, 46-55: 12%, 55+: 6% | 外卖主力年轻化 |
| 活跃度 | 幂律分布 (Pareto α≈1.2) | 5%头部用户贡献40%事件 |
| 口味 | 辣系35% > 鲜香系25% > 清淡系20% > 甜系12% > 其他8% | 基于餐饮大数据报告 |
| 设备 | iOS 32% / Android 68% | 一线城市iOS比例更高 |

### 10.5 行为序列模型 (马尔可夫链)

用户行为不是独立随机事件，而是**有内在逻辑的行为序列**。使用行为序列模板 + 马尔可夫转移矩阵生成。

```json
// seed/behavior/user_journey_templates.json
{
  "journeys": [
    {
      "name": "搜索式点餐",
      "weight": 0.35,
      "states": [
        {"state": "home", "next": {"search": 0.6, "scroll": 0.3, "click_banner": 0.1}},
        {"state": "search", "next": {"search_result_view": 0.85, "search_again": 0.15}},
        {"state": "search_result_view", "next": {"restaurant_detail": 0.5, "scroll": 0.3, "search_again": 0.2}},
        {"state": "restaurant_detail", "next": {"menu_view": 0.4, "click_coupon": 0.1, "back": 0.2, "scroll": 0.2, "order": 0.1}},
        {"state": "menu_view", "next": {"order": 0.15, "back_to_detail": 0.3, "scroll": 0.4, "click_dish": 0.15}},
        {"state": "order", "next": {"form_submit": 0.6, "back_to_menu": 0.4}},
        {"state": "form_submit", "next": {"order_success": 0.85, "cancel": 0.15}},
        {"state": "order_success", "next": {"home": 0.7, "order_history": 0.2, "exit": 0.1}}
      ]
    },
    {
      "name": "推荐式点餐 (首页推荐直达)",
      "weight": 0.30,
      "states": [
        {"state": "home", "next": {"click_recommend": 0.5, "scroll": 0.35, "search": 0.15}},
        {"state": "click_recommend", "next": {"restaurant_detail": 1.0}},
        {"state": "restaurant_detail", "next": {"menu_view": 0.5, "order": 0.15, "scroll": 0.25, "back": 0.1}},
        {"state": "menu_view", "next": {"order": 0.2, "back_to_detail": 0.3, "scroll": 0.35, "click_dish": 0.15}},
        {"state": "order", "next": {"form_submit": 0.65, "back_to_menu": 0.35}},
        {"state": "form_submit", "next": {"order_success": 0.88, "cancel": 0.12}}
      ]
    },
    {
      "name": "重复点餐 (历史订单直达)",
      "weight": 0.20,
      "states": [
        {"state": "home", "next": {"order_history": 0.4, "click_recommend": 0.3, "scroll": 0.3}},
        {"state": "order_history", "next": {"reorder": 0.5, "restaurant_detail": 0.3, "scroll": 0.2}},
        {"state": "reorder", "next": {"order": 0.9, "menu_view": 0.1}},
        {"state": "order", "next": {"form_submit": 0.75, "back": 0.25}},
        {"state": "form_submit", "next": {"order_success": 0.92, "cancel": 0.08}}
      ]
    },
    {
      "name": "浏览式闲逛 (无明确目的)",
      "weight": 0.15,
      "states": [
        {"state": "home", "next": {"scroll": 0.6, "click_recommend": 0.2, "click_cuisine_nav": 0.2}},
        {"state": "click_cuisine_nav", "next": {"restaurant_list": 1.0}},
        {"state": "restaurant_list", "next": {"restaurant_detail": 0.3, "scroll": 0.5, "click_cuisine_nav": 0.2}},
        {"state": "restaurant_detail", "next": {"menu_view": 0.3, "scroll": 0.3, "back": 0.35, "click_coupon": 0.05}},
        {"state": "menu_view", "next": {"scroll": 0.5, "back_to_detail": 0.4, "click_dish": 0.1}}
      ]
    }
  ],
  "event_time_distribution": {
    "breakfast":  {"start_hour":6, "peak_hour":8,  "stddev":2.0, "weight":0.08},
    "lunch":      {"start_hour":11,"peak_hour":12, "stddev":1.5, "weight":0.28},
    "afternoon":  {"start_hour":14,"peak_hour":15, "stddev":1.5, "weight":0.10},
    "dinner":     {"start_hour":17,"peak_hour":19, "stddev":2.0, "weight":0.38},
    "latenight":  {"start_hour":21,"peak_hour":22, "stddev":1.5, "weight":0.16}
  },
  "weekday_weekend_ratio": {
    "weekday_daily_pct": 0.12,  // 工作日每天占周总量12%
    "weekend_daily_pct": 0.20   // 周末每天占周总量20%
  }
}
```

```javascript
// UserJourneyGenerator.js — 基于马尔可夫链的行为序列生成

class UserJourneyGenerator {
  constructor(seedData, userProfile) {
    this.templates = seedData.journeys;
    this.user = userProfile;
    this.currentHour = this.pickStartHour(userProfile);
  }

  // 为指定用户生成一天的完整行为序列
  generateDayJourney(date) {
    const isWeekend = [0, 6].includes(date.getDay());
    const mealCount = this.pickMealCount(isWeekend);  // 工作日1-2餐, 周末2-4餐

    const allEvents = [];
    for (let m = 0; m < mealCount; m++) {
      const mealType = this.pickMealType();
      const template = this.pickTemplate();
      const restaurant = this.pickRestaurant(mealType);
      const events = this.walkChain(template, restaurant, mealType);
      allEvents.push(...events);
    }
    return this.sortByTime(allEvents);
  }

  // 沿马尔可夫链走一步
  walkChain(template, restaurant, mealType) {
    const events = [];
    let state = template.states[0]; // 从 home 开始
    let maxSteps = 12;              // 防止死循环

    while (maxSteps-- > 0) {
      const eventType = this.mapStateToEvent(state.state);
      events.push(this.createTrackEvent(eventType, restaurant));

      // 按转移概率选择下一状态
      const nextStateName = this.weightedPick(state.next);
      if (!nextStateName || nextStateName === 'exit') break;

      state = template.states.find(s => s.state === nextStateName);
      if (!state) break;
    }
    return events;
  }

  // 关键: 餐厅选择不是随机的, 而是基于用户画像
  pickRestaurant(mealType) {
    const candidates = this.restaurantPool
      .filter(r => r.city === this.user.city)                    // 同城
      .filter(r => r.mealTags.includes(mealType))                 // 该餐段营业
      .filter(r => r.priceLevel <= this.user.priceLevel + 1)      // 价格可接受
      .map(r => ({
        ...r,
        score: this.scoreRestaurant(r)                            // 综合评分
      }));
    return this.weightedPick(candidates, r => r.score);
  }

  scoreRestaurant(restaurant) {
    // 综合评分 = 菜系匹配度 × 0.4 + 评分 × 0.3 + 距离 × 0.2 + 历史偏好 × 0.1
    const cuisineMatch = this.user.cuisinePrefs[restaurant.cuisine] || 0;
    const rating = restaurant.avgRating / 5.0;
    const history = this.user.restaurantHistory[restaurant.id] || 0;
    return cuisineMatch * 0.4 + rating * 0.3 + history * 0.1;
  }
}
```

### 10.6 数据规模与分布

| 实体 | 数量 | 每实体 | 说明 |
|------|------|--------|------|
| 注册用户 | 5000万 | — | 基于种子姓名+人口统计生成 |
| 设备 | 8000万 | — | 多设备/匿名设备 > 注册用户 |
| 城市 | 338个 | — | 所有地级市 |
| 餐厅 | 10万 | ~20道菜/店 | 500品牌+独立餐厅 |
| 菜品 | 200万 | — | 基于菜系种子库 |
| 广告主 | 500 | — | 实际餐饮品牌 |
| 广告投放 | 2000 | — | 活跃中 |
| 广告创意 | 5000 | — | MongoDB, 含多尺寸图片 |
| 每日埋点事件 | ~1亿 | — | 基于行为模型生成 |
| 30天埋点总量 | ~30亿 | — | 体现大数据场景 |

**埋点事件时间分布**（基于真实外卖平台数据）：

```
时段        占比    QPS均值    QPS峰值   说明
早餐(6-9)    8%     2,200     4,800    工作日以快捷为主, 周末有早茶
午餐(11-14) 28%     7,800    18,000    工作日峰值 (上班族午休)
下午茶(14-17)10%    2,800     5,500    周末较高
晚餐(17-21) 38%    10,500    25,000    全天最高峰 (聚餐+外卖)
夜宵(21-2)  16%     4,400     9,500    南方城市 > 北方城市

周末效应: 周末日均事件量 = 工作日 × 1.67
城市差异: 成都夜宵占比22%, 北京夜宵占比10%
```

**用户活跃度幂律分布**：

```
Top 1%     用户 → 人均 85 事件/天 → 贡献 18.5% 总量
Top 5%     用户 → 人均 37 事件/天 → 贡献 40.0% 总量
Top 20%    用户 → 人均 8 事件/天  → 贡献 75.0% 总量
其余 80%   用户 → 人均 1.4事件/天 → 贡献 25.0% 总量
```

### 10.7 分层生成流程

```
┌─────────────────────────────────────────────────────────────────┐
│ 阶段1: 种子数据导入 (纯 SQL, 不走 API, ~10分钟)                    │
│                                                                  │
│  scripts/data-generator/generate-seed-sql.js                     │
│  输入: seed/ 目录下所有 YAML/CSV 文件                              │
│  输出: SQL 批量 INSERT 脚本                                       │
│  执行: mysql < seed_all.sql                                      │
│                                                                  │
│  产出:                                                           │
│  ├── 5000万用户 (雪花ID + 真实姓名 + 人口统计属性)                   │
│  ├── 8000万设备 (雪花ID + 与用户关联)                              │
│  ├── 10万餐厅 (真实品牌名 + 地理分布 + 属性)                        │
│  ├── 200万菜品 (真实菜名 + 合理价格 + 菜系标签)                      │
│  ├── 500 广告主 + 5000 广告创意                                   │
│  └── ID-Mapping 表初始化                                         │
│                                                                  │
│  ⚠ 关键检查: 执行 data-validator.js 验证生成数据的内部一致性       │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│ 阶段2: 用户注册模拟 (Playwright → API, ~2小时)                     │
│                                                                  │
│  Playwright Worker × N:                                          │
│    读取 MySQL 中预置的 5000万 用户                                 │
│    → 逐批调用 POST /api/v1/auth/register                          │
│    → SpringBoot 验证手机号 → 分配最终 user_id → 返回 JWT token     │
│    → 更新 ID-Mapping: device_id ↔ user_id                        │
│                                                                  │
│  目的: 模拟真实注册流, 验证注册API + ID-Mapping正确性               │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│ 阶段3: 埋点事件回放 (Playwright → API, 核心阶段)                   │
│                                                                  │
│  scripts/data-generator/master-coordinator.js                    │
│                                                                  │
│  对每一天(过去30天), 按以下流程生成并回放:                           │
│  1. 加载该天的日期上下文 (weekday/weekend, 节假日)                  │
│  2. 对每个活跃用户, 调用 UserJourneyGenerator.generateDayJourney() │
│  3. 将生成的事件序列按时间排序, 通过 Playwright Worker 回放到 API    │
│  4. Worker 控制 QPS, 模拟用餐时段的自然波动                         │
│                                                                  │
│  数据量:                                                         │
│    30天 × ~1亿事件/天 = ~30亿事件                                  │
│    若 200 QPS (lab模式) → 约 1.5万秒 ≈ 4.2小时                    │
│    若 50000 QPS (full_day模式, 分布式) → ~17分钟/天 → ~8.5小时     │
│                                                                  │
│  数据流转:                                                        │
│    Playwright → POST /api/v1/track/event                         │
│    → SpringBoot 写 logback 日志                                   │
│    → Flume Spooldir → Kafka                                      │
│    → Flink ETL → HDFS Parquet → Hive 外部表                       │
│    → DolphinScheduler 凌晨调度 Spark → HBase + Neo4j              │
└─────────────────────────────────────────────────────────────────┘
```

### 10.8 Playwright 自动化脚本

保留原有的 `TrackEventSimulator` 类设计（见前版 §10.3.2），核心改进：

- 不再用随机生成器，改为调用 `UserJourneyGenerator` 获取预计算的行为序列
- 每个 Worker 绑定一个城市子集，保证餐厅/用户的地理一致性
- 批量上报前验证事件合法性（餐厅存在、用户有权限等）

### 10.9 数据验证

生成完成后自动执行验证脚本，确保数据"读起来像真的"：

```javascript
// scripts/data-generator/validate-data.js
const checks = [
  {
    name: "城市-餐厅密度合理性",
    sql: `SELECT city, COUNT(*) cnt FROM t_restaurant
          GROUP BY city ORDER BY cnt DESC LIMIT 10`,
    expect: rows => rows[0].city === '上海' || rows[0].city === '北京'
      // 餐厅最多的城市应该是一线城市
  },
  {
    name: "菜品价格-菜系一致性",
    sql: `SELECT r.cuisine_type, AVG(m.price) avg_price
          FROM t_menu_item m JOIN t_restaurant r ON m.restaurant_id=r.restaurant_id
          GROUP BY r.cuisine_type`,
    expect: rows => {
      const hotpot = rows.find(r => r.cuisine_type === '火锅');
      const fastfood = rows.find(r => r.cuisine_type === '快餐');
      return hotpot.avg_price > fastfood.avg_price * 1.5;
      // 火锅均价应显著高于快餐
    }
  },
  {
    name: "用户口味-菜系相关性",
    sql: `SELECT COUNT(*) FROM t_user u JOIN t_order o ON u.user_id=o.user_id
          JOIN t_restaurant r ON o.restaurant_id=r.restaurant_id
          WHERE JSON_CONTAINS(u.taste_tags, '"辣"')
          AND r.cuisine_type IN ('川菜','火锅','湘菜')`,
    expect: rows => rows[0].cnt > 0.4 * totalOrders
      // 偏好辣的用户 >40% 订单应在辣系餐厅
  },
  {
    name: "时段-餐型匹配",
    sql: `SELECT HOUR(event_time) h, event_type, COUNT(*) cnt
          FROM t_track_event WHERE event_type='order' GROUP BY h`,
    expect: rows => {
      const lunchOrders = sumOrders(rows, 11, 14);
      const lateNightOrders = sumOrders(rows, 21, 24);
      return lunchOrders > lateNightOrders;
      // 午餐订单应多于夜宵
    }
  },
  {
    name: "幂律分布验证",
    sql: `SELECT user_id, COUNT(*) cnt FROM t_track_event
          GROUP BY user_id ORDER BY cnt DESC`,
    expect: rows => {
      const top5Pct = rows.slice(0, rows.length * 0.05);
      const top5Share = top5Pct.reduce((s,r)=>s+r.cnt,0) / totalEvents;
      return top5Share > 0.30 && top5Share < 0.50;
      // 5%头部用户贡献 30%-50% 事件
    }
  },
  {
    name: "姓名真实性抽查",
    check: () => {
      const sample = queryRandom("SELECT name FROM t_user LIMIT 100");
      return sample.every(u => /^[一-龥]{2,4}$/.test(u.name));
      // 所有姓名应为2-4个中文字符
    }
  }
];

// 全部通过才认为数据有效
assert(checks.every(c => c.check()));
```

---

## 11. 项目模块结构

```
db-course/
├── pom.xml                            # 父 POM (多模块管理)
│
├── db-course-common/                  # 公共模块 (两个系统共享)
│   ├── entity/                        # 通用实体类
│   ├── dto/                           # 传输对象
│   ├── utils/                         # 雪花ID生成器、JSON工具
│   └── annotation/                    # 自定义注解 (@TrackEvent, @StorageBackend)
│
│   ═══════════════════════════════════════════════════════════
│   ═══  系统A: 餐饮点餐平台  ═════════════════════════════════
│   ═══════════════════════════════════════════════════════════
│
├── db-course-dining/                  # 点餐平台 API 服务 (SpringBoot, port:8080)
│   ├── controller/
│   │   ├── RestaurantController.java  # 餐厅列表/详情/搜索/推荐
│   │   ├── MenuController.java        # 菜单/菜品/热门排行
│   │   ├── OrderController.java       # 下单/订单查询/取消
│   │   ├── AuthController.java        # 注册/登录
│   │   └── UserController.java        # 用户信息/偏好/行为历史
│   ├── service/
│   │   ├── RestaurantService.java
│   │   ├── MenuService.java
│   │   ├── OrderService.java
│   │   ├── UserService.java
│   │   └── TrackService.java          # 埋点日志写入 (对系统B的桥接)
│   ├── mapper/                        # MyBatis Mapper
│   │   ├── RestaurantMapper.java
│   │   ├── MenuItemMapper.java
│   │   ├── OrderMapper.java
│   │   └── UserMapper.java
│   ├── config/
│   │   ├── TrackLogConfig.java        # 埋点日志 appender 配置
│   │   └── RedisConfig.java           # Session/热门缓存
│   └── resources/
│       ├── application.yml
│       ├── application-dev.yml
│       └── logback-spring.xml
│
├── db-course-dining-frontend/         # 点餐平台前端 (Vue 3, port:5173)
│   ├── src/
│   │   ├── views/
│   │   │   ├── HomePage.vue           # 首页 (推荐餐厅)
│   │   │   ├── SearchResult.vue       # 搜索结果
│   │   │   ├── RestaurantDetail.vue   # 餐厅详情 + 菜单
│   │   │   ├── MenuItemDetail.vue     # 菜品详情弹窗
│   │   │   ├── OrderConfirm.vue       # 下单确认
│   │   │   ├── OrderDetail.vue        # 订单详情
│   │   │   ├── LoginPage.vue          # 登录
│   │   │   ├── RegisterPage.vue       # 注册
│   │   │   ├── ProfilePage.vue        # 个人中心
│   │   │   └── OrderHistory.vue       # 订单历史
│   │   ├── components/
│   │   │   ├── RestaurantCard.vue     # 餐厅卡片
│   │   │   ├── MenuItemCard.vue       # 菜品卡片
│   │   │   ├── SearchBar.vue          # 搜索栏
│   │   │   ├── CuisineNav.vue         # 菜系导航
│   │   │   ├── AdBanner.vue           # 广告位 (系统B返回)
│   │   │   └── OrderItem.vue          # 订单项
│   │   ├── sdk/
│   │   │   └── dine-tracker.js        # 埋点SDK
│   │   ├── router/index.js
│   │   ├── stores/                    # Pinia
│   │   │   ├── user.js                # 用户状态
│   │   │   ├── cart.js                # 购物车
│   │   │   └── tracker.js             # 埋点状态
│   │   └── api/                       # Axios 封装
│   │       ├── restaurant.js
│   │       ├── menu.js
│   │       ├── order.js
│   │       ├── auth.js
│   │       └── track.js
│   └── vite.config.js
│
│   ═══════════════════════════════════════════════════════════
│   ═══  系统B: 人群包广告平台  ═══════════════════════════════
│   ═══════════════════════════════════════════════════════════
│
├── db-course-crowd/                   # 人群包查询 API (SpringBoot, port:8081)
│   ├── controller/
│   │   ├── CrowdController.java       # 人群包查询/导出
│   │   ├── GraphController.java       # 图扩展人群
│   │   ├── BenchmarkController.java   # 性能对比
│   │   └── AdController.java          # 广告创意查询
│   ├── service/
│   │   ├── CrowdQueryService.java           # 接口
│   │   ├── hbase/CrowdQueryServiceHBaseImpl.java
│   │   ├── mysql/CrowdQueryServiceMysqlImpl.java
│   │   ├── GraphQueryService.java           # 接口
│   │   ├── neo4j/GraphQueryServiceNeo4jImpl.java
│   │   ├── mysql/GraphQueryServiceMysqlImpl.java
│   │   ├── AdCreativeReadService.java       # 接口
│   │   ├── mongo/AdCreativeReadServiceMongoImpl.java
│   │   └── mysql/AdCreativeReadServiceMysqlImpl.java
│   └── interceptor/
│       └── StorageBenchmarkInterceptor.java
│
├── db-course-spark/                   # Spark 计算作业
│   ├── TagExtractionJob.scala          # 用户标签提取
│   └── CrowdComputeJob.scala           # 人群交并差计算
│
├── db-course-flink/                   # Flink 流式 ETL
│   ├── TrackEventEtlJob.java           # Kafka→HDFS 流式管道
│   ├── TrackEventDeserializer.java     # Kafka 消息反序列化
│   ├── EnrichmentFunction.java         # IP→城市, UA→设备 补全
│   └── RedisCounterSink.java           # 实时计数器写 Redis
│
├── db-course-neo4j/                   # Neo4j 图计算
│   ├── GraphBuildJob.java             # 图数据导入
│   └── CrowdExpandProcedure.java      # 人群扩展存储过程
│
├── db-course-crowd-frontend/          # 人群包平台前端 (Vue 3, port:5174)
│   ├── src/
│   │   ├── views/
│   │   │   ├── admin/                 # 广告主后台
│   │   │   │   ├── CampaignList.vue   # 广告投放列表
│   │   │   │   ├── CampaignCreate.vue # 创建广告 (选人群包)
│   │   │   │   └── CampaignReport.vue # 投放数据报表
│   │   │   └── dashboard/
│   │   │       └── RealTimeBoard.vue  # 实时数据看板
│   │   ├── components/
│   │   │   ├── CrowdSelector.vue      # 人群包选择器
│   │   │   ├── EventTrendChart.vue    # 事件趋势图
│   │   │   ├── CrowdDistChart.vue     # 人群分布图
│   │   │   └── StorageBenchmark.vue   # 存储性能对比面板
│   │   ├── router/index.js
│   │   ├── stores/
│   │   └── api/
│   │       ├── crowd.js
│   │       ├── graph.js
│   │       ├── benchmark.js
│   │       └── ad.js
│   └── vite.config.js
│
├── scripts/                           # 数据生成与运维脚本
│   ├── data-generator/                # 浏览器自动化数据生成器
│   │   ├── package.json
│   │   ├── master-coordinator.js      # Master 协调器 (分布式)
│   │   ├── worker.js                  # Playwright Worker
│   │   ├── user-journey-generator.js  # 马尔可夫链行为序列生成
│   │   ├── validate-data.js           # 数据真实性自动验证
│   │   ├── generate-seed-sql.js       # 种子数据 → SQL 批量脚本
│   │   ├── profiles.yml               # 速率配置 (demo/lab/full_day)
│   │   └── seed/                      # 种子数据文件
│   │       ├── restaurants/
│   │       │   ├── chains.yml         # 连锁品牌 500个
│   │       │   ├── independent.yml    # 独立餐厅模板
│   │       │   └── city_distribution.csv
│   │       ├── dishes/
│   │       │   ├── hotpot.yml         # 火锅菜品 150道
│   │       │   ├── sichuan.yml        # 川菜 200道
│   │       │   ├── cantonese.yml      # 粤菜 180道
│   │       │   ├── japanese.yml       # 日料 120道
│   │       │   ├── western.yml        # 西餐 100道
│   │       │   ├── fastfood.yml       # 快餐 80道
│   │       │   ├── bbq.yml            # 烧烤 100道
│   │       │   └── drinks.yml         # 酒水饮品 100种
│   │       ├── users/
│   │       │   ├── surnames.txt       # 百家姓 + 频率
│   │       │   ├── given_names_male.txt
│   │       │   ├── given_names_female.txt
│   │       │   └── phone_prefix.csv
│   │       ├── geo/
│   │       │   ├── cities.csv         # 338城市 + 人口 + GDP
│   │       │   ├── districts.csv      # 区县 + 商圈名
│   │       │   └── city_cuisine_affinity.csv
│   │       └── behavior/
│   │           ├── meal_time_weights.csv
│   │           ├── user_journey_templates.json
│   │           └── price_sensitivity.csv
│   └── deploy/                        # 一键部署脚本
│       ├── docker-compose.yml         # 全部中间件容器化
│       └── init-all.sh                # 初始化所有组件
│
├── config/                            # 中间件配置文件
│   ├── flume-track.conf               # Flume: Spooldir→Kafka
│   ├── kafka-topics.sh                # Kafka 主题创建
│   ├── flink-job.jar                  # Flink ETL Job 打包
│   ├── dolphinscheduler-dag.json      # DolphinScheduler DAG 导出
│   ├── hive-ddl.sql
│   ├── hbase-create.txt
│   ├── neo4j-constraints.cypher
│   └── nginx.conf
│
└── docs/
    ├── architecture.md
    ├── tutorial/                      # 教学文档
    │   ├── 01-setup.md                # 环境搭建
    │   ├── 02-dining-platform.md      # 点餐平台启动
    │   ├── 03-track-flow.md           # 埋点数据流
    │   ├── 04-hive-warehouse.md       # 数据仓库构建
    │   ├── 05-spark-crowd.md          # Spark 人群计算
    │   ├── 06-neo4j-graph.md          # Neo4j 图扩展
    │   ├── 07-storage-compare.md      # 存储性能对比实验
    │   └── 08-data-generator.md       # 数据生成器使用
    └── specs/
        └── 2026-06-05-crowd-packet-system-design.md
```

---

## 12. 教学实验设计

### 12.1 实验矩阵

| 实验 | 对比内容 | 预期结论 |
|------|----------|----------|
| 实验1 | HBase vs MySQL 人群包分页查询 | HBase 宽表扫描比 MySQL 分页快 100x+ |
| 实验2 | Neo4j vs MySQL 图扩展 | Neo4j 2度扩展毫秒级，MySQL递归秒级 |
| 实验3 | MongoDB vs MySQL 广告创意读取 | MongoDB 嵌套文档一次读出 vs MySQL 多表JOIN |
| 实验4 | Spark vs Hive MR 标签计算 | Spark 内存计算比 Hive MR 快 10-100x |
| 实验5 | Redis 缓存命中 vs 穿透 | 缓存命中 1ms vs HBase 10ms vs MySQL 2000ms |

### 12.2 实验操作方式

```bash
# 学生通过修改 application.yml 切换实现
spring:
  profiles:
    active: hbase   # 改为 mysql 即可对比

# 然后访问 Benchmark API 获取对比数据
curl http://localhost:8080/api/benchmark/crowd-query?crowd_id=xxx
```

---

## 13. Dashboard 实时看板

```
┌──────────────────────────────────────────────────────────────┐
│  餐饮广告人群包系统 — 实时数据看板                              │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌──────────────┐ │
│  │ 今日埋点事件      │  │ 活跃设备数       │  │ 在线设备数     │ │
│  │ 98,234,567      │  │ 12,340,000      │  │ 2,300,000     │ │
│  │ ↑ 12.3%         │  │ ↑ 5.2%          │  │ current       │ │
│  └─────────────────┘  └─────────────────┘  └──────────────┘ │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ [事件趋势图 - 折线图] 近24小时各类事件变化               │   │
│  │ page_view ████▌ click ██▌ search █▌ order ▌          │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                              │
│  ┌──────────────────────────┐  ┌────────────────────────┐   │
│  │ [人群包分布 - 柱状图]      │  │ [存储性能对比 - 实时刷新] │   │
│  │ 各人群包用户量 Top 10      │  │ HBase:   12ms ▉        │   │
│  │                          │  │ MySQL: 2340ms █████████ │   │
│  │                          │  │ Neo4j:   8ms ▏         │   │
│  │                          │  │ Mongo:   5ms ▏         │   │
│  └──────────────────────────┘  └────────────────────────┘   │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ [广告投放效果 - 表格] 实时 CTR / 消耗 / 转化             │   │
│  │ 广告名         展示      点击    CTR    消耗    订单    │   │
│  │ 火锅季促销    1.2M     38K    3.2%   ¥95K   1.2K   │   │
│  │ 下午茶特惠    800K     22K    2.8%   ¥42K    860    │   │
│  └──────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────┘
```

---

## 14. 落地部署架构 — Kubernetes 原生 (教学模式)

### 14.1 教学部署模型

**核心原则**：一套共享基础设施 + 学生独立计算逻辑。

```
┌──────────────────────────────────────────────────────────────┐
│  教师 (Instructor)                                            │
│  ┌──────────────────────────────────────────────────────────┐│
│  │ 部署 & 运维: 共享 Infra (一次性部署)                       ││
│  │                                                          ││
│  │ 点餐平台 API + 前端    ← 数据生产者                        ││
│  │ 埋点接入 API           ← Flume → Kafka → Flink → HDFS     ││
│  │ MySQL / Redis / HBase / Neo4j / MongoDB / Kafka / HDFS   ││
│  │ DolphinScheduler       ← 统一调度平台                      ││
│  │ Ingress + 策略 Nginx    ← 流量入口                         ││
│  │ Playwright 数据生成器   ← 海量埋点数据                      ││
│  │                                                          ││
│  │ 提供: 标准参考实现 (Reference Implementation)              ││
│  │   - Spark TagExtractionJob (参考版)                       ││
│  │   - Spark CrowdComputeJob (参考版)                        ││
│  │   - Neo4j GraphBuildJob (参考版)                          ││
│  │   - Flink TrackEventEtlJob (参考版)                       ││
│  └──────────────────────────────────────────────────────────┘│
└──────────────────────────────────────────────────────────────┘
                              │
                              │ 共享中间件 + 共享数据源
                              ▼
┌──────────────────────────────────────────────────────────────┐
│  学生 (Student A, B, C, ...)                                  │
│  ┌──────────────────────────────────────────────────────────┐│
│  │ 每人独立部署: 计算逻辑 Pod                                  ││
│  │                                                          ││
│  │  stu-a-spark-tag        stu-b-spark-tag                  │
│  │  stu-a-spark-crowd      stu-b-spark-crowd                │
│  │  stu-a-flink-etl        stu-b-flink-etl                  │
│  │  stu-a-neo4j-graph      stu-b-neo4j-graph                │
│  │                                                          ││
│  │ 写入目标: HBase 表 crowd:stu_a_packet / crowd:stu_b_packet│
│  │          Neo4j 数据库 stu-a-graph / stu-b-graph          │
│  │                                                          ││
│  │ 学生职责:                                                 ││
│  │  1. 阅读参考实现, 理解数据流和算法                         ││
│  │  2. 编写自己的 Spark/Flink/Neo4j 作业                     ││
│  │  3. 通过 DolphinScheduler 配置自己的调度 DAG              ││
│  │  4. 部署到 K8s, 验证计算结果                               ││
│  │  5. 通过 Benchmark API 对比自己的实现 vs 参考实现           ││
│  └──────────────────────────────────────────────────────────┘│
└──────────────────────────────────────────────────────────────┘
```

**权限模型**：
- 所有 Pod 运行在**同一个 Namespace** (`cdp-course`)
- 教师拥有完整 kubectl 权限，部署共享 Infra
- 学生通过 RBAC 限制：只能创建/管理自己前缀的 Pod（`stu-{id}-*`），只读访问共享 Infra

### 14.1.1 K8s 单 Namespace 架构全景图

```
                              INTERNET
                                 │
                                 ▼
              ┌──────────────────────────────────────┐
              │  K8s NodePort 30443 → Ingress Controller│
              └──────────────┬───────────────────────┘
                             │
┌════════════════════════════┼════════════════════════════════════════┐
║  Namespace: cdp-course     │                                        ║
║                            ▼                                        ║
║  ┌──────────────────────────────────────────────────────────────┐  ║
║  │  Layer 1: Ingress Controller (DaemonSet × 2)                  │  ║
║  │  SSL | WAF | 限速 | host-based routing                        │  ║
║  └──────────────────────────┬───────────────────────────────────┘  ║
║                             │                                      ║
║  ┌──────────────────────────┴───────────────────────────────────┐  ║
║  │  Layer 2: Strategy Nginx (Deployment × 2)                     │  ║
║  │  按域名+路径路由 → K8s Service                                 │  ║
║  └──┬──────────┬──────────┬──────────┬──────────┬───────────────┘  ║
║     │          │          │          │          │                   ║
║     ▼          ▼          ▼          ▼          ▼                   ║
║  ╔══════════════════════════════════════════════════════════════╗  ║
║  ║  共享 Infra (教师部署, 只读)                                    ║  ║
║  ║                                                              ║  ║
║  ║  [系统A: 点餐平台]          [系统B: 人群包]                     ║  ║
║  ║  ┌──────────┐              ┌──────────────────┐              ║  ║
║  ║  │Vue 前端   │              │Vue 后台 + 看板    │              ║  ║
║  ║  │dine-frontend│           │crowd-frontend    │              ║  ║
║  ║  ├──────────┤              ├──────────────────┤              ║  ║
║  ║  │API(埋点)  │──日志PVC──→  │API(人群包+Bench) │              ║  ║
║  ║  │dining-api │              │crowd-api         │              ║  ║
║  ║  └────┬─────┘              └───────┬──────────┘              ║  ║
║  ║       │                            │                          ║  ║
║  ║  ┌────┴──────────┐    ┌────────────┴───────────────┐        ║  ║
║  ║  │MySQL│Redis    │    │HBase│Neo4j│MongoDB        │        ║  ║
║  ║  └──────────────┘    └────────────────────────────┘        ║  ║
║  ║                                                              ║  ║
║  ║  [大数据管道]                                                  ║  ║
║  ║  Flume → Kafka → Flink(参考版) → HDFS → Hive外部表            ║  ║
║  ║                                                              ║  ║
║  ║  ┌──────────────────────────────────┐                        ║  ║
║  ║  │ DolphinScheduler (共享调度平台)    │                        ║  ║
║  ║  │  ├─ teacher-dag (标准参考)        │                        ║  ║
║  ║  │  ├─ stu-a-dag (学生A的调度)       │  ← 学生各自配置         ║  ║
║  ║  │  ├─ stu-b-dag (学生B的调度)       │                        ║  ║
║  ║  │  └─ ...                          │                        ║  ║
║  ║  └──────────────────────────────────┘                        ║  ║
║  ╚══════════════════════════════════════════════════════════════╝  ║
║                                                                   ║
║  ╔══════════════════════════════════════════════════════════════╗  ║
║  ║  学生 Workspace (各自部署 & 运维)                               ║  ║
║  ║                                                              ║  ║
║  ║  stu-a-*                    stu-b-*         stu-c-*          ║  ║
║  ║  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  ║  ║
║  ║  │spark-tag       │  │spark-tag       │  │spark-tag       │  ║  ║
║  ║  │spark-crowd     │  │spark-crowd     │  │spark-crowd     │  ║  ║
║  ║  │neo4j-graph     │  │neo4j-graph     │  │neo4j-graph     │  ║  ║
║  ║  │flink-etl(cust) │  │flink-etl(cust) │  │(仅Spark)       │  ║  ║
║  ║  └────────────────┘  └────────────────┘  └────────────────┘  ║  ║
║  ║       │                    │                  │               ║  ║
║  ║       ▼                    ▼                  ▼               ║  ║
║  ║  写入: HBase table=crowd:stu_a_packet                          ║  ║
║  ║        Neo4j db=stu-a-graph                                    ║  ║
║  ║        HDFS: /user/stu-a/                                      ║  ║
║  ╚══════════════════════════════════════════════════════════════╝  ║
║                                                                   ║
║  ┌──────────────────────────────────────────────────────────────┐  ║
║  │  Grafana + Prometheus (共享监控)                              │  ║
║  └──────────────────────────────────────────────────────────────┘  ║
╚═════════════════════════════════════════════════════════════════════╝

网络: 所有 Pod 通过 Service DNS 互访 (<svc>.cdp-course.svc.cluster.local)
存储: StatefulSet + PVC (共享 Infra), 学生用 EmptyDir 或小 PVC
学生隔离: Pod 名前缀 + HBase 表前缀 + Neo4j DB 名 + HDFS 用户目录
```

### 14.2 域名体系

基于 `cdp.bbt.sspu.edu.cn`：

| 域名 | 路由到 K8s Service | 说明 |
|------|-------------------|------|
| `dine.cdp.bbt.sspu.edu.cn` | `dining-frontend-svc.dining:5173` | 点餐平台前端 |
| `api.dine.cdp.bbt.sspu.edu.cn` | `dining-api-svc.dining:8080` | 点餐平台 API |
| `ad.cdp.bbt.sspu.edu.cn` | `crowd-frontend-svc.crowd:5174` | 广告主后台 |
| `dashboard.cdp.bbt.sspu.edu.cn` | `crowd-frontend-svc.crowd:5174` | 实时数据看板 |
| `api.ad.cdp.bbt.sspu.edu.cn` | `crowd-api-svc.crowd:8081` | 人群包查询 API |
| `track.cdp.bbt.sspu.edu.cn` | `dining-api-svc.dining:8080` | 埋点事件上报入口 |
| `scheduler.cdp.bbt.sspu.edu.cn` | `dolphinscheduler-web-svc.bigdata:12345` | DolphinScheduler UI |
| `grafana.cdp.bbt.sspu.edu.cn` | `grafana-svc.monitoring:3000` | 监控面板 |

### 14.3 Layer 1 — Ingress Controller (nginx-ingress)

K8s Ingress 替代传统边缘 Nginx：SSL 卸载、WAF、全局限速、域名路由均由 Ingress 资源 + annotations 实现。

```yaml
# deploy/k8s/ingress/cdp-ingress.yaml
# === 安装 nginx-ingress-controller ===
# helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
# helm install ingress-nginx ingress-nginx/ingress-nginx \
#   --set controller.service.type=NodePort \
#   --set controller.service.nodePorts.http=30080 \
#   --set controller.service.nodePorts.https=30443

---
# === Ingress 资源: 全域名路由 + 限速 ===
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: cdp-ingress
  namespace: cdp-course
  annotations:
    # ===== SSL 配置 =====
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
    nginx.ingress.kubernetes.io/force-ssl-redirect: "true"
    cert-manager.io/cluster-issuer: "letsencrypt-prod"

    # ===== 全局速率限制 (Layer 1 替代) =====
    nginx.ingress.kubernetes.io/limit-rps: "100"            # 单IP 100 req/s
    nginx.ingress.kubernetes.io/limit-burst-multiplier: "5" # 突发 ×5
    nginx.ingress.kubernetes.io/limit-connections: "20"      # 单IP 20 并发连接

    # ===== WAF 规则 (ModSecurity CRS) =====
    nginx.ingress.kubernetes.io/enable-modsecurity: "true"
    nginx.ingress.kubernetes.io/enable-owasp-core-rules: "true"
    nginx.ingress.kubernetes.io/modsecurity-snippet: |
      SecRuleEngine On
      SecRule REQUEST_URI "@rx /api/v1/track/" "id:1001,phase:1,nolog,pass,ctl:ruleEngine=DetectionOnly"

    # ===== 通用配置 =====
    nginx.ingress.kubernetes.io/proxy-body-size: "10m"
    nginx.ingress.kubernetes.io/proxy-connect-timeout: "10"
    nginx.ingress.kubernetes.io/proxy-read-timeout: "60"
    nginx.ingress.kubernetes.io/use-gzip: "true"
    nginx.ingress.kubernetes.io/configuration-snippet: |
      # 安全头
      more_set_headers "X-Frame-Options: DENY";
      more_set_headers "X-Content-Type-Options: nosniff";
      more_set_headers "Referrer-Policy: strict-origin-when-cross-origin";

    # ===== 来源 IP 透传 (重要: 后端拿到真实IP) =====
    nginx.ingress.kubernetes.io/use-forwarded-headers: "true"
    nginx.ingress.kubernetes.io/compute-full-forwarded-for: "true"

spec:
  ingressClassName: nginx
  tls:
    - hosts:
        - "*.cdp.bbt.sspu.edu.cn"
      secretName: cdp-tls-cert

  rules:
    # ===== 点餐前端 =====
    - host: dine.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc    # → Layer 2 (策略层)
                port:
                  number: 8080

    # ===== 点餐 API =====
    - host: api.dine.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

    # ===== 广告后台 + 看板 =====
    - host: ad.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

    - host: dashboard.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

    # ===== 人群包 API =====
    - host: api.ad.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

    # ===== 埋点 API (高吞吐, 特殊限速) =====
    - host: track.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

    # ===== DolphinScheduler UI =====
    - host: scheduler.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080

# ===== 埋点API 独立 Ingress (差异化限速) =====
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: cdp-track-ingress
  namespace: cdp-course
  annotations:
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
    nginx.ingress.kubernetes.io/limit-rps: "500"            # 埋点 500 r/s/ip
    nginx.ingress.kubernetes.io/limit-burst-multiplier: "10"
    nginx.ingress.kubernetes.io/proxy-body-size: "10m"
    nginx.ingress.kubernetes.io/proxy-buffering: "off"       # 关闭缓冲, 低延迟
    nginx.ingress.kubernetes.io/proxy-read-timeout: "5"
spec:
  ingressClassName: nginx
  tls:
    - hosts: ["track.cdp.bbt.sspu.edu.cn"]
      secretName: cdp-tls-cert
  rules:
    - host: track.cdp.bbt.sspu.edu.cn
      http:
        paths:
          - path: /api/v1/track
            pathType: Prefix
            backend:
              service:
                name: strategy-nginx-svc
                port:
                  number: 8080
```

### 14.4 Layer 2 — 策略层 Nginx Deployment

Ingress 统一将所有流量转发到集群内部的策略 Nginx。策略层做 **精细化路由 + 上游负载均衡**。

```yaml
# deploy/k8s/nginx-strategy/nginx-strategy-deploy.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: strategy-nginx
  namespace: cdp-course
spec:
  replicas: 2
  selector:
    matchLabels:
      app: strategy-nginx
  template:
    metadata:
      labels:
        app: strategy-nginx
    spec:
      containers:
        - name: nginx
          image: nginx:1.25-alpine
          ports:
            - containerPort: 8080
          volumeMounts:
            - name: nginx-config
              mountPath: /etc/nginx/conf.d
              readOnly: true
          resources:
            requests:
              cpu: 500m
              memory: 256Mi
            limits:
              cpu: 2000m
              memory: 512Mi
          # Health check
          livenessProbe:
            httpGet:
              path: /health
              port: 8080
            initialDelaySeconds: 5
            periodSeconds: 10
          readinessProbe:
            httpGet:
              path: /health
              port: 8080
            initialDelaySeconds: 3
            periodSeconds: 5
      volumes:
        - name: nginx-config
          configMap:
            name: strategy-nginx-config

---
# Service (供 Ingress 指向)
apiVersion: v1
kind: Service
metadata:
  name: strategy-nginx-svc
  namespace: cdp-course
spec:
  selector:
    app: strategy-nginx
  ports:
    - port: 8080
      targetPort: 8080
  type: ClusterIP

---
# ConfigMap: 策略路由规则
apiVersion: v1
kind: ConfigMap
metadata:
  name: strategy-nginx-config
  namespace: cdp-course
data:
  default.conf: |
    # ===== 按域名 + 路径路由到上游 K8s Service =====

    # 通用代理设置
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Request-ID $request_id;

    # ===== 点餐平台 API =====
    server {
        listen 8080;
        server_name api.dine.cdp.bbt.sspu.edu.cn;

        # 餐厅/菜单 API (可缓存)
        location ~ ^/api/v1/(restaurants|menu) {
            proxy_pass http://dining-api-svc.dining.svc.cluster.local:8080;
            add_header Cache-Control "public, max-age=300";
        }

        # 订单 API (不可缓存)
        location /api/v1/orders {
            proxy_pass http://dining-api-svc.dining.svc.cluster.local:8080;
            add_header Cache-Control "no-store";
        }

        location / {
            proxy_pass http://dining-api-svc.dining.svc.cluster.local:8080;
        }
    }

    # ===== 人群包 API =====
    server {
        listen 8080;
        server_name api.ad.cdp.bbt.sspu.edu.cn;

        # Benchmark (允许长超时)
        location /api/benchmark {
            proxy_pass http://crowd-api-svc.crowd.svc.cluster.local:8081;
            proxy_read_timeout 120s;
        }

        # 人群包导出 (大文件, 长超时)
        location /api/crowd/export {
            proxy_pass http://crowd-api-svc.crowd.svc.cluster.local:8081;
            proxy_read_timeout 300s;
            proxy_buffering off;
        }

        # 图扩展
        location /api/crowd/graph {
            proxy_pass http://crowd-api-svc.crowd.svc.cluster.local:8081;
            proxy_read_timeout 60s;
        }

        location / {
            proxy_pass http://crowd-api-svc.crowd.svc.cluster.local:8081;
        }
    }

    # ===== 埋点 API (高吞吐优化) =====
    server {
        listen 8080;
        server_name track.cdp.bbt.sspu.edu.cn;

        location /api/v1/track {
            proxy_pass http://dining-api-svc.dining.svc.cluster.local:8080;
            proxy_read_timeout 2s;
            proxy_buffering off;
        }
    }

    # ===== 前端静态页面 =====
    server {
        listen 8080;
        server_name dine.cdp.bbt.sspu.edu.cn;

        location / {
            proxy_pass http://dining-frontend-svc.dining.svc.cluster.local:5173;
            proxy_intercept_errors on;
            error_page 404 =200 /index.html;
        }
    }

    server {
        listen 8080;
        server_name ad.cdp.bbt.sspu.edu.cn dashboard.cdp.bbt.sspu.edu.cn;

        location / {
            proxy_pass http://crowd-frontend-svc.crowd.svc.cluster.local:5174;
            proxy_intercept_errors on;
            error_page 404 =200 /index.html;
        }
    }

    # ===== DolphinScheduler =====
    server {
        listen 8080;
        server_name scheduler.cdp.bbt.sspu.edu.cn;

        location / {
            proxy_pass http://dolphinscheduler-web-svc.bigdata.svc.cluster.local:12345;
            proxy_read_timeout 60s;
        }
    }

    # Health endpoint
    server {
        listen 8080;
        server_name localhost;
        location /health {
            return 200 '{"status":"ok","layer":"strategy-nginx"}';
            add_header Content-Type application/json;
        }
    }
```

### 14.5 单 Namespace 资源划分

所有组件运行在同一个 Namespace `cdp-course` 中，通过 Pod 名前缀区分所有权：

```
Namespace: cdp-course
│
├── [K8s 系统] (ingress-nginx 独立 ns, 仅 Ingress 资源在 cdp-course)
│   ├── Ingress: cdp-ingress, cdp-track-ingress
│   └── Strategy Nginx: strategy-nginx (Deployment × 2)
│
├── [共享 Infra — 教师管理]          ← kubectl 完整权限
│   ├── 点餐平台
│   │   ├── dining-api            (Deployment, 2+ replicas, HPA)
│   │   ├── dining-frontend       (Deployment, 2 replicas)
│   │   ├── mysql                 (StatefulSet, 1M+1S)
│   │   └── redis                 (StatefulSet, 1+2 Sentinel)
│   │
│   ├── 人群包平台
│   │   ├── crowd-api             (Deployment, 1+1 backup)
│   │   ├── crowd-frontend        (Deployment, 2 replicas)
│   │   ├── hbase-master          (StatefulSet, 1)
│   │   ├── hbase-regionserver    (StatefulSet, 3)
│   │   ├── neo4j                 (StatefulSet, 1)
│   │   └── mongodb               (StatefulSet, 1+2 replica)
│   │
│   ├── 大数据管道 (参考实现)
│   │   ├── flume                 (Deployment, 1)
│   │   ├── kafka                 (StatefulSet, 3)
│   │   ├── flink-ref             (Deployment, 1JM+3TM)  ← 参考版 Flink ETL
│   │   ├── hdfs-namenode         (StatefulSet, 2 HA)
│   │   ├── hdfs-datanode         (StatefulSet, 3)
│   │   ├── hive-metastore        (Deployment, 1)
│   │   └── dolphinscheduler      (Deployment, 1)
│   │
│   └── 监控
│       ├── prometheus
│       └── grafana
│
├── [参考实现 Jobs — 教师部署, 学生只读]  ← 学生的标准答案
│   ├── ref-spark-tag             (Spark Job, 按 DolphinScheduler 触发)
│   ├── ref-spark-crowd           (Spark Job)
│   ├── ref-neo4j-graph           (Job)
│   └── ref-flink-etl             (Deployment, 常驻)
│
├── [学生 Workspace — 学生各自管理]   ← kubectl 仅 stu-{id}-* 前缀
│   ├── stu-a-* (Student A)
│   │   ├── stu-a-spark-tag       (Spark Job)
│   │   ├── stu-a-spark-crowd     (Spark Job)
│   │   ├── stu-a-neo4j-graph     (Job)
│   │   └── stu-a-flink-etl       (Deployment, 可选)
│   │
│   ├── stu-b-* (Student B)
│   │   ├── stu-b-spark-tag
│   │   ├── stu-b-spark-crowd
│   │   └── stu-b-neo4j-graph
│   │
│   └── stu-c-* ...
│
└── [数据隔离]
    ├── HBase: crowd:ref_packet / crowd:stu_a_packet / crowd:stu_b_packet
    ├── Neo4j: ref-graph / stu-a-graph / stu-b-graph (多数据库)
    ├── HDFS:  /user/ref/  /user/stu-a/  /user/stu-b/
    └── DolphinScheduler: project-ref / project-stu-a / project-stu-b
```

### 14.6 部署清单: 共享 Infra vs 学生 Workspace

**共享 Infra (教师一次性部署)**：

| 组件 | K8s 资源 | 副本 | 存储 | 学生权限 |
|------|----------|------|------|----------|
| Ingress Controller | DaemonSet | 2 | — | 只读 |
| 策略 Nginx | Deployment | 2 | ConfigMap | 只读 |
| dining-api | Deployment | 2+ (HPA) | PVC(logs) | 只读 |
| dining-frontend | Deployment | 2 | — | 只读 |
| crowd-api | Deployment | 1+1 | — | 只读 |
| crowd-frontend | Deployment | 2 | — | 只读 |
| MySQL | StatefulSet | 1+1 | PVC 100Gi | 只读 |
| Redis | StatefulSet | 1+2 | PVC 20Gi | 只读 |
| Kafka | StatefulSet | 3 | PVC 50Gi×3 | 只读(消费) |
| Flume | Deployment | 1 | PVC 20Gi | 只读 |
| HDFS NN+DN | StatefulSet | 2+3 | PVC 50+200Gi×3 | 只读 |
| Hive Metastore | Deployment | 1 | — | 只读 |
| HBase | StatefulSet | 1M+3RS | PVC 50+200Gi×3 | 读+写(自己的表) |
| Neo4j | StatefulSet | 1 | PVC 50Gi | 读+写(自己的DB) |
| MongoDB | StatefulSet | 1+2 | PVC 50Gi×3 | 只读 |
| DolphinScheduler | Deployment | 1 | PVC 20Gi | 创建自己的DAG |
| Grafana+Prometheus | Deployment | 1+1 | PVC 20Gi | 只读 |

**参考实现 (教师部署，展示标准做法)**：

| 组件 | Pod 名 | 类型 | 说明 |
|------|--------|------|------|
| Flink ETL | `flink-ref` | Deployment | Kafka→HDFS, 标准管道 |
| Spark 标签提取 | `ref-spark-tag` | Job | 教师版参考实现 |
| Spark 人群计算 | `ref-spark-crowd` | Job | 教师版参考实现 |
| Neo4j 图构建 | `ref-neo4j-graph` | Job | 教师版参考实现 |

**学生 Workspace (每人自行部署)**：

| 组件 | Pod 名格式 | 类型 | HBase 表 | Neo4j DB | HDFS 目录 |
|------|-----------|------|----------|----------|-----------|
| Spark 标签 | `stu-{id}-spark-tag` | Job | `crowd:stu_{id}_tag` | — | `/user/stu-{id}/` |
| Spark 人群 | `stu-{id}-spark-crowd` | Job | `crowd:stu_{id}_packet` | — | `/user/stu-{id}/` |
| Neo4j 图 | `stu-{id}-neo4j-graph` | Job | — | `stu-{id}-graph` | — |
| Flink ETL (可选) | `stu-{id}-flink-etl` | Deployment | — | — | `/user/stu-{id}/` |

### 14.7 YARN on K8s

两种方式运行 Spark 作业：

**方式A — Spark on K8s Native (推荐)**：

```bash
# 直接在 K8s 中提交 Spark 作业，无需独立 YARN 集群
# DolphinScheduler 调用 spark-submit：

spark-submit \
  --master k8s://https://kubernetes.default.svc:443 \
  --deploy-mode cluster \
  --name crowd-compute \
  --class com.db.course.spark.CrowdComputeJob \
  --conf spark.kubernetes.namespace=bigdata \
  --conf spark.kubernetes.container.image=registry.bbt.sspu.edu.cn/spark:3.5.0 \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.executor.instances=20 \
  --conf spark.executor.memory=8g \
  --conf spark.executor.cores=4 \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.hive-data.options.claimName=hive-warehouse-pvc \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.hive-data.mount.path=/warehouse \
  hdfs:///jars/spark-crowd-compute.jar \
  --dt ${biz_date}
```

**方式B — YARN in K8s (传统兼容)**：

```yaml
# 如果需要兼容已有的 YARN 生态工具:
# YARN ResourceManager + NodeManager 也部署在 K8s 中
# deploy/k8s/bigdata/yarn-resourcemanager.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: yarn-resourcemanager
  namespace: cdp-course
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: resourcemanager
          image: apache/hadoop:3.3.6
          command: ["yarn", "resourcemanager"]
          ports:
            - containerPort: 8088   # RM Web UI
            - containerPort: 8032   # Scheduler
          resources:
            requests: { cpu: 2000m, memory: 4Gi }
            limits:   { cpu: 4000m, memory: 8Gi }

---
apiVersion: apps/v1
kind: DaemonSet                           # 每个节点一个 NM
metadata:
  name: yarn-nodemanager
  namespace: cdp-course
spec:
  template:
    spec:
      containers:
        - name: nodemanager
          image: apache/hadoop:3.3.6
          command: ["yarn", "nodemanager"]
          resources:
            requests: { cpu: 4000m, memory: 16Gi }
            limits:   { cpu: 8000m, memory: 32Gi }
          volumeMounts:
            - name: yarn-local
              mountPath: /data/yarn/local
          env:
            - name: YARN_RESOURCEMANAGER_HOSTNAME
              value: yarn-resourcemanager-svc.bigdata.svc.cluster.local
      volumes:
        - name: yarn-local
          hostPath:
            path: /data/yarn/local
```

### 14.8 两层 Nginx 对应关系

| 功能 | 传统部署 | K8s 部署 | 配置位置 |
|------|----------|----------|----------|
| SSL 卸载 | 边缘 Nginx | Ingress Controller | Ingress TLS 字段 + cert-manager |
| 全局限速 | `limit_req_zone` | Ingress annotations | `nginx.ingress.kubernetes.io/limit-rps` |
| WAF | ModSecurity | Ingress annotations | `enable-modsecurity` + `enable-owasp-core-rules` |
| 域名路由 | 边缘 Nginx `server_name` | Ingress `host` rules | Ingress spec.rules |
| 精细化路由 | 策略 Nginx `location` | 策略 Nginx Deployment ConfigMap | `strategy-nginx-config` |
| 上游负载均衡 | `upstream` 块 | K8s Service (kube-proxy iptables/ipvs) | Service selector |
| 健康检查 | Nginx `health_check` | K8s livenessProbe + readinessProbe | Pod spec |
| 缓存策略 | `add_header Cache-Control` | 策略 Nginx ConfigMap | `strategy-nginx-config` |
| IP 透传 | `X-Real-IP` | Ingress annotations | `use-forwarded-headers` |

### 14.9 流量路径示例 (K8s 版)

```
一个埋点事件的完整旅程:

1. 用户浏览器
   └→ POST https://track.cdp.bbt.sspu.edu.cn/api/v1/track/event

2. DNS → K8s NodePort (192.168.1.10:30443)
   └→ Ingress Controller Pod (nginx-ingress namespace)
      ├── SSL 解密 (通配符证书 cdp-tls-cert)
      ├── ModSecurity WAF: 规则通过 (track endpoint 宽松模式)
      ├── 限速: IP 35/500 r/s, 放行
      ├── 匹配 host: track.cdp.bbt.sspu.edu.cn
      └── → proxy_pass strategy-nginx-svc.default.svc.cluster.local:8080

3. 策略 Nginx Pod (default namespace)
   ├── server_name track.cdp... 匹配
   ├── location /api/v1/track 匹配
   ├── proxy_buffering off
   └── → proxy_pass dining-api-svc.dining.svc.cluster.local:8080

4. dining-api Pod (dining namespace)
   ├── kube-proxy 通过 Service ClusterIP 负载均衡到健康 Pod
   ├── TrackController.receiveEvent()
   ├── 生成 event_id → 写 MySQL → 异步写 Logback
   └── 返回 {"code":0}  (< 5ms)

5. Logback → 本地日志文件
   └→ PVC 挂载的 /var/log/db-course/track/events.log

6. Flume Pod (bigdata namespace, 同一 PVC ReadWriteMany 或 hostPath)
   └→ Spooldir 检测新行 → 推送到 Kafka Pod (bigdata namespace)
      → kafka-svc.bigdata.svc.cluster.local:9092

7. Flink JobManager (bigdata namespace)
   └→ 调度 TaskManager Pods 消费 Kafka
      → 解析/清洗 → 写 HDFS DataNode Pods (PVC)
      → Parquet 文件按 dt/hour 分区

8. DolphinScheduler (bigdata namespace, 次日 02:00)
   └→ 调用 spark-submit --master k8s://...
      → Spark Driver Pod 创建 → 调度 Executor Pods
      → 读 Hive 外部表 → 标签提取 → 人群计算
      → HBase BulkLoad → HBase RegionServer Pods

全链路延迟 (K8s 网络扁平化, 均在同一集群):
  浏览器 → API:          < 5ms  (比传统部署少一跳)
  浏览器 → Kafka:        < 50ms (无跨网段延迟)
  浏览器 → HDFS:         < 3min (Flink 微批)
  浏览器 → HBase 人群包:  < 24h  (次日调度)
```

### 14.10 部署脚本

**教师脚本 — 部署共享 Infra (一次性)**：

```bash
# deploy/k8s/instructor-deploy.sh
#!/bin/bash
# 教师执行: 部署所有共享基础设施

NS=cdp-course
kubectl create namespace $NS
kubectl config set-context --current --namespace=$NS

echo "=== 1. 安装 Ingress Controller ==="
helm upgrade --install ingress-nginx ingress-nginx/ingress-nginx \
  --namespace ingress-nginx --create-namespace

echo "=== 2. 部署中间件 (StatefulSets) ==="
kubectl apply -f infra/mysql/
kubectl apply -f infra/redis/
kubectl apply -f infra/kafka/
kubectl apply -f infra/hdfs/
kubectl apply -f infra/hbase/
kubectl apply -f infra/neo4j/
kubectl apply -f infra/mongodb/

echo "=== 3. 等待中间件就绪 ==="
kubectl wait --for=condition=ready pod -l app=mysql --timeout=300s
kubectl wait --for=condition=ready pod -l app=kafka --timeout=300s
kubectl wait --for=condition=ready pod -l app=hbase-master --timeout=300s

echo "=== 4. 部署应用 ==="
kubectl apply -f app/dining-api/
kubectl apply -f app/dining-frontend/
kubectl apply -f app/crowd-api/
kubectl apply -f app/crowd-frontend/

echo "=== 5. 部署大数据管道 ==="
kubectl apply -f pipeline/flume/
kubectl apply -f pipeline/flink-ref/     # 参考版 Flink ETL
kubectl apply -f pipeline/kafka/
kubectl apply -f pipeline/dolphinscheduler/

echo "=== 6. 部署参考实现 (学生只读) ==="
kubectl apply -f ref-impl/ref-spark-tag-job.yaml
kubectl apply -f ref-impl/ref-spark-crowd-job.yaml
kubectl apply -f ref-impl/ref-neo4j-graph-job.yaml
kubectl apply -f ref-impl/ref-dolphinscheduler-dag.yaml

echo "=== 7. 部署策略 Nginx + Ingress ==="
kubectl apply -f ingress/strategy-nginx/
kubectl apply -f ingress/cdp-ingress.yaml

echo "=== 8. 初始化种子数据 ==="
kubectl exec -it deploy/dining-api -- java -jar /app/init-data.jar --seed

echo "=== 9. 创建学生 RBAC ==="
# 每个学生只能操作自己前缀的资源
for student in stu-a stu-b stu-c stu-d; do
  kubectl create role ${student}-role \
    --verb=get,list,watch,create,update,patch,delete \
    --resource=pods,jobs,configmaps \
    --resource-name="${student}-*" \
    --namespace=$NS
  kubectl create rolebinding ${student}-binding \
    --role=${student}-role --user=${student} --namespace=$NS
done

echo "=== 10. 启动数据生成器 (Playwright) ==="
kubectl apply -f scripts/data-generator-job.yaml

echo "=== 共享 Infra 部署完成 ==="
echo "点餐平台:   https://dine.cdp.bbt.sspu.edu.cn"
echo "广告后台:   https://ad.cdp.bbt.sspu.edu.cn"
echo "数据看板:   https://dashboard.cdp.bbt.sspu.edu.cn"
echo "调度管理:   https://scheduler.cdp.bbt.sspu.edu.cn"
echo ""
echo "参考实现已部署 (Pod: ref-*), 学生可通过 DolphinScheduler 查看 DAG"
```

**学生脚本 — 部署自己的计算逻辑**：

```bash
# deploy/k8s/student-deploy.sh
#!/bin/bash
# 学生执行: 部署自己的 Spark/Neo4j 作业
# 用法: ./student-deploy.sh <student-id>
# 示例: ./student-deploy.sh stu-a

STUDENT_ID=${1:?Usage: $0 <student-id>}
NS=cdp-course

echo "=== 学生 ${STUDENT_ID} 部署计算作业 ==="

# 1. 创建 HBase 表 (如果教师已预建则跳过)
echo "创建 HBase 表: crowd:${STUDENT_ID}_packet"
kubectl exec -it deploy/hbase-master -- \
  hbase shell <<EOF
create 'crowd:${STUDENT_ID}_tag', 'cf'
create 'crowd:${STUDENT_ID}_packet', 'cf'
EOF

# 2. 创建 Neo4j 数据库
echo "创建 Neo4j 数据库: ${STUDENT_ID}-graph"
curl -X POST http://neo4j-svc:7474/db/neo4j/tx/commit \
  -u neo4j:password \
  -d '{"statements":[{"statement":"CREATE DATABASE '"${STUDENT_ID}"'-graph"}]}'

# 3. 部署 Spark 标签提取 Job
cat <<YAML | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: ${STUDENT_ID}-spark-tag
  namespace: $NS
  labels:
    student: ${STUDENT_ID}
spec:
  template:
    spec:
      serviceAccountName: spark
      containers:
        - name: spark
          image: registry.bbt.sspu.edu.cn/spark:3.5.0
          command: ["spark-submit"]
          args:
            - --master k8s://https://kubernetes.default.svc:443
            - --deploy-mode cluster
            - --class com.db.course.spark.TagExtractionJob
            - --conf spark.kubernetes.namespace=$NS
            - --conf spark.kubernetes.container.image=registry.bbt.sspu.edu.cn/spark:3.5.0
            - --conf spark.executor.instances=5
            - --conf spark.executor.memory=4g
            - --conf spark.executor.cores=2
            - local:///opt/spark/jobs/${STUDENT_ID}-spark-tag.jar
            - --dt \${BIZ_DATE} --output-table crowd:${STUDENT_ID}_tag
      restartPolicy: Never
YAML

# 4. 部署 Spark 人群计算 Job
cat <<YAML | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: ${STUDENT_ID}-spark-crowd
  namespace: $NS
  labels:
    student: ${STUDENT_ID}
spec:
  template:
    spec:
      serviceAccountName: spark
      containers:
        - name: spark
          image: registry.bbt.sspu.edu.cn/spark:3.5.0
          command: ["spark-submit"]
          args:
            - --master k8s://https://kubernetes.default.svc:443
            - --deploy-mode cluster
            - --class com.db.course.spark.CrowdComputeJob
            - --conf spark.kubernetes.namespace=$NS
            - --conf spark.executor.instances=10
            - local:///opt/spark/jobs/${STUDENT_ID}-spark-crowd.jar
            - --dt \${BIZ_DATE} --input-table crowd:${STUDENT_ID}_tag
            - --output-table crowd:${STUDENT_ID}_packet
      restartPolicy: Never
YAML

# 5. 部署 Neo4j 图构建 Job
cat <<YAML | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: ${STUDENT_ID}-neo4j-graph
  namespace: $NS
spec:
  template:
    spec:
      containers:
        - name: neo4j-graph
          image: registry.bbt.sspu.edu.cn/openjdk:17
          command: ["java", "-jar", "/opt/neo4j/${STUDENT_ID}-neo4j-graph.jar"]
          args:
            - --dt \${BIZ_DATE}
            - --neo4j-uri bolt://neo4j-svc:7687
            - --neo4j-db ${STUDENT_ID}-graph
      restartPolicy: Never
YAML

# 6. 注册 DolphinScheduler DAG
echo "注册 DolphinScheduler DAG: project-${STUDENT_ID}"
curl -X POST http://dolphinscheduler-web-svc:12345/dolphinscheduler/projects \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"project-${STUDENT_ID}\",\"description\":\"Student ${STUDENT_ID}\"}"

echo "=== 学生 ${STUDENT_ID} 部署完成 ==="
echo "HBase 表:   crowd:${STUDENT_ID}_packet"
echo "Neo4j DB:   ${STUDENT_ID}-graph"
echo "DAG 项目:   project-${STUDENT_ID}"
echo ""
echo "下一步:"
echo "  1. 在 DolphinScheduler Web UI 配置调度 DAG"
echo "  2. 访问 Benchmark API 对比你的实现 vs 参考实现"
echo "  3. 查看 Grafana 监控面板"
```

### 14.11 学生工作流

```
1. 环境准备
   ├── 教师分配 student-id (如 stu-a)
   ├── 教师创建 RBAC 权限 (只能操作 stu-a-*)
   └── 学生获取 kubeconfig (限定 namespace + resource)

2. 学习参考实现
   ├── 阅读 ref-spark-tag, ref-spark-crowd 源码
   ├── 理解 Hive→Spark→HBase 数据流
   └── 在 DolphinScheduler 查看 ref-dag 的 DAG 结构

3. 编码
   ├── 复制参考实现骨架代码
   ├── 修改: 算法逻辑、分区策略、RowKey 设计
   ├── 修改: HBase 输出表 crowd:stu-{id}_packet
   └── 打包: mvn package → stu-a-spark-tag.jar

4. 构建镜像 & 部署
   ├── docker build -t registry.bbt.sspu.edu.cn/stu-a-spark-tag:v1 .
   ├── docker push ...
   └── ./student-deploy.sh stu-a

5. 调度 & 验证
   ├── DolphinScheduler: 创建 project-stu-a → 配置 DAG
   ├── 手动触发一次 → 观察日志
   ├── Benchmark API: 对比 stu-a vs ref 的计算结果和性能
   │   GET /api/benchmark/compare?impl=stu-a&baseline=ref&crowd_id=dinner_spicy
   └── Grafana: 查看自己的 Spark job metrics

6. 迭代优化
   ├── 调整 Spark partitioning / shuffle 策略
   ├── 优化 HBase RowKey 设计 (salt / 预分区)
   ├── 尝试不同 Neo4j 图遍历深度
   └── 重新部署 → 再次 Benchmark → 写实验报告
```

### 14.12 PVC 存储规划

| 中间件 | 角色 | @Profile 标识 | 对比实现 | 教学要点 |
|--------|------|---------------|----------|----------|
| MySQL | 业务数据 | (always active) | — | 关系型范式、索引、事务 |
| Redis | 计数/缓存 | (always active) | — | 数据结构、过期策略、HyperLogLog |
| Flume | 日志采集 | — | — | Source-Channel-Sink, Spooldir |
| Kafka | 消息缓冲 | — | — | 分区、Consumer Group、削峰填谷 |
| Flink | 流式ETL | — | — | Checkpoint、Parquet Sink、精确一次 |
| HDFS | 文件存储 | — | — | 分布式文件系统、副本策略 |
| Hive | 元数据/外部表 | — | — | 外部表 vs 内部表、分区、ORC/Parquet |
| Spark | 批量计算 | — | — | RDD/DF、内存计算、Shuffle |
| DolphinScheduler | 任务调度 | — | — | DAG编排、定时触发、失败重试 |
| **HBase** | 人群包存储(主) | `hbase` | `mysql` | 宽表、RowKey设计、范围Scan |
| **MySQL** | 人群包存储(对比) | `mysql` | `hbase` | 分页、JOIN、索引 |
| **Neo4j** | 图关系(主) | `neo4j` | `mysql-graph` | 原生图遍历、路径查询 |
| **MySQL** | 图关系(对比) | `mysql-graph` | `neo4j` | WITH RECURSIVE、递归CTE |
| **MongoDB** | 广告创意(主) | `mongo` | `mysql-json` | 文档模型、嵌套查询 |
| **MySQL** | 广告创意(对比) | `mysql-json` | `mongo` | JSON_EXTRACT、JSON列 |
