# 教程 7: 点餐平台 — 系统A 业务系统

> 目标: 理解系统A (餐饮点餐平台) 的业务功能、API设计、数据库结构、埋点SDK，以及数据如何从点餐平台流向人群包平台。

---

## 1. 什么是系统A

系统A是一个**独立运行的餐饮点餐平台**，提供完整的在线点餐体验。它是**埋点数据的唯一生产者**——所有用户行为都在此产生，包括浏览餐厅、搜索菜品、加购、下单等。

```
用户旅程:
  首页 → 搜索 → 餐厅列表 → 餐厅详情 → 菜单浏览 → 加购物车 → 下单 → 订单历史
                    │               │           │          │
                    └─ 每步都触发 ──→ dine-tracker.js ──→ POST /api/track/event
```

系统A本身**不感知**系统B的存在。它只负责:
1. 提供点餐业务功能 (CRUD)
2. 通过埋点SDK收集用户行为
3. 将行为写入日志 (Flume 会自动取走)

---

## 2. API 概览 (带 curl 示例)

所有 API 基础路径: `/api/v1`，端口: 8080

### 2.1 餐厅 API

```bash
# 餐厅列表 (支持分页、筛选、排序)
curl "http://localhost:8080/api/v1/restaurants?page=1&size=20&cuisine=火锅&city=上海"

# 响应:
{
  "code": 0,
  "data": {
    "total": 2345,
    "list": [
      {
        "id": "r_001",
        "name": "海底捞火锅(朝阳大悦城店)",
        "cuisine_type": "火锅",
        "price_level": 3,
        "city": "上海",
        "district": "浦东新区",
        "avg_rating": 4.6,
        "tags": "辣,聚会,夜宵"
      }
    ]
  }
}

# 餐厅详情
curl "http://localhost:8080/api/v1/restaurants/r_001"

# 餐厅菜单
curl "http://localhost:8080/api/v1/restaurants/r_001/menu"

# 推荐餐厅
curl "http://localhost:8080/api/v1/restaurants/recommendations?city=上海&meal_time=dinner&limit=10"

# 搜索建议
curl "http://localhost:8080/api/v1/restaurants/search/suggestions?keyword=火"
# 预期输出: ["火锅", "火宫殿", "火焰牛排"]
```

### 2.2 菜单 API

```bash
# 菜品详情
curl "http://localhost:8080/api/v1/menu/items/d_001"
# 响应包含: 菜品信息 + SKU列表 (大份/中份/小份)

# 热门菜品排行
curl "http://localhost:8080/api/v1/menu/items/hot?city=上海&limit=10"
```

### 2.3 订单 API

```bash
# 下单
curl -X POST "http://localhost:8080/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d '{
    "restaurant_id": "r_001",
    "device_id": "d_A3F2B9C01D04",
    "items": [
      {"dish_id": "d_001", "sku_id": "sku_001", "quantity": 2}
    ],
    "remark": "少辣",
    "address_id": "addr_001"
  }'

# 响应:
{
  "code": 0,
  "data": {
    "order_id": "o_20260605A3F2B9C0",
    "actual_amount": 116.00,
    "create_time": "2026-06-05T18:30:00"
  }
}

# 订单详情
curl "http://localhost:8080/api/v1/orders/o_20260605A3F2B9C0"

# 我的订单历史
curl "http://localhost:8080/api/v1/orders/user/current?page=1&size=20" \
  -H "Authorization: Bearer <token>"

# 取消订单
curl -X PUT "http://localhost:8080/api/v1/orders/o_20260605A3F2B9C0/cancel"
```

### 2.4 用户 API

```bash
# 注册
curl -X POST "http://localhost:8080/api/v1/auth/register" \
  -H "Content-Type: application/json" \
  -d '{"phone":"13800138000","password":"123456","nickname":"张三","city":"上海","district":"浦东新区"}'

# 登录
curl -X POST "http://localhost:8080/api/v1/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"phone":"13800138000","password":"123456"}'

# 获取个人信息 (需token)
curl "http://localhost:8080/api/v1/users/me" \
  -H "Authorization: Bearer <token>"

# 更新偏好
curl -X PUT "http://localhost:8080/api/v1/users/me/preferences" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"cuisine_tags":["火锅","川菜"],"taste_tags":["辣"],"meal_scenes":["family"]}'

# 行为历史
curl "http://localhost:8080/api/v1/users/me/behavior" \
  -H "Authorization: Bearer <token>"
```

### 2.5 埋点 API (系统B的唯一接口)

```bash
# 单条埋点事件
curl -X POST "http://localhost:8080/api/v1/track/event" \
  -H "Content-Type: application/json" \
  -d '{
    "device_id": "d_A3F2B9C01D04",
    "user_id": "u_B4E3A1D02C05",
    "event_type": "page_view",
    "page_url": "/restaurant/r_001",
    "restaurant_id": "r_001",
    "duration_ms": 45000,
    "city": "上海",
    "district": "浦东新区",
    "device_type": "mobile",
    "os_type": "ios",
    "event_time": "2026-06-05T18:30:00.000Z"
  }'

# 批量上报
curl -X POST "http://localhost:8080/api/v1/track/batch" \
  -H "Content-Type: application/json" \
  -d '[
    {"device_id":"d_A3F2B9C01D04","event_type":"page_view","page_url":"/restaurant/r_001","event_time":"..."},
    {"device_id":"d_A3F2B9C01D04","event_type":"click","element_id":"menu_tab","event_time":"..."}
  ]'

# 获取设备ID (前端首次访问)
curl "http://localhost:8080/api/v1/track/device-id"
```

---

## 3. 数据库表结构

### 3.1 核心业务表

```sql
-- 用户表
CREATE TABLE t_user (
    user_id       VARCHAR(32)  PRIMARY KEY,
    phone         VARCHAR(11),
    nickname      VARCHAR(64),
    avatar_url    VARCHAR(256),
    city          VARCHAR(32),
    district      VARCHAR(64),
    register_time DATETIME,
    INDEX idx_city (city)
);

-- 餐厅表
CREATE TABLE t_restaurant (
    restaurant_id   VARCHAR(32)  PRIMARY KEY,
    name            VARCHAR(128),
    cuisine_type    VARCHAR(32),   -- 火锅/川菜/粤菜/日料/西餐
    price_level     TINYINT,       -- 1~5
    city            VARCHAR(32),
    district        VARCHAR(64),
    tags            VARCHAR(256),  -- "辣,聚会,夜宵"
    avg_rating      DECIMAL(2,1),
    INDEX idx_cuisine (cuisine_type),
    INDEX idx_city_district (city, district)
);
```

### 3.2 菜单表

```sql
-- 菜品分类
CREATE TABLE t_menu_category (
    category_id    VARCHAR(32)  PRIMARY KEY,
    restaurant_id  VARCHAR(32)  NOT NULL,
    name           VARCHAR(64),          -- 招牌菜、主食、小吃
    sort_order     INT DEFAULT 0
);

-- 菜品
CREATE TABLE t_menu_item (
    dish_id        VARCHAR(32)  PRIMARY KEY,
    restaurant_id  VARCHAR(32)  NOT NULL,
    name           VARCHAR(128) NOT NULL,
    price          DECIMAL(8,2) NOT NULL,
    original_price DECIMAL(8,2),
    cuisine_tag    VARCHAR(32),          -- 川菜/粤菜/火锅
    taste_tags     VARCHAR(128),         -- "辣,麻,鲜"
    scene_tag      VARCHAR(64),          -- "solo,family,business,date"
    meal_time_tag  VARCHAR(64),          -- "breakfast,lunch,dinner"
    is_recommended TINYINT DEFAULT 0,
    INDEX idx_rest (restaurant_id),
    INDEX idx_cuisine (cuisine_tag)
);

-- 菜品规格 (大份/中份/小份, 微辣/中辣/特辣)
CREATE TABLE t_menu_sku (
    sku_id         VARCHAR(32)  PRIMARY KEY,
    dish_id        VARCHAR(32)  NOT NULL,
    spec_name      VARCHAR(64),
    price_delta    DECIMAL(6,2) DEFAULT 0
);
```

### 3.3 订单表

```sql
-- 订单主表
CREATE TABLE t_order (
    order_id       VARCHAR(32)  PRIMARY KEY,
    user_id        VARCHAR(32)  NOT NULL,
    device_id      VARCHAR(32),
    restaurant_id  VARCHAR(32)  NOT NULL,
    total_amount   DECIMAL(8,2) NOT NULL,
    actual_amount  DECIMAL(8,2) NOT NULL,
    status         VARCHAR(16) DEFAULT 'pending',
    create_time    DATETIME(3),
    INDEX idx_user (user_id),
    INDEX idx_user_time (user_id, create_time)
);

-- 订单明细
CREATE TABLE t_order_item (
    item_id        VARCHAR(32)  PRIMARY KEY,
    order_id       VARCHAR(32)  NOT NULL,
    dish_id        VARCHAR(32)  NOT NULL,
    dish_name      VARCHAR(128),
    sku_id         VARCHAR(32),
    spec_desc      VARCHAR(64),
    quantity       INT DEFAULT 1,
    unit_price     DECIMAL(8,2)
);
```

### 3.4 双ID关联表

```sql
-- ID-Mapping: 匿名device_id ↔ 登录user_id
CREATE TABLE t_id_mapping (
    device_id        VARCHAR(32) PRIMARY KEY,
    user_id          VARCHAR(32),
    first_seen       DATETIME,
    first_login_time DATETIME,
    last_active_time DATETIME,
    INDEX idx_user_id (user_id)
);
```

---

## 4. Redis 缓存策略

| 缓存键 | 数据结构 | TTL | 用途 |
|--------|---------|-----|------|
| `session:<token>` | String (JSON) | 30分钟 | 用户登录Session |
| `hot:restaurants:<city>` | Sorted Set | 5分钟 | 热门餐厅排行 |
| `hot:dishes:<city>` | Sorted Set | 5分钟 | 热门菜品排行 |
| `captcha:<phone>` | String | 5分钟 | 验证码 |
| `track:counter:<type>:<date>` | Sorted Set | 7天 | 实时事件计数 |

```bash
# 验证 Redis 缓存
docker exec db-course-redis redis-cli KEYS 'hot:*'
# 可能输出: hot:restaurants:上海, hot:dishes:上海
```

---

## 5. 埋点 SDK: dine-tracker.js

### 5.1 架构设计

```javascript
class DineTracker {
  constructor(options) {
    this.deviceId = this.getOrCreateDeviceId();    // 雪花算法ID
    this.userId = this.getUserId();                 // 从 JWT 读取
    this.batchSize = 10;                            // 批量上报
    this.flushInterval = 5000;                      // 5秒间隔
    this.eventQueue = [];
    this.initAutoTrack();
    this.startFlushTimer();
  }

  initAutoTrack() {
    // 1. 页面浏览: 拦截 pushState/popState
    this.patchHistory();
    // 2. 元素点击: 全局 click 监听
    this.trackClicks();
    // 3. 页面停留: visibilitychange + beforeunload
    this.trackDuration();
    // 4. 滚动深度: scroll + throttle
    this.trackScrollDepth();
  }

  // 手动调用
  track(eventType, data) { this.eventQueue.push({...}); }

  // 批量上报
  flush() {
    // POST /api/v1/track/batch 上传队列
  }
}
```

### 5.2 在 Vue 中的集成

```javascript
// src/main.js — 点餐平台入口
import { DineTracker } from './sdk/dine-tracker';

const tracker = new DineTracker({
  apiBase: '/api/v1',
  autoTrack: true,     // 自动跟踪 PV/Click/Scroll/Duration
});

app.provide('$tracker', tracker);
```

### 5.3 各页面埋点覆盖

| 页面路由 | 自动埋点事件 | 手动埋点事件 |
|---------|-------------|-------------|
| `/` 首页 | page_view, scroll | click (推荐卡片/菜系导航/Banner) |
| `/search?kw=...` 搜索 | page_view | click (筛选器) |
| `/restaurant/:id` 餐厅详情 | page_view, scroll | click (菜品tab, 优惠券) |
| `/order/confirm` 下单 | page_view | form_submit (提交订单) |
| `/order/:id` 订单详情 | page_view | — |
| `/login` 登录 | page_view | form_submit (登录/注册) |
| `/profile` 个人中心 | page_view | — |

---

## 6. 前端页面路由

```
/                              首页 (推荐餐厅)
  ├── 搜索框
  ├── 热门餐厅推荐卡片
  ├── 菜系分类导航
  └── 广告Banner位 (由系统B返回)
       ↓
/search?kw=火锅&city=上海      搜索结果
  └── 筛选器 (菜系/价格/评分)
       ↓
/restaurant/:id               餐厅详情
  ├── 餐厅信息
  ├── 菜品列表 (按分类)
  └── 菜品详情弹窗
       ↓
/order/confirm                订单确认 (加购/减购/提交)
       ↓
/order/:id                    订单详情

/login                        登录/注册
/profile                      个人中心
/profile/orders               订单历史
```

---

## 7. 订单完整流程

```
1. 用户浏览首页
   → dine-tracker.js 自动触发 page_view
   → 记录用户入口来源 (search/recommend/direct)

2. 用户搜索/浏览餐厅
   → 触发 search / click 事件
   → 记录搜索关键词、浏览时长

3. 进入餐厅详情 → 查看菜单
   → 触发 page_view, scroll, click_tab
   → 记录浏览的菜品ID、停留时长

4. 添加菜品到购物车
   → 前端 Vuex/Pinia 状态管理
   → 触发 click (加购按钮)

5. 提交订单
   → POST /api/v1/orders
   → SpringBoot 校验 → 写 MySQL → 返回 order_id
   → 埋点SDK追踪 form_submit → POST /api/v1/track/event
   → event_type: "order", extra_data: {order_id, amount}

6. 查看订单历史
   → GET /api/v1/orders/user/current
   → 可再次下单 (reorder)
```

---

## 8. 验证点餐平台正常运行

```bash
# 1. 检查 API 是否返回数据
curl -s "http://localhost:8080/api/v1/restaurants?page=1&size=5" | python3 -m json.tool

# 2. 检查 MySQL 是否有表 (点餐平台库名为 db_course_dining)
mysql -h127.0.0.1 -uroot -proot -e "USE db_course_dining; SHOW TABLES;"

# 3. 访问前端
open http://localhost:5173

# 4. 发送测试埋点
curl -X POST "http://localhost:8080/api/v1/track/event" \
  -H "Content-Type: application/json" \
  -d '{"device_id":"d_test001","event_type":"page_view","page_url":"/test","event_time":"2026-06-05T12:00:00.000Z"}'

# 5. 查看埋点日志 (Flume 即将采集)
tail -f /var/log/db-course/track/events.log
```

---

## 下一步

理解了点餐平台后，进入 [教程 8: 埋点数据流](08-track-flow.md) 了解数据如何从浏览器流向大数据管道。
