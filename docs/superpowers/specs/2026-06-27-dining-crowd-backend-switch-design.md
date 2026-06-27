# dining / crowd 后端实现切换与压测设计

- 日期：2026-06-27
- 状态：待评审
- 作者：xmg333（brainstorming 产出）

## 1. 背景与目标

本仓库是教学型大数据实验系统，含两个独立子系统：

- **System A（dining / 点餐平台）**：产生行为事件日志。
- **System B（crowd / 人群包·广告平台）**：消费 System A 的日志，计算定向人群包。

核心教学目标是让学生**对比不同存储/计算中间件**的实际差异。crowd-api 已经具备多套 `@Profile` 实现的雏形（HBase/MySQL/Neo4j/Mongo），dining-api 目前是单实现。

本设计新增**两套相互独立、但共用底层切换基础设施**的功能：

- **功能 A — 人工体验对比**：学生在点餐前端（dining-frontend）选择"本次会话请求哪个后端实现"，亲手操作感受"错误/不同数据库实现带来的体验差异"（点餐流程有无 Redis、人群包 HBase vs MySQL 等）。
- **功能 B — 压测对比**：数据生成器产生模拟人流，压垮指定后端实现；由广告管理后端（crowd-frontend）的 benchmark 接口按学生控制。

## 2. 核心设计决策

以下决策已在 brainstorming 中逐一确认：

| 决策点 | 结论 |
|---|---|
| 路由决策层 | **统一应用层路由**。请求路由到哪个实现在后端代码内决策（读 header / 全局默认），nginx 退化为单一反代，不做 header 分流。 |
| dining-api 实现 | **单实例**，内含"Redis 缓存版 / 无缓存纯 MySQL 版"两套 impl，应用层分发。 |
| crowd-api 实现 | 从现有多实例 `@Profile` **改为单实例 + 多 impl 全装配 + 应用层分发**。撤掉 `crowd-api-backends.yaml` 多实例与 nginx `map` 分流。 |
| Header 维度模型 | 每个对比维度一个独立 header，外加一个 `X-Student-Id`。详见 §3。 |
| 隔离边界 | **dining 缓存维度公共**（不带 studentId，所有人共享）；**crowd / graph / ad 维度按学生隔离**（每人有独立默认）。两套默认并存。 |
| dining-frontend 前置守卫 | 每次进入主界面**强制选择/确认**本次会话的后端组合，不可跳过。 |
| 切换接口归属 | dining-api 管公共 dining 默认；crowd-api 管公共 + 按学生的 crowd/graph/ad 默认。 |
| 数据生成器 | 携带 `X-Student-Id`（**不是数据库 header**），做生产化改造并暴露 admin API，由 crowd-frontend benchmark 接口驱动。 |

## 3. Header 与隔离模型

### 3.1 Header 定义

| Header | 取值 | 含义 | 谁注入 |
|---|---|---|---|
| `X-Dining-Cache` | `cached` / `nocached` | 点餐流程是否走 Redis 缓存（**公共**，不带 studentId） | dining-frontend axios + dine-tracker |
| `X-Crowd-Backend` | `hbase` / `mysql` | 人群包 + 推荐的存储引擎（公共演示时用具体值） | dining-frontend（公共演示） |
| `X-Graph-Backend` | `neo4j` / `mysql-graph` | 图扩展存储引擎（公共演示） | dining-frontend |
| `X-Ad-Backend` | `mongo` / `mysql-json` | 广告创意存储引擎（公共演示） | dining-frontend |
| `X-Student-Id` | `<student-id>` | 标识学生，用于按学生隔离路由 crowd/graph/ad | crowd-frontend、数据生成器 |

> `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` 三者是"公共演示"路径用的**具体值** header；按学生压测路径**不带**这三个具体值 header，只带 `X-Student-Id`，由 crowd-api 按该学生的默认路由。

### 3.2 隔离边界

| 维度 | 公共默认（无 studentId） | 按学生默认 | 公共演示路径（dining-frontend） | 压测路径（crowd-frontend / 生成器） |
|---|---|---|---|---|
| dining 缓存 | `storage:default:dining` | — | `X-Dining-Cache`（具体值） | — |
| crowd | `storage:default:crowd` | `storage:default:{sid}:crowd` | `X-Crowd-Backend`（具体值） | `X-Student-Id` |
| graph | `storage:default:graph` | `storage:default:{sid}:graph` | `X-Graph-Backend`（具体值） | `X-Student-Id` |
| ad | `storage:default:ad` | `storage:default:{sid}:ad` | `X-Ad-Backend`（具体值） | `X-Student-Id` |

初始默认值：dining=`cached`、crowd=`hbase`、graph=`neo4j`、ad=`mongo`（各维度的"快/正确"实现）。

## 4. 整体架构与数据流

```
┌─ dining-frontend（公共点餐演示）─────────────────────────────┐
│ 前置守卫：选 dining缓存 + crowd + graph + ad（全公共，无 sid）   │
│ axios 注入：X-Dining-Cache / X-Crowd-Backend /                 │
│            X-Graph-Backend / X-Ad-Backend（具体值，无 sid）     │
│ 顶栏：改【公共默认】                                            │
└────────────────────────────────────────────────────────────────┘
   │ 公共 header（无 X-Student-Id）
   ▼
 nginx（单一反代，不分流）
   │
   ├─▶ dining-api（单实例）：读 X-Dining-Cache（缺失查公共默认）→ 缓存/无缓存 impl
   │      └─ 调推荐（crowd /api/rec）透传 X-Crowd-Backend（公共）
   ▼
 crowd-api（单实例 · 多 impl · 全装配）
   · 收到具体值 header（X-Crowd-Backend 等）→ 按值路由（公共演示，来自 dining）
   · 收到 X-Student-Id（无具体值）        → 按学生默认路由（压测）
   · 都无                                  → 公共默认

┌─ crowd-frontend（广告管理 + 按学生压测）──────────────────────┐
│ 切换器：改【按学生默认】（带 X-Student-Id）                      │
│ benchmark 接口：选学生 + 启停 → 调生成器 admin API              │
└────────────────────────────────────────────────────────────────┘
   │ admin API
   ▼
┌─ 数据生成器（生产化 + admin API）─────────────────────────────┐
│ 产流带 X-Student-Id（不是 db header）                           │
└────────────────────────────────────────────────────────────────┘
   │ X-Student-Id（无 db header）
   ▼
 crowd-api：读 X-Student-Id → 按学生默认路由人群包/推荐 → 压垮该学生实现
```

两个正交维度的归属：
- `X-Dining-Cache` 只在 dining-api 消费；dining-api 不消费任何 crowd header，只透传。
- crowd/graph/ad 三个维度的具体值 header 与 `X-Student-Id` 都在 crowd-api 消费。

## 5. 组件设计

### 5.1 dining-api

**目标**：单实例，点餐读路径提供"有/无 Redis 缓存"两种实现，按 `X-Dining-Cache`（公共默认兜底）分发；调 crowd 推荐时透传 crowd header。

对比接口范围（聚焦读密集的点餐浏览主路径，写路径不对比）：

| Service | 接口 | 缓存版策略 |
|---|---|---|
| `MenuService` | 菜单分类/菜品列表/详情 | cache-aside（Redis 存序列化结果，miss 回源 MySQL） |
| `RestaurantService` | 餐厅列表/详情/搜索/建议 | 同上 |
| `HomePageService` | 首页 ads/hot-keywords/cuisines 聚合 | 整个聚合结果缓存 |
| `HeatmapService`（可选） | 热点图 | 已用 Redis，纳入对比 |

不纳入对比：`OrderService`/`TrackService`（写）、`UserService`（token 鉴权缓存）。

实现要点：

1. 每个对比 service 拆两套 impl，全部装配、运行时分发：
   - `service/impl/cache/XxxCacheImpl` —— `@StorageBackend("cached")`，走 Redis。
   - `service/impl/scan/XxxScanImpl` —— `@StorageBackend("nocached")`，纯 MySQL。
   - `service/impl/XxxServiceRouter` —— 注入 `Map<String, XxxService>`，按当前后端值选。
2. `@StorageBackend` 自定义注解（与 crowd 共用同一套分发范式，取值集合不同）。
3. `StorageContext`（common 模块 ThreadLocal）扩展：持有当前请求的 diningCache 值。
4. `StorageContextInterceptor` 改造：现状硬编码 `setBackend("mysql")`，改为读 `X-Dining-Cache` header，缺失查 Redis `storage:default:dining`，写入 ThreadLocal。
5. 透传 crowd header：给 `restTemplate`（当前用于调 crowd `/api/rec/{userId}`，见 `RestaurantServiceImpl.java:144-155`）配 `ClientHttpRequestInterceptor`，从请求上下文取 `X-Crowd-Backend`/`X-Graph-Backend`/`X-Ad-Backend` 原样透传给 crowd-api。**dining-api 不读、不消费**这些 crowd header，仅透传。

### 5.2 crowd-api

**目标**：从"每实例一种 @Profile"重构成"单实例装配全部 impl，运行时按 header / 学生默认分发"。

现状：4 个 service 各 2 套 impl，按 `service/{hbase,mysql,neo4j,mongo}` 分包，`@Profile` + `@Primary` + `@ConditionalOnProperty` Config 类，配合 4 实例部署 + nginx map 分流。

改造：

| 项 | 现状 | 改成 |
|---|---|---|
| impl 注解 | `@Profile("hbase")` 等 | `@StorageBackend("hbase")` 等，**全部装配** |
| Config 类 | `MongoConfig`/`Neo4jConfig`/`HBaseConfig` 用 `@ConditionalOnProperty` 按开关连一个存储 | 去掉条件，**单实例同时连 HBase + MySQL + Neo4j + Mongo** |
| service 选择 | `@Profile` 启动固定 | 每个 service 加 **Router**（Map 注入，按当前值选） |
| backend 来源 | `StorageBenchmarkInterceptor` 读 `Environment.getActiveProfiles()` | 读请求 header / 学生默认 |
| 配置文件 | 8 个 `application-{storage}.yml` | 合并为单实例连接配置（连所有存储） |

涉及的 service 与 Router：

| Router | 取值集合 | 默认 |
|---|---|---|
| `CrowdQueryRouter`（人群包） | `hbase` / `mysql` | hbase |
| `RecQueryRouter`（推荐，**dining 透传落点**） | `hbase` / `mysql` | hbase |
| `GraphQueryRouter`（图扩展） | `neo4j` / `mysql-graph` | neo4j |
| `AdCreativeRouter`（广告创意） | `mongo` / `mysql-json` | mongo |

`StorageBenchmarkInterceptor` 保留（benchmark 标签 + `X-Backend` 响应头仍有教学价值），backend 来源改为 header / 学生默认。

### 5.3 dining-frontend

**目标**：公共点餐演示入口。前置守卫 + 顶栏 + header 注入。

1. **新增 store** `stores/storageConfig.js`：
   - `session = { dining, crowd, graph, ad }` —— 前置守卫设的本次会话值，axios 注入它。
   - `defaults = { dining, crowd, graph, ad }` —— 从 `GET /admin/storage-default` 拉的公共默认，顶栏显示/改它。
2. **前置守卫**（新增 `/select-backend` 路由 + 全局守卫）：进入主界面前的全屏选择页，4 个独立选择器（dining 缓存 + crowd + graph + ad）。`router.beforeEach`：session 未确认则重定向到 `/select-backend`。默认勾选上次选择（localStorage）或拉取的公共默认；"确认进入"写 session + 放行；**每次进入强制，不可跳过**。
3. **顶栏切换器**：从 crowd-frontend `DbBackendTabs.vue` 重构搬来（原"单值 + activeGroup"→ 4 个独立开关），挂顶栏。显示 `defaults`（公共默认），改值调 dining-api（dining 维度）/ crowd-api（crowd/graph/ad 维度）的切换接口。明确标注"控制不带 header 的默认流量（功能 B 压测），不影响本次会话"。
4. **axios 拦截器**：注入 4 个 header（从 `session` 读）+ 原有 Authorization。**不注入 `X-Student-Id`**（点餐公共）。
5. **dine-tracker SDK 改造**：现状 `sdk/dine-tracker.js` 用原生 `fetch`（`:108` 设备 ID、`:300` batch 上报）、绕过 axios、header 硬编码只有 Content-Type。改为 fetch 前从 `storageConfig.session` 读 4 个值塞进 headers，否则埋点流量带不上 header 会走默认而非用户选择。

### 5.4 crowd-frontend

**目标**：广告管理后台（CRUD）+ 按学生压测控制。

1. **保留切换器**，改为**按学生**操作 —— 先选学生 id，再改该学生 crowd/graph/ad 默认（带 `X-Student-Id`）。
2. **新增 benchmark 接口/页面**：选择学生 + 启停压测，通过调用数据生成器的 admin API 驱动。
3. `stores/dbBackend.js` 调整为按学生模型（每学生一组默认），axios 注入 `X-Student-Id`。
4. 学生 id 来源：让学生在 crowd-frontend 设置项输入/选择自己的 student id，存 store。

### 5.5 数据生成器（scripts/data-generator）

**目标**：生产化，按学生压测。

1. **携带 `X-Student-Id` header**（不是数据库选择 header）：所有产流请求带当前被压测学生的 id。
2. **生产化改造 + admin API**：暴露管理接口供 crowd-frontend benchmark 调用，至少包括：
   - 启动/停止压测
   - 指定压测目标学生 id（`X-Student-Id`）
   - 状态查询（QPS、并发、错误率）
3. 后端按 `X-Student-Id` 路由：crowd-api 收到生成器请求（无 db 具体 header、有 `X-Student-Id`）→ 查 `storage:default:{sid}:crowd/graph/ad` → 路由到该学生的实现 → 压垮它。

### 5.6 nginx

**目标**：简化为单一反代。

1. 撤掉 `deploy/k8s/nginx-strategy/strategy-nginx-deploy.yaml` 里 `map $http_x_db_backend` 及对应 crowd 多 upstream（回归单一 `proxy_pass crowd-api-svc`）。
2. dining 相关 server 块保持单一 `proxy_pass dining-api-svc`。
3. dining-frontend 的 `nginx.conf` 保持单一 `/api/` 反代。
4. 不引入 lua / 动态 upstream（路由在应用层）。

## 6. 切换接口与全局默认状态

默认状态全部存 Redis（dining/crowd 都已连 Redis，共享）。

### 6.1 切换接口

```
dining-api:
  GET  /admin/storage-default            → { dining }
  POST /admin/storage-default { dining } → 写 storage:default:dining（公共）

crowd-api:
  GET  /admin/storage-default            → 按 X-Student-Id 返回该学生 { crowd, graph, ad }，无 sid 返回公共
  POST /admin/storage-default { crowd?, graph?, ad? }
       带 X-Student-Id  → 写 storage:default:{sid}:{dim}（按学生）
       不带 X-Student-Id → 写 storage:default:{dim}（公共）
```

管理接口，加简单 token 或限集群内访问（教学场景不必复杂鉴权）。

### 6.2 默认回退链路（"不带 header 流量被控制"的落点）

```
请求进来
  │
  ▼
StorageContextInterceptor.preHandle:
  // dining-api 侧
  diningCache = header[X-Dining-Cache] ?: redis.get("storage:default:dining")
  // crowd-api 侧
  sid = header[X-Student-Id]
  crowdBackend = header[X-Crowd-Backend] ?: redis.get(sid ? "storage:default:{sid}:crowd" : "storage:default:crowd")
  graphBackend = header[X-Graph-Backend] ?: redis.get(sid ? "storage:default:{sid}:graph" : "storage:default:graph")
  adBackend    = header[X-Ad-Backend]    ?: redis.get(sid ? "storage:default:{sid}:ad"    : "storage:default:ad")
  → 存入 StorageContext
  │
  ▼
Router 读 StorageContext 自己那维 → 选 impl
```

- dining-frontend 请求（带具体值 header，无 sid）→ 按具体值走。
- 生成器请求（带 `X-Student-Id`，无 db header）→ 按学生默认走。
- 顶栏调切换接口改默认 → 下一次请求即生效，**实时、无 reload、无 lua**。

## 7. Router 路由逻辑（详细）

每个 Router 统一逻辑：按优先级取当前维度值，选对应 impl，找不到回落默认。

```
维度值优先级：
  1. 请求具体值 header（X-Dining-Cache / X-Crowd-Backend / ...）—— 公共演示路径
  2. 学生默认（storage:default:{sid}:{dim}）—— 压测路径（有 sid 时）
  3. 公共默认（storage:default:{dim}）—— 兜底
```

dining-api 各 Router 只用 dining 维度；crowd-api 各 Router 用 crowd/graph/ad 维度 + sid。

## 8. 部署影响

- 撤 `deploy/k8s/app/crowd-api-backends.yaml`（4 实例）。
- 撤 nginx-strategy 的 `map $http_x_db_backend`（回归单一 `proxy_pass`）。
- Helm `crowd-api` 单实例，连所有存储（HBase + MySQL + Neo4j + Mongo），资源占用上升，但是应用层路由的必然代价。
- Helm `dining-api` 单实例（不变）。
- 数据生成器新增 admin API 的 Service/Deployment 暴露。

## 9. 关键约束（不可违反）

1. **生成器携带 `X-Student-Id`，不携带任何数据库选择 header**。生成器只标识"压谁"，具体走哪个实现由后端按该学生默认决定。
2. **dining 维度公共**：`X-Dining-Cache` 不带 studentId，所有学生共享一个公共缓存策略。
3. **crowd / graph / ad 两套默认并存**：公共默认（点餐演示）+ 按学生默认（压测）。
4. **dining-api 只透传 crowd header，不消费**；crowd header 的消费方只有 crowd-api。
5. **路由决策只在应用层**：nginx 不做 header 分流，不引入 lua。

## 10. 测试策略

- **dining-api**：单元测试覆盖 CacheImpl / ScanImpl 两条路径；Router 按 `X-Dining-Cache` 不同值选对 impl；header 缺失时正确回落公共默认。
- **crowd-api**：每个 Router 覆盖"具体值优先 / 学生默认 / 公共默认"三种取值路径；切换接口写对 key（公共 vs 按学生）。
- **切换接口**：带/不带 `X-Student-Id` 分别写公共/按学生 key；GET 返回正确。
- **dining-frontend**：前置守卫未确认时重定向、确认后放行；axios 注入 4 个 header；dine-tracker fetch 带 header。
- **数据生成器**：admin API 启停 + 指定学生；产流请求带 `X-Student-Id`。
- **端到端**：功能 A —— 守卫切 nocached + mysql → 点餐感受到延迟、推荐走 mysql；功能 B —— crowd-frontend benchmark 选学生 + 改 crowd 默认为 mysql + 启动生成器 → 压测流量打到该学生 crowd mysql 实现。

## 11. 改动清单总览

| 组件 | 改动 |
|---|---|
| db-course-dining | 拆 Menu/Restaurant/HomePage(Heatmap) 为 cache/scan 双 impl + Router；`@StorageBackend` 注解；`StorageContextInterceptor` 读 header/公共默认；restTemplate 透传 crowd header；`/admin/storage-default` 接口 |
| db-course-crowd | `@Profile`→`@StorageBackend` 全装配；Config 类去条件连所有存储；每个 service 加 Router；`StorageBenchmarkInterceptor` 改读 header/学生默认；切换接口（公共+按学生）；读 `X-Student-Id` |
| db-course-common | `StorageContext` 扩展（持 diningCache + crowdBackend 等）；`@StorageBackend` 注解定义 |
| dining-frontend | 前置守卫页 + 路由守卫；`stores/storageConfig.js`；顶栏 4 开关切换器；axios 注入 4 header；dine-tracker fetch 改造 |
| crowd-frontend | 切换器改按学生模型 + 选学生；新增 benchmark 接口/页面；axios 注入 `X-Student-Id` |
| scripts/data-generator | 带 `X-Student-Id`；生产化 + admin API（启停/选学生/状态） |
| deploy | 撤 crowd-api-backends.yaml；撤 nginx-strategy map；Helm crowd-api 单实例连所有存储；生成器 admin API 暴露 |

## 12. 实现备注

- graph / ad 维度按学生隔离（与 crowd 一致）。
- crowd-frontend 学生 id 取"设置项输入"方式（实现时也可改为登录绑定，不影响整体架构）。
- dining-frontend 守卫里的 graph/ad 选择：点餐链路本身不触发 graph/ad 接口（dining-api 不调用），其值仅存公共默认，供 crowd 侧公共演示使用；守卫保持 4 维 UI 完整。
