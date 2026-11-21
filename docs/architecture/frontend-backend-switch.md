# 前端如何控制数据库后端

同一份业务在系统里有多套存储后端实现：HBase/MySQL、Neo4j/MySQL-CTE、Mongo/MySQL-JSON、有/无 Redis 缓存。后端选哪个实现不在 nginx 分流，全在应用层，由请求 header 决定。

本文讲前端有哪几个入口、各管什么、怎么用。机制（header 优先级、`POST /api/v1/admin/storage-default` / `POST /api/admin/storage-default`）见 [连接串 §4](../deployment/connection-strings.md#4-backend-switch)。

---

## 0. 四个入口

| 入口 | 在哪 | 改的是什么 | 影响谁 | 是否需要学生 ID |
|------|------|-----------|--------|----------------|
| ① 选择本次后端（前置守卫） | 点餐前端，进主界面前弹框 | 本次会话的 4 维后端具体值 | 仅你本次点餐的所有请求（注入 header） | 可选（填了“我的ID”就带） |
| ② 默认后端（顶栏） | 点餐前端顶栏齿轮 | 公共默认（无 header 流量的兜底） | 数据生成器/压测等不带 header 的流量 | 不带 |
| ③ 数据库后端对比（顶栏） | 广告平台顶栏 | 该学生的默认 | 该学生（`X-Student-Id`）的压测流量 | 必须先填"我的ID" |
| ④ 压测控制（页面） | 广告平台 → 压测控制 | 启停生成器、指定压谁 | 生成器产流归属的学生 | 可留空（→ 老师表） |

① 是"我这次点餐亲手体验哪个后端"；②③④ 是"默认/压测流量被引到哪个后端"。

---

## 1. 点餐前端：进入前的「选择本次后端」框（前置守卫）

![点餐前端前置守卫：选择本次后端](../img/dining-guard-select-backend.png)

每次打开点餐前端、进入主界面之前弹出的选择框。4 个维度各选一个实现：

| 维度 | 快 ⚡ | 慢 🐢 |
|------|------|------|
| 点餐缓存 | 有 Redis（cache-aside） | 纯 MySQL（无缓存） |
| 人群包/推荐 | HBase（宽表扫描） | MySQL（分页） |
| 图扩展 | Neo4j（图遍历） | MySQL-CTE（递归 SQL） |
| 广告创意 | Mongo（文档） | MySQL-JSON |

用途：

- 功能 A · 人工体验对比的入口。选 nocached + mysql 去点餐，亲手感受没缓存、走关系库的延迟；选 cached + hbase 再来一遍，对比同一套操作在不同数据库上的差异。
- 选择确认后，本次会话所有请求都会被 axios 注入对应的 4 个 header（`X-Dining-Cache` / `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`），后端按这些具体值选实现。
- 每次进入都要重新确认，不可跳过（路由守卫 `router.beforeEach`：未确认就重定向回此页）。默认勾选上一次的选择。
- 点餐前端**不是**永远不带 `X-Student-Id`：顶栏填了“我的ID”后，axios 拦截器会把 `X-Student-Id` 一起注入。dining-api 不用它切自己的库（业务数据仍落共享 `db_course_dining`），但会把它透传给 crowd-api，用于按学生默认后端/日志归属。详见 §6。

选完点"确认进入主界面"，session 写进 `localStorage`（key `dine:storage-session`），后续请求自动带 header。

---

## 2. 点餐前端顶栏：「默认后端」（控制数据生成器等无 header 流量）

![点餐前端顶栏：默认后端（控制无 header 流量）](../img/dining-topbar-default-backend.png)

点餐前端顶栏的齿轮按钮"默认后端"，点开是一个 4 维下拉框。改它调 `POST /api/v1/admin/storage-default`（dining-api），写的是公共默认（Redis key `storage:default:{dim}`，不带学生 ID）。

用途：

- 控制所有不带 header 的流量被引到哪个后端。最典型的是数据生成器：生成器产流时不带任何数据库 header（只可能带 `X-Student-Id`，见 §4），所以它落到哪套实现，完全由这个公共默认决定。
- 面板里写明：改这里只影响不带 header 的默认流量（如压测），不影响本次会话。本次点餐体验仍由 §1 的会话 header 决定（具体值 header 优先级最高）。
- 想让生成器/压测打 HBase，来这里把公共默认改成 HBase；想打 MySQL，改成 MySQL。实时生效，无需 reload。

§1 是"我本次请求带什么具体值 header"（会话级、覆盖一切默认）；§2 是"没人带 header 时兜底走哪个"（集群公共默认）。

---

## 3. 广告平台顶栏：「数据库后端对比」（控制压测落到哪个后端）

![广告平台顶栏：数据库后端对比（按学生）](../img/crowd-topbar-db-backend-tabs.png)

广告平台（crowd-frontend）顶栏的"数据库后端对比"切换器。3 个 tab（人群包查询 / 图扩展 / 广告创意），每组快⚡/慢🐢两个实现。点某一侧，调 `POST /api/admin/storage-default`（crowd-api）写该学生的默认（Redis key `storage:default:{studentId}:{dim}`，带 `X-Student-Id`）。

为什么是 3 个 tab 而不是 4 个？广告平台只做人群包 / 图扩展 / 广告创意三类读接口，不碰点餐缓存（那一维只服务点餐前端，控制点餐查询是否走 Redis）。

用法：

- 功能 B · 压测对比的"瞄准器"。配合顶栏的"我的ID"输入框（填你的学号如 `student01`）一起用：先填 ID，再在这里选维度+实现，就把你这个学生的默认后端设好了。
- 之后从「压测控制」页（§4）启动生成器、选你这个学生，生成器产的流会带 `X-Student-Id: student01`，crowd-api 据此查 `storage:default:student01:crowd` → 路由到你刚选的实现 → 压垮它。
- 切换器要求先填学生 ID，否则提示"请先在顶栏输入你的学生 ID"。它写的是按学生默认，没学生就没意义。

§2 改公共默认（无学生 ID，兜底所有人）；§3 改按学生默认（某学生专属，精确控制压测目标）。

---

## 4. 广告平台「压测控制」页：留空学生 ID = 压测老师的无前缀表

![压测控制页：留空学生 ID 压测老师的无前缀表](../img/crowd-benchmark-stress-empty-id.png)

广告平台侧边栏 → 压测控制（`/benchmark/stress`）。填"目标学生" + 启动/停止，背后调数据生成器的 admin API（`POST /generator/start`）驱动产流。

两种用法：

- **填学生 ID**（如 `student01`）：生成器带 `X-Student-Id: student01` 产流 → crowd-api 按你在 §3 顶栏设的默认路由 → 压垮该学生的对应实现。用于压测你自己的后端。
- **留空学生 ID**：生成器不带 `X-Student-Id` → crowd-api 走公共默认后端、dining-api 写固定库 → 压测老师的无前缀表（不带 `<id>` 前缀的表，如 `default:crowd_packet`、`db_course_crowd` 等）。页面会提示 `已启动压测 → 老师/公共表（无 <id> 前缀）`。

这条"留空即压老师表"的路径同样适用于点餐前端：点餐前端不填“我的ID”时不会带 `X-Student-Id`（见 §6），流量落在公共默认/老师表；填了 ID 就会带 header，按学生默认路由。

---

## 5. 三类「默认」的优先级

crowd-api 的 `StorageBenchmarkInterceptor` 对每个维度按下面顺序取值：

```
1. 显式 header（X-Crowd-Backend / X-Graph-Backend / X-Ad-Backend / X-Targeting-Backend）  ← §1 点餐前端注入的"具体值"
2. 按学生默认（带 X-Student-Id 时：storage:default:{sid}:{dim}）     ← §3 广告平台顶栏设的
3. 公共默认（storage:default:{dim}）                                 ← §2 点餐前端顶栏设的
4. 内置兜底（crowd=hbase, graph=neo4j, ad=mongo, dining=cached, targeting=polyglot）
```

`X-Targeting-Backend`（定向投放策略）取 `polyglot`（HBase+Neo4j+Mongo）或 `mysql`（全 MySQL），决定 `TargetedAdService` 走哪套存储组合跑"查候选→成员判定→图扩展→计费"全链路。详见 [定向广告投放与存储策略对比](targeted-ad.md)。

- 点餐前端的请求：带具体值 header（第 1 级），直接按值走，不看默认。
- 压测请求（带学生 ID）：无具体值 header + 有 `X-Student-Id` → 走第 2 级（按学生默认）。
- 压测请求（留空学生 ID）/ 数据生成器无 header 流量：无具体值 header + 无 `X-Student-Id` → 走第 3 级（公共默认）→ 老师的无前缀表。

每个响应都回写 `X-Backend`（本次实际用的后端）和 `X-Latency-Ms`（本次延迟），用 curl 或浏览器开发者网络面板就能核对到底打到了哪个后端。

---

## 6. 点餐前端的 student id（可选，不是“永远不带”）

点餐前端的 axios 拦截器（`db-course-dining-frontend/src/api/request.js`）会注入 4 个后端维度 header；**如果顶栏“我的ID”已填**（`useStudentIdStore().id` 非空），还会注入 `X-Student-Id`。留空则不带。

但要注意 dining-api 对 `X-Student-Id` 的消费范围：

- 它**不会**用这个 ID 去切自己的业务库；点餐/埋点数据仍然写共享 `db_course_dining`。
- 它会把 `X-Student-Id` 透传给 crowd-api（`CrowdHeaderPropagator`），用于按学生默认后端（`storage:default:{id}:{dim}`）和日志归属。
- 也就是说：填 ID 主要影响“推荐/广告/人群包”这些 crowd-api 调用走哪个后端，不改变点餐业务数据的落库位置。

含义：

- 不填 ID：点餐前端是公共演示路径，所有点餐/埋点流量落在共享表/老师默认后端，不污染任何学生的隔离数据。
- 填了 ID：点餐请求会带 `X-Student-Id`，crowd-api 侧按该学生的默认后端路由；但 dining-api 的业务数据仍是共享 `db_course_dining`。
- 学生自己的隔离数据（`db_course_crowd_<id>` / `default:<id>_packet` / HDFS `/db-course/<id>/` 等）主要由广告平台“我的ID” + Spark/Flink 作业带 `--student-id` 读写；Kafka 的 `track-raw` / `track-clean` 是共享 topic，不是按学生隔离。
- 想让点餐链路的推荐结果打到某个特定后端，用 §1 的前置守卫选具体值即可，不依赖学生 ID。

---

## 相关文档

- 后端切换机制（header 定义、`POST /api/v1/admin/storage-default` / `POST /api/admin/storage-default`、`X-Backend` 响应头）：[连接串 §4](../deployment/connection-strings.md#4-backend-switch)
- 全局 ID 机制（`<id>` 如何隔离库/表/topic/目录）：[连接串 §4.2](../deployment/connection-strings.md#4-backend-switch)
- 完整设计（功能 A 人工体验 / 功能 B 压测、header 与隔离模型）：[superpowers/specs/2026-06-27-dining-crowd-backend-switch-design.md](../superpowers/specs/2026-06-27-dining-crowd-backend-switch-design.md)
