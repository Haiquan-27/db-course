# 前端如何控制数据库后端（点餐 + 广告平台 UI）

> 本系统支持"同一份业务、多套存储后端实现"（HBase/MySQL、Neo4j/MySQL-CTE、Mongo/MySQL-JSON、有/无 Redis 缓存）。后端选哪个实现**不在 nginx 分流，全在应用层**——由请求 header 决定。本文讲清**前端有哪几个入口、各管什么、同学该怎么用**。机制（header 优先级、`POST /admin/storage-default`）见 [连接串 §4](../deployment/connection-strings.md#4-backend-switch)。

---

## 0. 一张表先看懂（四个入口）

| 入口 | 在哪 | 改的是什么 | 影响谁 | 是否需要学生 ID |
|------|------|-----------|--------|----------------|
| **① 选择本次后端**（前置守卫） | 点餐前端，进主界面前弹框 | 本次会话的 4 维后端**具体值** | 仅你本次点餐的所有请求（注入 header） | ❌ 不带（公共演示） |
| **② 默认后端**（顶栏） | 点餐前端顶栏齿轮 | **公共默认**（无 header 流量的兜底） | 数据生成器/压测等**不带 header** 的流量 | ❌ 不带 |
| **③ 数据库后端对比**（顶栏） | 广告平台顶栏 | **该学生的默认** | 该学生（`X-Student-Id`）的压测流量 | ✅ 必须先填"我的ID" |
| **④ 压测控制**（页面） | 广告平台 → 压测控制 | 启停生成器、指定压谁 | 生成器产流归属的学生 | ⬜ 可留空（→ 老师表） |

一句话区分：**①** 是"我这次点餐亲手体验哪个后端"；**②③④** 是"默认/压测流量被引到哪个后端"。

---

## 1. 点餐前端：进入前的「选择本次后端」框（前置守卫）

![点餐前端前置守卫：选择本次后端](../img/dining-guard-select-backend.png)

**这是什么**：每次打开点餐前端、进入主界面之前，强制弹出的选择框。4 个维度各选一个实现：

| 维度 | 快 ⚡ | 慢 🐢 |
|------|------|------|
| 点餐缓存 | 有 Redis（cache-aside） | 纯 MySQL（无缓存） |
| 人群包/推荐 | HBase（宽表扫描） | MySQL（分页） |
| 图扩展 | Neo4j（图遍历） | MySQL-CTE（递归 SQL） |
| 广告创意 | Mongo（文档） | MySQL-JSON |

**用途（给同学）**：

- 这是**功能 A · 人工体验对比**的入口。你选 nocached + mysql，再去点餐，就能**亲手感受到**没缓存、走关系库的延迟；选 cached + hbase 再来一遍，对比"同一套操作、不同数据库"的真实差异。
- 选择一旦确认，本次会话**所有请求**都会被 axios 注入对应的 4 个 header（`X-Dining-Cache` / `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`），后端按这些**具体值**选实现。
- **每次进入都要重新确认**，不可跳过（路由守卫 `router.beforeEach`：未确认就重定向回此页）；默认勾选你上一次的选择。
- 点餐前端是**公共演示路径，不带 `X-Student-Id`**——所以它永远落在公共/老师的库上，不污染任何学生的数据。详见 §6。

> 选完点"确认进入主界面"，`session` 写进 `localStorage`（key `dine:storage-session`），后续请求自动带 header。

---

## 2. 点餐前端顶栏：「默认后端」（控制数据生成器等无 header 流量）

![点餐前端顶栏：默认后端（控制无 header 流量）](../img/dining-topbar-default-backend.png)

**这是什么**：点餐前端顶栏的齿轮按钮"默认后端"，点开是一个 4 维下拉框。改它调 `POST /admin/storage-default`，写的是**公共默认**（Redis key `storage:default:{dim}`，不带学生 ID）。

**用途（给同学）**：

- 它控制**所有不带 header 的流量被引到哪个后端**。最典型的就是**数据生成器**：生成器产流时**不带任何数据库 header**（只可能带 `X-Student-Id`，见 §4），所以它落到哪套实现，完全由这个公共默认决定。
- 面板里写得明白：**"改这里只影响不带 header 的默认流量（如压测），不影响你本次会话"**。你本次点餐体验仍由 §1 的会话 header 决定（具体值 header 优先级最高）。
- 想"让生成器/压测打 HBase"，就来这里把公共默认改成 HBase；想"打 MySQL"，就改成 MySQL。**实时生效，无需 reload**。

> 与 §1 的区别：§1 是"我本次请求带什么具体值 header"（会话级、覆盖一切默认）；§2 是"没人带 header 时兜底走哪个"（集群公共默认）。

---

## 3. 广告平台顶栏：「数据库后端对比」（控制压测落到哪个后端）

![广告平台顶栏：数据库后端对比（按学生）](../img/crowd-topbar-db-backend-tabs.png)

**这是什么**：广告平台（crowd-frontend）顶栏的"数据库后端对比"切换器。3 个 tab（人群包查询 / 图扩展 / 广告创意），每组快⚡/慢🐢两个实现。点某一侧，调 `POST /admin/storage-default` 写**该学生**的默认（Redis key `storage:default:{studentId}:{dim}`，带 `X-Student-Id`）。

> **为什么是 3 个 tab 而不是 4 个？** 比点餐前端（§1/§2 的 4 维）少了「点餐缓存」那一维——它只服务点餐前端（控制点餐查询是否走 Redis），广告平台只做人群包 / 图扩展 / 广告创意三类读接口，根本不碰点餐缓存。

**用途（给同学）**：

- 这是**功能 B · 压测对比**的"瞄准器"。配合顶栏的**"我的ID"**输入框（填你的学号如 `t01`）一起用：先填 ID，再在这里选维度+实现，就把**你这个学生的默认后端**设好了。
- 之后从「压测控制」页（§4）启动生成器、选你这个学生，生成器产的流会带 `X-Student-Id: t01`，crowd-api 据此查 `storage:default:t01:crowd` → 路由到你刚选的实现 → **压垮它**。
- 没有 `X-Student-Id` 这一栏就只是空摆设：切换器要求**先填学生 ID**，否则提示"请先在顶栏输入你的学生 ID"。因为它写的是"按学生"默认，没学生就没意义。

> 与 §2 的区别：§2 改**公共默认**（无学生 ID，兜底所有人）；§3 改**按学生默认**（某学生专属，精确控制压测目标）。

---

## 4. 广告平台「压测控制」页：留空学生 ID = 压测老师的无前缀表

![压测控制页：留空学生 ID 压测老师的无前缀表](../img/crowd-benchmark-stress-empty-id.png)

**这是什么**：广告平台侧边栏 → **压测控制**（`/benchmark/stress`）。填"目标学生"+ 启动/停止，背后调数据生成器的 admin API（`POST /generator/start`）驱动产流。

**两种用法（给同学）**：

- **填学生 ID**（如 `t01`）：生成器带 `X-Student-Id: t01` 产流 → crowd-api 按你在 §3 顶栏设的默认路由 → 压垮该学生的对应实现。用于压测**你自己**的后端。
- **留空学生 ID**：生成器**不带 `X-Student-Id`** → crowd-api 走**公共默认**后端、dining-api 写**固定库**——也就是压测**老师的无前缀表**（不带 `<id>` 前缀的表，如 `crowd:crowd_packet`、`db_course_crowd` 等）。页面上会提示 `已启动压测 → 老师/公共表（无 <id> 前缀）`。

> 这条"留空即压老师表"的路径同样适用于点餐前端：点餐前端**从不带 `X-Student-Id`**（见 §6），所以它的所有流量天然落在老师的公共表上，不需要任何额外设置。

---

## 5. 三类「默认」的优先级（后端如何解析一个请求）

crowd-api 的 `StorageBenchmarkInterceptor` 对每个维度按下面顺序取值：

```
1. 显式 header（X-Crowd-Backend / X-Graph-Backend / X-Ad-Backend / X-Targeting-Backend）  ← §1 点餐前端注入的"具体值"
2. 按学生默认（带 X-Student-Id 时：storage:default:{sid}:{dim}）     ← §3 广告平台顶栏设的
3. 公共默认（storage:default:{dim}）                                 ← §2 点餐前端顶栏设的
4. 内置兜底（crowd=hbase, graph=neo4j, ad=mongo, dining=cached, targeting=polyglot）
```

> **`X-Targeting-Backend`**(定向投放策略):取 `polyglot`(HBase+Neo4j+Mongo) 或 `mysql`(全 MySQL),
> 决定 `TargetedAdService` 走哪套存储组合跑"查候选→成员判定→图扩展→计费"全链路。
> 详见 [定向广告投放与存储策略对比](targeted-ad.md)。这是把三个 NoSQL 库串成真实投放、
> 做存储策略对比的核心维度。

- **点餐前端的请求**：带具体值 header（第 1 级），直接按值走，不看默认。
- **压测请求（带学生 ID）**：无具体值 header + 有 `X-Student-Id` → 走第 2 级（按学生默认）。
- **压测请求（留空学生 ID）/ 数据生成器无 header 流量**：无具体值 header + 无 `X-Student-Id` → 走第 3 级（公共默认）→ 老师的无前缀表。

> 每个响应都回写 `X-Backend`（本次实际用的后端）和 `X-Latency-Ms`（本次延迟），方便你用 curl 或浏览器开发者网络面板核对"我到底打到了哪个后端"。

---

## 6. 点餐前端不带 student id（公共演示路径）

点餐前端的 axios 拦截器（`db-course-dining-frontend/src/api/request.js`）**只注入 4 个后端维度 header，从不注入 `X-Student-Id`**。dining-api 也不消费 `X-Student-Id`，业务数据落在其配置的**固定库**上。

含义：

- 点餐前端**任何时候都不需要学生 ID**就能用——它本来就是公共演示入口，所有点餐/埋点流量都落在老师的公共表，**不会污染任何学生的隔离数据**。
- 学生自己的隔离数据（`db_course_crowd_<id>` / `crowd:<id>_packet` / `track-raw-<id>` 等）是通过**广告平台顶栏填"我的ID"** + **Spark/Flink 作业带 `--student-id`** 来读写的，与点餐前端互不干扰。
- 想让点餐链路的推荐结果也打到某个特定后端？用 §1 的前置守卫选具体值即可，不需要学生 ID。

---

## 相关文档

- 后端切换机制（header 定义、`POST /admin/storage-default`、`X-Backend` 响应头）：[连接串 §4](../deployment/connection-strings.md#4-backend-switch)
- 全局 ID 机制（`<id>` 如何隔离库/表/topic/目录）：[连接串 §4.2](../deployment/connection-strings.md#4-backend-switch)
- 完整设计（功能 A 人工体验 / 功能 B 压测、header 与隔离模型）：[superpowers/specs/2026-06-27-dining-crowd-backend-switch-design.md](../superpowers/specs/2026-06-27-dining-crowd-backend-switch-design.md)
