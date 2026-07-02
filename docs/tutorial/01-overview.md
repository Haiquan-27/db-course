# 实验 1 · 系统全貌与环境上手

> **第一个实验——5 分钟上手**：看懂整条大数据管道在做什么、找到自己按 ID 隔离的数据、在 DolphinScheduler 里跑通一个作业。本实验**无代码任务**，只做"观察 + 验证"。

---

## 1. 实验目标

完成本实验后，你将：

1. 用 **一段话 + 一张管道地图** 理解整个平台在做什么。
2. 知道自己的环境**已就绪**，数据按 `<id>` 隔离在哪几个存储里。
3. 明白**学生只做两件事**：按 I/O spec 写管道 job + 切换 header 观察不同 DB 后端性能。
4. 学会在 **DolphinScheduler 里找到并运行**一个 workflow，并用 **curl + `X-Student-Id`** 查到"我的数据"。

### 你将观察到什么

- 管道地图里数据如何从埋点一路流到人群包/推荐/广告。
- 在 DolphinScheduler 运行 workflow 后，自己的 MySQL/HBase 里冒出数据。
- 同一条 `curl /api/crowd/list`，带不同的 `X-Crowd-Backend` header，由 **crowd-api 单实例 + `StorageBenchmarkInterceptor`** 选用不同后端，响应头 `X-Backend` / `X-Latency-Ms` 直接给出本次后端与延迟。

---

## 2. 背景与管道地图

**一段话**：点餐平台（系统 A）产生用户行为埋点 → Kafka → Flink 实时清洗 → Spark 批处理（ODS → DWD → DWS → ADS）→ 图/推荐 → 写入多种 DB 后端 → 广告平台（系统 B）的 crowd-api 按请求 header 选用不同后端查询人群包做精准投放。完整架构与每段代码出处见 [架构 · 数据流全景](../architecture/data-flow.md)，下面只给出与本系列相关的最小示意：

```mermaid
flowchart LR
    A["数据生成<br/>data-generator"] --> B["dining-api<br/>写 events.log"]
    B --> C["Flume sidecar<br/>→ Kafka track-raw-⟨id⟩"]
    C --> D["Flink ETL<br/>streaming ETL"]
    D --> E["Spark ODS<br/>原始落地"]
    E --> F["Spark DWD<br/>明细层"]
    F --> G["Spark DWS<br/>汇总层"]
    G --> H["Spark ADS<br/>人群包/标签"]
    H --> I["图/推荐<br/>Neo4j + ALS"]
    I --> J["crowd-api<br/>单实例 + 拦截器"]
    J --> K["crowd-frontend<br/>切后端对比"]
```

每层对应的 job（仓库里的真实代码是**参考答案**，你在自己的 fork 里按 I/O spec 从零写）：

| 层 | 仓库参考 job | 输入 → 输出 |
|----|-------------|------------|
| 数据生成 | `scripts/data-generator/master-coordinator.js` | seed/ + profiles.yml → MySQL + Kafka |
| Flink 实时 | `db-course-flink` `TrackEtlJob` | Kafka `track-raw-<id>` → HDFS Parquet + Redis + MySQL |
| Spark ODS | `db-course-spark` `OdsJob` | Parquet → Hive `<id>_ods` |
| Spark DWD | `db-course-spark` `DwdJob` | ODS → Hive `<id>_dwd` |
| Spark DWS | `db-course-spark` `DwsJob` | DWD → Hive `<id>_dws` |
| Spark ADS | `db-course-spark` `CrowdComputeJob` | DWS → HBase `crowd:<id>_packet` + MySQL `t_crowd_meta` |
| 图/推荐 | `db-course-neo4j` / Spark ALS | DWS → Neo4j `:User_<id>` + HBase `als_rec` |
| 查询服务 | `db-course-crowd` crowd-api | 多后端 → HTTP（按 header 路由） |

---

## 3. 你的环境已就绪

> 教师已为公用集群（namespace `bigdata-infra-mxk`）预部署全部中间件，并按 `<id>` 给你建好命名资源。**你不需要部署、不需要打包**——jar 由 CI（`.gitlab-ci.yml`）打包，注册成 workflow 上传到 HDFS。

把下表 `<id>` 换成你的学号（如 `t01`）就是你的资源：

| 组件 | 隔离方式 | 你的资源（id=`t01`） |
|------|---------|---------------------|
| MySQL | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| HBase | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| Kafka | topic | `track-raw-t01` / `track-clean-t01` |
| HDFS | 目录 | `/db-course/t01/` |
| Hive | 库名 | `t01_ods` / `t01_dwd` / `t01_dws` / `t01_ads`（首次跑作业时自动建） |
| MongoDB | db | `db_t01` |
| Neo4j | label / 属性 | `:User_t01` 或 `WHERE n.student_id='t01'` |
| Redis | key 前缀 | `track:counter:total:t01:20260626` |
| DolphinScheduler | project | `db-course-t01` |
| Flink | consumer group | `flink-track-etl-t01` |

完整连接串模板见 [中间件连接串](../deployment/connection-strings.md)。

---

## 4. 学生只做两件事

**第一件：按 I/O spec 从零写管道 job**（实验 2~6 的核心）。每篇实验给出"输入 → 输出"的明确 spec，你在自己的 fork 里实现；仓库里的真实 job 是参考答案，对照学习。

**第二件：切换 header 观察不同 DB 后端性能**。crowd-api 是**单一实例**，内部 `StorageBenchmarkInterceptor` 按三个维度独立路由：

- `X-Crowd-Backend` → `hbase` / `mysql`（人群包查询）
- `X-Graph-Backend` → `neo4j` / `mysql-graph`（图扩展）
- `X-Ad-Backend` → `mongo` / `mysql-json`（广告创意）

后端选型由 `@StorageBackend` 注解标记（**不是** Spring `@Profile`，也**不存在 4 个 crowd-api 实例**）。每个响应回写 `X-Backend`（本次用的后端）和 `X-Latency-Ms`（本次延迟），后续实验就是反复切这些 header，量化对比。

> **前端怎么切？** 点餐前端进主界面前有「选择本次后端」框（本次会话生效）、顶栏有「默认后端」（控制数据生成器等无 header 流量）；广告平台顶栏有「数据库后端对比」（按学生控制压测落到哪个后端）、还有「压测控制」页（留空学生 ID = 压测老师的无前缀表）。四个入口各管什么、截图示意见 [参考 · 前端后端切换 UI](../architecture/frontend-backend-switch.md)。

---

## 5. 运行与验证

### 5.1 登录 DolphinScheduler

1. 浏览器打开 **http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler**
2. 用学生账号登录（账号 `student-<id>`，由教师 onboarding 时创建）。
3. 左上角项目选择器切到 **`db-course-<id>`**。

> project 里已有教师预置的若干 workflow，全部按 `<id>` 参数化。

### 5.2 找到并运行一个 workflow

在 **工作流定义**（Workflow Definition）页找到 `crowd-compute`，点 **运行**（Run）。它会：

1. 读 Hive `<id>_dws` 的汇总数据；
2. 在公用 YARN 上跑 `CrowdComputeJob`（Spark），算出人群包；
3. 把结果写到 **MySQL `db_course_crowd_<id>.t_crowd_meta`** 和 **HBase `crowd:<id>_packet`**。

等状态变 **成功**（通常 2~5 分钟）。

### 5.3 用 curl 查"我的数据"

crowd-api 走 nginx 网关，**无 `/api/v1` 前缀**；`<id>` 通过 header 传，后端通过 header 切：

```bash
# 列人群包：X-Student-Id 隔离数据，X-Crowd-Backend 选后端
curl -s -H "X-Student-Id: t01" -H "X-Crowd-Backend: mysql" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list?page=1&size=5" \
  | python3 -m json.tool
```

成功标志：返回非空 `records`——**这就是"我的数据"，已按 `<id>` 与其他同学完全隔离**。

### 5.4 切后端看一眼（不写代码）

把 `X-Crowd-Backend` 换成 `hbase` 再跑一次，对比响应头里的 `X-Backend` / `X-Latency-Ms`：

```bash
for b in hbase mysql; do
  echo "=== crowd backend: $b ==="
  curl -s -D - -H "X-Student-Id: t01" -H "X-Crowd-Backend: $b" \
    "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list?page=1&size=2" \
    | grep -iE "x-backend|x-latency-ms|\"total\""
done
```

> 后端切换的完整机制（三维 × 后端标识、学生默认、`POST /admin/storage-default`）见 [连接串 §4](../deployment/connection-strings.md)。

---

## 6. 观察与思考

- 同一个 `crowd-compute` workflow，为什么最后同时落到 MySQL **和** HBase？两种存储各自擅长什么？（提示：关系查询 vs. 高吞吐点查。）
- `X-Crowd-Backend: neo4j` 不会切换 crowd 查询的存储——`neo4j` 属于 graph 维度。三维（crowd/graph/ad）分别由哪些后端承担？
- 你的数据隔离是"物理隔离"还是"命名隔离"？另一位同学 ID 是 `li_si`，你的 `t01` 库会和他互相污染吗？

---

## 下一步

环境就绪、数据可见、API 可通——进入 [实验 2 · 数据生成与埋点](02-data-source.md)，从管道的数据源头开始：理解埋点事件结构、调 profile 看数据量。
