# 实验 1：系统全貌与环境上手

> 这是**第一个实验**——首页极简说明之后，5 分钟内完成"看懂系统在做什么、找到自己的数据、跑通一个作业"。

---

## 1. 实验目标

完成本实验后，你将：

1. 用 **一句话 + 一张数据流图** 理解整个平台在做什么。
2. 知道自己的环境**已就绪**，自己的数据按 `<id>` **隔离在哪几个存储里**。
3. 学会在 **DolphinScheduler 里找到并运行**一个 workflow（作业）。
4. 用 **一条命令 / 一个 curl** 查到"我的数据"。

### 你将观察到什么

- 系统全景图里 12 种中间件如何串联，你的 ID 如何在库名/表名/topic/目录上体现。
- 在 DolphinScheduler 运行 `crowd-compute` workflow 后，自己的 MySQL/HBase 里冒出人群包数据。
- 同一条 `curl /api/crowd/list`，带不同的 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` header，由 crowd-api 内的应用层拦截器选用不同后端，响应头 `X-Backend` / `X-Latency-Ms` 直接给出本次用的后端和延迟。

---

## 2. 背景与 I/O

**一句话**：点餐平台（系统 A）产生用户行为埋点，经过大数据管道（Kafka → Flink/Spark）清洗计算后，把"人群包"写到 4 种数据库后端，广告平台（系统 B）查询这些人群包做精准投放。

完整数据流图与每一段的代码出处见 [架构 · 数据流全景](../architecture/data-flow.md)——本篇不再重复，下面只给出与"上手"相关的最小示意：

```mermaid
flowchart LR
    A["点餐平台<br/>dining-api<br/>→ events.log"] --> B["Kafka<br/>track-raw-<id>"]
    B --> C["Flink ETL<br/>+ Spark 批处理"]
    C --> D["HBase / MySQL / Neo4j / MongoDB<br/>(按 <id> 隔离)"]
    D --> E["crowd-api（单一实例）<br/>应用层拦截器按 header 选后端"]
    E --> F["crowd-frontend<br/>切换后端对比"]
```

**你的 I/O**：

- **输入**：你的学生 ID（如 `t01`），决定所有数据的命名隔离。
- **输出**：运行 workflow 后落库的"我的数据" + 一条确认数据存在的查询结果。

---

## 3. 我的资源（按 `<id>` 隔离）

> 教师已经为公用集群（namespace `bigdata-infra-mxk`）预部署了全部中间件，并按 `<id>` 给你建好了命名资源。**你不需要部署、不需要打包**——jar 由 CI（`.gitlab-ci.yml`）打包，由 `dolphinscheduler-orchestrate.py` 注册成 workflow 并上传到 HDFS。

把下表的 `<id>` 换成你的 ID（如 `t01`）就是你自己的资源：

| 组件 | 隔离方式 | 你的资源（id=`t01`） |
|------|---------|---------------------|
| MySQL | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| HBase | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| Kafka | topic | `track-raw-t01` / `track-clean-t01` |
| HDFS | 目录 | `/db-course/t01/` |
| Hive | 库名 | `t01_ods` / `t01_dws` / `t01_ads`（首次跑作业时自动建） |
| MongoDB | db | `db_t01` |
| Neo4j | label / `student_id` 属性 | `:User_t01` 或 `WHERE n.student_id='t01'` |
| Redis | key 前缀 | `track:counter:total:t01:20260626` |
| DolphinScheduler | project | `db-course-t01` |
| Flink | consumer group | `flink-track-etl-t01` |

完整连接串模板见 [中间件连接串](../deployment/connection-strings.md)。

---

## 4. 运行与验证

### 4.1 登录 DolphinScheduler

1. 浏览器打开 **http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler**
2. 用你的学生账号登录（账号 `student-<id>`，由教师 onboarding 时创建）。
3. 切换到你的 project **`db-course-<id>`**（左上角项目选择器）。

> project 里已经有 10 个由教师预置的 workflow，全部按 `<id>` 参数化好了。

### 4.2 运行一个 workflow

在 **工作流定义**（Workflow Definition）页找到 `crowd-compute`，点 **运行**（Run）。

这个 workflow 会：

1. 读 Kafka `track-raw-<id>` 的事件数据。
2. 在公用 YARN 上跑 `CrowdComputeJob`（Spark），算出人群包。
3. 把结果写到 **MySQL `db_course_crowd_<id>.t_crowd_meta`** 和 **HBase `crowd:<id>_packet`**。

等状态变成 **成功**（Success），通常 2~5 分钟。

### 4.3 查"我的数据"

下面任选一条即可看到刚落库的人群包：

**MySQL**（查人群包元数据行数）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -p"$(kubectl -n bigdata-infra-mxk exec deploy/mysql -- printenv MYSQL_ROOT_PASSWORD)" \
  db_course_crowd_t01 -e \
  "SELECT crowd_id, user_count, create_time FROM t_crowd_meta ORDER BY create_time DESC LIMIT 5;"
```

**HBase**（看人群包的 rowKey 采样）：

```bash
kubectl -n bigdata-infra-mxk exec deploy/hbase-master -- bash -c '
  echo "scan \"crowd:t01_packet\", {LIMIT => 3}" | hbase shell -n'
```

**crowd-api**（直接打 API 看人群包列表——注意**无 `/api/v1` 前缀**，`<id>` 通过 header 传）：

```bash
# 通过 nginx 网关，带 X-Student-Id 隔离数据，带 X-Crowd-Backend 切换人群查询后端
curl -s -H "X-Student-Id: t01" -H "X-Crowd-Backend: mysql" \
  "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list?page=1&size=5" \
  | python3 -m json.tool
```

成功标志：`/api/crowd/list` 返回非空 `records`，MySQL `t_crowd_meta` 有行，HBase scan 有 rowKey——**这就是"我的数据"，已经按 `<id>` 与其他同学完全隔离**。

### 4.4 切换后端看一眼（不写代码）

crowd-api 是**单一实例**，但内部按三个维度（crowd / graph / ad）独立切后端。把上面 curl 的 `X-Crowd-Backend` 换成 `hbase` 再跑一次，对比返回——同一条人群包，分别从 HBase 和 MySQL 取出来，**响应头 `X-Backend` 直接告诉你这次用了哪个后端、`X-Latency-Ms` 给出延迟**：

```bash
for b in hbase mysql; do
  echo "=== crowd backend: $b ==="
  curl -s -D - -H "X-Student-Id: t01" -H "X-Crowd-Backend: $b" \
    "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list?page=1&size=2" \
    | grep -iE "x-backend|x-latency-ms|\"total\""
done
```

> 后端切换的完整机制（三维 × 后端标识、学生默认、`POST /admin/storage-default`）见 [连接串 §4](../deployment/connection-strings.md)。后续实验的核心就是**反复切这些 header，观察不同数据库在自己擅长/不擅长场景下的延迟与表达力差异**。

---

## 5. 观察与思考

- 同一个 `crowd-compute` workflow，为什么最后会同时落到 MySQL **和** HBase？两种存储各自擅长什么？（提示：关系查询 vs. 高吞吐点查。）
- 同一个 `X-Crowd-Backend: neo4j` 不会切换 crowd 查询的存储——`neo4j` 属于 graph 维度。三维（crowd/graph/ad）分别由哪些后端承担？（提示：见 [连接串 §3](../deployment/connection-strings.md)。）
- 你的数据隔离是"物理隔离"还是"命名隔离"？如果另一位同学的 ID 是 `li_si`，你的 `t01` 库和他会互相污染吗？

---

## 下一步

环境就绪、数据可见、API 可通——进入 [实验 2：数据库对比实验](02-data-and-tracking.md)，正式动手对比 HBase / MySQL / Neo4j / MongoDB 在人群包场景下的性能差异。
