# 系统架构

> 全公用架构教学大数据平台：**共享前后端 + 多数据库后端实例 + 统一中间件（按学生 ID 命名隔离）**。点餐平台产生行为日志 → 大数据管道计算人群包 → 广告平台消费，学生通过前端切换数据库后端做对比实验。

---

## 1. 总览

本项目模拟工业界"业务系统与分析系统解耦"的经典大数据架构，由两个子系统组成：

- **系统 A（dining，点餐平台）**：Vue 3 前端 + Spring Boot API + MySQL/Redis。产生订单数据与用户行为埋点日志（`events.log`）。
- **系统 B（crowd，广告/人群包平台）**：消费系统 A 的埋点日志，经大数据管道 `Kafka → Flink/Spark → HDFS/Hive/HBase` 计算人群标签与人群包，最终在 crowd-api 中对外提供查询/导出。

两个系统**只通过日志文件解耦**：dining-api 写 `events.log`，Flume sidecar 采集后推送到 Kafka，下游批/流计算作业消费。

平台采用 Kubernetes + Helm 部署，**全公用架构（命名隔离多租户）**：所有中间件与前后端部署一次、全集群共享于 namespace `bigdata-infra-mxk`；每位学生 onboarding 时在公用层内按学生 ID（`<id>`）分配命名隔离的资源（MySQL 库 / Kafka topic / HBase 表 / HDFS 目录前缀），不另建 namespace、不部署独立中间件实例。

### 1.1 三层模型

| 层 | 部署位置 | 包含组件 |
|----|---------|---------|
| **公用层** | namespace `bigdata-infra-mxk`（全集群共享，部署一次） | 前端（dining-fe / crowd-fe / assets-server）、共享后端（dining-api）、**4 个 crowd-api 实例**（`crowd-api-hbase` / `crowd-api-mysql` / `crowd-api-mysql-graph` / `crowd-api-mysql-json`；neo4j / mongo 作为 hbase、mysql 实例的二级 `@Profile`，无独立实例）、大数据中间件（hdfs/yarn/kafka/hbase/zookeeper/dolphinscheduler）、关系/缓存/文档/图（mysql/redis/mongo/neo4j）、nginx 网关、监控（prometheus/grafana） |
| **学生资源** | 公用 namespace 内，按 `<id>` 命名隔离 | 不另建 namespace：每位学生在公用 MySQL / HBase / Kafka / HDFS 内分到带 `<id>` 前缀的资源（`db_course_dining_<id>` / `db_course_crowd_<id>`、`crowd:<id>_tag` / `crowd:<id>_packet`、`track-raw-<id>`、`/db-course/<id>/`） |
| **计算层** | 公用 YARN（`10.100.1.114:8032`） | spark / flink 作业（学生提交到公用 YARN，不部署 k8s 集群） |

---

## 2. 部署拓扑（全公用架构）

```mermaid
flowchart LR
  subgraph Shared["公用层 bigdata-infra-mxk (部署1次, 全集群共享)"]
    direction TB
    FE["dining-fe / crowd-fe / assets"]
    DINING["dining-api + flume"]
    NGINX["nginx-strategy 网关"]
    CAH["crowd-api-hbase (hbase, +neo4j/mongo)"]
    CAM["crowd-api-mysql (mysql, +neo4j/mongo)"]
    CMG["crowd-api-mysql-graph (mysql-graph)"]
    CMJ["crowd-api-mysql-json (mysql-json)"]
    MYSQL[(MySQL)] REDIS[(Redis)] MONGO[(MongoDB)] NEO[(Neo4j)]
    HDFS[HDFS] YARN[YARN] KAFKA[Kafka] HBASE[HBase] ZK[ZooKeeper] DS[DolphinScheduler]
  end
  subgraph Student["学生资源 (公用 ns 内, 按 <id> 命名隔离)"]
    direction TB
    SD["db_course_dining_<id> / db_course_crowd_<id>"]
    SH["crowd:<id>_tag / crowd:<id>_packet"]
    SK["track-raw-<id> / /db-course/<id>/"]
  end
  subgraph Compute["计算层 (公用 YARN)"]
    SPARK[spark 作业]
    FLINK[flink 作业]
  end

  FE -->|X-DB-Backend header| NGINX
  NGINX -->|路由| CAH
  NGINX -->|路由| CAM
  NGINX -->|路由| CMG
  NGINX -->|路由| CMJ
  DINING --> MYSQL
  DINING --> REDIS
  DINING -.track-log.-> KAFKA
  KAFKA --> SPARK
  KAFKA --> FLINK
  SPARK --> HDFS
  SPARK --> HBASE
  CAH --> HBASE
  CAM --> MYSQL
  CMG --> MYSQL
  CMJ --> MYSQL
  CAH -.neo4j/mongo profile.-> NEO
  CAH -.neo4j/mongo profile.-> MONGO
```

**共享 vs 隔离：**

- **公用层**（`bigdata-infra-mxk`，教师部署 1 次）：前端、共享后端 dining-api、**4 个 crowd-api 数据库后端实例**（hbase / mysql / mysql-graph / mysql-json）、大数据中间件（HDFS/YARN/Kafka/HBase/ZooKeeper/DolphinScheduler）、MySQL/Redis/MongoDB/Neo4j、nginx 网关、监控。全租户共享。
- **学生资源**（公用 namespace 内，按 `<id>` 命名隔离）：不另建 namespace，靠**目录 / topic / 表 / 库前缀**做逻辑隔离（`/db-course/<id>/`、`track-raw-<id>`、`crowd:<id>_tag`、`db_course_dining_<id>`）。Neo4j / MongoDB 为公用实例、多学生共用（Neo4j 为全局 `:User{user_id}`，无 per-student 属性）。
- **计算层**：Spark/Flink 作业**不**单独部署集群，而是**提交到公用 YARN**（`spark-submit --master yarn` / `flink run -m yarn-cluster`），driver 运行在公用节点，通过 FQDN 连接各服务。

---

## 3. 数据流

### 3.1 主业务/批处理数据流（dining → 大数据管道 → 人群包）

以学生 id=`<id>` 为例：

1. **数据生成**：`data-generator`（Node.js + Playwright）模拟用户访问 dining-frontend，触发下单/浏览等行为。
2. **dining-api 落库 + 写日志**：业务数据写公用 MySQL（`db_course_dining_<id>`）；用户行为通过 `@TrackEventLog` 注解 + Logback 写到 `/var/log/db-course/track/events.log`。
3. **Flume 采集**：dining-api Pod 内 Flume sidecar（Spooldir Source）tail 日志文件，推送到 Kafka。
4. **Kafka 缓冲**：topic `track-raw-<id>`（全租户共享 Kafka，topic 名带学生 id 隔离）。
5. **流式 ETL（Flink）**：Flink 作业提交公用 YARN，消费 `track-raw-<id>`，精确一次写入 HDFS（**JSON 流式落盘**，路径 `/db-course/<id>/warehouse/`）；该目录即 Hive ODS 外部表 `ods.ods_track_event` 的 LOCATION（Hive DDL 声明 `STORED AS PARQUET`，与 Flink 实写 JSON 存在已知差异，详见教程 08）。
6. **批量计算（Spark）**：DolphinScheduler 每日 02:00 触发 Spark 作业（`KafkaToOdsJob`/`TagExtractionJob`/`CrowdComputeJob`），在公用 YARN 运行，读 Hive ODS，算标签与人群包。
7. **结果落点**：
   - **HBase**：人群宽表 `crowd:<id>_tag`、人群包 `crowd:<id>_packet`（全租户共享 HBase，表名带 id 隔离）。
   - **Hive ADS**：通过公用 hive-metastore 暴露的 ADS 库表。
   - **MySQL**：部分回写 `db_course_crowd_<id>`。
8. **crowd-api 查询**：公用层各 crowd-api 实例按自身 `@Profile` 读取对应存储（HBase/MySQL/Neo4j/Mongo），对外提供人群包查询/导出/基准测试 API。

### 3.2 数据库后端切换数据流（核心教学交互）

这是本平台的核心教学入口——让学生对比**同一业务在不同数据库后端上的响应**：

```
学生浏览器 (crowd-fe)
   │  ① 顶部"数据库后端"下拉选择 HBase / MySQL / Neo4j / Mongo
   │  ② axios 拦截器给每个请求加 header: X-DB-Backend: <选择>
   ▼
nginx-strategy 网关 (公用 ns)
   │  ③ 按 $http_x_db_backend 映射到对应 upstream
   ▼
crowd-api-<backend>-svc (公用 ns, 4 个实例, 各自 @Profile)
   │  ④ 该实例启动时激活对应 profile, 连对应数据中间件
   ▼
HBase / MySQL / Neo4j / Mongo (公用 ns)
```

对应路由映射：

| 前端选择 | `X-DB-Backend` 值 | nginx upstream | crowd-api 实例 |
|---------|------------------|---------------|---------------|
| HBase | `hbase` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase`（profile=hbase） |
| MySQL | `mysql` | `crowd-api-mysql-svc:8081` | `crowd-api-mysql`（profile=mysql） |
| MySQL-graph | `mysql-graph` | `crowd-api-mysql-graph-svc:8081` | `crowd-api-mysql-graph`（profile=mysql-graph） |
| MySQL-json | `mysql-json` | `crowd-api-mysql-json-svc:8081` | `crowd-api-mysql-json`（profile=mysql-json） |
| Neo4j | `neo4j` | `crowd-api-hbase-svc:8081` | 复用 `crowd-api-hbase`（该实例同时装载 neo4j 二级 profile） |
| Mongo | `mongo` | `crowd-api-hbase-svc:8081` | 复用 `crowd-api-hbase`（该实例同时装载 mongo 二级 profile） |

> 切换后在同一个业务页面操作（查询/导出/图表），对比延迟、结果表达力、适用场景。

---

## 4. 多租户隔离边界

| 组件 | 层级 | 隔离方式 |
|------|------|----------|
| hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper | 公用（共享） | 全租户**共享**，靠目录/topic/表前缀隔离（`/db-course/<id>/`、`track-raw-<id>`、`crowd:<id>_tag`） |
| mysql / redis | 公用（共享） | 公用实例，按库名前缀（`db_course_dining_<id>` / `db_course_crowd_<id>`）逻辑隔离 |
| dining-api / dining-fe / crowd-fe / assets-server / data-generator | 公用（共享） | 单一共享实例，所有学生访问同一入口 |
| **4 个 crowd-api 数据库后端实例**（`crowd-api-{hbase,mysql,mysql-graph,mysql-json}`） | 公用（共享） | 每实例一个 Deployment，nginx 按 `X-DB-Backend` header 路由；`neo4j`/`mongo` header 复用 hbase 实例 |
| nginx-strategy 网关 / prometheus / grafana | 公用（共享） | 单一实例 |
| **mongodb / neo4j** | 公用（共享） | 公用实例，多学生共用（Neo4j 全局 `:User{user_id}`，无 per-student 隔离属性） |
| spark / flink 作业 | 计算 | **提交公用 YARN**，driver 在公用节点，靠 FQDN 连各服务 |

---

## 5. 技术栈

| 类别 | 技术 |
|------|------|
| 后端 | Java 17 / Spring Boot 3.2 / MyBatis / Lombok |
| 前端 | Vue 3 / Vite / Pinia / Axios |
| 大数据计算 | Spark 3.5（Scala）/ Flink（Java，on YARN；pom 版本 1.13.6，运行镜像 `flink-hadoop:1.12.7`） |
| 消息 | Kafka |
| 存储 | HDFS / HBase / Hive / MySQL / MongoDB / Redis / Neo4j |
| 调度 | DolphinScheduler |
| 部署 | Kubernetes（RKE2/Rancher）/ Helm |
| 监控 | Prometheus / Grafana（集群级） |
| CI/CD | GitLab CI → harbor.bbt.sspu.edu.cn |

---

## 6. 关键设计原则

- **`@Profile` 切换存储后端**：crowd-api 共 **4 个服务接口、8 个 `@Profile` 实现**——`CrowdQueryService`（hbase/mysql）、`GraphQueryService`（neo4j/mysql-graph）、`AdCreativeReadService`（mongo/mysql-json）、`RecQueryService`（hbase/mysql，推荐查询）。切 profile 即换存储，无需改代码，便于教学对比。
- **BenchmarkController**：多 profile 同时激活时（如 `hbase,mysql`），用 `ApplicationContext.getBeansOfType()` 发现全部实现，跑对比延迟基准。
- **Lambda 架构**：实时层（Flume→Kafka→Flink→HDFS JSON 流式落盘）+ 批层（DolphinScheduler DAG→Spark→HBase Put/Neo4j），serving 层 Spring Boot 读 HBase/Neo4j/Mongo。
- **跨系统解耦**：dining 与 crowd 之间**唯一**的耦合点是日志文件 `/var/log/db-course/track/events.log`，模拟真实工业界业务/分析分离。
