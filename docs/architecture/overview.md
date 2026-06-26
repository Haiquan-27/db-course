# 系统架构

> 双层多租户教学大数据平台：**共享前后端 + 多数据库后端实例 + 学生独立数据中间件**。点餐平台产生行为日志 → 大数据管道计算人群包 → 广告平台消费，学生通过前端切换数据库后端做对比实验。

---

## 1. 总览

本项目模拟工业界"业务系统与分析系统解耦"的经典大数据架构，由两个子系统组成：

- **系统 A（dining，点餐平台）**：Vue 3 前端 + Spring Boot API + MySQL/Redis。产生订单数据与用户行为埋点日志（`events.log`）。
- **系统 B（crowd，广告/人群包平台）**：消费系统 A 的埋点日志，经大数据管道 `Kafka → Flink/Spark → HDFS/Hive/HBase` 计算人群标签与人群包，最终在 crowd-api 中对外提供查询/导出。

两个系统**只通过日志文件解耦**：dining-api 写 `events.log`，Flume sidecar 采集后推送到 Kafka，下游批/流计算作业消费。

平台采用 Kubernetes + Helm 部署，**双层多租户**：公用层（前后端 + 共享后端 + 多数据库后端实例 + 大数据中间件）部署一次全集群共享，每位学生 onboarding 出独立 namespace 仅放私有数据中间件（MongoDB / Neo4j）做实验。

### 1.1 三层模型

| 层 | 部署位置 | 包含组件 |
|----|---------|---------|
| **公用层** | namespace `bigdata-infra-mxk`（全集群共享，部署一次） | 前端（dining-fe / crowd-fe / assets-server）、共享后端（dining-api）、**多个 crowd-api 实例**（每个 `@Profile` 一个：`crowd-api-hbase`/`crowd-api-mysql`/`crowd-api-neo4j`/`crowd-api-mongo`）、大数据中间件（hdfs/yarn/kafka/hbase/zookeeper/dolphinscheduler）、关系/缓存（mysql/redis）、nginx 网关、监控（prometheus/grafana） |
| **学生层** | namespace `db-course-<sso>`（每学生独立） | 学生**私有**数据中间件：MongoDB / Neo4j（用于私有实验与作业，学生直连） |
| **计算层** | 公用 YARN（`10.100.1.114:8032`） | spark / flink 作业（学生提交，不部署 k8s 集群） |

---

## 2. 双层多租户拓扑

```mermaid
flowchart LR
  subgraph Shared["公用层 bigdata-infra-mxk (部署1次, 共享)"]
    direction TB
    FE["dining-fe / crowd-fe / assets"]
    DINING["dining-api + flume"]
    NGINX["nginx-strategy 网关"]
    CAH["crowd-api-hbase (@Profile hbase)"]
    CAM["crowd-api-mysql (@Profile mysql)"]
    CAN["crowd-api-neo4j (@Profile neo4j)"]
    CAG["crowd-api-mongo (@Profile mongo)"]
    MYSQL[(MySQL)] REDIS[(Redis)]
    HDFS[HDFS] YARN[YARN] KAFKA[Kafka] HBASE[HBase] ZK[ZooKeeper] DS[DolphinScheduler]
  end
  subgraph Student["学生层 db-course-&lt;sso&gt; (每学生私有)"]
    direction TB
    SMONGO[(MongoDB 学生私有)]
    SNEO[(Neo4j 学生私有)]
  end
  subgraph Compute["计算层 (公用 YARN)"]
    SPARK[spark 作业]
    FLINK[flink 作业]
  end

  FE -->|X-DB-Backend header| NGINX
  NGINX -->|路由| CAH
  NGINX -->|路由| CAM
  NGINX -->|路由| CAN
  NGINX -->|路由| CAG
  DINING --> MYSQL
  DINING --> REDIS
  DINING -.track-log.-> KAFKA
  KAFKA --> SPARK
  KAFKA --> FLINK
  SPARK --> HDFS
  SPARK --> HBASE
  CAH --> HBASE
  CAM --> MYSQL
  CAN -.可选连学生私有.-> SNEO
  CAG -.可选连学生私有.-> SMONGO
```

**共享 vs 隔离：**

- **公用层**（`bigdata-infra-mxk`，教师部署 1 次）：前端、共享后端 dining-api、**多 crowd-api 数据库后端实例**、大数据中间件（HDFS/YARN/Kafka/HBase/ZooKeeper/DolphinScheduler）、MySQL/Redis、nginx 网关、监控。全租户共享，靠**目录/topic/表前缀**做逻辑隔离。
- **学生层**（`db-course-<sso>`，每学生独立）：仅学生**私有**的 MongoDB 与 Neo4j（用于私有数据库实验与作业）。靠 **namespace** 做物理隔离。`crowd-api-neo4j` / `crowd-api-mongo` 实例可配置连接学生私有实例做对比。
- **计算层**：Spark/Flink 作业**不**在学生 ns 部署集群，而是**提交到公用 YARN**（`spark-submit --master yarn` / `flink run -m yarn-cluster`），driver 运行在公用节点，通过 FQDN 连接各服务。

---

## 3. 数据流

### 3.1 主业务/批处理数据流（dining → 大数据管道 → 人群包）

以学生 sso=`<sso>` 为例：

1. **数据生成**：`data-generator`（Node.js + Playwright）模拟用户访问 dining-frontend，触发下单/浏览等行为。
2. **dining-api 落库 + 写日志**：业务数据写公用 MySQL（`db_course_dining_<sso>`）；用户行为通过 `@TrackEventLog` 注解 + Logback 写到 `/var/log/db-course/track/events.log`。
3. **Flume 采集**：dining-api Pod 内 Flume sidecar（Spooldir Source）tail 日志文件，推送到 Kafka。
4. **Kafka 缓冲**：topic `track-raw-<sso>`（全租户共享 Kafka，topic 名带学生 sso 隔离）。
5. **流式 ETL（Flink）**：Flink 作业提交公用 YARN，消费 `track-raw-<sso>`，精确一次写入 HDFS Parquet（路径 `/db-course/<sso>/warehouse/`），即 Hive ODS 外部表。
6. **批量计算（Spark）**：DolphinScheduler 每日 02:00 触发 Spark 作业（`KafkaToOdsJob`/`TagExtractionJob`/`CrowdComputeJob`），在公用 YARN 运行，读 Hive ODS，算标签与人群包。
7. **结果落点**：
   - **HBase**：人群宽表 `crowd:<sso>_tag`、人群包 `crowd:<sso>_packet`（全租户共享 HBase，表名带 sso 隔离）。
   - **Hive ADS**：通过公用 hive-metastore 暴露的 ADS 库表。
   - **MySQL**：部分回写 `db_course_crowd_<sso>`。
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
crowd-api-<backend>-svc (公用 ns, 每后端一个实例, 各自 @Profile)
   │  ④ 该实例启动时激活对应 profile, 连对应数据中间件
   ▼
HBase / MySQL / Neo4j / Mongo (公用或学生私有 ns)
```

对应路由映射：

| 前端选择 | `X-DB-Backend` 值 | nginx upstream | crowd-api 实例 |
|---------|------------------|---------------|---------------|
| HBase | `hbase` | `crowd-api-hbase-svc:8081` | `crowd-api-hbase`（profile=hbase） |
| MySQL | `mysql` | `crowd-api-mysql-svc:8081` | `crowd-api-mysql`（profile=mysql） |
| Neo4j | `neo4j` | `crowd-api-neo4j-svc:8081` | `crowd-api-neo4j`（profile=neo4j） |
| Mongo | `mongo` | `crowd-api-mongo-svc:8081` | `crowd-api-mongo`（profile=mongo） |

> 切换后在同一个业务页面操作（查询/导出/图表），对比延迟、结果表达力、适用场景。

---

## 4. 多租户隔离边界

| 组件 | 层级 | 隔离方式 |
|------|------|----------|
| hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper | 公用（共享） | 全租户**共享**，靠目录/topic/表前缀隔离（`/db-course/<sso>/`、`track-raw-<sso>`、`crowd:<sso>_tag`） |
| mysql / redis | 公用（共享） | 公用实例，按库名前缀（`db_course_dining_<sso>` / `db_course_crowd_<sso>`）逻辑隔离 |
| dining-api / dining-fe / crowd-fe / assets-server / data-generator | 公用（共享） | 单一共享实例，所有学生访问同一入口 |
| **多 crowd-api 数据库后端实例**（`crowd-api-{hbase,mysql,neo4j,mongo}`） | 公用（共享） | 每后端一个实例，nginx 按 `X-DB-Backend` header 路由 |
| nginx-strategy 网关 / prometheus / grafana | 公用（共享） | 单一实例 |
| **mongodb**（学生私有实验） | 学生（独立 ns） | 每学生独立实例（namespace 隔离） |
| **neo4j**（学生私有实验） | 学生（独立 ns） | 每学生独立实例（namespace 隔离） |
| spark / flink 作业 | 计算 | **提交公用 YARN**，driver 在公用节点，靠 FQDN 连各服务 |

---

## 5. 技术栈

| 类别 | 技术 |
|------|------|
| 后端 | Java 17 / Spring Boot 3.2 / MyBatis / Lombok |
| 前端 | Vue 3 / Vite / Pinia / Axios |
| 大数据计算 | Spark 3.5（Scala）/ Flink 1.18（Java，on YARN） |
| 消息 | Kafka |
| 存储 | HDFS / HBase / Hive / MySQL / MongoDB / Redis / Neo4j |
| 调度 | DolphinScheduler |
| 部署 | Kubernetes（RKE2/Rancher）/ Helm |
| 监控 | Prometheus / Grafana（集群级） |
| CI/CD | GitLab CI → harbor.bbt.sspu.edu.cn |

---

## 6. 关键设计原则

- **`@Profile` 切换存储后端**：crowd-api 的 `CrowdQueryService` / `GraphQueryService` / `AdCreativeReadService` 各有多套 `@Profile` 实现（hbase/mysql、neo4j/mysql-graph、mongo/mysql-json），切 profile 即换存储，无需改代码，便于教学对比。
- **BenchmarkController**：多 profile 同时激活时（如 `hbase,mysql`），用 `ApplicationContext.getBeansOfType()` 发现全部实现，跑对比延迟基准。
- **Lambda 架构**：实时层（Flume→Kafka→Flink→HDFS Parquet）+ 批层（DolphinScheduler DAG→Spark→HBase BulkLoad/Neo4j），serving 层 Spring Boot 读 HBase/Neo4j/Mongo。
- **跨系统解耦**：dining 与 crowd 之间**唯一**的耦合点是日志文件 `events.log`，模拟真实工业界业务/分析分离。

---

Co-Authored-By: Claude <noreply@anthropic.com>
