# 系统架构

> 双层多租户教学大数据平台：点餐平台产生行为日志 → 大数据管道计算人群包 → 广告平台消费。

---

## 1. 总览

本项目模拟工业界"业务系统与分析系统解耦"的经典大数据架构，由两个子系统组成：

- **系统 A（dining，点餐平台）**：Vue 3 前端 + Spring Boot API + MySQL/Redis。产生订单数据与用户行为埋点日志（`events.log`）。
- **系统 B（crowd，广告/人群包平台）**：消费系统 A 的埋点日志，经大数据管道 `Kafka → Flink/Spark → HDFS/Hive/HBase` 计算人群标签与人群包，最终在 crowd-api 中对外提供查询/导出。

两个系统**只通过日志文件解耦**：dining-api 写 `events.log`，Flume sidecar 采集后推送到 Kafka，下游批/流计算作业消费。

平台采用 Kubernetes + Helm 部署，**双层多租户**：公用计算/存储中间件部署一次，每位学生拥有独立的应用与轻量存储实例。

---

## 2. 双层多租户拓扑

```mermaid
flowchart LR
  subgraph Shared["公用层 bigdata-infra-mxk (部署1次)"]
    HDFS[HDFS] YARN[YARN] DS[DolphinScheduler] KAFKA[Kafka] HBASE[HBase] ZK[ZooKeeper]
  end
  subgraph Student["学生层 db-course-&lt;id&gt; (每学生)"]
    DINING["dining-api + flume"] MYSQL[(MySQL)] HIVE[hive-metastore] NEO[(Neo4j)] MONGO[(Mongo)] REDIS[(Redis)] CROWD[crowd-api]
  end
  DG[data-generator] --> DINING --> MYSQL
  DINING -.track-log.-> KAFKA
  KAFKA -->|spark/flink on YARN| HDFS
  HDFS --> HIVE --> CROWD
  CROWD --> HBASE
  CROWD --> NEO
```

**共享 vs 隔离：**

- **公用层**（`bigdata-infra-mxk`，教师部署 1 次）：HDFS、YARN、DolphinScheduler、Kafka、HBase、ZooKeeper。全租户共享，靠**目录/topic/表前缀**做逻辑隔离。
- **学生层**（`db-course-<id>`，每学生独立）：MySQL、Redis、MongoDB、Neo4j、Hive Metastore、dining-api/fe、crowd-api/fe、assets-server、data-generator。靠 **namespace** 做物理隔离，每租户独立实例。
- **计算层**：Spark/Flink 作业**不**在学生 ns 部署集群，而是**提交到公用 YARN**（`spark-submit --master yarn` / `flink run -m yarn-cluster`），driver 运行在公用节点，通过 FQDN 连接各租户服务。

---

## 3. 数据流

完整数据流（以学生 id=`<id>` 为例）：

1. **数据生成**：`data-generator`（Node.js + Playwright）模拟用户访问 dining-frontend，触发下单/浏览等行为。
2. **dining-api 落库 + 写日志**：业务数据写 MySQL（`db_course_dining_<id>`）；用户行为通过 `@TrackEventLog` 注解 + Logback 写到 `/var/log/db-course/track/events.log`。
3. **Flume 采集**：dining-api Pod 内 Flume sidecar（Spooldir Source）tail 日志文件，推送到 Kafka。
4. **Kafka 缓冲**：topic `track-raw-<id>`（全租户共享 Kafka，topic 名带学生 id 隔离）。
5. **流式 ETL（Flink）**：Flink 作业提交公用 YARN，消费 `track-raw-<id>`，精确一次写入 HDFS Parquet（路径 `/db-course/<id>/warehouse/`），即 Hive ODS 外部表。
6. **批量计算（Spark）**：DolphinScheduler 每日 02:00 触发 Spark 作业（`KafkaToOdsJob`/`TagExtractionJob`/`CrowdComputeJob`），在公用 YARN 运行，读 Hive ODS，算标签与人群包。
7. **结果落点**：
   - **HBase**：人群宽表 `crowd:<id>_tag`、人群包 `crowd:<id>_packet`（全租户共享 HBase，表名带 id 隔离）。
   - **Hive ADS**：通过学生 hive-metastore 暴露的 ADS 库表。
   - **MySQL**：部分回写 `db_course_crowd_<id>`。
   - **Neo4j**：co-visit 图、N 度扩展（学生独立 Neo4j 实例，默认 `neo4j` db）。
8. **crowd-api 查询**：crowd-api（学生 ns）按 `@Profile` 读取 HBase/MySQL/Neo4j/MongoDB，对外提供人群包查询/导出/基准测试 API。

---

## 4. 多租户隔离边界

| 组件 | 层级 | 隔离方式 |
|------|------|----------|
| hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper | 公用 | 全租户**共享**，靠目录/topic/表前缀隔离（`/db-course/<id>/`、`track-raw-<id>`、`crowd:<id>_tag`） |
| mysql / redis / mongo / neo4j / hive-metastore | 学生 | 每租户**独立实例**（namespace 隔离） |
| dining-api/fe、crowd-api/fe、assets-server、data-generator | 学生 | 每租户独立 |
| spark / flink 作业 | 计算 | **提交公用 YARN**，driver 在公用节点，靠 FQDN 连各租户服务 |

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
