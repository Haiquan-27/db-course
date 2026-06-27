# 教程 3: 大数据全流程实操

> 目标：**端到端走通**"数据生成 → 业务写入 → 日志采集 → 消息缓冲 → 流式 ETL → 批处理 → 人群包落库 → 服务展示"的完整大数据链路，理解每个阶段**做什么、数据形态如何变化、在哪验证**。本教程把前 9 篇串成一条流水线。

!!! tip "前置条件"
    - 完成教程 1 的环境验证（你有 DS project `db-course-<id>` 与命名资源）。
    - 公用层（`bigdata-infra-mxk`）的全部中间件已 Ready。
    - 拿到自己的 ID（示例统一用 `t01`，请替换成你自己的）。

---

## 1. 全流程总览

```mermaid
flowchart LR
  DG["data-generator<br/>(Playwright+HTTP)"] --> DINING["dining-api<br/>+ flume sidecar"]
  DINING -->|业务落库| MYSQL[(MySQL<br/>db_course_dining_t01)]
  DINING -.events.log.-> FLUME["Flume sidecar<br/>(TAILDIR source)"]
  FLUME -->|produce| KAFKA[["Kafka<br/>topic track-raw-t01"]]
  KAFKA -->|consume| FLINK["Flink ETL<br/>on YARN"]
  FLINK -->|StreamingFileSink| HDFS_PARQUET[["HDFS<br/>/warehouse/ods/track_event<br/>(JSON 流式落盘)"]]
  KAFKA -->|consume| SPARK_ODS["Spark KafkaToOdsJob<br/>on YARN"]
  SPARK_ODS --> HIVE_ODS[["Hive ODS<br/>ods.ods_track_event<br/>(ORC)"]]
  MYSQL -->|JDBC dim| SPARK_DIM["Spark MySQLToOdsJob"]
  SPARK_DIM --> HIVE_ODS
  HIVE_ODS --> SPARK_TAG["Spark TagExtractionJob"]
  SPARK_TAG --> HIVE_DWS[["Hive DWS<br/>dws.dws_user_tag"]]
  HIVE_DWS --> SPARK_CROWD["Spark CrowdComputeJob"]
  SPARK_CROWD --> HIVE_ADS[["Hive ADS<br/>ads.ads_crowd_packet"]]
  SPARK_CROWD -->|Put API| HBASE[(HBase<br/>crowd:t01_packet<br/>每租户约定表)]
  SPARK_CROWD -->|upsert| MYSQL_META[(MySQL<br/>t_crowd_meta)]
  HIVE_DWS --> NEO_BUILD["Neo4j GraphBuildJob<br/>(Java)"]
  NEO_BUILD --> NEO4J[(Neo4j<br/>CO_VISIT/CO_TASTE 边)]
  NEO4J --> CROWD_EXPAND["CrowdExpandProcedure"]
  CROWD_EXPAND --> HBASE
  HIVE_DWS --> ALS["Spark ALSRecJob"]
  ALS --> HBASE_ALS[(HBase<br/>als_rec<br/>CF=rec, 部署 ns=default)]
  HBASE --> CAH["crowd-api-hbase<br/>(+neo4j/mongo profile)"]
  MYSQL_META --> CAM["crowd-api-mysql<br/>(+neo4j/mongo profile)"]
  MYSQL_META --> CMG["crowd-api-mysql-graph"]
  MYSQL_META --> CMJ["crowd-api-mysql-json"]
  CROWD_EXPAND -.可选回写.-> MONGO[(MongoDB<br/>广告创意)]
  CAH --> FE["crowd-frontend"]
  CAM --> FE
  CMG --> FE
  CMJ --> FE
```

**每一步的数据形态**（重点关注形态变化，这是大数据处理的本质）：

| 阶段 | 数据形态 | 所在组件 |
|------|---------|---------|
| ① 生成 | HTTP 请求（page_view/click/order/pay 等事件） | data-generator（Node.js） |
| ② 业务写入 | 关系表行（`t_order`/`t_user`）+ 日志行（JSON 一行） | dining-api → MySQL + `events.log` |
| ③ 采集 | Flume Event（headers + body 字节） | Flume sidecar |
| ④ 消息 | Kafka record（key/value 字节，topic=`track-raw-<id>`） | Kafka |
| ⑤ 流式 ETL | HDFS 文件（JSON 文本，按 `yyyyMMdd/HH` 分桶） | Flink on YARN → HDFS |
| ⑥ 批 ODS | Hive 表（`ods.ods_track_event`，ORC+SNAPPY，分区 `dt/hour`） | Spark on YARN → Hive |
| ⑦ 维表同步 | Hive 表（`ods.t_restaurant/t_menu_item/t_order`，ORC） | Spark MySQLToOdsJob → Hive |
| ⑧ 标签计算 | Hive 表（`dws.dws_user_tag`，50+ 列宽表，分区 `dt`） | Spark TagExtractionJob → Hive |
| ⑨ 人群包 | Hive ADS（`ads.ads_crowd_packet`）+ HBase（`crowd:<id>_packet`，每租户命名约定；基础总表 `crowd:crowd_packet`）+ MySQL（`t_crowd_meta`） | Spark CrowdComputeJob → 三 sink |
| ⑩ 图构建 | Neo4j 节点（User/Restaurant）+ 关系（CO_VISIT/CO_TASTE） | Neo4j GraphBuildJob → Neo4j |
| ⑪ 服务读取 | REST JSON 响应 | crowd-api → 前端 |

---

## 2. 阶段 1: 数据生成（data-generator）

**做什么**：Node.js + Playwright 模拟真实用户在 dining-frontend 的浏览、搜索、下单、支付，产出业务数据与埋点事件。

**在哪看**：`scripts/data-generator/`，入口 `master-coordinator.js`。

**怎么跑**：

```bash
cd scripts/data-generator
npm install                      # 首次

# demo 模式: 1000 用户、3 天、5 QPS，适合冒烟测试
node master-coordinator.js --profile demo --mode http \
  --api-base http://dining-api-svc.bigdata-infra-mxk.svc.sspu.local:8080

# lab 模式: 50 万用户、7 天、500 QPS，适合做数据库对比实验
node master-coordinator.js --profile lab --mode http
```

**Profile 选择**（来自 `profiles.yml`）：

| Profile | 用户数 | 天数 | QPS | 用途 |
|---------|-------|------|-----|------|
| `demo` | 1,000 | 3 | 5 | 冒烟、教程跑通 |
| `lab` | 500,000 | 7 | 500 | 数据库对比实验 |
| `inject` | 1,000,000 | 30 | 5,000 | 历史回灌（走 Kafka） |
| `production` | 10,000,000 | 30 | 10,000 | 工业级规模 |
| `full_day` | 50,000,000 | 1 | 高 | 单日全量生产数据 |
| `realtime` | — | — | — | 实时流模式（mode=realtime） |

> 本教程示例统一用 `demo` / `lab`；`full_day` / `realtime` 用于压测与实时演示，本教程不展开。

**验证**：

```bash
# 1. dining-api 的业务表有数据
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_dining_t01 -e \
  "SELECT COUNT(*) AS users FROM t_user; SELECT COUNT(*) AS orders FROM t_order;"

# 2. events.log 在持续增长（dining-api Pod 内）
kubectl -n bigdata-infra-mxk exec deploy/dining-api -- \
  bash -c "wc -l /var/log/db-course/track/events.log"
# 期望: 行数随时间增长
```

**数据形态变化**：HTTP 请求 → dining-api 落库（业务表）+ 写日志（一行 JSON）。

!!! note "data-generator 也可直接打 Kafka"
    `--mode kafka --kafka-brokers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 --kafka-topic track-raw-t01` 可绕过 dining-api 直接灌 Kafka，用于压测下游 Flink/Spark 的吞吐。教学场景默认走 `--mode http` 走完整链路。

---

## 3. 阶段 2: 业务写入与埋点（dining-api）

**做什么**：dining-api 处理前端业务请求，做两件事：

1. **业务数据落 MySQL**（库 `db_course_dining_<id>`）：`t_user` / `t_restaurant` / `t_menu_item` / `t_order` / `t_order_item` 等。
2. **行为埋点写日志**：通过 `@TrackEventLog` 注解 + Logback，把 page_view/click/search/cart/order/pay 等事件追加到 `/var/log/db-course/track/events.log`（一行一个 JSON）。

**关键设计**：dining 与 crowd 两个系统之间**唯一**的耦合点就是这个日志文件——模拟工业界"业务/分析解耦"。

**源码定位**：

| 内容 | 路径 |
|------|------|
| 业务 Controller | `db-course-dining/src/main/java/com/db/course/dining/controller/` |
| `@TrackEventLog` 注解 | `db-course-common/src/main/java/com/db/course/common/annotation/TrackEventLog.java` |
| Logback 配置（写 events.log） | `db-course-dining/src/main/resources/logback-spring.xml` |

**验证**：

```bash
# 看 events.log 最新一行
kubectl -n bigdata-infra-mxk exec deploy/dining-api -- \
  tail -n 1 /var/log/db-course/track/events.log | python3 -m json.tool
# 期望: {"event_id":"...","event_type":"page_view","user_id":"...","ts":"..."}
```

**数据形态变化**：业务对象 → 关系表行；用户行为 → JSON 日志行。

---

## 4. 阶段 3: 日志采集（Flume sidecar → Kafka）

**做什么**：dining-api Pod 内的 **Flume sidecar 容器**（同名 `flume`）tail `events.log`，把每行作为一个 Event 推到 Kafka topic `track-raw-<id>`。

**在哪看**：

| 内容 | 路径 |
|------|------|
| Sidecar 定义（Helm） | `deploy/helm/db-course/templates/tenant/dining-api.yaml`（容器 `flume`） |
| Flume 配置（ConfigMap 内联 `flume.conf`） | 同上 |
| 镜像与启动脚本 | `docker/flume/Dockerfile`、`docker/flume/entrypoint.sh` |
| 本地/独立配置（参考） | `config/flume-track.conf`（spooldir 版，集群用 TAILDIR 版） |

**集群版核心配置**（在 dining-api Pod 内共享 emptyDir `track-logs`）：

```properties
# Source: TAILDIR 跟踪 events.log 增量
a1.sources.r1.type = TAILDIR
a1.sources.r1.filegroups = f1
a1.sources.r1.filegroups.f1 = /var/log/db-course/track/events.log

# Channel: file (可靠, 不丢)
a1.channels.c1.type = file
a1.channels.c1.checkpoint = /opt/flume/checkpoint
a1.channels.c1.dataDirs = /opt/flume/data

# Sink: KafkaSink → topic track-raw-<id>
a1.sinks.k1.type = org.apache.flume.sink.kafka.KafkaSink
a1.sinks.k1.kafka.bootstrap.servers = kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092
a1.sinks.k1.kafka.topic = track-raw-t01
```

**验证**：

```bash
# 1. topic 里有消息
kubectl -n bigdata-infra-mxk exec -it deploy/kafka -- bash -c \
  "kafka-console-consumer --bootstrap-server localhost:9092 \
   --topic track-raw-t01 --from-beginning --max-messages 3"
# 期望: 输出 3 条 JSON 事件后自动退出

# 2. 看 topic 的消息速率与分区
kubectl -n bigdata-infra-mxk exec deploy/kafka -- bash -c \
  "kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw-t01"
```

**数据形态变化**：日志行 → Flume Event（headers + body 字节）→ Kafka record（key/value）。

!!! warning "本地 vs 集群的 Flume 差异"
    `config/flume-track.conf`（独立 spooldir 版）读**目录**里的已完工文件，bootstrap 写 `localhost:9092`，topic 是 `track-raw`（无 id 后缀）——仅供本地 standalone 调试。集群部署的 sidecar 用 TAILDIR 读**文件**增量，topic 是 `track-raw-<id>`（带 id 隔离）。

---

## 5. 阶段 4: 流式 ETL（Flink on YARN）

**做什么**：Flink 作业消费 Kafka `track-raw-<id>`，做 enrich（UA 解析、IP→城市）、去重、聚合，落到多个 sink（HDFS / Kafka clean topic / Redis / MySQL 实时统计）。

**在哪看**：`db-course-flink/src/main/java/com/db/course/flink/`，入口 `TrackEventEtlJob.java`。

**5 个 sink**：

| Sink | 目标 | 内容 |
|------|------|------|
| HDFS StreamingFileSink | `hdfs://.../warehouse/ods/track_event/yyyyMMdd/HH` | 增量 JSON 文本，10min/128MB 滚动 |
| Kafka topic `track-clean` | Kafka | 清洗后 JSON |
| Redis counters | Redis | 实时事件计数 |
| MySQL `t_heatmap_grid` | MySQL | 5min 窗口热力图 |
| MySQL `t_track_stats_daily` | MySQL | 5min 窗口按 eventType 聚合 |

**Exactly-once**：`env.getCheckpointConfig().setCheckpointingMode(EXACTLY_ONCE)`，120s checkpoint 间隔，`RETAIN_ON_CANCELLATION`。HDFS StreamingFileSink 配合 checkpoint 提供端到端精确一次。

**提交（YARN）**：

```bash
# jar 上传到 HDFS（每个学生用自己目录）
kubectl -n bigdata-infra-mxk cp db-course-flink/target/flink-track-etl-1.0.0.jar \
  hdfs-namenode-0:/tmp/
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -put /tmp/flink-track-etl-1.0.0.jar /db-course/t01/jars/

# flink run 提交到公用 YARN
export HADOOP_CONF_DIR=/opt
flink run -m yarn-cluster -d -p 4 -yjm 1024 -ytm 2048 -yqu root.default \
  -c com.db.course.flink.TrackEventEtlJob \
  /db-course/t01/jars/flink-track-etl-1.0.0.jar \
  --bootstrap-servers kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-raw-t01 \
  --sink-topic track-clean-t01 \
  --output-path hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/t01/warehouse/ods/track_event \
  --start-position group-offsets \
  --group-id flink-track-etl-t01 \
  --student-id t01 \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_t01" \
  --mysql-user root --mysql-password root
```

**验证**：

```bash
# 1. Flink作业在 YARN 上 running
kubectl -n bigdata-infra-mxk exec deploy/yarn-resourcemanager -- \
  yarn application -list | grep flink-track-etl

# 2. HDFS 上有分桶目录产出
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -ls /db-course/t01/warehouse/ods/track_event/$(date +%Y%m%d)/ | head

# 3. MySQL 实时统计
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_crowd_t01 -e \
  "SELECT page_url, event_type, event_count FROM t_track_stats_daily ORDER BY update_time DESC LIMIT 5;"
```

**数据形态变化**：Kafka record（字节）→ enrich 后的 JSON → HDFS 文件 / Redis 计数 / MySQL 聚合表。

!!! warning "Flink HDFS 输出是 JSON 文本，不是 Parquet"
    `TrackEventEtlJob` 用 `SimpleStringEncoder` + row-format `StreamingFileSink`，落 HDFS 是 **JSON 文本**。下游 Hive ODS 外部表（`config/hive-ddl.sql` 中的 `ods_track_event`）声明的是 **PARQUET**——格式不匹配。真正把 ORC 写进 ODS 分区的是下一阶段的 Spark `KafkaToOdsJob`。Flink 这条 HDFS 路径主要服务于实时调试与 JSON 直查。

---

## 6. 阶段 5: 批处理（Spark on YARN）

**做什么**：Spark 批作业每天 02:00 起跑（DolphinScheduler 调度），从 Kafka 与维表算出标签与人群包，落 Hive（ODS/DWS/ADS）+ HBase + MySQL。

### 6.1 Spark 作业清单

| 作业 | 类 | 输入 | 输出 |
|------|----|------|------|
| `MySQLToOdsJob` | `com.db.course.spark.MySQLToOdsJob` | MySQL `t_restaurant/t_menu_item/t_order` | Hive `ods.t_*`（ORC） |
| `KafkaToOdsJob` | `com.db.course.spark.KafkaToOdsJob` | Kafka `track-raw-t01` | Hive `ods.ods_track_event`（ORC+SNAPPY，分区 `dt/hour`） |
| `TagExtractionJob` | `com.db.course.spark.TagExtractionJob` | Hive `ods.ods_track_event` + `ods.t_*` | Hive `dws.dws_user_tag`（50+ 列宽表，分区 `dt`） |
| `CrowdComputeJob` | `com.db.course.spark.CrowdComputeJob` | Hive `dws.dws_user_tag` | 3 sink: Hive `ads.ads_crowd_packet` + HBase `crowd:t01_packet` + MySQL `t_crowd_meta` |
| `ALSRecJob` | `com.db.course.spark.ALSRecJob` | Hive `ods.*` + HBase scan | Hive `ads.ads_als_rec` + HBase `als_rec`（CF=`rec`，部署命名空间 `default`） |

源码：`db-course-spark/src/main/scala/com/db/course/spark/*.scala`（Scala）。

### 6.2 Hive 分层（`config/hive-ddl.sql`）

| 层 | 表 | 格式 | 用途 |
|----|----|------|------|
| ODS | `ods_track_event` | PARQUET | 原始事件（贴源） |
| DWD | `dwd_track_event` / `dwd_user_behavior` | ORC | 清洗 + 明细 |
| DWS | `dws_user_tag`（50+ 列） | ORC | 用户标签汇总（含 RFM/lifecycle/funnel/graph 字段） |
| ADS | `ads_crowd_packet` / `ads_als_rec` | ORC | 应用层结果 |

### 6.3 人群包 RowKey 设计（CrowdComputeJob 写 HBase）

```
RowKey = reversed(crowd_id) + \x00 + reversed(user_id)
CF: cf
列: cf:device_id | cf:tags | cf:add_time | cf:expire_time (TTL 90 天)
```

**38 种人群**由 `CrowdComputeJob` 中的 `CrowdDef` 定义（菜系/口味/餐时 15 种、RFM 5 种、生命周期 4 种、漏斗转化 4 种、时段 2 种、图增强 2 种、地理 1 种、组合 5 种），每种生成一个 `crowd_id = crowd_<category>_<dt>_<4hex>`。

### 6.4 spark-submit 模板（提交到公用 YARN）

完整模板见 [`connection-strings.md` §6](../deployment/connection-strings.md#6-spark-submit)。以 `CrowdComputeJob` 为例：

```bash
spark-submit --master yarn --deploy-mode cluster \
  --queue root.default \
  --conf spark.hadoop.yarn.resourcemanager.address=10.100.1.114:8032 \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000 \
  --conf spark.hadoop.hbase.zookeeper.quorum=zookeeper-svc.bigdata-infra-mxk.svc.sspu.local \
  --conf spark.hadoop.zookeeper.znode.parent=/hbase \
  --conf spark.sql.warehouse.dir=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/t01/hive-warehouse \
  --conf spark.sql.catalogImplementation=hive \
  --class com.db.course.spark.CrowdComputeJob \
  hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000/db-course/t01/jars/db-course-spark.jar \
  --dt $(date +%Y%m%d) \
  --student-id t01 \
  --hbase-namespace crowd \
  --hbase-table t01_packet \
  --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_crowd_t01?useSSL=false&serverTimezone=Asia/Shanghai" \
  --mysql-user root --mysql-password root
```

**验证**：

```bash
# 1. Hive ADS 有人群包数据
kubectl -n bigdata-infra-mxk exec -it deploy/spark-history -- spark-sql -e \
  "SELECT crowd_id, COUNT(*) FROM ads.ads_crowd_packet WHERE dt='$(date +%Y%m%d)' GROUP BY crowd_id LIMIT 10;"

# 2. HBase 人群包表 scan（前 10 行）
kubectl -n bigdata-infra-mxk exec -it deploy/hbase -- hbase shell -n <<'EOF'
scan 'crowd:t01_packet', {LIMIT => 10}
EOF

# 3. MySQL 元数据
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_crowd_t01 -e \
  "SELECT crowd_id, name, user_count, storage_type FROM t_crowd_meta ORDER BY gen_time DESC LIMIT 5;"
```

**数据形态变化**：Hive ORC 宽表 → HBase 列族行（RowKey 反转 + salt）+ Hive ADS + MySQL 元数据。

!!! note "HBase 写入走 Put API，不是 BulkLoad"
    `CrowdComputeJob` 源码里有一个 `writeToHBaseBulkLoad` 方法，但它实际会打印 "Using simple Put-based HBase write instead of BulkLoad" 并降级到 `writeToHBase`（driver 收集 + 逐行 `table.put`）。`ALSRecJob` 用 `foreachPartition` 分布式 Put。教学讨论点：BulkLoad 适合一次性导入超大历史数据（生成 HFile 后直接挂载，绕过 WAL），Put API 适合增量更新。

---

## 7. 阶段 6: 人群包落库（HBase / Neo4j / MySQL ADS）

阶段 5 已经把 HBase 与 MySQL ADS 灌好了。本阶段补充 Neo4j 图构建（用 Java 作业，非 Spark）。

### 7.1 Neo4j 图构建（`GraphBuildJob`）

**做什么**：从 MySQL 读 `t_user/t_restaurant/t_order/...`，构建节点与关系，共 9 阶段：建约束/索引 → User → Restaurant → Cuisine（+BELONGS_TO）→ Taste（+HAS_TASTE）+ Scene → CO_VISIT → CO_TASTE → VIEWED/ORDERED → 镜像到 MySQL `t_user_graph_edge`（供 mysql-graph 递归 CTE 后端对比）。

**在哪看**：`db-course-neo4j/src/main/java/com/db/course/neo4j/job/GraphBuildJob.java`。

**运行**：

```bash
# jar 上传到 HDFS
kubectl -n bigdata-infra-mxk cp db-course-neo4j/target/neo4j-graph-build-1.0.0.jar \
  hdfs-namenode-0:/tmp/
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -put /tmp/neo4j-graph-build-1.0.0.jar /db-course/t01/jars/

# 在公用 ns 的一个有 java 8 的 Pod 内执行（Neo4j 驱动直连公用 Neo4j）
kubectl -n bigdata-infra-mxk exec -it deploy/dolphinscheduler-worker -- bash -c '
  export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
  hdfs dfs -get /db-course/t01/jars/neo4j-graph-build-1.0.0.jar /tmp/
  $JAVA_HOME/bin/java -jar /tmp/neo4j-graph-build-1.0.0.jar \
    --dt $(date +%Y%m%d) \
    --neo4j-uri bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687 \
    --neo4j-user neo4j --neo4j-password password \
    --mysql-url "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining_t01"
'
```

### 7.2 人群扩展（`CrowdExpandProcedure`）

从种子人群包出发，沿 `CO_VISIT` 或 `CO_TASTE` 边做 N 度扩展，结果回写 HBase `crowd:<id>_packet`（生成新的扩展人群包）。

```bash
# 调用图扩展（参数: seed_crowd_id depth type limit output_id）
java -cp neo4j-graph-build-1.0.0.jar com.db.course.neo4j.job.CrowdExpandProcedure \
  crowd_dinner_spicy_20260625_a3f2 2 co_visit 500000 crowd_expand_co_visit_20260626_b7e1
```

**验证**：

```bash
# 1. Neo4j 节点与边数（公用 Neo4j；隔离靠 --mysql-url 里的库名 db_course_dining_t01，节点本身不带 student_id 属性）
kubectl -n bigdata-infra-mxk exec deploy/neo4j -- cypher-shell -u neo4j -p password \
  "MATCH (n) RETURN labels(n)[0] AS type, COUNT(*) AS cnt ORDER BY cnt DESC;"
kubectl -n bigdata-infra-mxk exec deploy/neo4j -- cypher-shell -u neo4j -p password \
  "MATCH ()-[r]->() RETURN type(r) AS rel, COUNT(*) AS cnt ORDER BY cnt DESC LIMIT 10;"

# 2. 扩展后 HBase 里出现了新 crowd_id
kubectl -n bigdata-infra-mxk exec deploy/hbase -- hbase shell -n <<'EOF'
get 'crowd:t01_packet', '<扩展crowd_id反转>\x00<某user_id反转>'
EOF
```

**数据形态变化**：关系表（MySQL）→ 属性图节点+边（Neo4j）→ 扩展后的新人群包（HBase RowKey）。

---

## 8. 阶段 7: 服务与展示（crowd-api + 前端）

**做什么**：公用层 4 个 `crowd-api-{hbase,mysql,neo4j,mongo}` 实例从各自存储读出结果，对外暴露统一 REST API；前端通过 `X-DB-Backend` header 切换后端对比。

**对应关系**（详见 [教程 2](02-database-compare.md)）：

| 后端 | 读哪 | 服务接口 | Profile |
|------|------|---------|---------|
| HBase | `crowd:<id>_packet` | `CrowdQueryService` | `hbase` |
| MySQL | `t_crowd_meta` / `t_crowd_user` | `CrowdQueryService` | `mysql` |
| Neo4j | 节点 + CO_VISIT/CO_TASTE 边 | `GraphQueryService` | `neo4j` |
| Mongo | `ad_creatives` 集合 | `AdCreativeReadService` | `mongo` |

**验证**：

```bash
# 1. 4 个实例健康
for b in hbase mysql neo4j mongo; do
  curl -s -H "X-DB-Backend: $b" \
    https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/suggestions?page=1\&size=1 | head -c 200
  echo
done

# 2. 同一人群包，两种后端对比延迟
CROWD_ID=crowd_dinner_spicy_20260625_a3f2
for b in hbase mysql; do
  echo -n "$b: "
  curl -s -o /dev/null -w "%{time_total}s\n" -H "X-DB-Backend: $b" \
    "https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/${CROWD_ID}?page=1&size=100"
done
```

**前端操作**：在 crowd-frontend（`https://<id>-crowd.cdp.bbt.sspu.edu.cn`）顶部下拉切换后端，做查询/导出/扩展，对比响应。详细对比实验见 [教程 2](02-database-compare.md) §6。

**数据形态变化**：存储内部格式（HBase Cell / 关系行 / 图节点 / BSON 文档）→ 统一 REST JSON 响应。

---

## 9. DolphinScheduler 编排

整条链路用 DolphinScheduler（DS）串成可定时/手动触发的 workflow。

### 9.1 DS 访问与项目

- **URL**：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
- **学生 project**：`db-course-<id>`（onboarding 时由 `scripts/ds-onboard-student.py <id>` 创建）
- **教师公用 project**：`bigdata-mxk`（`scripts/dolphinscheduler-orchestrate.py --clean` 部署整套）

### 9.2 公用层预置 workflow（教师侧）

`scripts/dolphinscheduler-orchestrate.py` 创建 11 个 workflow（每个是 SHELL 任务，封装 spark-submit / java -jar / curl）：

| Workflow | 类型 | Cron (Asia/Shanghai) | 作用 |
|----------|------|----------------------|------|
| `init-hive-tables` | spark-sql | 手动 | DROP/CREATE ods/dws/ads 库 + 表 |
| `data-generator` | node ×2 | 手动 | 跑 data-generator + 校验数据量 |
| `mysql-to-ods-dim` | spark-submit ×2 | `02:10` | 维表 schema migrate → MySQLToOdsJob |
| `kafka-to-ods` | spark-submit | `02:00` | KafkaToOdsJob |
| `tag-extraction` | spark-submit | `02:30` | TagExtractionJob |
| `crowd-compute` | spark-submit | `03:00` | CrowdComputeJob（HBase via ZK quorum） |
| `neo4j-graph-build` | java -jar | `03:00` | GraphBuildJob |
| `als-rec` | spark-submit | `04:00` | ALSRecJob（4 exec × 2 cores × 8g） |
| `crowd-expand` | java -cp | `04:00` | CrowdExpandProcedure（读 `t_crowd_meta`） |
| `redis-cache-warm` | curl | `04:30` | 调 crowd-api `/api/crowd/cache/warmup` |
| `flink-streaming-etl` | flink REST ×2 | 手动 | 上传 jar + run Flink 流作业 |

### 9.3 学生侧：手动跑通全链路

学生用自己的 DS 账号登录，进入 project `db-course-t01`：

1. **首次建表**：新建 workflow，加一个 SHELL 任务，跑 `init-hive-tables` 的 spark-sql DDL（复制 `config/hive-ddl.sql`）。
2. **生成数据**：手动触发 `data-generator` workflow（或在公用层跑完后你的 topic 已有数据）。
3. **跑流式**：手动触发 `flink-streaming-etl`（提交到 YARN）。
4. **跑批**：依次手动运行 `kafka-to-ods` → `tag-extraction` → `crowd-compute` → `neo4j-graph-build` → `crowd-expand`。
5. **校验**：每步完成后用阶段 5/6/7 的验证命令检查产出。

**SHELL 任务模板**（粘贴 spark-submit 命令即可，完整模板见 [`connection-strings.md` §6](../deployment/connection-strings.md#6-spark-submit)）。

!!! tip "DS API Token"
    DS API 鉴权用 token。学生侧脚本通过环境变量 `DS_URL` / `DS_TOKEN` 注入。若报 `token invalid`：在 DS UI 重新生成 token，再 `export DS_TOKEN=<new>` 后重跑 `ds-onboard-student.py`。

---

## 10. 验证检查点（每阶段汇总）

把下面这张表当作"通关检查单"，每个阶段跑完都来验证一遍。

| 阶段 | 验证命令 | 预期 |
|------|---------|------|
| 1 数据生成 | `mysql -e "SELECT COUNT(*) FROM t_user"` | `> 0` 且持续增长 |
| 2 业务写入 | `tail events.log` | 持续有新 JSON 行 |
| 3 Flume→Kafka | `kafka-console-consumer --topic track-raw-t01 --max-messages 3` | 输出 3 条 JSON |
| 4 Flink ETL | `yarn application -list \| grep flink`；`hdfs dfs -ls .../ods/track_event/$(date +%Y%m%d)` | running + 分桶目录有文件 |
| 5 Spark 批 | `spark-sql -e "SELECT COUNT(*) FROM ods.ods_track_event WHERE dt='...'"` | `> 0` |
| 5 标签 | `spark-sql -e "SELECT COUNT(*) FROM dws.dws_user_tag WHERE dt='...'"` | `> 0` |
| 5 人群包 | `spark-sql -e "SELECT COUNT(DISTINCT crowd_id) FROM ads.ads_crowd_packet"` | `> 0`（38 种） |
| 6 HBase 落库 | `hbase shell -n -e "scan 'crowd:t01_packet', {LIMIT => 5}"` | 有 5 行 |
| 6 Neo4j 图 | `cypher-shell "MATCH (n) RETURN COUNT(*)"` | `> 0` |
| 7 服务 | `curl crowd-api health` ×4 | 全 200 |
| 7 业务对比 | curl `/api/crowd/<crowd_id>` 切 hbase/mysql | 返回数据，延迟差异明显 |

---

## 11. 常见卡点

### 11.1 spark/flink on YARN 连学生 ns 服务必须 FQDN {#spark-flink-yarn-fqdn}

**症状**：Spark driver 报 `UnknownHostException: mongodb-svc` 或 `neo4j-svc`。

**原因**：driver 跑在公用 YARN（`10.100.1.114:8032`），不在学生 ns，DNS 短名解析不了。

**解决**：必须用 **FQDN**：

```bash
--mysql-url "jdbc:mysql://mysql-svc.db-course-t01.svc.sspu.local:3306/..."
# 而不是 mysql-svc:3306
```

完整对照见 [`connection-strings.md` §5](../deployment/connection-strings.md#5)。

### 11.2 DNS 后缀是 `svc.sspu.local`，不是默认的 `cluster.local`

**症状**：跨 ns FQDN 写成 `xxx.cluster.local` 解析失败。

**原因**：本集群 DNS 后缀被改为 `svc.sspu.local`。

**解决**：所有跨 ns FQDN 用 `<svc>.<ns>.svc.sspu.local`。

### 11.3 jar 必须先上传到 HDFS

**症状**：`spark-submit` 报 `File does not exist: /db-course/t01/jars/xxx.jar`。

**解决**：

```bash
kubectl -n bigdata-infra-mxk cp target/xxx.jar hdfs-namenode-0:/tmp/
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -put /tmp/xxx.jar /db-course/t01/jars/
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -ls /db-course/t01/jars/    # 确认存在
```

### 11.4 Hive ODS 维表缺失

**症状**：`TagExtractionJob` 报 `Table or view not found: ods.t_menu_item`。

**原因**：`config/hive-ddl.sql` 没定义 `ods.t_restaurant / t_menu_item / t_order`——这三个维表由 DS `init-hive-tables` workflow 内联 DDL 创建，且 `mysql-to-ods-dim` 每次 run 会重建 `ods.t_menu_item` 加 `meal_time_tag` 列。

**解决**：先跑 `mysql-to-ods-dim` 再跑 `tag-extraction`。

### 11.5 HBase 表名带 id 前缀

**症状**：CrowdComputeJob 写入失败或 crowd-api 查询返回空。

**原因**：默认 `--hbase-table crowd_packet` 是公用命名空间下的总表；学生隔离用 `crowd:<id>_packet`（namespace `crowd`，表名 `<id>_packet`）。

**解决**：

```bash
--hbase-namespace crowd --hbase-table t01_packet
# 对应 HBase 表全名: crowd:t01_packet
```

### 11.6 Flink 1.12 + 公用 YARN 的兼容性

**症状**：Flink on YARN 启动失败，日志提到 `FLINK-24634`。

**原因**：Flink 1.13+ 在 serverless/混部 YARN 上有已知 bug。

**现状**：本系统 Flink 跑在 **standalone K8s 集群**（`flink-jobmanager.bigdata-infra-mxk.svc.cluster.local:8081`），通过 Flink REST `/jars/upload` + `/jars/{id}/run` 提交，而不是 `-m yarn-cluster`。`scripts/dolphinscheduler-orchestrate.py` 的 `flink-streaming-etl` workflow 已封装好这条路径。

### 11.7 BulkLoad 是死代码

**症状**：期待 BulkLoad 加速但发现日志显示走的是 Put。

**原因**：`CrowdComputeJob.writeToHBaseBulkLoad` 实际会降级到 `writeToHBase`（逐行 Put）。

**教学讨论**：这是有意的简化——BulkLoad 需要先生成 HFile 再 `bulkLoadHFiles()` 挂载，代码复杂度高。教学场景数据量（百万级）Put 已经够用；工业级亿级数据应启用 BulkLoad 绕过 WAL。

---

## 12. 进阶：从头到尾一次跑通（mini 脚本）

把 demo 数据规模的端到端跑通用一个脚本串起来（适合冒烟测试，**不要**用 production profile）：

```bash
#!/bin/bash
# 在公用 ns 的 dolphinscheduler-worker Pod 内执行
set -e
ID=t01
DT=$(date +%Y%m%d)
HDFS_NS=hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000
JARS=/db-course/$ID/jars

# ① 数据生成（demo, 1000 用户）
node /opt/data-generator/master-coordinator.js --profile demo --mode http &

# ② 等 events.log 增长 60s
sleep 60

# ③ Flume 已是 sidecar, 自动 tail → kafka track-raw-t01

# ④ Flink ETL（假设已通过 DS 提交并 running）

# ⑤ Spark 批：建表 → 维表 → ODS → 标签 → 人群包
spark-sql -f config/hive-ddl.sql
spark-submit --master yarn --deploy-mode cluster ... --class com.db.course.spark.MySQLToOdsJob $JARS/db-course-spark.jar --dt $DT
spark-submit --master yarn --deploy-mode cluster ... --class com.db.course.spark.KafkaToOdsJob $JARS/db-course-spark.jar --dt $DT --topic track-raw-$ID
spark-submit --master yarn --deploy-mode cluster ... --class com.db.course.spark.TagExtractionJob $JARS/db-course-spark.jar --dt $DT
spark-submit --master yarn --deploy-mode cluster ... --class com.db.course.spark.CrowdComputeJob $JARS/db-course-spark.jar --dt $DT --student-id $ID --hbase-table ${ID}_packet

# ⑥ Neo4j 图构建
$JAVA_HOME/bin/java -jar $JARS/neo4j-graph-build.jar --dt $DT --neo4j-uri bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687 --mysql-url "jdbc:mysql://mysql-svc.db-course-$ID.svc.sspu.local:3306/db_course_dining_$ID" ...

# ⑦ 服务验证
for b in hbase mysql neo4j mongo; do
  curl -s -H "X-DB-Backend: $b" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/suggestions?page=1\&size=3 | head -c 200; echo
done
echo "DONE"
```

把每段 `...` 替换成完整的 spark-submit conf（参考阶段 5.4 的模板）。

---

## 下一步

完成全流程跑通后：

- 回到 [教程 2: 数据库对比实验](02-database-compare.md) 做更深入的对比实验，体会每段流水线"为什么用这个数据库"。
- 阅读 [教程 7: 点餐平台](07-dining-platform.md) 了解系统 A，或 [系统架构总览](../architecture/overview.md) 了解整体设计 理解整体设计原则（Lambda 架构、跨系统解耦、`@Profile` 切换）。
- 阅读 [Helm 多租户部署设计](../superpowers/specs/2026-06-24-helm-multi-tenant-deployment-design.md) 了解底层隔离机制。

---

Co-Authored-By: Claude <noreply@anthropic.com>
