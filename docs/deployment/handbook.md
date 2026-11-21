# 自行部署与打包（进阶 · 可选）

!!! abstract "本页定位"
    本页给**有余力自己部署、打包、运维**的同学参考（公用层部署、jar 打包上传、后端切换原理、故障排查等）。标准教学下，集群环境已由**教师预置**、jar 由 **GitLab CI 自动打包上传 DolphinScheduler**，普通同学**只需跟着【教学实验】走**即可：[`tutorial/01-overview.md`](../tutorial/01-overview.md)。

> 面向教师与进阶学生的部署/打包手册。涵盖公用层部署、学生 onboarding（命名资源 + DS 账号）、数据库后端切换（应用层拦截器模型）、作业开发与提交、卸载清理与故障排查。

---

## 1. 概述

本项目是一个**教学型大数据实验平台**，核心目标是让学生**对比不同数据库后端（HBase / MySQL / Neo4j / Mongo）在人群包计算场景下的性能与表达力差异**。采用**全公用 + `<id>` 隔离**架构：

- **公用层**（namespace `bigdata-infra-mxk`，教师部署 1 次，全集群共享）：前端（dining-fe / crowd-fe / assets-server）、共享后端（dining-api / data-volume-api）、**单实例 crowd-api**（启动时同时装载 crowd / graph / ad 三维全部后端实现，后端选择由应用层 `StorageBenchmarkInterceptor` 在请求级别解析）、大数据中间件（hdfs / yarn / kafka / hbase / zookeeper / dolphinscheduler）、关系/缓存/文档/图中间件（mysql / redis / mongodb / neo4j / hive）、nginx-strategy 网关（仅转发）、监控（prometheus / grafana）。
- **计算层**：Spark / Flink 作业提交到公用 YARN（`10.100.1.114:8032`），不部署 k8s 计算集群；作业统一通过 DolphinScheduler 调度。
- **学生身份**：**前端输入的 `<id>`**（不是 SSO/登录），通过 `X-Student-Id` header 传给后端。HDFS / HBase / MySQL crowd / Hive / Redis 按 `<id>` 拼库名/表名/目录/key 做命名隔离；**Kafka、MongoDB、Neo4j 是共享的，没有 per-student 隔离**。**没有学生 namespace**。

学生在前端通过"三维后端选择器"（crowd / graph / ad）发 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` header（或保持默认走学生默认配置），由 crowd-api 拦截器在同一实例内挑选对应实现，直观对比同一业务在不同数据库上的响应；通过"我的ID"输入框（`X-Student-Id`）实现每人数据互不影响。

### 1.1 每个 `<id>` 的资源清单（全公用 + 命名隔离）

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`student01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/student01/` |
| Kafka | 公用集群 | **共享 topic + 消费组隔离** | `track-raw` / `track-clean`，消费组 `flink-track-etl-student01` |
| HBase | 公用集群 | 表前缀（namespace `default`） | `default:student01_tag` / `default:student01_packet` |
| MySQL | 公用实例 | dining 共享；crowd 按库名 | `db_course_dining`（共享）/ `db_course_crowd_student01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:student01:20260626` |
| MongoDB | 公用实例 | **共享 db** | `db_course_crowd`（无 per-student 隔离） |
| Neo4j | 公用实例（Community 单 db） | **无 per-student 隔离** | 公用 `:User{user_id}`；没有 `student_id` 属性 |
| Hive | 公用实例 | 库名 | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads` |
| Hive metastore | 公用实例 | 共享 | 所有学生共用一个 metastore |
| DolphinScheduler | 公用 | project 名 | `db-course-student01` |
| Flink 作业 | 公用 YARN | consumer group | `flink-track-etl-student01` |
| Spark 作业 | 公用 YARN | —（作业内按 `<id>` 读写上述资源） | — |

**关键含义**：Onboarding 不部署任何中间件，只在公用实例里创建上述"逻辑命名资源"。

---

## 2. 环境前提

| 工具 | 版本/要求 | 用途 |
|------|----------|------|
| `helm` | v3.10+（验证用 v4.0.4） | 公用层部署 chart |
| `kubectl` | 与集群版本匹配 | 操作 K8s 资源 |
| `kubeconfig` | 指向 BBT 集群 | 文件 `student.yaml`（学生）/ `teacher.yaml`（教师），Rancher 集群 `bbt.sspu.edu.cn` |
| `python3` | 3.8+ | 运行 `scripts/ds-onboard-student.py`（DS onboarding） |
| JDK 21 | `java-1.21.0-openjdk` | **Spring Boot 应用**（dining-api/crowd-api）构建 |
| JDK 8 | `java-1.8.0-openjdk` | **大数据作业**（Spark/Flink）构建与运行 |
| 镜像仓库 | `harbor.bbt.sspu.edu.cn/sspu` | 拉取 `dining-api`/`crowd-api`/`data-generator` 等镜像 |

切换 JDK 示例：

```bash
# Spring Boot 应用构建
export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64
mvn clean package -DskipTests

# 大数据作业构建
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
mvn clean package -DskipTests
```

---

## 3. 教师：部署公用层

公用层部署到命名空间 `bigdata-infra-mxk`，**全集群共享**。但要注意 `deploy-infra.sh` 只覆盖 **infra 组件**：

1. **infra 层**（DolphinScheduler / Kafka / HBase / ZooKeeper）—— `deploy-infra.sh` 用 `profiles/infra.yaml` 渲染（`tenant: {}`）。
2. **HDFS / YARN** —— 由集群外部提供（`values.yaml` 的 `hdfs.nnHost` / `yarn.rmAddress`），chart 不部署。
3. **MySQL / Redis / MongoDB / Neo4j、dining-api / crowd-api / 前端 / nginx** —— **不由 `deploy-infra.sh` 渲染**，需要单独部署或确认集群中已存在；`neo4j-mongodb.yaml` 只覆盖 Neo4j/Mongo 这一部分。

> 注：旧版"4 个 crowd-api 实例（`crowd-api-hbase/mysql/mysql-graph/mysql-json`）+ `crowd-api-backends.yaml` + nginx `X-DB-Backend` 路由"模型已废弃，`crowd-api-backends.yaml` 已删除。现在 crowd-api 是**单实例**，后端选择下沉到应用层 `StorageBenchmarkInterceptor`（见 §5），nginx 只做转发。
>
> 已知差异：Helm tenant 模板的 helper 仍按 `track-raw-<tenant.id>` / `crowd:<tenant.id>_*` 拼（`_helpers.tpl` 的 `db-course.kafkaTopic` / `db-course.hbaseTableTag` / `db-course.hbaseTablePacket`），与标准全公用部署实际使用的共享 `track-raw` / `default:<id>_*` 不一致。这些 helper 只在启用 tenant 层时生效；标准教学路径不启用 tenant，以 `scripts/dolphinscheduler-orchestrate.py` 为准。

### 3.1 首次部署或灾备重建

```bash
# (1) 只部署 infra 层：DolphinScheduler / Kafka / HBase / ZooKeeper
bash deploy/helm/deploy-infra.sh --rebuild

# (2) 按需部署 Neo4j + MongoDB（crowd-api 的 graph / ad 维度依赖）
kubectl apply -f deploy/k8s/app/neo4j-mongodb.yaml

# (3) 应用层（MySQL/Redis/dining-api/crowd-api/前端/nginx）不在 deploy-infra.sh 里，
#     需按集群现有 Helm release/清单单独部署，或确认已存在：
kubectl -n bigdata-infra-mxk get deploy,sts,svc | grep -E "mysql|redis|dining-api|crowd-api|frontend|nginx"
```

`deploy-infra.sh` 底层执行：

```bash
helm upgrade --install db-course-infra deploy/helm/db-course \
  -n bigdata-infra-mxk \
  -f deploy/helm/db-course/profiles/infra.yaml \
  --create-namespace
```

### 3.2 验证公用层就绪

```bash
bash deploy/helm/deploy-infra.sh --status
```

应看到 dolphinscheduler / kafka / hbase / zookeeper 的 StatefulSet/Deployment 全部 `READY`（HDFS/YARN 在集群外部，不在这个 release 里）。

```bash
# 确认 infra 之外的组件是否已存在（deploy-infra.sh 不会创建它们）
kubectl -n bigdata-infra-mxk get pods | grep -E "mysql|redis|dining-api|crowd-api|nginx|crowd-fe|dining-fe|assets|neo4j|mongo"
kubectl -n bigdata-infra-mxk get svc  | grep -E "crowd-api-svc|neo4j-svc|mongodb-svc"
# 期望看到单个 crowd-api-svc（不再有 crowd-api-hbase/mysql/mysql-graph/mysql-json 四个 Service）
```

> 注：公用组件一旦就绪通常长期运行，常规教学流程**无需**反复 `--rebuild`，除非灾备恢复或镜像升级。

---

## 4. 学生：onboarding（按 `<id>` 创建命名资源）

每个学生用自己的 `<id>` onboarding。**注意：onboarding 不创建 namespace、不部署任何中间件**——它只在公用中间件实例里按 `<id>` 创建逻辑命名资源（MySQL 库 / HBase 表 / Kafka topic / HDFS 目录 / Mongo db）+ 调 DS 脚本建账号与 project。

> **⚠️ 脚本创建的资源和实际作业使用的资源并不完全一致**：实际 Spark/Flink 作业读共享 `db_course_dining`、共享 `track-raw` / `track-clean`、`default:<id>_*`、共享 `db_course_crowd`；脚本额外创建的 `db_course_dining_<id>`、`track-raw-<id>`、`crowd:<id>_*`、`db_<id>` 目前大多空置。以 `scripts/dolphinscheduler-orchestrate.py` 的 getter 为准。

### 4.1 执行 onboarding

```bash
# 以 id=student01 为例
bash deploy/helm/onboard-student.sh student01
```

该脚本依次完成（全部针对公用 ns `bigdata-infra-mxk` 的中间件 Pod）：

1. **MySQL**：建库 `db_course_dining_student01` / `db_course_crowd_student01`（`CREATE DATABASE IF NOT EXISTS`，幂等）。注意 dining 这套库实际未被作业使用，作业读共享 `db_course_dining`。
2. **HBase**：建表 `crowd:student01_tag` / `crowd:student01_packet`（已存在则忽略）。注意实际作业写的是 `default:student01_tag` / `default:student01_packet`。
3. **Kafka**：脚本建的是 `track-raw-student01` / `track-clean-student01`（`--create --if-not-exists`）；但实际作业消费/生产的是共享 `track-raw` / `track-clean`，所以这两个按学生 topic 目前空置。
4. **HDFS**：建目录 `/db-course/student01/{warehouse,hive-warehouse,jars}`。注意 DS 的 `init-hive-tables` 实际把 Hive 库表建在 `/user/hive/warehouse/student01_*.db`，`hive-warehouse/` 目前主要是 Helm 旧模板使用。
5. **Hive**：`student01_ods` / `student01_dws` / `student01_ads` 由 `init-hive-tables` 工作流创建；`student01_dwd` 目前不会自动建，需手工建（见实验 5）。
6. **MongoDB**：建 db `db_student01`（含 `ad_creatives` 集合）。注意实际共享库是 `db_course_crowd`。
7. **Neo4j**：Community 单 db，**没有** `student_id` 属性隔离；图数据是公用的。
8. **DolphinScheduler**：调 `scripts/ds-onboard-student.py student01` 建 DS 用户 `student-<id>`（id=student01 时为 `student-student01`）+ project `db-course-student01` + 参数化 workflow。

### 4.2 查看分配资源

onboarding 成功后控制台会打印类似信息：

| 资源 | 值（id=`student01`） |
|------|-------------|
| Namespace | `bigdata-infra-mxk`（**公用，不创建学生 ns**） |
| MySQL 库 | `db_course_dining`（共享，作业实际使用）/ `db_course_crowd_student01` |
| HBase 表 | `default:student01_tag` / `default:student01_packet`（作业实际使用） |
| Kafka topic | `track-raw` / `track-clean`（共享） |
| HDFS 根 | `/db-course/student01/` |
| Hive 库 | `student01_ods` / `student01_dwd` / `student01_dws` / `student01_ads`（DWD 需手工建） |
| Mongo db | `db_course_crowd`（共享，作业实际使用） |
| Neo4j | 公用 `:User{user_id}`，无 per-student 隔离 |
| Redis key | `track:counter:total:student01:<dt>` |
| Flink group | `flink-track-etl-student01` |
| DS project | `db-course-student01` |

```bash
# 查询该 id 的命名资源是否就绪
bash deploy/helm/onboard-student.sh student01 --status
```

!!! note "不会有学生 namespace"
    `kubectl get ns` **不应**出现 `db-course-student01`。所有命名资源都在公用 ns 的中间件 Pod 内创建。如出现学生 ns，说明是旧版脚本残留，请用 `--uninstall` 清理（见 §7）。

### 4.3 登录 DolphinScheduler

浏览器打开 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，使用 onboarding 分配的 `student-<id>` 账号登录，进入 project `db-course-student01`。

---

## 5. 数据库后端切换（核心教学使用）

这是本平台的核心教学交互——让学生对比**同一业务在不同数据库后端上的响应**。当前采用**单实例 + 应用层拦截器**模型：crowd-api 只有一个实例，所有三维后端实现同时装载；后端选择由 `StorageBenchmarkInterceptor` 在请求级别解析。

### 5.1 工作原理

```
学生浏览器 (crowd-fe)
   │  ① 顶部三维选择器（人群 / 图 / 广告）或"我的ID"
   │  ② axios 拦截器给每个请求加 header:
   │       X-Student-Id: <id>
   │       X-Crowd-Backend / X-Graph-Backend / X-Ad-Backend: <选择> (可选)
   ▼
nginx-strategy 网关 (公用 ns, 仅转发)
   ▼
crowd-api-svc (公用 ns, 单实例)
   │  ③ StorageBenchmarkInterceptor.preHandle 按三维解析后端标识
   │     → 写入 StorageContext
   │  ④ Service 实现按 @StorageBackend(...) 激活对应实现
   ▼
公用 HBase / MySQL / Neo4j / Mongo
   │  ⑤ afterCompletion 写响应头 X-Backend / X-Latency-Ms
   ▼
学生浏览器观察延迟与结果
```

### 5.2 使用步骤

1. 打开 crowd-frontend（广告后台/看板），在顶部输入"我的ID"（如 `student01`）。
2. 用**三维后端选择器**选 crowd / graph / ad 各自的后端（或保持默认走学生默认配置）。
3. 操作人群包查询/导出/图表，观察响应头 `X-Backend` 与 `X-Latency-Ms`。
4. 切换到另一组后端，重复操作，对比**延迟、结果表达力、适用场景**。
5. 想给某学生**持久化默认后端**（下次进入自动应用）：用 `POST /api/admin/storage-default`（crowd-api，见 §5.4）。

### 5.3 三维 × 后端标识 + 解析优先级

crowd-api 把存储拆成三个**独立维度**，每个请求三维各自解析、各自激活对应实现：

| 维度 | 可选后端标识 | 对应中间件 |
|------|------------|-----------|
| **crowd**（人群包查询） | `hbase` / `mysql` | 公用 HBase / 公用 MySQL |
| **graph**（图查询/N 度扩展） | `neo4j` / `mysql-graph` | 公用 Neo4j / 公用 MySQL（递归 CTE） |
| **ad**（广告创意读） | `mongo` / `mysql-json` | 公用 MongoDB / 公用 MySQL（JSON 列存） |

**每个维度的后端解析优先级**（在 `StorageBenchmarkInterceptor.preHandle` 中执行）：

1. **显式请求 header**：`X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`（最高优先级，临时覆盖）。
2. **学生默认**：当请求带 `X-Student-Id` 时，读 Redis 键 `storage:default:<sid>:<dim>`（由 `DefaultBackendService` 查询，前端选择器走 `POST /api/admin/storage-default` 写入）。
3. **公共默认**：未带学生 ID 或学生未设默认时，读公共默认配置。
4. **兜底**：以上都缺失时，`crowd=hbase` / `graph=neo4j` / `ad=mongo`。

> 关键变化：服务实现不再用 Spring `@Profile` 激活，而是用自定义注解 **`@StorageBackend("mysql")`**（注解只有 `value`，维度由实现的接口决定：`CrowdQueryService` → crowd，`GraphQueryService` → graph，`AdCreativeReadService` → ad）。拦截器把解析结果写入 `StorageContext`，应用层据此在请求级别挑选实现，互不干扰。响应统一带 `X-Backend`（crowd 维度代表值）+ `X-Latency-Ms` 头，便于前端/抓包观察延迟。

### 5.4 命令行验证

```bash
# 通过 nginx 网关访问，带 X-Student-Id + 三维 header 切换后端（替换为实际域名）
# 临时覆盖某维度（最高优先级），用 -sD - 打印响应头看 X-Backend / X-Latency-Ms
curl -sD - -H "X-Student-Id: student01" -H "X-Crowd-Backend: mysql" \
  http://test3.bbt.sspu.edu.cn/api/crowd/list

# 图扩展是 POST + JSON body
curl -sD - -X POST -H "Content-Type: application/json" \
  -H "X-Student-Id: student01" -H "X-Graph-Backend: mysql-graph" \
  -d '{"seed_crowd_id":"crowd_x","expand_depth":2,"expand_type":"co_visit","limit":100}' \
  http://test3.bbt.sspu.edu.cn/api/crowd/graph/expand

# 广告创意是路径参数 /api/ad/creative/{adId}
curl -sD - -H "X-Student-Id: student01" -H "X-Ad-Backend: mysql-json" \
  http://test3.bbt.sspu.edu.cn/api/ad/creative/c01
# 响应头示例:
#   X-Backend: mysql
#   X-Latency-Ms: 37

# 给学生 student01 设置默认后端（前端选择器内部即调此接口）
curl -X POST http://test3.bbt.sspu.edu.cn/api/admin/storage-default \
  -H "Content-Type: application/json" \
  -H "X-Student-Id: student01" \
  -d '{"crowd":"mysql","graph":"neo4j","ad":"mongo"}'
# 之后 student01 的请求若不带显式 header，自动走上述默认（Redis: storage:default:student01:<dim>）

# 直连单实例 crowd-api 做健康检查（不再有 hbase/mysql/mysql-graph/mysql-json 四个 Service）
curl http://crowd-api-svc:8081/actuator/health
```

---

## 6. 学生：开发与提交流程

!!! warning "作业必走 DolphinScheduler"
    学生所有 spark/flink 作业**必须通过 DolphinScheduler 调度**，不在本地直跑 `spark-submit`/`flink run`。DS workflow 按 `<id>` 参数化所有资源名（topic / mysql / hbase / flink group / hive 库 / jar 路径），确保隔离且可追溯。下面手动模板仅供调试与理解。

### 6.1 编写作业

参考仓库 `db-course-spark`（Scala）与 `db-course-flink`（Java）模块：

- Spark：`db-course-spark/src/main/scala/com/db/course/spark/`（`KafkaToOdsJob`、`TagExtractionJob`、`CrowdComputeJob` 等）
- Flink：`db-course-flink/src/main/java/`（`TrackEventEtlJob` 流式 ETL）

### 6.2 打包 jar

```bash
# Spark（JDK 8）
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
cd db-course-spark && mvn clean package -DskipTests
# 产物: target/db-course-spark-*.jar

# Flink（JDK 8）
cd db-course-flink && mvn clean package -DskipTests
```

### 6.3 上传 jar 到 HDFS

Spark/Flink 作业在公用 YARN 上以 `cluster` 模式运行，jar 必须先放到该学生 HDFS 目录 `/db-course/<id>/jars/`：

```bash
# 1) 拷贝到 namenode Pod 的临时目录
kubectl cp db-course-spark-1.0.0.jar \
  hdfs-namenode-0:/tmp/db-course-spark.jar -n bigdata-infra-mxk

# 2) 在 namenode 内 put 到学生 HDFS 目录
kubectl exec hdfs-namenode-0 -n bigdata-infra-mxk -- \
  hdfs dfs -put -f /tmp/db-course-spark.jar /db-course/student01/jars/

# 3) 验证
kubectl exec hdfs-namenode-0 -n bigdata-infra-mxk -- \
  hdfs dfs -ls /db-course/student01/jars/
```

> 注：namenode Pod 名以实际为准（`kubectl -n bigdata-infra-mxk get pod -l app.kubernetes.io/name=hdfs`）。

### 6.4 在 DolphinScheduler 编排 workflow

在 project `db-course-student01` 里查看 onboarding 预生成的 workflow；如需自定义，新建 workflow 添加 **SHELL 任务**，任务脚本里写 `spark-submit` 或 `flink run` 命令。完整命令模板见 [`connection-strings.md`](./connection-strings.md#6-spark-submit)。

关键提示：

- **Spark/Flink driver 运行在公用 YARN（10.100.1.114）**，连接所有服务（HDFS/HBase/Kafka/MySQL/Mongo/Neo4j）**必须用 FQDN**（`*.bigdata-infra-mxk.svc.sspu.local`），不能用短名。
- 集群 DNS 后缀是 `sspu.local`（`svc.sspu.local`），不是默认的 `cluster.local`。
- 所有作业带 `--student-id student01`，作业内拼 HBase 表名（`default:student01_packet`）、MySQL 库名（`db_course_crowd_student01`）、Kafka topic（共享 `track-raw`）、Redis key 前缀（`track:counter:total:student01:<dt>`）等。DS workflow 自动参数化，无需手写。

### 6.5 提交并查看结果

- 提交 workflow → 作业在公用 YARN 运行。
- 结果落点：
  - **HBase**：`default:student01_tag`、`default:student01_packet`（人群标签/人群包宽表）
  - **公用 MySQL**：`db_course_crowd_student01`（按 `<id>` 隔离的库；dining 共享 `db_course_dining`）
  - **HDFS**：Flink JSON 落盘在 `/db-course/student01/warehouse/ods/track_event/`；Hive ODS/DWS/ADS 表数据在 `/user/hive/warehouse/student01_{ods,dws,ads}.db/`（`init-hive-tables` 的 `$WH`）
  - **MongoDB**：`db_course_crowd`（共享，广告创意）
  - **Neo4j**：公用 `:User{user_id}` 图（无 per-student 隔离）
  - **Grafana**：`https://grafana.cdp.bbt.sspu.edu.cn`（看延迟/吞吐指标）
- **查看自己的数据量**：命令行 `./scripts/student-data-volume.sh student01` 一键聚合，或前端 `/dashboard/my-data` 看板。
- 在前端通过**数据库后端选择器**（§5）切换后端，观察 Spark 写入的结果在不同数据库上的查询表现。

---

## 7. 卸载/清理

```bash
bash deploy/helm/onboard-student.sh student01 --uninstall
```

该脚本删除该 `<id>` 在公用中间件里的**命名资源**（中间件本身保留）。脚本实际行为与“作业真实使用的资源”有一处关键错位，执行前务必确认：

- **MySQL**：`DROP DATABASE IF EXISTS db_course_dining_student01` / `db_course_crowd_student01`。`db_course_crowd_student01` 是真实计算结果，删了就没了；共享 `db_course_dining` 不受影响。
- **HBase**：脚本删的是 onboarding 创建的 `crowd:student01_tag` / `crowd:student01_packet`；实际作业写的是 `default:student01_tag` / `default:student01_packet`，**这两张表不会被删**，需手动清理（确认没有其他学生依赖后）。
- **Kafka**：脚本删的是 onboarding 创建的 `track-raw-student01` / `track-clean-student01`，**不是共享的 `track-raw` / `track-clean`**，所以不会影响其他学生。
- **HDFS**：`hdfs dfs -rm -r -f /db-course/student01`。
- **MongoDB**：脚本删的是 onboarding 创建的 `db_student01`；共享 `db_course_crowd` 不受影响。

需**手动清理**的项：

```bash
# HBase 实际作业表（确认无其他依赖后）
kubectl -n bigdata-infra-mxk exec <hbase-master-pod> -- hbase shell -n
# disable 'default:student01_tag'; drop 'default:student01_tag'
# disable 'default:student01_packet'; drop 'default:student01_packet'

# Neo4j：没有 student_id 隔离，图是公用的；不要按 student_id 删节点。
# 如果确实要清理该学生的图数据，需要先有明确的 per-student 标记（当前没有）。

# DolphinScheduler project（DS API 或 Web UI 手动删）
# 在 DS Web UI 删除 project db-course-student01
```

!!! note "不删除 namespace"
    onboarding 从未创建过学生 namespace，所以卸载时也**不执行** `kubectl delete namespace`。所有清理都在公用 ns 的中间件 Pod 内完成。

---

## 8. 故障排查

### 8.1 连接失败 / DNS 解析失败

- 检查 FQDN 后缀：本集群是 `svc.sspu.local`，**不是**默认的 `svc.cluster.local`。
- 错误示例：Spark driver 里 `mysql-svc:3306` 解析失败 → 改成公用 MySQL FQDN `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306`。
- 所有中间件都在公用 ns，FQDN 一律 `*.bigdata-infra-mxk.svc.sspu.local`（详见 [连接串 §2](./connection-strings.md#2-fqdn)）。
- 在 Pod 内验证：`kubectl exec <pod> -n bigdata-infra-mxk -- nslookup mysql-svc.bigdata-infra-mxk.svc.sspu.local`

### 8.2 DolphinScheduler 鉴权失败

- DS API Token 通过环境变量 `DS_TOKEN` 注入。`onboard-student.sh` 内部调用 `scripts/ds-onboard-student.py`，该脚本读取 `DS_URL` / `DS_TOKEN`。
- 若报 `token invalid`：在 DS UI 重新生成 token，再 `export DS_TOKEN=<new-token>` 后重跑。
- 默认 `DS_URL=http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`。

### 8.3 前端切后端无响应 / 404

crowd-api 已改为**单实例 + 应用层拦截器**模型（见 §5），不再有 4 个 `crowd-api-<backend>-svc`，nginx 也不再按 `X-DB-Backend` 路由。排查按新模型走：

- **crowd-api 单实例是否健康**：确认 `crowd-api-svc` 已部署且 Pod 就绪：
  ```bash
  kubectl -n bigdata-infra-mxk get deploy,svc -l app=crowd-api
  # 应看到单个 crowd-api-svc（不再有 hbase/mysql/mysql-graph/mysql-json 四套）
  kubectl -n bigdata-infra-mxk logs deploy/crowd-api | grep -E "Started|StorageBenchmark"
  ```
- **拦截器是否读到三维 header**：请求必须带 `X-Student-Id`（否则走公共默认/兜底），可选带 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` 临时覆盖。手动验证并查看响应头：
  ```bash
  curl -sD - -H "X-Student-Id: student01" -H "X-Crowd-Backend: mysql" \
    http://test3.bbt.sspu.edu.cn/api/crowd/list
  # 应出现响应头 X-Backend: mysql 与 X-Latency-Ms: <n>
  ```
- **学生默认后端是否生效**：若前端不带显式 header 但切换无变化，检查 Redis 里学生默认键：
  ```bash
  kubectl -n bigdata-infra-mxk exec <redis-pod> -- redis-cli GET storage:default:student01:crowd
  kubectl -n bigdata-infra-mxk exec <redis-pod> -- redis-cli GET storage:default:student01:graph
  kubectl -n bigdata-infra-mxk exec <redis-pod> -- redis-cli GET storage:default:student01:ad
  # 为空则用前端选择器或 POST /api/admin/storage-default 设置（见 §5.4）
  ```
- **公用 Neo4j / MongoDB 是否就绪**：graph / ad 维度依赖公用 Neo4j / MongoDB：
  ```bash
  kubectl -n bigdata-infra-mxk get sts neo4j mongodb
  ```

### 8.4 onboarding 命名资源初始化失败

- 现象：`onboard-student.sh <id>` 报某中间件 Pod 找不到或建库/建表失败。
- 排查：先确认公用层就绪 `bash deploy/helm/deploy-infra.sh --status` 全 READY；确认 `neo4j-mongodb.yaml` 已 apply（`kubectl -n bigdata-infra-mxk get pod | grep -E "neo4j|mongo"`）。
- 查看 Pod 是否用对了 selector：脚本默认按 `app=<deploy>` 找 Pod（mysql / mongodb / neo4j / hbase-master / hdfs / kafka），如 helm chart 资源名变更，可用环境变量覆盖（如 `MYSQL_DEPLOY=mysql`）。
- 重跑：脚本幂等（`CREATE DATABASE IF NOT EXISTS` / `--if-not-exists` / `create 'tbl'` 表已存在忽略）。

### 8.5 "我的数据量"页面看不到数据

- 检查前端"我的ID"是否输入正确（匹配 `^[a-z0-9_-]{1,64}$`，长度 1–64），并查看请求 header `X-Student-Id` 是否带上。
- 命令行验证：`./scripts/student-data-volume.sh <id>` 直接查各存储。
- 若仅个别项 N/A：对应中间件 Pod 可能未就绪或资源未创建（跑 `onboard-student.sh <id> --status`）。
