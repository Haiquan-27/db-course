# 项目使用手册

> 面向教师与学生的平台使用手册。涵盖公用层部署、学生 onboarding（命名资源 + DS 账号）、数据库后端切换、作业开发与提交、卸载清理与故障排查。

---

## 1. 概述

本项目是一个**教学型大数据实验平台**，核心目标是让学生**对比不同数据库后端（HBase / MySQL / Neo4j / Mongo）在人群包计算场景下的性能与表达力差异**。采用**全公用 + `<id>` 隔离**架构：

- **公用层**（namespace `bigdata-infra-mxk`，教师部署 1 次，全集群共享）：前端（dining-fe / crowd-fe / assets-server）、共享后端（dining-api / data-volume-api）、**4 个 crowd-api 数据库后端实例**（`crowd-api-hbase/mysql/mysql-graph/mysql-json`，每个激活一组 Spring `@Profile`；neo4j / mongo 二级 profile 随 `crowd-api-hbase` 实例提供，无独立部署）、大数据中间件（hdfs / yarn / kafka / hbase / zookeeper / dolphinscheduler）、关系/缓存/文档/图中间件（mysql / redis / mongodb / neo4j / hive）、nginx-strategy 网关、监控（prometheus / grafana）。
- **计算层**：Spark / Flink 作业提交到公用 YARN（`10.100.1.114:8032`），不部署 k8s 计算集群；作业统一通过 DolphinScheduler 调度。
- **学生身份**：**前端输入的 `<id>`**（不是 SSO/登录），通过 `X-Student-Id` header 传给后端。后端按 `<id>` 拼库名/表名/topic/目录/key/label 隔离数据。**没有学生 namespace**——所有数据靠命名规则隔离。

学生在前端通过"数据库后端选择器"切换 `X-DB-Backend` header，nginx 路由到对应 crowd-api 实例，直观对比同一业务在不同数据库上的响应；通过"我的ID"输入框（`X-Student-Id`）实现每人数据互不影响。

### 1.1 每个 `<id>` 的资源清单（全公用 + 命名隔离）

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`t01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/t01/` |
| Kafka | 公用集群 | topic | `track-raw-t01` / `track-clean-t01` |
| HBase | 公用集群 | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 公用实例 | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:t01:20260626` |
| MongoDB | 公用实例 | 独立 db | `db_t01` |
| Neo4j | 公用实例（Community 单 db） | 节点 label / `student_id` 属性 | `:User_t01` 或 `WHERE n.student_id='t01'` |
| Hive | 公用实例 | 库名 | `t01_ods` / `t01_dws` / `t01_ads` |
| Hive metastore | 公用实例 | 库名 | `hive_metastore_t01` |
| DolphinScheduler | 公用 | project 名 | `db-course-t01` |
| Flink 作业 | 公用 YARN | consumer group | `flink-track-etl-t01` |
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

公用层部署到命名空间 `bigdata-infra-mxk`，**全集群共享**，包含三部分：

1. **大数据中间件**（hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper）+ MySQL / Redis —— 通过 `deploy-infra.sh`。
2. **共享前后端**（dining-fe / crowd-fe / assets-server / dining-api / data-volume-api）+ nginx-strategy 网关 + 监控（prometheus / grafana）—— 通过公用层清单。
3. **多 crowd-api 数据库后端实例**（`crowd-api-hbase/mysql/mysql-graph/mysql-json`）+ 公用 **Neo4j / MongoDB** —— 通过 `crowd-api-backends.yaml` + `neo4j-mongodb.yaml`。

### 3.1 首次部署或灾备重建

```bash
# (1) 部署/重建公用大数据中间件 + 共享前后端 + nginx 网关到 bigdata-infra-mxk
bash deploy/helm/deploy-infra.sh --rebuild

# (2) 部署 4 个 crowd-api 数据库后端实例 (每 @Profile 组一个)
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml

# (3) 部署公用 Neo4j + MongoDB (crowd-api-hbase 实例的 neo4j / mongo 二级 profile 依赖)
kubectl apply -f deploy/k8s/app/neo4j-mongodb.yaml

# 注: dining-api / dining-fe / crowd-fe / assets-server / nginx-strategy 由 deploy-infra.sh 一并拉起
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

应看到 hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper 的 StatefulSet/Deployment 全部 `READY`。

```bash
# 验证共享前后端 + 4 个 crowd-api 后端实例 + 公用 Neo4j/Mongo
kubectl -n bigdata-infra-mxk get pods | grep -E "dining|crowd-api|nginx|crowd-fe|dining-fe|assets|neo4j|mongo"
kubectl -n bigdata-infra-mxk get svc  | grep -E "crowd-api-.*-svc|neo4j-svc|mongodb-svc"
# 期望看到 crowd-api-hbase / crowd-api-mysql / crowd-api-mysql-graph / crowd-api-mysql-json 四个 Service
# 以及 neo4j-svc / mongodb-svc（neo4j / mongo 二级 profile 随 crowd-api-hbase 实例提供，无独立 Service）
```

> 注：公用组件一旦就绪通常长期运行，常规教学流程**无需**反复 `--rebuild`，除非灾备恢复或镜像升级。

---

## 4. 学生：onboarding（按 `<id>` 创建命名资源）

每个学生用自己的 `<id>` onboarding。**注意：onboarding 不创建 namespace、不部署任何中间件**——它只在公用中间件实例里按 `<id>` 创建逻辑命名资源（MySQL 库 / HBase 表 / Kafka topic / HDFS 目录 / Mongo db）+ 调 DS 脚本建账号与 project。

### 4.1 执行 onboarding

```bash
# 以 id=t01 为例
bash deploy/helm/onboard-student.sh t01
```

该脚本依次完成（全部针对公用 ns `bigdata-infra-mxk` 的中间件 Pod）：

1. **MySQL**：建库 `db_course_dining_t01` / `db_course_crowd_t01`（`CREATE DATABASE IF NOT EXISTS`，幂等）。
2. **HBase**：建表 `crowd:t01_tag` / `crowd:t01_packet`（已存在则忽略）。
3. **Kafka**：建 topic `track-raw-t01` / `track-clean-t01`（`--create --if-not-exists`）。
4. **HDFS**：建目录 `/db-course/t01/{warehouse,hive-warehouse,jars}`。
5. **Hive**：跳过——`t01_ods` / `t01_dws` / `t01_ads` 由 Spark 作业首次运行时自动创建。
6. **MongoDB**：建 db `db_t01`（含 `ad_creatives` 集合）。
7. **Neo4j**：Community 单 db，靠节点 `student_id` 属性 / `:User_<id>` label 隔离（无需建库）。
8. **DolphinScheduler**：调 `scripts/ds-onboard-student.py t01` 建 DS 用户 `student-t01` + project `db-course-t01` + 参数化 workflow。

### 4.2 查看分配资源

onboarding 成功后控制台会打印类似信息：

| 资源 | 值（id=`t01`） |
|------|-------------|
| Namespace | `bigdata-infra-mxk`（**公用，不创建学生 ns**） |
| MySQL 库 | `db_course_dining_t01` / `db_course_crowd_t01` |
| HBase 表 | `crowd:t01_tag` / `crowd:t01_packet` |
| Kafka topic | `track-raw-t01` / `track-clean-t01` |
| HDFS 根 | `/db-course/t01/` |
| Hive 库 | `t01_ods` / `t01_dws` / `t01_ads`（Spark 首次运行时自动建） |
| Mongo db | `db_t01` |
| Neo4j | label `:User_t01` / 属性 `student_id='t01'`（Community 单 db） |
| Redis key | `track:counter:total:t01:<dt>` |
| Flink group | `flink-track-etl-t01` |
| DS project | `db-course-t01` |

```bash
# 查询该 id 的命名资源是否就绪
bash deploy/helm/onboard-student.sh t01 --status
```

!!! note "不会有学生 namespace"
    `kubectl get ns` **不应**出现 `db-course-t01`。所有命名资源都在公用 ns 的中间件 Pod 内创建。如出现学生 ns，说明是旧版脚本残留，请用 `--uninstall` 清理（见 §7）。

### 4.3 登录 DolphinScheduler

浏览器打开 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，使用 onboarding 分配的 `student-t01` 账号登录，进入 project `db-course-t01`。

---

## 5. 数据库后端切换（核心教学使用）

这是本平台的核心教学交互——让学生对比**同一业务在不同数据库后端上的响应**。前端选择器 → `X-DB-Backend` header → nginx 路由 → 对应 crowd-api 实例。

### 5.1 工作原理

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
公用 HBase / MySQL / Neo4j / Mongo
```

### 5.2 使用步骤

1. 打开 crowd-frontend（广告后台/看板）。
2. 顶部 **数据库后端** 选择器选一个（如 Neo4j）。
3. 操作人群包查询/导出/图表，观察响应与结果。
4. 切换到另一个后端（如 HBase），重复操作，对比**延迟、结果表达力、适用场景**。

### 5.3 路由映射

| 前端选择 | `X-DB-Backend` | crowd-api 实例 | Spring Profile | 数据中间件 |
|---------|---------------|---------------|---------------|-----------|
| HBase | `hbase` | `crowd-api-hbase` | `hbase` | 公用 HBase |
| MySQL | `mysql` | `crowd-api-mysql` | `mysql` | 公用 MySQL |
| MySQL graph | `mysql-graph` | `crowd-api-mysql-graph` | `mysql-graph` | 公用 MySQL（递归 CTE 图查询） |
| MySQL json | `mysql-json` | `crowd-api-mysql-json` | `mysql-json` | 公用 MySQL（JSON 列存广告创意） |
| Neo4j | `neo4j` | 走 `crowd-api-hbase` 实例 | `hbase,neo4j`（二级 profile） | 公用 Neo4j（`neo4j-mongodb.yaml` 部署） |
| Mongo | `mongo` | 走 `crowd-api-hbase` 实例 | `hbase,mongo`（二级 profile） | 公用 MongoDB（`neo4j-mongodb.yaml` 部署） |

> 部署的 crowd-api 实例只有 **4 个**：`crowd-api-hbase` / `crowd-api-mysql` / `crowd-api-mysql-graph` / `crowd-api-mysql-json`。`neo4j` / `mongo` 不是独立实例——它们的 header 由 nginx 路由到 `crowd-api-hbase` 实例，该实例同时装载 `neo4j` / `mongo` 二级 profile。所有 crowd-api 实例都连**公用** Neo4j / MongoDB（由 §3.1 第 3 步 `neo4j-mongodb.yaml` 部署到 `bigdata-infra-mxk`），不存在"学生 ns 私有" Neo4j/Mongo。

### 5.4 命令行验证

```bash
# 通过 nginx 网关访问，带 header 切换后端（替换为实际域名）
curl -H "X-DB-Backend: hbase" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: neo4j" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mongo" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list

# 直连各 crowd-api 实例做对比 (公用 ns Pod 内)
curl http://crowd-api-hbase-svc:8081/actuator/health
curl http://crowd-api-mysql-svc:8081/actuator/health
curl http://crowd-api-mysql-graph-svc:8081/actuator/health
curl http://crowd-api-mysql-json-svc:8081/actuator/health
# 注: neo4j / mongo 后端走 crowd-api-hbase-svc (二级 profile)，无独立 Service
```

---

## 6. 学生：开发与提交流程

!!! warning "作业必走 DolphinScheduler"
    学生所有 spark/flink 作业**必须通过 DolphinScheduler 调度**，不在本地直跑 `spark-submit`/`flink run`。DS workflow 按 `<id>` 参数化所有资源名（topic / mysql / hbase / flink group / hive 库 / jar 路径），确保隔离且可追溯。下面手动模板仅供调试与理解。

### 6.1 编写作业

参考仓库 `db-course-spark`（Scala）与 `db-course-flink`（Java）模块：

- Spark：`db-course-spark/src/main/scala/com/db/course/spark/`（`KafkaToOdsJob`、`TagExtractionJob`、`CrowdComputeJob` 等）
- Flink：`db-course-flink/src/main/java/`（`KafkaToOdsJob` 流式 ETL）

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
  hdfs dfs -put -f /tmp/db-course-spark.jar /db-course/t01/jars/

# 3) 验证
kubectl exec hdfs-namenode-0 -n bigdata-infra-mxk -- \
  hdfs dfs -ls /db-course/t01/jars/
```

> 注：namenode Pod 名以实际为准（`kubectl -n bigdata-infra-mxk get pod -l app.kubernetes.io/name=hdfs`）。

### 6.4 在 DolphinScheduler 编排 workflow

在 project `db-course-t01` 里查看 onboarding 预生成的 workflow；如需自定义，新建 workflow 添加 **SHELL 任务**，任务脚本里写 `spark-submit` 或 `flink run` 命令。完整命令模板见 [`connection-strings.md`](./connection-strings.md#6-spark-submit)。

关键提示：

- **Spark/Flink driver 运行在公用 YARN（10.100.1.114）**，连接所有服务（HDFS/HBase/Kafka/MySQL/Mongo/Neo4j）**必须用 FQDN**（`*.bigdata-infra-mxk.svc.sspu.local`），不能用短名。
- 集群 DNS 后缀是 `ssp.local`（`svc.sspu.local`），不是默认的 `cluster.local`。
- 所有作业带 `--student-id t01`，作业内拼 HBase 表名（`crowd:t01_packet`）、MySQL 库名（`db_course_crowd_t01`）、Kafka topic（`track-raw-t01`）、Redis key 前缀（`track:counter:total:t01:<dt>`）等。DS workflow 自动参数化，无需手写。

### 6.5 提交并查看结果

- 提交 workflow → 作业在公用 YARN 运行。
- 结果落点：
  - **HBase**：`crowd:t01_tag`、`crowd:t01_packet`（人群标签/人群包宽表）
  - **公用 MySQL**：`db_course_crowd_t01`（按 `<id>` 隔离的库）
  - **HDFS**：`/db-course/t01/warehouse/`（Hive ODS/DWS/ADS 外部表数据）
  - **MongoDB**：`db_t01`（广告创意）
  - **Neo4j**：`student_id='t01'` 的节点
  - **Grafana**：`https://grafana.cdp.bbt.sspu.edu.cn`（看延迟/吞吐指标）
- **查看自己的数据量**：命令行 `./scripts/student-data-volume.sh t01` 一键聚合，或前端 `/dashboard/my-data` 看板。
- 在前端通过**数据库后端选择器**（§5）切换后端，观察 Spark 写入的结果在不同数据库上的查询表现。

---

## 7. 卸载/清理

```bash
bash deploy/helm/onboard-student.sh t01 --uninstall
```

该脚本删除该 `<id>` 在公用中间件里的**命名资源**（中间件本身保留）：

- **MySQL**：`DROP DATABASE IF EXISTS db_course_dining_t01` / `db_course_crowd_t01`。
- **HBase**：`disable 'crowd:t01_tag'; drop 'crowd:t01_tag'`（packet 同理）。
- **Kafka**：`kafka-topics --delete --topic track-raw-t01` / `track-clean-t01`。
- **HDFS**：`hdfs dfs -rm -r -f /db-course/t01`。
- **MongoDB**：`db.getMongo().getDB('db_t01').dropDatabase()`。

需**手动清理**的项（脚本会提示）：

```bash
# Neo4j 节点（Community 单 db，无 drop database）
# <NEO4J_PASSWORD> 默认 password（见 config/docker-compose 的 NEO4J_AUTH=neo4j/password，如已改密用实际值）
kubectl -n bigdata-infra-mxk exec <neo4j-pod> -- cypher-shell \
  -u neo4j -p <NEO4J_PASSWORD> \
  "MATCH (n) WHERE n.student_id='t01' DETACH DELETE n"

# DolphinScheduler project（DS API 或 Web UI 手动删）
# 在 DS Web UI 删除 project db-course-t01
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

- nginx upstream 缺失：确认对应 `crowd-api-<backend>-svc` 已部署且健康：
  ```bash
  kubectl -n bigdata-infra-mxk get deploy,svc -l app=crowd-api
  # 应看到 crowd-api-hbase / mysql / mysql-graph / mysql-json 四套
  ```
- 确认公用 Neo4j / MongoDB 已部署：`kubectl -n bigdata-infra-mxk get sts neo4j mongodb`（`crowd-api-hbase` 实例的 neo4j / mongo 二级 profile 依赖）。
- 检查 nginx-strategy 是否包含 `$http_x_db_backend` → upstream 映射（见 [连接串 §4](./connection-strings.md#4-x-db-backend-header-id)）。
- 手动带 header 验证：`curl -H "X-DB-Backend: neo4j" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list`。

### 8.4 onboarding 命名资源初始化失败

- 现象：`onboard-student.sh <id>` 报某中间件 Pod 找不到或建库/建表失败。
- 排查：先确认公用层就绪 `bash deploy/helm/deploy-infra.sh --status` 全 READY；确认 `neo4j-mongodb.yaml` 已 apply（`kubectl -n bigdata-infra-mxk get pod | grep -E "neo4j|mongo"`）。
- 查看 Pod 是否用对了 selector：脚本默认按 `app=<deploy>` 找 Pod（mysql / mongodb / neo4j / hbase-master / hdfs / kafka），如 helm chart 资源名变更，可用环境变量覆盖（如 `MYSQL_DEPLOY=mysql`）。
- 重跑：脚本幂等（`CREATE DATABASE IF NOT EXISTS` / `--if-not-exists` / `create 'tbl'` 表已存在忽略）。

### 8.5 "我的数据量"页面看不到数据

- 检查前端"我的ID"是否输入正确（匹配 `^[a-z0-9_-]+$`，长度 2-32），并查看请求 header `X-Student-Id` 是否带上。
- 命令行验证：`./scripts/student-data-volume.sh <id>` 直接查各存储。
- 若仅个别项 N/A：对应中间件 Pod 可能未就绪或资源未创建（跑 `onboard-student.sh <id> --status`）。
