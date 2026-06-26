# 项目使用手册

> 面向教师与学生的 Helm 多租户平台使用手册。涵盖公用层部署、学生 onboarding、数据库后端切换、作业开发与提交、卸载清理与故障排查。

---

## 1. 概述

本项目是一个**教学型大数据实验平台**，核心目标是让学生**对比不同数据库后端（HBase / MySQL / Neo4j / Mongo）在人群包计算场景下的性能差异**。采用**双层多租户**架构（共享前后端 + 多数据库后端实例 + 学生独立数据中间件）：

- **公用层**（namespace `bigdata-infra-mxk`，教师部署 1 次）：前端（dining-fe / crowd-fe / assets-server）、共享后端 dining-api、**4 个 crowd-api 数据库后端实例**（`crowd-api-hbase/mysql/neo4j/mongo`）、大数据中间件（hdfs/yarn/kafka/hbase/zookeeper/dolphinscheduler）、MySQL/Redis、nginx-strategy 网关、prometheus/grafana。
- **学生层**（namespace `db-course-<sso>`，每学生 onboarding）：仅学生**私有**的 MongoDB / Neo4j（用于私有数据库实验与作业，学生直连）。
- **计算层**：Spark/Flink 作业提交到公用 YARN（`10.100.1.114:8032`），不部署 k8s 计算集群。

学生在前端通过"数据库后端选择器"切换 `X-DB-Backend` header，nginx 路由到对应 crowd-api 实例，直观对比同一业务在不同数据库上的响应；同时在自己的 ns 里用私有 MongoDB/Neo4j 做实验。

---

## 2. 环境前提

| 工具 | 版本/要求 | 用途 |
|------|----------|------|
| `helm` | v3.10+（验证用 v4.0.4） | 部署 chart |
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

1. **大数据中间件**（hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper）+ MySQL/Redis —— 通过 `deploy-infra.sh`。
2. **共享前后端**（dining-fe / crowd-fe / assets-server / dining-api）+ nginx-strategy 网关 + 监控（prometheus/grafana）—— 通过公用层清单。
3. **多 crowd-api 数据库后端实例**（`crowd-api-hbase/mysql/neo4j/mongo`，每个激活一个 Spring `@Profile`）—— 通过 `crowd-api-backends.yaml`。

### 3.1 首次部署或灾备重建

```bash
# (1) 部署/重建公用大数据中间件 + 共享前后端 + nginx 网关到 bigdata-infra-mxk
bash deploy/helm/deploy-infra.sh --rebuild

# (2) 部署 4 个 crowd-api 数据库后端实例 (每 @Profile 一个)
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml
# (dining-api / dining-fe / crowd-fe / assets-server / nginx-strategy 由 deploy-infra.sh 一并拉起)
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
# 验证共享前后端 + 多 crowd-api 数据库后端实例
kubectl -n bigdata-infra-mxk get pods | grep -E "dining|crowd-api|nginx|crowd-fe|dining-fe|assets"
kubectl -n bigdata-infra-mxk get svc  | grep -E "crowd-api-.*-svc"
# 期望看到 crowd-api-hbase / crowd-api-mysql / crowd-api-neo4j / crowd-api-mongo 四个 Service
```

> 注：公用组件一旦就绪通常长期运行，常规教学流程**无需**反复 `--rebuild`，除非灾备恢复或镜像升级。

---

## 4. 学生：onboarding（按 SSO 账号）

每个学生用自己的 SSO 账号 onboarding，获得独立 namespace，**仅部署学生私有的 MongoDB / Neo4j**（不再是全套中间件+应用）。

### 4.1 执行 onboarding

```bash
# 以学生 sso=t01 为例
bash deploy/helm/onboard-student.sh t01
```

该脚本依次完成：

1. `helm upgrade --install db-course-t01 ... -n db-course-t01 --create-namespace`，部署**学生私有** MongoDB / Neo4j 到该 ns。
2. 等待 **init hooks** Job 完成：在公用 HDFS 建目录 `/db-course/t01/`、公用 HBase 建表 `crowd:t01_tag` / `crowd:t01_packet`、公用 MySQL 建库 `db_course_dining_t01` / `db_course_crowd_t01`。
3. 调用 `scripts/ds-onboard-student.py t01`，在 DolphinScheduler 创建账号与 project `db-course-t01`。

### 4.2 查看分配资源

onboarding 成功后控制台会打印类似信息：

| 资源 | 值（sso=t01） |
|------|-------------|
| Namespace（学生私有 ns） | `db-course-t01` |
| 学生私有 MongoDB | `mongodb-svc.db-course-t01.svc.sspu.local:27017` |
| 学生私有 Neo4j | `neo4j-svc.db-course-t01.svc.sspu.local:7687`（默认 `neo4j` db） |
| 公用 MySQL 库（按 sso 隔离） | `db_course_dining_t01` / `db_course_crowd_t01` |
| Kafka topic | `track-raw-t01` |
| HBase 表 | `crowd:t01_tag` / `crowd:t01_packet` |
| HDFS 根 | `/db-course/t01/` |
| DS project | `db-course-t01` |

查看学生 ns 组件 Pod：

```bash
kubectl -n db-course-t01 get pods
```

应看到 **mongodb**、**neo4j** 两个学生私有中间件就绪（dining-api/前端/crowd-api 等都在公用层共享，不在学生 ns）。

### 4.3 登录 DolphinScheduler

浏览器打开 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，使用 onboarding 分配的账号登录，进入 project `db-course-t01`。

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
HBase / MySQL / Neo4j / Mongo
```

### 5.2 使用步骤

1. 打开 crowd-frontend（广告后台/看板）。
2. 顶部 **数据库后端** 选择器选一个（如 Neo4j）。
3. 操作人群包查询/导出/图表，观察响应与结果。
4. 切换到另一个后端（如 HBase），重复操作，对比**延迟、结果表达力、适用场景**。

### 5.3 路由映射

| 前端选择 | `X-DB-Backend` | crowd-api 实例 | Spring Profile | 默认数据中间件 |
|---------|---------------|---------------|---------------|---------------|
| HBase | `hbase` | `crowd-api-hbase` | `hbase` | 公用 HBase |
| MySQL | `mysql` | `crowd-api-mysql` | `mysql` | 公用 MySQL |
| Neo4j | `neo4j` | `crowd-api-neo4j` | `neo4j` | Neo4j（公用或学生 ns 私有，可配置） |
| Mongo | `mongo` | `crowd-api-mongo` | `mongo` | MongoDB（公用或学生 ns 私有，可配置） |

> 想做"学生私有 vs 公用"对比：把 `crowd-api-neo4j` / `crowd-api-mongo` 的环境变量（如 `NEO4J_URI` / `MONGO_URI`）指向学生 ns 的私有实例 FQDN（见 [连接串](./connection-strings.md#4-学生独立-ns-中间件连接串)），重启对应 Deployment。

### 5.4 命令行验证

```bash
# 通过 nginx 网关访问，带 header 切换后端（替换为实际域名）
curl -H "X-DB-Backend: hbase" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: mysql" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: neo4j" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets
curl -H "X-DB-Backend: mongo" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets

# 直连各 crowd-api 实例做对比 (公用 ns Pod 内)
curl http://crowd-api-hbase-svc:8081/actuator/health
curl http://crowd-api-mysql-svc:8081/actuator/health
curl http://crowd-api-neo4j-svc:8081/actuator/health
curl http://crowd-api-mongo-svc:8081/actuator/health
```

---

## 6. 学生：开发与提交流程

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

Spark/Flink 作业在公用 YARN 上以 `cluster` 模式运行，jar 必须先放到 HDFS：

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

在 project `db-course-t01` 中新建 workflow，添加 **SHELL 任务**，任务脚本里写 `spark-submit` 或 `flink run` 命令。完整命令模板见 [`connection-strings.md`](./connection-strings.md#6-spark-submit-完整模板)。

关键提示：

- **Spark/Flink driver 运行在公用 YARN（10.100.1.114）**，不在学生命名空间，因此连接学生 ns 的**私有** MongoDB / Neo4j **必须用 FQDN**（`mongodb-svc.db-course-t01.svc.sspu.local:27017` / `neo4j-svc.db-course-t01.svc.sspu.local:7687`），不能用短名。
- 连接公用 HDFS/HBase/Kafka/MySQL 也用 FQDN（`*.bigdata-infra-mxk.svc.sspu.local`）。
- 集群 DNS 后缀是 `ssp.local`（`svc.sspu.local`），不是默认的 `cluster.local`。

### 6.5 提交并查看结果

- 提交 workflow → 作业在公用 YARN 运行。
- 结果落点：
  - **HBase**：`crowd:t01_tag`、`crowd:t01_packet`（人群标签/人群包宽表）
  - **公用 MySQL**：`db_course_crowd_t01`（按 sso 隔离的库）
  - **Grafana**：`https://grafana.cdp.bbt.sspu.edu.cn`（看延迟/吞吐指标）
- 在前端通过**数据库后端选择器**（§5）切换后端，观察 Spark 写入的结果在不同数据库上的查询表现。

---

## 7. 卸载/清理

```bash
bash deploy/helm/onboard-student.sh t01 --uninstall
```

底层执行：

```bash
helm uninstall db-course-t01 -n db-course-t01
kubectl delete namespace db-course-t01 --ignore-not-found
```

脚本会**提示手动清理**学生残留的公用层数据：

```bash
# 清 HDFS 目录
kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- \
  hdfs dfs -rm -r -f /db-course/t01

# 清 HBase 表
kubectl -n bigdata-infra-mxk exec hbase-master-0 -- bash -c \
  "echo \"disable 'crowd:t01_tag'; drop 'crowd:t01_tag'\" | hbase shell"
kubectl -n bigdata-infra-mxk exec hbase-master-0 -- bash -c \
  "echo \"disable 'crowd:t01_packet'; drop 'crowd:t01_packet'\" | hbase shell"

# 清公用 MySQL 库 (可选)
kubectl -n bigdata-infra-mxk exec <mysql-pod> -- mysql -uroot -proot -e \
  "DROP DATABASE IF EXISTS db_course_dining_t01; DROP DATABASE IF EXISTS db_course_crowd_t01;"
```

Kafka topic `track-raw-t01` 与 DolphinScheduler project `db-course-t01` 视情况手动清理。

---

## 8. 故障排查

### 8.1 连接失败 / DNS 解析失败

- 检查 FQDN 后缀：本集群是 `svc.sspu.local`，**不是**默认的 `svc.cluster.local`。
- 错误示例：`mysql-svc:3306` 在 Spark driver 里解析失败 → 改成公用 MySQL FQDN `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306`。
- 学生 ns 私有 MongoDB / Neo4j 类似：`mongodb-svc.db-course-t01.svc.sspu.local:27017` / `neo4j-svc.db-course-t01.svc.sspu.local:7687`。
- 在 Pod 内验证：`kubectl exec <pod> -n <ns> -- nslookup mongodb-svc.db-course-t01.svc.sspu.local`

### 8.2 namespace 不存在

- `onboard-student.sh` 已带 `--create-namespace`。若仍失败，检查 kubeconfig 的 RBAC 是否有 `create namespaces` 权限（学生账号通常受限，需教师授权或用 teacher.yaml）。

### 8.3 DolphinScheduler 鉴权失败

- DS API Token 通过环境变量 `DS_TOKEN` 注入。`onboard-student.sh` 内部调用 `scripts/ds-onboard-student.py`，该脚本读取 `DS_URL` / `DS_TOKEN`。
- 若报 `token invalid`：在 DS UI 重新生成 token，再 `export DS_TOKEN=<new-token>` 后重跑。
- 默认 `DS_URL=http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`。

### 8.4 Spark/Flink on YARN 连不上学生私有 MongoDB / Neo4j

- 根因：driver 在公用 YARN 节点，**不在**学生 ns，短名 `mongodb-svc` / `neo4j-svc` 解析不到。
- 解决：作业参数一律用 FQDN：
  - MongoDB：`mongodb://mongodb-svc.db-course-t01.svc.sspu.local:27017`
  - Neo4j：`bolt://neo4j-svc.db-course-t01.svc.sspu.local:7687`
- 公用 MySQL / HBase / Kafka 同理用 FQDN（`*.bigdata-infra-mxk.svc.sspu.local`）。

### 8.5 前端切后端无响应 / 404

- nginx upstream 缺失：确认对应 `crowd-api-<backend>-svc` 已部署且健康：
  ```bash
  kubectl -n bigdata-infra-mxk get deploy,svc -l app=crowd-api
  # 应看到 crowd-api-hbase / mysql / neo4j / mongo 四套
  ```
- 检查 nginx-strategy 是否包含 `$http_x_db_backend` → upstream 映射（见 [连接串 §3](./connection-strings.md#3-前端数据库后端切换x-db-backend-header)）。
- 手动带 header 验证：`curl -H "X-DB-Backend: neo4j" https://crowd.cdp.bbt.sspu.edu.cn/api/v1/crowd/packets`。

### 8.6 init hooks Job 失败

- 查看日志：`kubectl -n db-course-t01 logs job/<init-job-name>`
- 常见：HBase Master 未就绪、HDFS NameNode 还在 safemode。等待公用层 `--status` 全 READY 后重跑 onboarding。

---

Co-Authored-By: Claude <noreply@anthropic.com>
