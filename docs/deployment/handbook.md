# 项目使用手册

> 面向教师与学生的 Helm 多租户平台使用手册。涵盖公用层部署、学生 onboarding、作业开发与提交、卸载清理与故障排查。

---

## 1. 概述

本项目是一个**教学型大数据实验平台**，采用**双层多租户**架构：教师一次性部署**公用层**（HDFS/YARN/DolphinScheduler/Kafka/HBase/ZooKeeper），每位学生通过 Helm 部署自己的**学生层**（MySQL/Redis/MongoDB/Neo4j/Hive Metastore + dining-api/crowd-api 前后端）。学生在自己的命名空间内做数据开发与数据库应用，通过 DolphinScheduler 编排 Spark/Flink 作业，提交到公用 YARN 进行计算，最终把结果写回自己的存储（HBase 表、Hive ADS 库等）。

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

公用层部署到命名空间 `bigdata-infra-mxk`，包含 hdfs / yarn / dolphinscheduler / kafka / hbase / zookeeper 六大组件，**全租户共享**。

### 3.1 首次部署或灾备重建

```bash
bash deploy/helm/deploy-infra.sh --rebuild
```

底层执行：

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

> 注：公用组件一旦就绪通常长期运行，常规教学流程**无需**反复 `--rebuild`，除非灾备恢复或镜像升级。

---

## 4. 学生：onboarding

### 4.1 执行 onboarding

```bash
# 以学生 id=t01 为例
bash deploy/helm/onboard-student.sh t01
```

该脚本依次完成：

1. `helm upgrade --install db-course-t01 ... -n db-course-t01 --create-namespace`，部署全部学生层组件。
2. 等待 **init hooks** Job 完成：建 HDFS 目录 `/db-course/t01/`、HBase 表 `crowd:t01_tag` / `crowd:t01_packet`、MySQL 库 `db_course_dining_t01` / `db_course_crowd_t01` / `hive_metastore_t01`、Hive 库。
3. 调用 `scripts/ds-onboard-student.py t01`，在 DolphinScheduler 创建账号与 project `db-course-t01`。

### 4.2 查看分配资源

onboarding 成功后控制台会打印类似信息：

| 资源 | 值（id=t01） |
|------|-------------|
| Namespace | `db-course-t01` |
| MySQL 库 | `db_course_dining_t01` / `db_course_crowd_t01` |
| Kafka topic | `track-raw-t01` |
| HBase 表 | `crowd:t01_tag` / `crowd:t01_packet` |
| HDFS 根 | `/db-course/t01/` |
| Neo4j | 独立实例，默认 `neo4j` db |
| DS project | `db-course-t01` |

查看组件 Pod：

```bash
kubectl -n db-course-t01 get pods
```

应看到 mysql、redis、mongo、neo4j、hive-metastore、dining-api、dining-frontend、crowd-api、crowd-frontend、assets-server 等就绪。

### 4.3 登录 DolphinScheduler

浏览器打开 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，使用 onboarding 分配的账号登录，进入 project `db-course-t01`。

---

## 5. 学生：开发与提交流程

### 5.1 编写作业

参考仓库 `db-course-spark`（Scala）与 `db-course-flink`（Java）模块：

- Spark：`db-course-spark/src/main/scala/com/db/course/spark/`（`KafkaToOdsJob`、`TagExtractionJob`、`CrowdComputeJob` 等）
- Flink：`db-course-flink/src/main/java/`（`KafkaToOdsJob` 流式 ETL）

### 5.2 打包 jar

```bash
# Spark（JDK 8）
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
cd db-course-spark && mvn clean package -DskipTests
# 产物: target/db-course-spark-*.jar

# Flink（JDK 8）
cd db-course-flink && mvn clean package -DskipTests
```

### 5.3 上传 jar 到 HDFS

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

### 5.4 在 DolphinScheduler 编排 workflow

在 project `db-course-t01` 中新建 workflow，添加 **SHELL 任务**，任务脚本里写 `spark-submit` 或 `flink run` 命令。完整命令模板见 [`connection-strings.md`](./connection-strings.md#4-spark-submit)。

关键提示：

- **Spark/Flink driver 运行在公用 YARN（10.100.1.114）**，不在学生命名空间，因此连接学生 ns 的服务（mysql/hive-metastore 等）**必须用 FQDN**（`<svc>.db-course-t01.svc.sspu.local`），不能用短名。
- 连接公用 HDFS/HBase/Kafka 也用 FQDN（`*.bigdata-infra-mxk.svc.sspu.local`）。
- 集群 DNS 后缀是 `ssp.local`（`svc.sspu.local`），不是默认的 `cluster.local`。

### 5.5 提交并查看结果

- 提交 workflow → 作业在公用 YARN 运行。
- 结果落点：
  - **HBase**：`crowd:t01_tag`、`crowd:t01_packet`（人群标签/人群包宽表）
  - **Hive ADS 库**：通过 hive-metastore（thrift://hive-metastore-svc.db-course-t01.svc.sspu.local:9083）查询
  - **Grafana**：`https://grafana.cdp.bbt.sspu.edu.cn`（看延迟/吞吐指标）

---

## 6. 卸载/清理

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
```

Kafka topic `track-raw-t01` 与 DolphinScheduler project `db-course-t01` 视情况手动清理。

---

## 7. 故障排查

### 7.1 连接失败 / DNS 解析失败

- 检查 FQDN 后缀：本集群是 `svc.sspu.local`，**不是**默认的 `svc.cluster.local`。
- 错误示例：`mysql-svc:3306` 在 Spark driver 里解析失败 → 改成 `mysql-svc.db-course-t01.svc.sspu.local:3306`。
- 在 Pod 内验证：`kubectl exec <pod> -n <ns> -- nslookup mysql-svc.db-course-t01.svc.sspu.local`

### 7.2 namespace 不存在

- `onboard-student.sh` 已带 `--create-namespace`。若仍失败，检查 kubeconfig 的 RBAC 是否有 `create namespaces` 权限（学生账号通常受限，需教师授权或用 teacher.yaml）。

### 7.3 DolphinScheduler 鉴权失败

- DS API Token 通过环境变量 `DS_TOKEN` 注入。`onboard-student.sh` 内部调用 `scripts/ds-onboard-student.py`，该脚本读取 `DS_URL` / `DS_TOKEN`。
- 若报 `token invalid`：在 DS UI 重新生成 token，再 `export DS_TOKEN=<new-token>` 后重跑。
- 默认 `DS_URL=http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`。

### 7.4 Spark/Flink on YARN 连不上学生 MySQL/Hive

- 根因：driver 在公用 YARN 节点，**不在**学生 ns，短名 `mysql-svc` 解析不到。
- 解决：作业参数一律用 FQDN：
  - MySQL：`jdbc:mysql://mysql-svc.db-course-t01.svc.sspu.local:3306/db_course_dining_t01`
  - Hive Metastore：`thrift://hive-metastore-svc.db-course-t01.svc.sspu.local:9083`

### 7.5 init hooks Job 失败

- 查看日志：`kubectl -n db-course-t01 logs job/<init-job-name>`
- 常见：HBase Master 未就绪、HDFS NameNode 还在 safemode。等待公用层 `--status` 全 READY 后重跑 onboarding。

---

Co-Authored-By: Claude <noreply@anthropic.com>
