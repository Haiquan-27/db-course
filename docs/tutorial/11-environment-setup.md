# 教程 11: 环境搭建与部署

> 目标：从零搭建餐饮广告人群包系统的开发与运行环境。**本教程供教师或需要本地开发的同学使用**——如果集群已部署好，请从教程 1 开始。

---

## 1. 前提条件

| 软件 | 最低版本 | 验证命令 | 用途 |
|------|---------|---------|------|
| Java | 21（SpringBoot）/ 8（大数据作业） | `java -version` | 后端 + spark/flink |
| Maven | 3.8+ | `mvn -version` | 后端编译 |
| Node.js | 18+ | `node -v` | 前端 |
| npm | 9+ | `npm -v` | 前端依赖 |
| Docker | 24+ | `docker --version` | 本地中间件 |
| Docker Compose | 2.20+ | `docker compose version` | 本地中间件编排 |
| kubectl | 1.28+ | `kubectl version --client` | 集群操作 |
| helm | 3+ | `helm version` | 多租户部署 |

```bash
# JDK 切换（SpringBoot 用 21，大数据作业用 8）
# 路径以本机 JDK 安装为准，可用 `ls /usr/lib/jvm` 核对
export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64   # springboot apps
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64    # bigdata jobs (spark/flink)
```

大数据作业（spark / flink / neo4j-graph-build）需先打 jar 再提交：`mvn clean package -DskipTests`（用 JDK 8）。

### 镜像加速（国内）

```bash
# Maven 镜像 (NJU)
mkdir -p ~/.m2 && cat > ~/.m2/settings.xml <<'EOF'
<settings><mirrors><mirror>
  <id>nju</id><mirrorOf>central</mirrorOf>
  <url>https://repo.nju.edu.cn/maven/</url>
</mirror></mirrors></settings>
EOF
# npm 镜像
npm config set registry https://registry.npmmirror.com
```

---

## 2. 克隆项目并构建

```bash
git clone http://git.bbt.sspu.edu.cn/jxy1/db-course.git db-course
cd db-course

# 编译全部后端模块 (跳过测试加快)
mvn clean compile -DskipTests
```

预期末尾 `BUILD SUCCESS`。

---

## 3. 本地开发：启动中间件（Docker Compose）

本地开发用 `config/docker-compose.yml` 起全套 12 个中间件（MySQL/Redis/ZooKeeper/Kafka/HDFS/Hive Metastore/HBase/Neo4j/MongoDB/DolphinScheduler/Flume）。

!!! note "Hive 只有 Metastore，没有 HiveServer2"
    compose 里只起了 `hive-metastore`（Thrift 9083），**没有** HiveServer2。需要跑 Hive SQL 时走 `spark-sql` 或 `beeline -u jdbc:hive2://...`（指向 YARN 上的 HS2），不要在本地期待 `hive` CLI 连 Server2。

!!! note "Flink 不在 Docker Compose 中"
    Flink 仅在集群上通过公用 YARN 提交。本地如需跑 Flink ETL，单独 standalone 部署。

```bash
cd config
docker compose up -d
docker compose ps    # 全部 Up (healthy)
```

验证各中间件健康：

```bash
docker exec db-course-mysql mysql -uroot -proot -e "SELECT VERSION();"
docker exec db-course-redis redis-cli PING                         # PONG
docker exec db-course-kafka kafka-topics --bootstrap-server localhost:9092 --list
docker exec db-course-namenode hdfs dfsadmin -report | head -5
docker exec db-course-hbase hbase shell -n -e "status 'summary'"
docker exec db-course-mongodb mongosh --eval "db.adminCommand('ping')"   # { ok: 1 }
```

!!! warning "Neo4j 密码一致性"
    `config/docker-compose.yml` 设 `NEO4J_AUTH: neo4j/password`（即 user=`neo4j` / password=`password`），`db-course-crowd/src/main/resources/application-neo4j.yml` 里 `password: password` 也一致——两者都是 `password`。如要改密码，统一改这两处，或用环境变量 `NEO4J_PASSWORD` 覆盖（Spring 配置占位符读取）。独立跑 `GraphBuildJob` / `CrowdExpandProcedure` jar 时注意：它们默认 `--neo4j-password=neo4j`，务必显式传 `--neo4j-password password`。

---

## 4. 本地开发：初始化数据库

```bash
# MySQL DDL (Hibernate 自动建表, 手动初始化可选)
# 注: src/test/resources/schema.sql 是 H2 方言 (用于单测), 在 MySQL 上跑可能要微调类型/JSON 语法
mysql -h 127.0.0.1 -uroot -proot < db-course-dining/src/test/resources/schema.sql
mysql -h 127.0.0.1 -uroot -proot < db-course-crowd/src/test/resources/schema.sql

# HBase 建表
docker exec -i db-course-hbase hbase shell < config/hbase-create.txt

# Neo4j 约束/索引 — 用 cypher-shell -f 执行 (不要 curl 多语句到 /tx/commit, 会 400)
cypher-shell -a bolt://localhost:7687 -u neo4j -p password -f config/neo4j-constraints.cypher
# 容器外没装 cypher-shell 时, 走 docker exec:
# docker exec -i db-course-neo4j cypher-shell -u neo4j -p password -f /var/lib/neo4j/import/neo4j-constraints.cypher \
#   < config/neo4j-constraints.cypher
```

---

## 5. 本地开发：启动后端（含多数据库后端切换）

crowd-api 通过 Spring `@Profile` 切换存储后端。本地启动时指定不同 profile 即可对比：

```bash
cd db-course

# 系统A: 点餐平台 API (端口 8080, 业务数据源)
mvn spring-boot:run -pl db-course-dining

# 系统B: 人群包 API —— 用不同数据库后端各起一个实例 (本地对比)
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=hbase \
  -Dspring-boot.run.arguments="--server.port=8081"
# 另开终端, 用 mysql 后端起在 8082
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mysql \
  -Dspring-boot.run.arguments="--server.port=8082"
# 同理 neo4j (8083) / mongo (8084)
```

验证：

```bash
curl http://localhost:8081/actuator/health     # crowd-api (hbase)
curl http://localhost:8080/api/v1/restaurants?page=1&size=3   # dining-api
```

可选后端 profile：`hbase` / `mysql` / `mysql-graph` / `mysql-json` / `neo4j` / `mongo`。

---

## 6. 本地开发：启动前端

```bash
cd db-course-dining-frontend && npm install && npm run dev   # http://localhost:5173
cd db-course-crowd-frontend  && npm install && npm run dev   # http://localhost:5174
```

---

## 7. 集群部署（Kubernetes）

集群部署在 BBT Kubernetes（Rancher，`bbt.sspu.edu.cn`）。用 kubeconfig：`student.yaml`（学生）/ `teacher.yaml`（教师）。

### 7.1 教师：部署公用层（部署一次）

```bash
# 部署/重建公用中间件集群到 bigdata-infra-mxk (hdfs/yarn/kafka/hbase/ds/zk/mysql/redis/mongo/neo4j/hive 等)
bash deploy/helm/deploy-infra.sh --rebuild
bash deploy/helm/deploy-infra.sh --status     # 验证

# 部署共享前后端 + 多 crowd-api 数据库后端实例 + nginx 网关
# 注: deploy/k8s/app/crowd-api-backends.yaml 是遗留手写 YAML; 现以 Helm chart (deploy-infra.sh) 为准,
#     新部署请直接用 Helm 渲染的 tenant 模板, 不要再 kubectl apply 此文件
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml   # crowd-api-{hbase,mysql,neo4j,mongo}
```

公用层就绪后，所有学生共享全部中间件实例。

### 7.2 学生：onboarding（按 ID 初始化命名资源）

```bash
bash deploy/helm/onboard-student.sh <你的ID>          # 例如 t01 / zhangsan
bash deploy/helm/onboard-student.sh <你的ID> --status  # 查看
bash deploy/helm/onboard-student.sh <你的ID> --uninstall
```

> `scripts/ds-onboard-student.py` 是 `onboard-student.sh` 内部调用的 DS 账号/项目初始化步骤，学生不直接跑。

onboarding 创建：MySQL 库、HBase 表、Kafka topic、HDFS 目录、Hive 库、MongoDB db、DS 账号 + project + 参数化 workflow。

### 7.3 学生：提交作业

所有 spark/flink 作业必须通过 DolphinScheduler 调度，DS workflow 按 `<id>` 参数化。手动 spark-submit 调试模板见 [中间件连接串](../deployment/connection-strings.md#6-spark-submit)。

---

## 8. DolphinScheduler 批处理流水线

```bash
# 首次部署: 清理旧 workflow + 创建全部 + 上线调度
python3 scripts/dolphinscheduler-orchestrate.py --clean
```

定时调度链：02:00 kafka→ods → 02:30 tag-extraction → 03:00 crowd-compute / neo4j-graph-build → 04:00 als-rec / crowd-expand → 04:30 redis-cache-warm。

详见 [使用手册](../deployment/handbook.md) 和 [连接串文档](../deployment/connection-strings.md#8-dolphinscheduler)。

---

## 9. 验证整体运行

```bash
# 本地一键检查
echo "=== MySQL ===" && mysql -h127.0.0.1 -uroot -proot -e "SELECT 1" && \
echo "=== Redis ===" && docker exec db-course-redis redis-cli PING && \
echo "=== HBase ===" && docker exec db-course-hbase hbase shell -n -e "list" && \
echo "=== Mongo ===" && docker exec db-course-mongodb mongosh --quiet --eval "1+1" && \
echo "=== dining-api ===" && curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/actuator/health && \
echo "=== crowd-api (hbase) ===" && curl -s -o /dev/null -w "%{http_code}" http://localhost:8081/actuator/health
# 全部 200 / PONG / 1 即就绪
```

集群侧：

```bash
kubectl -n bigdata-infra-mxk get pods | grep -E "hdfs|yarn|kafka|hbase|dining|crowd-api|mysql|redis|mongo|neo4j"
```

---

## 10. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| `mvn` 编译失败 | JDK 版本 | springboot 用 21，大数据作业用 8 |
| Docker 容器起不来 | 端口冲突 | `docker compose stop` + 查端口占用 |
| HBase shell 超时 | HDFS 未就绪 | 先验证 HDFS（HBase 依赖 HDFS） |
| `@Profile("neo4j")` 加载失败 | Neo4j 未配置 | 检查 `application-neo4j.yml` / `NEO4J_URI` |
| 集群 DNS 解析失败 | 后缀非默认 | 本集群 DNS 后缀是 `svc.sspu.local`（非 `cluster.local`），跨 ns 用 FQDN |
| 前端切后端无响应 | nginx upstream 缺失 | 确认对应 `crowd-api-<backend>-svc` 已部署且健康 |
| spark on yarn 连不上 mysql | 地址用短名 | driver 在公用 yarn，必须用 FQDN `mysql-svc.bigdata-infra-mxk.svc.sspu.local` |
| 两个学生 Flink 作业消费同一 topic | 缺少 `--group-id` | 每人必须用 `--group-id flink-track-etl-<id>`，用 DS workflow 自动参数化 |

---

## 下一步

环境就绪后，回到 [教程 1: 系统概览与实验准备](01-system-overview.md) 开始实验。
