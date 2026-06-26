# 教程 1: 环境搭建

> 目标：搭建餐饮广告人群包系统的开发与运行环境，理解**全公用 + `<id>` 隔离**的多租户部署形态。

---

## 0. 部署形态总览（先读这节）

本系统是教学型大数据实验平台，核心教学目标是**对比不同数据库后端（HBase / MySQL / Neo4j / Mongo）在人群包计算场景下的性能与表达力差异**。部署采用"**全公用中间件 + `<id>` 命名隔离**"的形态：

| 层 | 部署位置 | 包含组件 | 谁来部署 |
|----|---------|---------|---------|
| **公用层** | namespace `bigdata-infra-mxk`（全集群共享，部署一次） | 前端（dining-fe / crowd-fe / assets）、共享后端（dining-api / my-data-api）、**多个 crowd-api 实例**（每个 `@Profile` 一个：hbase/mysql/neo4j/mongo）、大数据中间件（hdfs/yarn/kafka/hbase/zookeeper/dolphinscheduler）、关系/缓存/文档/图（mysql/redis/mongodb/neo4j/hive-metastore）、nginx 网关、监控（prometheus/grafana） | 教师 |
| **计算层** | 公用 YARN（`10.100.1.114:8032`） | spark / flink 作业（学生提交，不部署 k8s 集群） | 学生在 DolphinScheduler 编排 |

**关键设计**：

- **全部中间件公用一套**：没有学生 namespace。所有中间件（MySQL/Redis/MongoDB/Neo4j/HBase/Kafka/HDFS/Hive 等）部署一份，靠库名/表名/topic/目录/key/label 按 `<id>` 隔离数据。
- **学生身份 = 前端输入的 `<id>`**：不是 SSO/登录，是前端全局输入框。输入 `<id>` 后，所有请求带 `X-Student-Id` header，后端拼表名实现隔离。
- **多 crowd-api 实例**：公用层部署 4 个 crowd-api 实例（`crowd-api-hbase/mysql/neo4j/mongo`），每个激活一个 Spring `@Profile`，连对应的数据中间件。前端"数据库后端选择器"切换 → 请求带 `X-DB-Backend` header → nginx 路由到对应实例，让学生**直观对比同一业务在不同数据库上的响应**。
- **大数据计算走公用 YARN**：spark/flink 作业提交到公用 YARN（`--master yarn`），通过 `--student-id <id>` 参数控制读写自己隔离的资源（Kafka topic、HBase 表、MySQL 库等）。
- **作业统一走 DolphinScheduler**：学生所有 spark/flink 作业必须通过 DS 调度（不本地直跑），DS workflow 按 `<id>` 参数化，确保隔离且可追溯。

### 每个学生的资源清单

| 组件 | 实例 | 按 `<id>` 隔离方式 | 例（id=`t01`） |
|------|------|-------------------|---------------|
| HDFS | 公用集群 | 目录前缀 | `/db-course/t01/` |
| Kafka | 公用集群 | topic | `track-raw-t01` / `track-clean-t01` |
| HBase | 公用集群 | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet` |
| MySQL | 公用实例 | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| Redis | 公用实例 | key 前缀 | `track:counter:total:t01:20260626` |
| MongoDB | 公用实例 | 独立 db | `db_t01` |
| Neo4j | 公用实例 | 节点 label / `student_id` 属性 | `:User_t01` |
| Hive | 公用实例 | 库名 | `t01_ods` / `t01_dws` / `t01_ads` |
| DolphinScheduler | 公用 | project 名 | `db-course-t01` |
| Flink 作业 | 公用 YARN | consumer group | `flink-track-etl-t01` |

!!! tip "两种使用方式"
    - **本地开发**：用 `config/docker-compose.yml` 起全套中间件 + `mvn spring-boot:run` 跑后端（见 §2-§6）。
    - **集群多租户**：教师部署公用层，学生 onboarding 获取命名资源 + DS 账号（见 §7）。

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
export JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64   # springboot apps
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64    # bigdata jobs (spark/flink)
```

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
git clone <repo-url> db-course
cd db-course

# 编译全部后端模块 (跳过测试加快)
mvn clean compile -DskipTests
```

预期末尾 `BUILD SUCCESS`。

---

## 3. 本地开发：启动中间件（Docker Compose）

本地开发用 `config/docker-compose.yml` 起全套 12 个中间件（MySQL/Redis/ZooKeeper/Kafka/HDFS/Hive Metastore/HBase/Neo4j/MongoDB/DolphinScheduler/Flume）。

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
    Docker Compose 默认密码 `neo4j/password`，而 `application-neo4j.yml` 配置 `neo4j`。本地开发请统一（改 yml 或用 `NEO4J_PASSWORD` 环境变量覆盖）。

---

## 4. 本地开发：初始化数据库

```bash
# MySQL DDL (Hibernate 自动建表, 手动初始化可选)
mysql -h 127.0.0.1 -uroot -proot < db-course-dining/src/test/resources/schema.sql
mysql -h 127.0.0.1 -uroot -proot < db-course-crowd/src/test/resources/schema.sql

# HBase 建表
docker exec -i db-course-hbase hbase shell < config/hbase-create.txt

# Neo4j 约束
cat config/neo4j-constraints.cypher | curl -X POST http://localhost:7474/db/neo4j/tx/commit \
  -u neo4j:password -H "Content-Type: application/json" -d @-
```

---

## 5. 本地开发：启动后端（含多数据库后端切换）

crowd-api 通过 Spring `@Profile` 切换存储后端。本地启动时指定不同 profile 即可对比：

```bash
cd /home/xmg333/db-course

# 系统A: 点餐平台 API (端口 8080, 业务数据源)
mvn spring-boot:run -pl db-course-dining -Dspring-boot.run.profiles=dev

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
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml   # crowd-api-{hbase,mysql,neo4j,mongo}
# (dining-api/fe, crowd-fe, assets, nginx-strategy 由公用层清单提供)
```

公用层就绪后，所有学生共享：

- 前端入口（通过 nginx 网关）：`https://crowd.cdp.bbt.sspu.edu.cn`
- 多个 crowd-api 后端实例：`crowd-api-{hbase,mysql,neo4j,mongo}-svc:8081`（公用 ns 内）
- 所有中间件实例（MySQL/Redis/MongoDB/Neo4j/HBase/Kafka/HDFS/Hive 等）

### 7.2 学生：onboarding（按 ID 初始化命名资源）

每个学生用自己的 ID onboarding，**不会创建 namespace**，只创建逻辑命名资源：

```bash
bash deploy/helm/onboard-student.sh <你的ID>    # 例如 t01 / zhangsan
```

该脚本（详见 [使用手册 §4](../deployment/handbook.md#4-学生onboarding按-id-创建命名资源)）一次完成：

1. 在公用 MySQL 建库 `db_course_dining_<id>` / `db_course_crowd_<id>`（`CREATE DATABASE IF NOT EXISTS`，幂等）
2. 在公用 HBase 建表 `crowd:<id>_tag` / `crowd:<id>_packet`（已存在则忽略）
3. 在公用 Kafka 建 topic `track-raw-<id>` / `track-clean-<id>`（`--if-not-exists`）
4. 在公用 HDFS 建目录 `/db-course/<id>/{warehouse,hive-warehouse,jars}`
5. 在公用 MongoDB 建库 `db_<id>`
6. （Neo4j 靠 `student_id` 属性隔离，Community 单 db 无需建库；Hive 库 `<id>_ods/dws/ads` 由 Spark 作业首次运行时自动建）
7. 调 `scripts/ds-onboard-student.py <id>`：创建 DolphinScheduler 用户 `student-<id>` + project `db-course-<id>` + 参数化 workflow（topic/mysql/hbase/flink group/hive 库/jar 路径全部按 `<id>` 拼接）

!!! note "不会创建 namespace"
    onboarding **不创建** namespace、**不部署** 任何中间件——所有命名资源都在公用 ns `bigdata-infra-mxk` 的中间件 Pod 内创建。`kubectl get ns` 不会出现 `db-course-<id>`。

学生拿到 DS 账号后登录，在自己 project 里触发/调度作业。**所有 spark/flink 作业必须通过 DS workflow 运行**（教学规范 + 可追溯 + 统一 `--student-id`）。

### 7.3 学生：编写并提交 spark/flink 作业

学生不在自己 ns 部署计算集群，而是把作业提交到**公用 YARN**，通过 DolphinScheduler 编排：

```bash
# 1. 在 DS Web UI (http://dolphinscheduler.bbt.sspu.edu.cn) 登录
# 2. 进入自己的 project db-course-<id>
# 3. 手动触发或等待定时调度 workflow
# 4. DS 自动 spark-submit/flink-run 到公用 YARN，所有参数按 <id> 隔离
```

如果需要手动 spark-submit（调试用），完整模板见 [中间件连接串](../deployment/connection-strings.md#6-spark-submit)。

---

## 8. 教学入口：数据库后端切换 + 全局 ID

### 8.1 数据库后端切换

这是本平台的核心教学交互——通过前端切换 crowd-api 的存储后端，对比不同数据库。

```
学生浏览器 (crowd-frontend)
   │  ① 顶部"数据库后端"下拉选择 HBase/MySQL/Neo4j/Mongo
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

### 8.2 全局 ID 机制

前端顶部还有"我的 ID"输入框，用于数据隔离：

```
① 前端输入 <id> → localStorage 持久化
② axios 拦截器给每个请求加 header: X-Student-Id: <id>
③ 后端校验格式 ^[a-z0-9_-]+$，然后拼表名/库名/key
④ Spark/Flink 作业带 --student-id <id> 参数，读写按 <id> 隔离的资源
⑤ DS workflow 按 <id> 参数化所有资源名
```

### 8.3 使用

1. 打开 crowd-frontend（广告后台/看板）
2. 顶部输入 **我的 ID**（如 `t01`）
3. 顶部 **数据库后端** 选择器选一个（如 Neo4j）
4. 操作人群包查询/导出/图表，观察响应与结果
5. 切换到另一个后端（如 HBase），重复操作，对比**延迟、结果表达力、适用场景**
6. 换一个 ID（如 `li_si`），观察数据完全隔离

### 8.4 对应的数据库后端

| 前端选择 | crowd-api 实例 | Spring Profile | 数据中间件 | 适用场景 |
|---------|---------------|---------------|-----------|---------|
| HBase | `crowd-api-hbase` | `hbase` | 公用 HBase | 高吞吐人群包（百万级 userID） |
| MySQL | `crowd-api-mysql` | `mysql` | 公用 MySQL | 关系查询、事务、JSON |
| Neo4j | `crowd-api-neo4j` | `neo4j` | 公用 Neo4j | 图遍历、N 度扩展 |
| Mongo | `crowd-api-mongo` | `mongo` | 公用 MongoDB | 文档型广告创意 |

> `mysql-graph` / `mysql-json` 后端为 MySQL 的变体实现（图模拟/JSON 列），可按需扩展部署。

---

## 9. DolphinScheduler 批处理流水线（公用层）

中间件就绪后，通过 `scripts/dolphinscheduler-orchestrate.py` 一键部署大数据批处理流水线到公用 DolphinScheduler。Spark 作业提交到公用 YARN（`10.100.1.114:8032`），HDFS 指向 `hdfs://10.100.1.114:9000`。

```bash
# 首次部署: 清理旧 workflow + 创建全部 + 上线调度
python3 scripts/dolphinscheduler-orchestrate.py --clean
```

定时调度链（Asia/Shanghai）：02:00 kafka→ods → 02:30 tag-extraction → 03:00 crowd-compute / neo4j-graph-build → 04:00 als-rec / crowd-expand → 04:30 redis-cache-warm。

在 DS Web UI（`http://dolphinscheduler.bbt.sspu.edu.cn`）手动触发：`init-hive-tables`（首次建表）→ `data-generator`（生成数据）→ `flink-streaming-etl`（流式）→ 跑批验证。

**学生侧**：onboarding 后自动在自己的 project `db-course-<id>` 里有参数化 workflow，topic/mysql/hbase/flink group 全部按 `<id>` 隔离。

详见 [使用手册](../deployment/handbook.md) 和 [连接串文档](../deployment/connection-strings.md#8-dolphinscheduler)。

---

## 10. 验证整体运行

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

## 11. 常见问题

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
| "我的数据"页面看不到数据 | ID 未输入或拼错 | 确认前端输入了正确的 `<id>`，检查 `X-Student-Id` header |

---

## 下一步

环境就绪后，进入 [教程 2: 点餐平台](02-dining-platform.md) 了解系统 A，或直接到 [数据库后端切换](#8-教学入口数据库后端切换--全局-id-机制) 开始对比实验。
