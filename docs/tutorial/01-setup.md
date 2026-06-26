# 教程 1: 环境搭建

> 目标：搭建餐饮广告人群包系统的开发与运行环境，理解**多租户多数据库后端**的部署形态。

---

## 0. 部署形态总览（先读这节）

本系统是教学型大数据实验平台，核心教学目标是**对比不同数据库后端（HBase / MySQL / Neo4j / Mongo）在人群包计算场景下的性能与表达力差异**。因此部署采用"**共享前后端 + 多数据库后端实例 + 学生独立数据中间件**"的多租户形态：

| 层 | 部署位置 | 包含组件 | 谁来部署 |
|----|---------|---------|---------|
| **公用层** | namespace `bigdata-infra-mxk`（全集群共享，部署一次） | 前端（dining-fe / crowd-fe / assets）、共享后端（dining-api）、**多个 crowd-api 实例**（每个 `@Profile` 一个：hbase/mysql/neo4j/mongo）、大数据中间件（hdfs/yarn/kafka/hbase/zookeeper/dolphinscheduler）、关系/缓存（mysql/redis）、nginx 网关、监控（prometheus/grafana） | 教师 |
| **学生层** | namespace `db-course-<sso>`（每学生独立，onboarding 创建） | 学生专属数据中间件（mongodb / neo4j，用于私有实验与作业） | 学生（脚本 onboarding） |
| **计算层** | 公用 YARN（`10.100.1.114:8032`） | spark / flink 作业（学生提交，不部署 k8s 集群） | 学生在 DolphinScheduler 编排 |

**关键设计**：

- **前后端共享**：所有学生访问同一套前端与 dining-api（业务数据源统一），避免每人一份的业务冗余。
- **多 crowd-api 实例**：公用层部署 4 个 crowd-api 实例（`crowd-api-hbase/mysql/neo4j/mongo`），每个激活一个 Spring `@Profile`，连对应的数据中间件。前端"数据库后端选择器"切换 → 请求带 `X-DB-Backend` header → nginx 路由到对应实例，让学生**直观对比同一业务在不同数据库上的响应**。
- **学生独立中间件 ns**：每个学生用自己的 SSO 账号 onboarding，获得独立 namespace（`db-course-<sso>`）部署私有 mongodb / neo4j，用于自己的数据库实验与作业（直连，互不干扰）。
- **大数据计算走公用 YARN**：spark/flink 作业提交到公用 YARN（`--master yarn`），读写按 HDFS 目录 / Kafka topic / HBase 表前缀隔离，不在学生 ns 部署计算集群。

!!! tip "两种使用方式"
    - **本地开发**：用 `config/docker-compose.yml` 起全套中间件 + `mvn spring-boot:run` 跑后端（见 §2-§7）。
    - **集群多租户**：教师部署公用层，学生 onboarding（见 §8）。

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

## 7. 集群多租户部署（Kubernetes）

生产/教学集群部署在 BBT Kubernetes（Rancher，`bbt.sspu.edu.cn`）。用 kubeconfig：`student.yaml`（学生）/ `teacher.yaml`（教师）。

### 7.1 教师：部署公用层（部署一次）

```bash
# 部署/重建公用中间件集群到 bigdata-infra-mxk (hdfs/yarn/kafka/hbase/ds/zk 等)
bash deploy/helm/deploy-infra.sh --rebuild
bash deploy/helm/deploy-infra.sh --status     # 验证

# 部署共享前后端 + 多 crowd-api 数据库后端实例 + nginx 网关
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml   # crowd-api-{hbase,mysql,neo4j,mongo}
# (dining-api/fe, crowd-fe, assets, nginx-strategy 由公用层清单提供)
```

公用层就绪后，所有学生共享：

- 前端入口（通过 nginx 网关）：`https://<id>-dine.cdp.bbt.sspu.edu.cn` 等
- 多个 crowd-api 后端实例：`crowd-api-{hbase,mysql,neo4j,mongo}-svc:8081`（公用 ns 内）

### 7.2 学生：onboarding（按 SSO 账号）

每个学生用自己的 SSO 账号 onboarding，获得独立 namespace 与私有数据中间件：

```bash
bash deploy/helm/onboard-student.sh <你的SSO账号>          # 例如 t01 / zhangsan
bash deploy/helm/onboard-student.sh <你的SSO账号> --status
```

onboarding 会：

1. 创建 namespace `db-course-<sso>`
2. 部署学生**私有**数据中间件（mongodb / neo4j）到该 ns
3. 在公用 HDFS 建目录 `/db-course/<sso>/`、公用 Kafka 建 topic `track-raw-<sso>`、公用 HBase 建表 `crowd:<sso>_tag/_packet`
4. 在 DolphinScheduler 创建学生账号 + project `db-course-<sso>`

学生用自己的 SSO 直连私有 mongo/neo4j 做实验（连接串见 [中间件连接串](../deployment/connection-strings.md)）。

### 7.3 学生：编写并提交 spark/flink 作业

学生不在自己 ns 部署计算集群，而是把作业提交到**公用 YARN**：

```bash
# 打包作业 jar, 上传到自己的 HDFS 目录
kubectl cp my-job.jar <hdfs-namenode-pod>:/tmp/ -n bigdata-infra-mxk
kubectl exec <hdfs-namenode-pod> -n bigdata-infra-mxk -- hdfs dfs -put /tmp/my-job.jar /db-course/<sso>/jars/

# 在 DolphinScheduler (http://dolphinscheduler.bbt.sspu.edu.cn) 的 project
# db-course-<sso> 里编排 SHELL 任务, spark-submit 到公用 yarn
# (完整 spark-submit / flink-run 模板见 连接串文档)
```

---

## 8. 教学入口：数据库后端切换

这是本平台的核心教学交互——通过前端切换 crowd-api 的存储后端，对比不同数据库。

### 8.1 工作原理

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

### 8.2 使用

1. 打开 crowd-frontend（广告后台/看板）
2. 顶部 **数据库后端** 选择器选一个（如 Neo4j）
3. 操作人群包查询/导出/图表，观察响应与结果
4. 切换到另一个后端（如 HBase），重复操作，对比**延迟、结果表达力、适用场景**

### 8.3 对应的数据库后端

| 前端选择 | crowd-api 实例 | Spring Profile | 数据中间件 | 适用场景 |
|---------|---------------|---------------|-----------|---------|
| HBase | `crowd-api-hbase` | `hbase` | 公用 HBase | 高吞吐人群包（百万级 userID） |
| MySQL | `crowd-api-mysql` | `mysql` | 公用 MySQL | 关系查询、事务、JSON |
| Neo4j | `crowd-api-neo4j` | `neo4j` | Neo4j（公用或学生 ns） | 图遍历、N 度扩展 |
| Mongo | `crowd-api-mongo` | `mongo` | MongoDB（公用或学生 ns） | 文档型广告创意 |

> `mysql-graph` / `mysql-json` 后端为 MySQL 的变体实现（图模拟/JSON 列），可按需扩展部署。

---

## 9. DolphinScheduler 批处理流水线（公用层）

中间件就绪后，通过 `scripts/dolphinscheduler-orchestrate.py` 一键部署大数据批处理流水线（10 个 workflow）到公用 DolphinScheduler。Spark 作业提交到公用 YARN（`10.100.1.114:8032`），HDFS 指向 `hdfs://10.100.1.114:9000`。

```bash
# 首次部署: 清理旧 workflow + 创建全部 + 上线调度
python3 scripts/dolphinscheduler-orchestrate.py --clean
```

定时调度链（Asia/Shanghai）：02:00 kafka→ods → 02:30 tag-extraction → 03:00 crowd-compute / neo4j-graph-build → 04:00 als-rec / crowd-expand → 04:30 redis-cache-warm。

在 DS Web UI（`http://dolphinscheduler.bbt.sspu.edu.cn`）手动触发：`init-hive-tables`（首次建表）→ `data-generator`（生成数据）→ `flink-streaming-etl`（流式）→ 跑批验证。

详见 [使用手册](../deployment/handbook.md)。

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
kubectl -n bigdata-infra-mxk get pods | grep -E "hdfs|yarn|kafka|hbase|dining|crowd-api"
kubectl -n db-course-<sso> get pods          # 学生私有中间件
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
| spark on yarn 连不上学生 mysql | 地址用短名 | driver 在公用 yarn，必须用 FQDN `mysql-svc.db-course-<sso>.svc.sspu.local` |

---

## 下一步

环境就绪后，进入 [教程 2: 点餐平台](02-dining-platform.md) 了解系统 A，或直接到 [数据库后端切换](#8-教学入口数据库后端切换) 开始对比实验。
