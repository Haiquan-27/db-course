# 教程 1: 环境搭建

> 目标: 从零开始搭建并启动餐饮广告人群包系统的完整开发环境

---

## 1. 前提条件

| 软件 | 最低版本 | 验证命令 |
|------|---------|---------|
| Java | 17+ | `java -version` |
| Maven | 3.8+ | `mvn -version` |
| Node.js | 18+ | `node -v` |
| npm | 9+ | `npm -v` |
| Docker | 24+ | `docker --version` |
| Docker Compose | 2.20+ | `docker compose version` |
| kubectl (可选) | 1.28+ | `kubectl version --client` |

### macOS

```bash
# Homebrew 安装
brew install openjdk@17 maven node@18
brew install --cask docker

# 验证
java -version
mvn -version
node -v
docker --version
```

### Ubuntu / Debian

```bash
# Java 17
sudo apt update && sudo apt install openjdk-17-jdk maven nodejs npm docker.io docker-compose-v2

# 验证
java -version
mvn -version
node -v
docker compose version
```

### Windows (WSL2)

```bash
# 在 WSL2 Ubuntu 中执行上述 Ubuntu 命令
# 确保 Docker Desktop 开启 WSL2 集成
```

---

## 2. 克隆项目并构建

```bash
# 克隆项目
git clone <repo-url> db-course
cd db-course

# Maven 编译 (跳过测试, 加快速度)
mvn clean compile -DskipTests
```

**预期输出 (最后几行)**:
```
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  45.2s
[INFO] Finished at: 2026-06-05T10:30:00+08:00
[INFO] ------------------------------------------------------------------------
```

---

## 3. 启动中间件 (Docker Compose)

项目在 `config/docker-compose.yml` 中定义了 12 个中间件服务（MySQL、Redis、ZooKeeper、Kafka、HDFS NameNode/DataNode、Hive Metastore、HBase、Neo4j、MongoDB、DolphinScheduler、Flume）。

!!! note "Flink 不在 Docker Compose 中"
    Flink 仅在 Kubernetes 部署中提供（`deploy/k8s/infra/flink-deploy.yaml`）。本地开发时如需运行 Flink ETL Job，请单独部署 Flink 集群或以 standalone 模式运行。

```bash
cd config

# 启动所有中间件服务 (后台运行)
docker compose up -d

# 查看启动状态
docker compose ps
```

**预期输出**:
```
NAME                        IMAGE                                       STATUS
db-course-mysql             mysql:8.0                                   Up (healthy)
db-course-redis             redis:7.2-alpine                            Up (healthy)
db-course-zookeeper         confluentinc/cp-zookeeper:7.5.0             Up
db-course-kafka             confluentinc/cp-kafka:7.5.0                 Up
db-course-namenode          bde2020/hadoop-namenode:3.2.1               Up
db-course-datanode          bde2020/hadoop-datanode:3.2.1               Up
db-course-hive-metastore    bde2020/hive:2.3.2                          Up
db-course-hbase             dajobe/hbase:2.5.5                          Up
db-course-neo4j             neo4j:5.14                                  Up
db-course-mongodb           mongo:7.0                                   Up
db-course-dolphinscheduler  apache/dolphinscheduler-standalone-server:3.2.0  Up
db-course-flume             flume:1.11.0                                Up
```

---

## 4. 验证中间件健康状态

### MySQL

```bash
docker exec db-course-mysql mysql -uroot -proot -e "SELECT VERSION();"
```

### Redis

```bash
docker exec db-course-redis redis-cli PING
# 输出: PONG
```

### Kafka

```bash
docker exec db-course-kafka kafka-topics --bootstrap-server localhost:9092 --list
# 输出: (暂无 topic, 空列表)
```

### HDFS

```bash
docker exec db-course-namenode hdfs dfsadmin -report | head -5
```

### HBase

```bash
docker exec db-course-hbase hbase shell -n <<EOF
status 'summary'
EOF
```

### Neo4j

```bash
curl -X POST http://localhost:7474/db/neo4j/tx/commit \
  -u neo4j:password \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"RETURN 1 AS n"}]}'
# 预期: {"results":[{"columns":["n"],"data":[{"row":[1]}]}],"errors":[]}
```

!!! warning "Neo4j 密码一致性"
    Docker Compose 中 Neo4j 默认密码为 `neo4j/password`，但 `application-neo4j.yml` 中配置的密码为 `neo4j`。本地开发时需统一，建议修改 `application-neo4j.yml` 中的 `spring.neo4j.authentication.password` 为 `password`，或通过环境变量 `NEO4J_PASSWORD` 覆盖。

### MongoDB

```bash
docker exec db-course-mongodb mongosh --eval "db.adminCommand('ping')"
# 预期: { ok: 1 }
```

---

## 5. 初始化数据库

### 5.1 MySQL DDL

Spring Boot 项目使用 Hibernate 自动建表（`spring.jpa.hibernate.ddl-auto=update`），无需手动执行 DDL。如需手动初始化，可参考测试目录下的 schema 文件：

```bash
# 点餐平台表结构
mysql -h 127.0.0.1 -uroot -proot < db-course-dining/src/test/resources/schema.sql

# 人群包平台 MySQL 对比基线表结构
mysql -h 127.0.0.1 -uroot -proot < db-course-crowd/src/test/resources/schema.sql
```

### 5.2 HBase 建表

```bash
docker exec db-course-hbase hbase shell <<EOF
create_namespace 'crowd'
create 'crowd:crowd_packet', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
list
EOF

# 预期输出包含: crowd:crowd_packet
```

也可使用项目提供的建表脚本：

```bash
docker exec -i db-course-hbase hbase shell < config/hbase-create.txt
```

### 5.3 Neo4j 约束

```bash
cat config/neo4j-constraints.cypher | \
  curl -X POST http://localhost:7474/db/neo4j/tx/commit \
  -u neo4j:password \
  -H "Content-Type: application/json" \
  -d @-
```

`config/neo4j-constraints.cypher` 内容示例:

```cypher
CREATE CONSTRAINT user_id IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE;
CREATE CONSTRAINT restaurant_id IF NOT EXISTS FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE;
CREATE CONSTRAINT cuisine_name IF NOT EXISTS FOR (c:Cuisine) REQUIRE c.name IS UNIQUE;
CREATE CONSTRAINT taste_name IF NOT EXISTS FOR (t:Taste) REQUIRE t.name IS UNIQUE;
CREATE CONSTRAINT scene_name IF NOT EXISTS FOR (s:Scene) REQUIRE s.name IS UNIQUE;
```

### 5.4 Redis 初始化

```bash
docker exec db-course-redis redis-cli <<EOF
SET track:init "ok"
EXPIRE track:init 86400
EOF
```

---

## 6. 启动系统A: 点餐平台 API

```bash
cd /home/xmg333/db-course

# 启动 SpringBoot (默认端口 8080)
mvn spring-boot:run -pl db-course-dining -Dspring-boot.run.profiles=dev
```

**验证 API 是否启动**:

```bash
# 在新终端中执行
curl http://localhost:8080/api/v1/restaurants?page=1&size=5

# 预期输出:
{"code":0,"data":{"total":0,"list":[]},"message":"success"}
```

---

## 7. 启动系统B: 人群包 API

```bash
cd /home/xmg333/db-course

# 启动 SpringBoot (端口 8081)，使用 HBase 作为人群包存储后端
mvn spring-boot:run -pl db-course-crowd \
  -Dspring-boot.run.arguments="--server.port=8081" \
  -Dspring-boot.run.profiles=hbase
```

**验证 API 是否启动**:

```bash
curl http://localhost:8081/api/crowd/crowd_dinner_spicy_20260605_a3f2?page=1&size=10

# 预期输出 (数据尚未生成，所以 users 为空):
{"code":0,"data":{"crowd_id":"crowd_dinner_spicy...","user_count":0,"users":[]},"backend":"hbase"}
```

---

## 8. 启动前端

### 系统A 前端 (点餐平台)

```bash
cd db-course-dining-frontend
npm install
npm run dev
# 启动在 http://localhost:5173
```

### 系统B 前端 (广告后台 + 看板)

```bash
cd db-course-crowd-frontend
npm install
npm run dev
# 启动在 http://localhost:5174
```

---

## 9. 验证整体运行

### 健康检查端点

```bash
# 系统A
curl http://localhost:8080/actuator/health
curl http://localhost:5173/                   # 前端页面, 应返回 HTML

# 系统B
curl http://localhost:8081/actuator/health

# MySQL 连通性 (通过 API)
curl http://localhost:8080/api/v1/restaurants?page=1&size=3

# Redis 连通性 (通过 API)
# 查看热门餐厅
curl http://localhost:8080/api/v1/restaurants/recommendations?city=上海&limit=5
```

### 完整的启动检查清单

```bash
# 一键检查所有组件
echo "=== MySQL ===" && mysql -h127.0.0.1 -uroot -proot -e "SELECT 1" && \
echo "=== Redis ===" && docker exec db-course-redis redis-cli PING && \
echo "=== Kafka ===" && docker exec db-course-kafka kafka-topics.sh --bootstrap-server localhost:9092 --list && \
echo "=== HDFS ===" && docker exec db-course-namenode hdfs dfs -ls / && \
echo "=== HBase ===" && docker exec db-course-hbase hbase shell -n -e "list" && \
echo "=== Neo4j ===" && curl -s -o /dev/null -w "%{http_code}" http://localhost:7474 && \
echo "=== MongoDB ===" && docker exec db-course-mongodb mongosh --quiet --eval "1+1" && \
echo "=== System A API ===" && curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/actuator/health && \
echo "=== System B API ===" && curl -s -o /dev/null -w "%{http_code}" http://localhost:8081/actuator/health

# 全部返回 200 / PONG / 1 即表示就绪
```

---

## 10. 常见问题排查

| 问题 | 原因 | 解决 |
|------|------|------|
| `mvn` 编译失败 | JDK 版本不对 | `java -version` 确认是 17 |
| Docker 容器无法启动 | 端口冲突 | `docker compose stop` + 检查端口占用 |
| MySQL 连接拒绝 | 容器还未就绪 | 等待 30s 再试，或 `docker compose logs mysql` |
| HBase shell 超时 | HDFS 未就绪 | 先验证 HDFS 健康，HBase 依赖 HDFS |
| `@Profile("hbase")` 加载失败 | HBase 连接未配置 | 检查 `application-hbase.yml` 配置 |
| npm install 失败 | 网络问题 | 设置镜像: `npm config set registry https://registry.npmmirror.com` |

---

## 11. DolphinScheduler 批处理流水线部署

当所有中间件启动后，通过 `scripts/dolphinscheduler-orchestrate.py` 一键部署大数据批处理流水线到 DolphinScheduler。

### 11.1 架构说明

流水线由 **10 个独立 Workflow** 组成，每个可单独触发和重跑：

```
Spark 作业提交到 Serverless YARN @ 10.100.1.114:8032
HDFS 读写指向 hdfs://10.100.1.114:9000
Hive Metastore / Kafka / MySQL / HBase / Neo4j 继续使用 K8s 内部 DNS
```

**定时调度链** (Asia/Shanghai):

| 时间 | Workflow | 执行方式 | 说明 |
|------|----------|---------|------|
| 02:00 | `kafka-to-ods` | Spark on YARN | Kafka 消费 → Hive ODS |
| 02:30 | `tag-extraction` | Spark on YARN | ODS → 用户标签 DWS |
| 03:00 | `crowd-compute` | Spark on YARN | 标签 → 15 种人群包 → HBase |
| 03:00 | `neo4j-graph-build` | java -jar (本地) | MySQL → Neo4j 图谱 |
| 04:00 | `als-rec` | Spark on YARN | ALS 推荐 → HBase |
| 04:00 | `crowd-expand` | java -jar (本地) | Neo4j 图遍历扩展人群 |
| 04:30 | `redis-cache-warm` | curl API | 人群包缓存预热 |

**手动触发**:
| Workflow | 说明 |
|----------|------|
| `init-hive-tables` | Hive DDL 建库建表 (首次运行) |
| `flink-streaming-etl` | Flink 流式 ETL Job 部署 |
| `data-generator` | Node.js 测试数据生成 |

### 11.2 前置条件

在运行编排脚本之前，确保：

1. **DS worker 节点网络可达 YARN/HDFS**:
   ```bash
   # 验证 YARN 连通性 (需先安装 Hadoop 客户端)
   yarn node -list
   # 预期: 列出 3 个 NodeManager

   # 验证 HDFS 连通性
   hdfs dfs -ls /
   ```

2. **Spark JAR 已上传到 HDFS**:
   ```bash
   hdfs dfs -mkdir -p /tmp /user/spark
   hdfs dfs -put db-course-spark/target/db-course-spark-1.0.jar /tmp/
   ```

3. **spark-jars.zip 已上传到 HDFS** (加速 YARN 分发):
   ```bash
   cd $SPARK_HOME/jars && zip -q /tmp/spark-jars.zip *.jar
   hdfs dfs -put -f /tmp/spark-jars.zip /user/spark/
   ```

4. **Kafka connector JAR 已上传**:
   ```bash
   hdfs dfs -put spark-sql-kafka-0-10_2.12-3.5.0.jar /user/spark/
   ```

### 11.3 一键部署

```bash
cd /home/xmg333/db-course

# 首次部署: 清理旧 workflow + 创建全部 10 个 workflow + 上线调度
python3 scripts/dolphinscheduler-orchestrate.py --clean

# 后续更新 (不清除已有 workflow, 仅更新)
python3 scripts/dolphinscheduler-orchestrate.py

# 仅创建不发布
python3 scripts/dolphinscheduler-orchestrate.py --skip-release --skip-schedule
```

**预期输出**: 10 个 Workflow 全部创建成功，状态为 `ONLINE`，7 个定时调度已激活。

### 11.4 手动触发验证

在 DolphinScheduler Web UI (`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`) 中：

1. **首次运行**: 手动触发 `init-hive-tables` → 确认 Hive 表创建成功
2. **数据准备**: 手动触发 `data-generator` → 生成测试数据
3. **启动流式**: 手动触发 `flink-streaming-etl` → Flink Job 开始消费 Kafka
4. **跑批验证**: 手动触发 `kafka-to-ods` → `tag-extraction` → `crowd-compute`，验证结果

```bash
# 验证 Hive 表
hive -e "SHOW TABLES IN ods; SHOW TABLES IN dws; SHOW TABLES IN ads;"

# 验证人群包
hbase shell -n <<EOF
count 'crowd:crowd_packet'
EOF

# 验证 ALS 推荐
hbase shell -n <<EOF
count 'crowd:als_rec'
EOF
```

### 11.5 独立重跑

每个 Workflow 可独立触发，无需重跑整个流水线：

| 场景 | 操作 |
|------|------|
| 仅重跑人群计算 | DS UI → `crowd-compute` → 手动触发 |
| 重跑某天数据 | DS UI → 对应 Workflow → 补数 (设置自定义 biz_date) |
| 重建 Neo4j 图 | DS UI → `neo4j-graph-build` → 手动触发 |
| 修复 Hive 表结构 | DS UI → `init-hive-tables` → 手动触发 |
| 重新生成测试数据 | DS UI → `data-generator` → 手动触发 |

---

## 下一步

环境搭建完成后，进入 [教程 2: 点餐平台](02-dining-platform.md) 了解系统A的完整功能。
