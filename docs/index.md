# 🍜 餐饮广告人群包计算与导出系统

> 大数据场景下的人群包计算和导出 API 方案 · 面向餐饮场景的个性化广告推荐

## 📖 项目简介

本项目是一个**教学导向**的大数据综合实验系统，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系），由两个独立系统组成：

| 系统 | 名称 | 技术栈 | 角色 |
|------|------|--------|------|
| **系统A** | 餐饮点餐平台 | Vue 3 + SpringBoot + MySQL + Redis | 数据生产者 |
| **系统B** | 人群包广告平台 | Flume→Kafka→Flink→HDFS/Hive→Spark→HBase/Neo4j→MongoDB | 数据消费者 |

**核心教学目标**：

- **对比 12 种数据存储与计算中间件**在不同场景下的优劣——尤其是通过前端"数据库后端选择器"对**同一人群包查询**切换 HBase / MySQL / Neo4j / Mongo，直观感受延迟、表达力、适用场景的差异。
- 走通**大数据全流程**：数据生成 → 日志采集 → 消息缓冲 → 流式 ETL → 数据仓库 → 批量计算 → 人群包落库 → 服务展示。
- 模拟**千万级**数据规模（~5000万用户，~1亿日埋点事件）。
- 展示**业务系统与分析系统解耦**的经典大数据 Lambda 架构。

## 🎯 这个项目已经搭好了什么

环境是现成的——**学生不需要从零搭集群**。教师/平台已就绪：

| # | 组件 | 说明 |
|---|------|------|
| 1 | **公用大数据中间件集群** | hdfs / yarn / kafka / hbase / zookeeper / dolphinscheduler + mysql / redis / mongodb / neo4j / hive，全部部署一份在公用 ns `bigdata-infra-mxk`，全集群共享。 |
| 2 | **共享前后端** | dining-api / dining-frontend / crowd-frontend / assets-server，全部公用一份。 |
| 3 | **4 个 crowd-api 数据库后端实例** | `crowd-api-hbase` / `crowd-api-mysql` / `crowd-api-mysql-graph` / `crowd-api-mysql-json`，每个激活一个 Spring `@Profile`——这是数据库对比实验的核心。`neo4j` / `mongo` 两个 `X-DB-Backend` header 值会别名到 `crowd-api-hbase-svc`（即 hbase 实例上同时挂载 neo4j / mongo 二级 profile），没有独立的 neo4j / mongo crowd-api 实例。 |
| 4 | **nginx-strategy 网关** | 按 `X-DB-Backend` header 路由到对应 crowd-api 实例；按 `X-Student-Id` header 隔离数据。 |
| 5 | **data-volume-api + "我的数据量"看板** | crowd-frontend 的 `/dashboard/my-data` 页，按 ID 聚合各存储的数据量。 |
| 6 | **监控** | prometheus / grafana（集群级，自动发现）。 |
| 7 | **onboarding 脚本** | `deploy/helm/onboard-student.sh <id>` —— 在公用中间件里按 `<id>` 创建命名资源（MySQL 库 / HBase 表 / Kafka topic / HDFS 目录 / Mongo db）+ 调 `scripts/ds-onboard-student.py <id>` 建 DS 账号+project+workflow。 |
| 8 | **DS workflow 生成脚本** | `scripts/dolphinscheduler-orchestrate.py --student-id <id>` —— 按 `<id>` 参数化生成 spark/flink workflow。 |
| 9 | **数据量聚合脚本** | `scripts/student-data-volume.sh <id>` —— 命令行一键查看自己的数据量。 |
| 10 | **前端"数据库后端选择器" + "我的ID"输入框** | 顶部全局控件，驱动整个对比实验与数据隔离。 |

## 📝 学生需要做什么

拿到自己的 `<id>`（如 `t01`）后，6 步上手：

1. **开通命名资源 + DS 账号**：
   ```bash
   bash deploy/helm/onboard-student.sh t01
   ```
   该命令只在公用中间件里创建按 `<id>` 命名的逻辑资源（MySQL 库 / HBase 表 / Kafka topic / HDFS 目录 / Mongo db）+ DS 账号，**不创建 namespace，不部署任何中间件**。
2. **登录 DolphinScheduler**：浏览器打开 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，用 onboarding 分配的 `student-<id>` 账号登录，进入自己的 project `db-course-<id>`，查看预生成的 workflow。
3. **（可选）编写/修改 spark/flink 作业**：参考仓库 `db-course-spark`（Scala）/ `db-course-flink`（Java）模块，打包 jar 后上传到 HDFS `/db-course/<id>/jars/`，在 DS workflow 里挂上。
4. **触发数据管道**：在 DS project `db-course-<id>` 触发 workflow（kafka→ods→tag→crowd），作业自动带 `--student-id <id>` 隔离，提交到公用 YARN 运行。
5. **看自己的数据量**：打开 crowd-frontend，顶部输入"我的ID"，进入 `/dashboard/my-data` 看板；或命令行：
   ```bash
   ./scripts/student-data-volume.sh t01
   ```
6. **对比数据库后端（核心教学目标）**：在 crowd-frontend 顶部"数据库后端"选择器切换 HBase / MySQL / Neo4j / Mongo，对**同一人群包查询**观察延迟与结果差异。

## 🚀 上手：集群部署（主线，推荐教学使用方式）

**集群部署是本平台推荐的教学使用方式**——所有学生共享一套公用中间件 + 共享前后端 + 4 个 crowd-api 后端实例，靠前端 `<id>` 隔离数据。

```bash
# ── 教师（部署一次） ──────────────────────────────────────────
# (1) 部署/重建公用大数据中间件集群 + 共享前后端 + nginx 网关到 bigdata-infra-mxk
bash deploy/helm/deploy-infra.sh --rebuild
# (2) 部署 4 个 crowd-api 数据库后端实例 (hbase/mysql/mysql-graph/mysql-json; neo4j/mongo 为 hbase/mysql 实例的二级 profile)
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml
# (3) 部署公用 Neo4j + MongoDB (crowd-api 的 neo4j/mongo 二级 profile 依赖)
kubectl apply -f deploy/k8s/app/neo4j-mongodb.yaml

# ── 学生（每人一次） ──────────────────────────────────────────
# 开通命名资源 + DS 账号（不创建 namespace）
bash deploy/helm/onboard-student.sh <id>
```

**核心教学交互**：crowd-frontend 顶部"数据库后端"选择器 → 请求带 `X-DB-Backend` header → nginx 路由到对应 `crowd-api-<backend>-svc`；"我的ID"输入框 → 请求带 `X-Student-Id` header → 后端按 `<id>` 拼表名/库名隔离数据。

详见 [使用手册](deployment/handbook.md)、[中间件连接串](deployment/connection-strings.md)、[部署架构总览](architecture/overview.md)。

## 🛠️ 本地开发（额外 / 可选）

> 仅本地调试用，**教学请用上面的集群部署**。本地用 `config/docker-compose.yml` 起全套中间件 + `mvn spring-boot:run` 跑后端。

```bash
# 1. 克隆项目
git clone http://git.bbt.sspu.edu.cn/jxy1/db-course.git
cd db-course

# 2. 启动全部中间件 (12 个主要中间件服务, 含 Flume; Flink 以 on-YARN 方式运行, 不在 compose 内)
cd config && docker compose up -d

# 3. 编译项目
mvn clean compile -DskipTests

# 4. 启动点餐平台 API (端口 8080)
cd db-course-dining && mvn spring-boot:run

# 5. 启动人群包 API —— 用不同数据库后端各起一个实例 (本地对比)
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=hbase \
  -Dspring-boot.run.arguments="--server.port=8081"
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mysql \
  -Dspring-boot.run.arguments="--server.port=8082"
# 同理 neo4j (8083) / mongo (8084)

# 6. 启动前端
cd db-course-dining-frontend && npm install && npm run dev   # 5173
cd db-course-crowd-frontend  && npm install && npm run dev   # 5174

# 7. 生成测试数据 (lab 模式: 50万用户, 7天)
cd scripts/data-generator && npm install && node master-coordinator.js --profile lab

# 8. 运行集成测试
mvn test
```

本地切换单个 `@Profile`：

```bash
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=hbase        # HBase
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mysql        # MySQL
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=neo4j        # Neo4j
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mysql-graph  # MySQL 递归 CTE
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mongo        # MongoDB
mvn spring-boot:run -pl db-course-crowd -Dspring-boot.run.profiles=mysql-json   # MySQL JSON
```

## 🏗️ 12 大中间件

| # | 中间件 | 角色 | 对比实验 |
|---|--------|------|----------|
| 1 | **MySQL** | 业务数据库 + 存储对比基线 | HBase vs MySQL 人群包查询 |
| 2 | **Redis** | 缓存 + 实时计数 + 导出缓存 | 缓存命中 vs 穿透 |
| 3 | **Flume** | 日志采集 (Spooldir→Kafka) | — |
| 4 | **Kafka** | 消息队列 (削峰填谷) | — |
| 5 | **Flink** | 流式 ETL (Kafka→HDFS) | — |
| 6 | **HDFS** | 分布式文件存储 | — |
| 7 | **Hive** | 数据仓库 (外部表) | Hive MR vs Spark |
| 8 | **Spark** | 批量计算 (标签 + 人群) | Hive MR vs Spark |
| 9 | **HBase** | 人群包存储 (宽表扫描) | HBase vs MySQL |
| 10 | **Neo4j** | 图关系扩展 | Neo4j vs MySQL 递归 CTE |
| 11 | **MongoDB** | 广告创意文档存储 | MongoDB vs MySQL JSON |
| 12 | **DolphinScheduler** | 批处理任务调度 | — |

## 📚 文档导航

| 章节 | 内容 |
|------|------|
| [系统架构总览](architecture.md) | 两大系统架构、Lambda 架构、数据管道、ID 设计 |
| [部署架构总览](architecture/overview.md) | 全公用中间件 + `<id>` 命名隔离、4 个 crowd-api 后端实例、数据流 |
| [使用手册](deployment/handbook.md) | 教师部署、学生 onboarding（命名资源 + DS 账号）、数据库后端切换、作业提交、卸载、故障排查 |
| [中间件连接串](deployment/connection-strings.md) | 公用 FQDN、4 个 crowd-api 实例、X-DB-Backend / X-Student-Id、按 `<id>` 命名隔离、spark/flink 提交模板 |
| [设计规格说明书](specs.md) | 完整设计规格 (3,353 行) |
| [01. 系统概览与实验准备](tutorial/01-system-overview.md) | 系统架构、我的资源、数据库后端切换、快速验证 |
| [02. 数据库对比实验](tutorial/02-database-compare.md) | @Profile 切换 + Benchmark + HBase/MySQL/Neo4j/Mongo 深度对比 |
| [03. 大数据全流程实操](tutorial/03-bigdata-pipeline-walkthrough.md) | 端到端走通 生成→采集→缓冲→ETL→批→落库→展示 |
| [04. Spark 人群计算](tutorial/04-spark-crowd.md) | 标签提取、人群包计算、BulkLoad |
| [05. 数据生成器](tutorial/05-data-generator.md) | 种子数据、马尔可夫链、Playwright 自动化 |
| [06. 查看我的数据](tutorial/06-check-my-data.md) | `student-data-volume.sh` + "我的数据量"看板 |
| [07. 点餐平台](tutorial/07-dining-platform.md) | 系统A API、数据库、缓存、埋点 SDK |
| [08. 埋点数据流](tutorial/08-track-flow.md) | Flume→Kafka→Flink→HDFS→Hive 全链路 |
| [09. Hive 数据仓库](tutorial/09-hive-warehouse.md) | ODS/DWD/DWS/ADS 四层架构 |
| [10. Neo4j 图扩展](tutorial/10-neo4j-graph.md) | 图模型、CO_VISIT、N 度扩展 |
| [11. 环境搭建与部署](tutorial/11-environment-setup.md) | 前置条件、本地中间件、Docker Compose、K8s 部署 |

## 📊 数据规模

| 实体 | 数量 |
|------|------|
| 注册用户 | 5,000 万 |
| 设备 | 8,000 万 |
| 餐厅 | 10 万 |
| 菜品 | 200 万 |
| 每日埋点事件 | ~1 亿 |
| 30 天总量 | ~30 亿 |

## 📄 License

MIT · 教学项目
