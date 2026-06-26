# 🍜 餐饮广告人群包计算与导出系统

> 大数据场景下的人群包计算和导出 API 方案 · 面向餐饮场景的个性化广告推荐

## 📖 项目简介

本项目是一个**教学导向**的大数据综合实验系统，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系），由两个独立系统组成：

| 系统 | 名称 | 技术栈 | 角色 |
|------|------|--------|------|
| **系统A** | 餐饮点餐平台 | Vue 3 + SpringBoot + MySQL + Redis | 数据生产者 |
| **系统B** | 人群包广告平台 | Flume→Kafka→Flink→HDFS/Hive→Spark→HBase/Neo4j→MongoDB | 数据消费者 |

## 🎯 教学目标

- 对比 **12 种数据存储与计算中间件**在不同场景下的优劣
- 通过 `@Profile` 注解切换存储层实现，直观感受性能差异
- 模拟 **千万级** 数据规模（~5000万用户，~1亿日埋点事件）
- 展示 **业务系统与分析系统解耦** 的经典大数据架构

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

## 🚀 快速开始

### 环境要求

- Java 17 + Maven 3.8+
- Node.js 18+ (前端)
- Docker & Docker Compose (中间件)
- Python 3.10+ (MkDocs 文档)

### 一键启动

```bash
# 1. 克隆项目
git clone https://github.com/db-course/crowd-packet-system.git
cd db-course

# 2. 启动全部中间件 (12 个容器, 含 Flume 不含 Flink)
cd config && docker compose up -d

# 3. 编译项目
mvn clean compile -DskipTests

# 4. 启动点餐平台 API (端口 8080)
cd db-course-dining && mvn spring-boot:run

# 5. 启动人群包 API (端口 8081)
cd db-course-crowd && mvn spring-boot:run -Dspring.profiles.active=hbase

# 6. 启动前端
cd db-course-dining-frontend && npm install && npm run dev    # 端口 5173
cd db-course-crowd-frontend && npm install && npm run dev    # 端口 5174 (vite.config.js 指定)

# 7. 生成测试数据 (lab 模式: 50万用户, 7天)
cd scripts/data-generator && npm install && node master-coordinator.js --profile lab

# 8. 运行集成测试
mvn test
```

### 生产部署 (Kubernetes 多租户)

本项目支持在 BBT Kubernetes 集群上以 **Helm 多租户** 方式部署，采用"共享前后端 + 多数据库后端实例 + 学生独立数据中间件"形态：教师部署公用层（前端 + 共享后端 dining-api + **4 个 crowd-api 数据库后端实例** + 大数据中间件 + MySQL/Redis + nginx 网关），每个学生 onboarding 出独立命名空间仅放**私有 MongoDB/Neo4j**。

```bash
# 教师: 部署/重建公用层 (namespace bigdata-infra-mxk)
bash deploy/helm/deploy-infra.sh --rebuild
# 教师: 部署 4 个 crowd-api 数据库后端实例 (hbase/mysql/neo4j/mongo)
kubectl apply -f deploy/k8s/app/crowd-api-backends.yaml

# 学生: onboarding (namespace db-course-<sso>, 部署私有 MongoDB/Neo4j)
bash deploy/helm/onboard-student.sh <你的SSO账号>
```

核心教学交互：前端"数据库后端"选择器 → 请求带 `X-DB-Backend` header → nginx 路由到对应 `crowd-api-<backend>-svc` 实例，对比 HBase/MySQL/Neo4j/Mongo 的响应差异。

详见 [使用手册](deployment/handbook.md)、[多租户部署架构](architecture/overview.md)、[中间件连接串](deployment/connection-strings.md)。

## 📚 文档导航

| 章节 | 内容 |
|------|------|
| [系统架构总览](architecture.md) | 两大系统架构、Lambda 架构、数据管道、ID 设计 |
| [多租户部署架构](architecture/overview.md) | 双层多租户、公用层（多 crowd-api 实例）/学生层（私有 mongo/neo4j）隔离、数据流 |
| [使用手册](deployment/handbook.md) | 教师部署、学生 onboarding、数据库后端切换、开发提交流程 |
| [中间件连接串](deployment/connection-strings.md) | 公用 FQDN、多 crowd-api 后端实例、X-DB-Backend 路由、spark/flink 提交模板 |
| [设计规格说明书](specs.md) | 完整设计规格 (3130 行) |
| [01. 环境搭建](tutorial/01-setup.md) | 前置条件、中间件启动、初始化、验证、**数据库后端切换** |
| [02. 点餐平台](tutorial/02-dining-platform.md) | 系统A API、数据库、缓存、埋点 SDK |
| [03. 埋点数据流](tutorial/03-track-flow.md) | Flume→Kafka→Flink→HDFS→Hive 全链路 |
| [04. 数据仓库](tutorial/04-hive-warehouse.md) | ODS/DWD/DWS/ADS 四层架构 |
| [05. Spark 人群计算](tutorial/05-spark-crowd.md) | 标签提取、15 种人群包、BulkLoad |
| [06. Neo4j 图扩展](tutorial/06-neo4j-graph.md) | 图模型、CO_VISIT、N 度扩展 |
| [07. 存储性能对比](tutorial/07-storage-compare.md) | @Profile 切换、Benchmark API、性能分析 |
| [08. 数据生成器](tutorial/08-data-generator.md) | 种子数据、马尔可夫链、Playwright 自动化 |

## 📊 数据规模

| 实体 | 数量 |
|------|------|
| 注册用户 | 5,000 万 |
| 设备 | 8,000 万 |
| 餐厅 | 10 万 |
| 菜品 | 200 万 |
| 每日埋点事件 | ~1 亿 |
| 30 天总量 | ~30 亿 |

## 🏷️ @Profile 切换

```bash
# 切换人群包查询后端
mvn spring-boot:run -Dspring.profiles.active=hbase   # HBase (快)
mvn spring-boot:run -Dspring.profiles.active=mysql   # MySQL (慢, 对比用)

# 图扩展后端
mvn spring-boot:run -Dspring.profiles.active=neo4j        # Neo4j (毫秒级)
mvn spring-boot:run -Dspring.profiles.active=mysql-graph  # MySQL 递归CTE

# 广告创意后端
mvn spring-boot:run -Dspring.profiles.active=mongo       # MongoDB (一次读出)
mvn spring-boot:run -Dspring.profiles.active=mysql-json  # MySQL JSON_EXTRACT
```

## 📄 License

MIT · 教学项目

