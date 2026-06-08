# 🍜 餐饮广告人群包计算与导出系统

> 大数据场景下的人群包计算和导出 API 方案 · 面向餐饮场景的个性化广告推荐

## 📖 项目简介

本项目是一个**教学导向**的大数据综合实验系统，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系），由两个独立系统组成：

| 系统 | 名称 | 技术栈 | 角色 |
|------|------|--------|------|
| **系统A** | 餐饮点餐平台 | Vue 3 + Spring Boot + MySQL + Redis | 数据生产者 |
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
git clone http://git.bbt.sspu.edu.cn/jxy1/db-course.git
cd db-course

# 2. 启动全部中间件 (12 个容器)
cd config && docker-compose up -d

# 3. 编译项目
mvn clean compile -DskipTests

# 4. 启动点餐平台 API (端口 8080)
cd db-course-dining && mvn spring-boot:run

# 5. 启动人群包 API (端口 8081)
cd db-course-crowd && mvn spring-boot:run -Dspring.profiles.active=hbase

# 6. 启动前端
cd db-course-dining-frontend && npm install && npm run dev    # 端口 5173
cd db-course-crowd-frontend && npm install && npm run dev    # 端口 5174

# 7. 生成测试数据 (lab 模式: 50万用户, 7天)
cd scripts/data-generator && npm install && node master-coordinator.js --profile lab

# 8. 运行集成测试
mvn test
```

## 🏗️ 项目结构

```
db-course/
├── pom.xml                        # Maven 父 POM (多模块)
├── db-course-common/              # 共享模块 (实体、DTO、工具类、注解)
├── db-course-dining/              # 系统A: 餐饮点餐平台 REST API (端口 8080)
├── db-course-crowd/               # 系统B: 人群包广告平台 REST API (端口 8081)
├── db-course-spark/               # Spark 批量计算任务 (Scala)
├── db-course-flink/               # Flink 流式 ETL 任务 (Java)
├── db-course-neo4j/               # Neo4j 图计算任务 (Java)
├── db-course-dining-frontend/     # 系统A 前端 (Vue 3 + Vite, 端口 5173)
├── db-course-crowd-frontend/      # 系统B 前端 (Vue 3 + Vite, 端口 5174)
├── config/                        # Docker Compose + 中间件初始化脚本
├── deploy/k8s/                    # Kubernetes 部署清单
├── scripts/data-generator/        # Node.js 合成数据生成器
└── docs/                          # MkDocs 文档源码
```

## 🏷️ @Profile 存储后端切换

```bash
# 人群包查询后端
-Dspring.profiles.active=hbase          # HBase (快)
-Dspring.profiles.active=mysql          # MySQL (慢, 对比用)

# 图扩展后端
-Dspring.profiles.active=neo4j          # Neo4j (毫秒级)
-Dspring.profiles.active=mysql-graph    # MySQL 递归 CTE

# 广告创意后端
-Dspring.profiles.active=mongo          # MongoDB (一次读出)
-Dspring.profiles.active=mysql-json     # MySQL JSON_EXTRACT

# 同时启用多后端对比 Benchmark
-Dspring.profiles.active=hbase,mysql
```

## 📊 数据规模

| 实体 | 数量 |
|------|------|
| 注册用户 | 5,000 万 |
| 设备 | 8,000 万 |
| 餐厅 | 10 万 |
| 菜品 | 200 万 |
| 每日埋点事件 | ~1 亿 |
| 30 天总量 | ~30 亿 |

## 📚 文档

完整文档请参阅 [docs/](docs/) 目录，或通过 MkDocs 本地查看：

```bash
pip install -r requirements-docs.txt
mkdocs serve    # http://localhost:8000
```

## 📄 License

MIT · 教学项目
