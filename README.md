# 🍜 餐饮广告人群包计算与导出系统

> 大数据场景下的人群包计算和导出 API 方案 · 面向餐饮场景的个性化广告推荐

## 📖 项目简介

本项目是一个**教学导向**的大数据综合实验系统，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系），由两个独立系统组成：

| 系统 | 名称 | 技术栈 | 角色 |
|------|------|--------|------|
| **系统A** | 餐饮点餐平台 | Vue 3 + Spring Boot + MySQL + Redis | 数据生产者 |
| **系统B** | 人群包广告平台 | Flume→Kafka→Flink→HDFS/Hive→Spark→HBase/Neo4j→MongoDB | 数据消费者 |

两个系统通过埋点日志（`events.log` → Flume → Kafka）解耦；广告/推荐场景下，dining-api 也会通过 HTTP 调 crowd-api 取投放结果。

## 🎯 教学目标

- 对比 **12 种数据存储与计算中间件**在不同场景下的优劣
- 通过 `@StorageBackend` 注解 + 请求头（`X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend`）切换存储层实现，直观感受性能差异
- 模拟千万级数据规模（`lab` 档 50 万用户 / 7 天；`full_day` 档 5000 万用户 / 1 天）
- 展示业务系统与分析系统通过日志/HTTP 解耦的经典大数据架构

## 🏗️ 12 大中间件

| # | 中间件 | 角色 | 对比实验 |
|---|--------|------|----------|
| 1 | **MySQL** | 业务数据库 + 存储对比基线 | HBase vs MySQL 人群包查询 |
| 2 | **Redis** | 缓存 + 实时计数 + 导出缓存 | 缓存命中 vs 穿透 |
| 3 | **Flume** | 日志采集 (TAILDIR→Kafka；本地 compose 为 Spooldir) | — |
| 4 | **Kafka** | 消息队列 (削峰填谷) | — |
| 5 | **Flink** | 流式 ETL (Kafka→HDFS JSON 文本) | — |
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
cd db-course-crowd && mvn spring-boot:run

# 6. 启动前端
cd db-course-dining-frontend && npm install && npm run dev    # 端口 5173
cd db-course-crowd-frontend && npm install && npm run dev     # 端口 5174

# 7. 生成测试数据 (lab 模式: 50万用户, 7天)
cd scripts/data-generator && npm install && node master-coordinator.js --profile lab

# 8. 运行集成测试
mvn test
```

> 后端选择不再使用 `application-{profile}.yml`。默认后端由 `storage:default:{dim}` 决定，
> 请求可用 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` 显式指定；详见下文“存储后端切换”。

## 🏗️ 项目结构

```
db-course/
├── pom.xml                        # Maven 父 POM (多模块)
├── db-course-common/              # 共享模块 (实体、DTO、工具类、注解、BackendRouter)
├── db-course-dining/              # 系统A: 餐饮点餐平台 REST API (端口 8080)
├── db-course-crowd/               # 系统B: 人群包广告平台 REST API (端口 8081)
├── db-course-my-data/             # “我的数据”看板 API
├── db-course-spark/               # Spark 批量计算任务 (Scala)
├── db-course-flink/               # Flink 流式 ETL 任务 (Java)
├── db-course-neo4j/               # Neo4j 图构建 / 图扩展任务 (Java)
├── db-course-dining-frontend/     # 系统A 前端 (Vue 3 + Vite, 端口 5173)
├── db-course-crowd-frontend/      # 系统B 前端 (Vue 3 + Vite, 端口 5174)
├── db-course-asset-gen/           # 素材生成辅助工具
├── config/                        # Docker Compose + 中间件初始化脚本
├── deploy/helm/                   # Helm chart + onboarding / 部署脚本 (标准部署入口)
├── deploy/k8s/                    # 少量保留的 raw YAML (监控、构建、WIP)
├── scripts/data-generator/        # Node.js 合成数据生成器
└── docs/                          # MkDocs 文档源码
```

## 🏷️ 存储后端切换

后端实现由 `@StorageBackend("hbase"|"mysql"|"neo4j"|"mongo"|...)` 标注，`BackendRouter` 在请求级别选择实现；
`StorageBenchmarkInterceptor` 把选择结果写入 `StorageContext`，并在响应头返回 `X-Backend` / `X-Latency-Ms`。

```bash
# 人群包查询：HBase (快) / MySQL (慢，对比用)
curl -H "X-Crowd-Backend: hbase" "http://localhost:8081/api/crowd/{crowdId}"
curl -H "X-Crowd-Backend: mysql" "http://localhost:8081/api/crowd/{crowdId}"

# 图扩展：Neo4j / MySQL 递归 CTE
curl -X POST -H "Content-Type: application/json" -H "X-Graph-Backend: neo4j" \
  -d '{"seed_crowd_id":"crowd_x","expand_depth":2,"limit":100}' \
  "http://localhost:8081/api/crowd/graph/expand"

# 广告创意：MongoDB / MySQL JSON_EXTRACT
curl -H "X-Ad-Backend: mongo" "http://localhost:8081/api/ad/creative/{adId}"
curl -H "X-Ad-Backend: mysql-json" "http://localhost:8081/api/ad/creative/{adId}"

# 设置学生默认后端（Redis: storage:default:{studentId}:{dim}）
curl -X POST -H "Content-Type: application/json" -H "X-Student-Id: student01" \
  -d '{"crowd":"hbase","graph":"neo4j","ad":"mongo"}' \
  "http://localhost:8081/api/admin/storage-default"
```

> dining-api 的管理接口前缀是 `/api/v1/admin`，crowd-api 是 `/api/admin`。
> 前端顶部选择器内部调用的就是这两个接口。

## 📊 数据规模

| 档位 | 用户 | 天数 | 说明 |
|------|------|------|------|
| `demo` | 1,000 | 3 | 冒烟/开发 |
| `lab` | 500,000 | 7 | 课堂实验默认 |
| `inject` | 1,000,000 | 30 | 历史数据回灌 |
| `production` | 10,000,000 | 30 | 生产规模模拟 |
| `full_day` | 50,000,000 | 1 | 单日全量压测 |

完整参数见 `scripts/data-generator/profiles.yml`。

## 📚 文档

完整文档请参阅 [docs/](docs/) 目录，或通过 MkDocs 本地查看：

```bash
pip install -r requirements.txt
mkdocs serve    # http://localhost:8000
```

## 📄 License

MIT · 教学项目
