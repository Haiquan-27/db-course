# 🍜 用户行为分析平台

> 大数据实验平台：把一份 365 天、16.9 亿条事件的公开点餐行为数据集，从采集一路算到分析看板。

## 📖 项目简介

一个**教学导向**的大数据综合实验系统，走的是工业界真实的分层链路：

```
数据集（只读 PVC）
  ├─ 批腿   Spark 装载 → Hive ODS → id-map → DWD → DWS → ADS → MySQL（+Redis 缓存）
  └─ 实时腿 回放器（events + orders）→ 日志 → Flume → Kafka → Flink（+ HBase id-mapping）
                                            → Parquet（实时 ODS）/ MySQL 实时表 / Redis 计数
```

数据来源是 Kaggle 上的 [`jacksonxiu/dining-user-behavior`](https://www.kaggle.com/datasets/jacksonxiu/dining-user-behavior)
（CC-BY-4.0）—— **数据是下载来的，不是造出来的**。数据集自带的两个缺陷（约 15% 匿名会话没有
`user_id`、没有 `login` / `order` 事件）不靠造假数据绕过，而是在 ETL 层算出来：`id-map` 按设备
补回身份，DWD 派生 `login` / `order`，事件分析因此有 12 类事件。

## 🎯 教学目标

- 走通一条完整的数据链路：采集 → 消息队列 → 流式 ETL → 数仓分层 → 服务化 → 可视化
- 理解**批流两条腿汇到一个 ODS**、再按业务主键去重合并的经典结构
- 把"统计分析"和"明细查询"两种口径分开：前者提前聚合、后者按需现算，代价差两三个数量级
- 亲手把每一层的指标算对（漏斗单调、分布占比之和为 1、名次变化的空值含义……）

## 🏗️ 技术栈

| 组件 | 角色 |
|------|------|
| **Flume** | 日志采集（TAILDIR → Kafka） |
| **Kafka** | 消息队列，topic `track-raw`（16 分区） |
| **Flink** | 流式 ETL + HBase id-mapping 富化 |
| **HBase** | 维表（用户/餐厅/菜品）+ 设备→用户映射 `dim:id_map`，供实时腿做 id-mapping |
| **Spark** | 批处理四层：ODS → DWD → DWS → ADS |
| **Hive** | 数仓（外表，元数据在 MySQL），存储基座是 S3 |
| **Spark Thrift Server** | 单用户点查（JDBC 现算，秒级） |
| **MySQL** | ADS 结果表 + 实时表（前端毫秒查） |
| **Redis** | 缓存 + 实时计数 |
| **Vue 3 + ECharts** | 7 个分析页面 |

> 存储基座是 **S3**（`s3a://db-course/warehouse`），集群里没有 HDFS。
> HBase 是例外：S3 没有 rename/append 语义，BulkLoad 会失败，所以它走本地盘。

## 🚀 快速开始

### 环境要求

- Java 21（Spring Boot 应用）/ Java 8（Spark、Flink 作业）
- Maven 3.8+ · Node.js 18+ · Python 3.10+（MkDocs 文档）

### 编译与测试

```bash
mvn clean compile -DskipTests
mvn test -pl db-course-common,db-course-analytics
```

### 起中间件（本地单机）

```bash
cd config && docker-compose up -d
```

### 跑批处理（集群，七个 stage 按序）

```bash
bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1
bash scripts/jobs/run-stage.sh dwd-build --dt-from today-7 --dt-to today-1
```

### 起 Flink 实时作业

```bash
kubectl apply -f deploy/k8s/flink/flink-track-etl.yaml
```

### 整套部署（Helm）

```bash
helm upgrade --install db-course deploy/helm/db-course -n advisor-bbt \
  -f deploy/helm/db-course/profiles/infra.yaml \
  -f deploy/helm/db-course/profiles/app.yaml
```

### 前端

```bash
cd db-course-analytics-frontend && npm install && npm run dev   # 端口 5174
```

## 🏗️ 项目结构

```
db-course/
├── pom.xml                          # Maven 父 POM (多模块)
├── db-course-common/                # 共享模块 (DTO、工具类、ApiResponse)
├── db-course-analytics/             # 分析平台 REST API (端口 8081)
├── db-course-spark/                 # Spark 批处理四层 (Scala)
├── db-course-flink/                 # Flink 流式 ETL + id-mapping (Java)
├── db-course-analytics-frontend/    # 分析前端 (Vue 3 + Vite, 端口 5174)
├── config/                          # Docker Compose + 中间件初始化脚本 (Hive DDL、Kafka topic…)
├── deploy/helm/db-course/           # Helm chart (主部署路径)
├── deploy/k8s/                      # 残余 K8s 清单 (Spark 作业底座、Flink 提交、监控)
├── scripts/dataset-replayer/        # 数据集回放器 (Node.js)
├── scripts/jobs/                    # 批处理作业入口 (run-all.sh / run-stage.sh)
└── docs/                            # MkDocs 文档源码
```

## 📊 数据规模（实测）

| 表 | 行数 |
|------|------|
| events | 1,692,021,160 |
| ad_impressions | 1,161,395,367 |
| order_items | 148,523,988 |
| orders | 59,408,526 |
| ad_clicks | 31,918,629 |
| reviews | 16,987,444 |
| users | 1,000,000 |
| menu_items | 418,975 |
| restaurants | 20,945 |

时间跨度 365 天（2025-11-26 ~ 2026-11-25，UTC）。

## 📚 文档

完整文档见 [docs/](docs/)，或本地起文档站：

```bash
pip install -r requirements.txt
mkdocs serve    # http://localhost:8000
```

## 📄 License

MIT · 教学项目 · 数据集 CC-BY-4.0
