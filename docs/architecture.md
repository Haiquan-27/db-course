# 餐饮广告人群包计算与导出系统 — 架构文档

> 版本: v1.0 | 基于设计规格: 2026-06-05-crowd-packet-system-design.md

---

## 1. 系统全景图

```
┌───────────────────────────────────────────────────────────────────────────────────┐
│  系统A: 餐饮点餐平台 (Business System)                                                 │
│  ┌──────────────┐      ┌──────────────────────┐      ┌─────────────────────┐       │
│  │  Vue 3 前端    │ ←──→ │  SpringBoot API       │ ←──→ │  MySQL + Redis       │       │
│  │  (点餐/下单)    │      │  (port 8080)          │      │  (业务存储 + 缓存)    │       │
│  └──────┬───────┘      └────────┬─────────────┘      └─────────────────────┘       │
│         │                       │                                                    │
│         │ [dine-tracker.js 埋点SDK]  │ [Logback 日志文件]                              │
│         │ 自动捕获用户行为            │ /var/log/db-course/track/events.log             │
│         ▼                       ▼                    (唯一跨系统连接)                    │
├───────────────────────────────────────────────────────────────────────────────────┤
│  系统B: 人群包广告平台 (Analytics & Ad System)                                         │
│                                                                                     │
│  ┌──────────────────────────────────────────────────────────────────────┐          │
│  │  Layer 1: 数据管道 (实时采集 → 缓冲 → 流式ETL → 存储)                   │          │
│  │  Flume(Spooldir) → Kafka(16分区) → Flink(精确一次) → HDFS(Parquet)     │          │
│  │       ↓              ↓               ↓               ↓                │          │
│  │   日志采集        削峰填谷        流式清洗        Hive外部表(ODS)        │          │
│  └──────────────────────────────────────────────────────────────────────┘          │
│                                      ↓                                               │
│  ┌──────────────────────────────────────────────────────────────────────┐          │
│  │  Layer 2: 批量计算 (DolphinScheduler 调度 11 个独立 Workflow)           │          │
│  │  YARN @ 10.100.1.114:8032  |  HDFS @ hdfs://10.100.1.114:9000        │          │
│  │                                                                      │          │
│  │     ┌──────────────────────────────────────────────────────────┐     │          │
│  │     │  DolphinScheduler 独立 Workflows (各自可单独触发/重跑)      │     │          │
│  │     │                                                          │     │          │
│  │     │  02:00  kafka-to-ods        (KafkaToOdsJob on YARN)      │     │          │
│  │     │  02:10  mysql-to-ods-dim    (维度表同步 MySQL→ODS)       │     │          │
│  │     │  02:30  tag-extraction      (TagExtractionJob on YARN)   │     │          │
│  │     │  03:00  ├─ crowd-compute    (CrowdComputeJob on YARN)    │     │          │
│  │     │         └─ neo4j-graph-build (GraphBuildJob, local)      │     │          │
│  │     │  04:00  als-rec             (ALSRecJob on YARN)          │     │          │
│  │     │                                                          │     │          │
│  │     │  手动触发: init-hive-tables | flink-streaming-etl |       │     │          │
│  │     │            data-generator                                │     │          │
│  │     └──────────────────────────────────────────────────────────┘     │          │
│  └──────────────────────────────────────────────────────────────────────┘          │
│                                      ↓                                               │
│  ┌──────────────────────────────────────────────────────────────────────┐          │
│  │  Layer 3: 存储层 (@Profile 切换 4 个接口 / 8 实现)                       │          │
│  │                                                                      │          │
│  │  ┌──────────────────┐  ┌───────────────────┐  ┌───────────────────┐  │          │
│  │  │ 人群包查询         │  │ 图关系人群扩展       │  │ 广告创意读取        │  │          │
│  │  ├──────────────────┤  ├───────────────────┤  ├───────────────────┤  │          │
│  │  │ HBase (主)       │  │ Neo4j (主)         │  │ MongoDB (主)      │  │          │
│  │  │ MySQL (对比)      │  │ MySQL递归CTE (对比)  │  │ MySQL JSON (对比)  │  │          │
│  │  └──────────────────┘  └───────────────────┘  └───────────────────┘  │          │
│  └──────────────────────────────────────────────────────────────────────┘          │
│                                      ↓                                               │
│  ┌──────────────────────────────────────────────────────────────────────┐          │
│  │  Layer 4: 查询API + 前端 (SpringBoot port 8081 + Vue 3 port 5174)     │          │
│  │  CrowdController → @Profile("hbase"|"mysql")                         │          │
│  │  GraphController → @Profile("neo4j"|"mysql-graph")                   │          │
│  │  AdController   → @Profile("mongo"|"mysql-json")                     │          │
│  │  BenchmarkController → 性能对比 API (教学专用)                         │          │
│  └──────────────────────────────────────────────────────────────────────┘          │
└───────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. 双系统架构

### 2.1 架构原则

本项目由**两个独立系统**组成，模拟工业界真实架构（如"美团点餐平台"与"美团广告推荐平台"的分离关系）：

| 维度 | 系统A: 点餐平台 | 系统B: 人群包广告平台 |
|------|----------------|---------------------|
| 职责 | 业务系统 — 餐厅浏览、下单 | 分析系统 — 人群计算、广告投放 |
| 运行 | 独立可运行，无需系统B | 依赖系统A的日志作为数据源 |
| 技术栈 | SpringBoot + MySQL + Redis + Vue3 | Flume+Kafka+Flink+HDFS@10.100.1.114+Hive+Spark@YARN+HBase+Neo4j+MongoDB+ALS |
| YARN | 无 | Serverless YARN @ 10.100.1.114:8032（NM/ vCores 数为示意值，以集群实际为准） |
| HDFS | 无 | hdfs://10.100.1.114:9000 (外部 LB) |
| 部署端口 | 8080 (API) + 5173 (前端) | 8081 (API) + 5174 (前端) |
| 数据隔离 | MySQL 业务表 | HDFS + Hive + HBase + Neo4j |
| 连接点 | 无直接调用，唯一的连接是**日志文件** |

### 2.2 数据解耦原理

```
系统A (点餐平台)                         系统B (人群包平台)
    │                                          │
    │  用户浏览餐厅 → 埋点SDK捕获                 │
    │      ↓                                    │
    │  POST /api/v1/track/event                  │
    │      ↓                                    │
    │  SpringBoot 响应 < 5ms                    │
    │  异步写 Logback 日志文件 ─────────────────→ │  Flume Spooldir 监控
    │                                          │      ↓
    │  点餐平台完全不感知                         │  Kafka → Flink → HDFS
    │  系统B的存在                               │      ↓
    │                                          │  Spark → HBase / Neo4j
    │                                          │      ↓
    │                                          │  API 查询人群包
```

---

## 3. 数据管道详解

### 3.1 流水线总览

```
SpringBoot        Flume           Kafka            Flink           HDFS/Hive
本地日志文件 ──→ Spooldir Source ──→ Kafka Sink ──→ 消息队列 ──→ Flink ETL ──→ Hive外部表
                            │                    │
                        File Channel        16 partitions
                       (崩溃不丢数据)        按小时分区键路由

                                          ↓
                                        Redis 实时计数器
                                        (HyperLogLog + Sorted Set)
```

### 3.2 各环节详解

| 环节 | 中间件 | 技术细节 | 解决的痛点 |
|------|--------|---------|-----------|
| 日志生成 | Logback | RollingFileAppender，按时间滚动 | 埋点事件写本地文件 |
| 日志采集 | Flume | Spooldir Source，File Channel，Kafka Sink | 日志文件分散，格式不统一 |
| 消息缓冲 | Kafka | 16 partitions，replication-factor=1，snappy压缩 | 高峰期5万QPS波峰，削峰填谷 |
| 流式ETL | Flink | 精确一次语义，60s checkpoint，Parquet Sink | 实时清洗解析，分区落地 |
| 数据仓库 | HDFS + Hive | Parquet列存，外部表映射，dt+hour分区 | 列存压缩，SQL查询入口 |
| 批量计算 | Spark | 读Hive外部表，内存计算，HBase BulkLoad | 标签提取、人群交并差 |

### 3.3 Lambda 架构

本系统采用 Lambda 架构（批流一体）：

```
实时层 (Speed Layer):
  SpringBoot → Redis (HyperLogLog + Sorted Set)
  用途: 实时在线设备数、事件计数、人群包缓存

批处理层 (Batch Layer):
  Flume → Kafka → Flink → HDFS/Hive → Spark → HBase/Neo4j
  用途: 精确的人群包计算、标签提取、图关系构建

服务层 (Serving Layer):
  SpringBoot API (@Profile 选择存储后端)
  用途: 人群包查询、图扩展、广告创意读取
```

---

## 4. ID 设计体系

### 4.1 双ID体系

```
device_id (匿名ID)                       user_id (登录ID)
┌─────────────────────────┐              ┌─────────────────────────┐
│ d_<timestamp><machine>   │              │ u_<timestamp><machine>   │
│ <seq>                    │              │ <seq>                    │
│ 例: d_A3F2B9C01D04       │              │ 例: u_B4E3A1D02C05       │
│ 生成: 前端SDK → 雪花算法    │              │ 生成: 服务端 → 雪花算法    │
│ 存储: Cookie/LocalStorage │              │ 存储: 数据库 t_user      │
└─────────────────────────┘              └─────────────────────────┘

ID-Mapping 表 (MySQL t_id_mapping):
  device_id  ←→  user_id  +  first_login_time
  (匿名用户登录后关联)
```

### 4.2 Crowd ID 设计

```
crowd_<category>_<YYYYMMDD>_<4位hex>
例: crowd_dinner_spicy_20260605_a3f2

分类: dinner/lunch/breakfast/latenight/spicy/sweet/family/business/...
```

### 4.3 Ad ID 设计

```
ad_<advertiser>_<campaign>_<seq>
例: ad_hdl_hotpot_promo_001
```

---

## 5. 存储层对比

### 5.1 三组对比实验

```
实验1: 人群包查询
  HBase ──────────────── vs ────────────── MySQL
  RowKey: crowd_id_rev + user_id           t_crowd_meta JOIN t_crowd_user
  宽表范围扫描                              分页 + JOIN
  预期: 快 100x+                            预期: 慢 (千万级数据)

实验2: 图关系人群扩展
  Neo4j ──────────────── vs ────────────── MySQL (递归CTE)
  MATCH (u)-[:CO_VISIT*1..N]-(similar)    WITH RECURSIVE ...
  原生图遍历                                关系型模拟图遍历
  预期: 毫秒级                               预期: 指数级下降

实验3: 广告创意读取
  MongoDB ────────────── vs ────────────── MySQL (JSON)
  db.ad_creatives.find({ad_id:...})        SELECT JSON_EXTRACT(...)
  嵌套文档一次读出                            JSON列解析
  预期: 微秒级                               预期: JSON解析开销大
```

### 5.2 @Profile 切换机制

crowd-api 共定义 **4 个服务接口、8 个 `@Profile` 实现**（6 个 profile：hbase / mysql / neo4j / mysql-graph / mongo / mysql-json）：

```java
// 接口定义 (4 个)
public interface CrowdQueryService { ... }
public interface GraphQueryService { ... }
public interface AdCreativeReadService { ... }
public interface RecQueryService { ... }

// CrowdQueryService 实现 (2)
@Service @Profile("hbase") public class CrowdQueryServiceHBaseImpl implements CrowdQueryService { ... }
@Service @Profile("mysql") public class CrowdQueryServiceMysqlImpl implements CrowdQueryService { ... }

// GraphQueryService 实现 (2)
@Service @Profile("neo4j")      public class GraphQueryServiceNeo4jImpl implements GraphQueryService { ... }
@Service @Profile("mysql-graph")public class GraphQueryServiceMysqlImpl implements GraphQueryService { ... }

// AdCreativeReadService 实现 (2)
@Service @Profile("mongo")      public class AdCreativeReadServiceMongoImpl implements AdCreativeReadService { ... }
@Service @Profile("mysql-json") public class AdCreativeReadServiceMysqlImpl implements AdCreativeReadService { ... }

// RecQueryService 实现 (2)
@Service @Profile("hbase") public class RecQueryServiceHBaseImpl implements RecQueryService { ... }
@Service @Profile("mysql") public class RecQueryServiceMysqlImpl implements RecQueryService { ... }

// 切换方式: 修改 application.yml
// spring.profiles.active: hbase   → 使用 HBase
// spring.profiles.active: mysql   → 使用 MySQL
```

### 5.3 存储后端对比总结

| 后端 | 数据模型 | 查询模式 | 优势场景 | 劣势场景 |
|------|---------|---------|---------|---------|
| HBase | 宽表 (列族) | RowKey范围Scan | 海量数据点查+范围查 | 复杂聚合、JOIN |
| MySQL | 关系表 (行) | 索引查找+JOIN | 事务、复杂查询 | 千万级以上分页慢 |
| Neo4j | 属性图 (节点+关系) | 图遍历 (BFS/DFS) | N度关系扩展 | 全表扫描 |
| MongoDB | 文档 (BSON) | 字段索引 | 嵌套文档、JSON结构 | 多文档JOIN |
| Redis | 键值 (多种数据结构) | Key直接访问 | 缓存、实时计数 | 数据量大、持久化弱 |

---

## 6. 中间件角色总结

| 中间件 | 角色 | 数据规模 | 核心配置 | 教学要点 |
|--------|------|---------|---------|---------|
| MySQL | 业务存储 + 对比基线 | 5000万用户, 10万餐厅 | InnoDB, 索引优化 | 关系范式, 事务ACID |
| Redis | 缓存 + 实时计数 | 7天热数据 | HyperLogLog, SortedSet | 数据结构, 过期策略 |
| Flume | 日志采集 | ~5万QPS峰值 | Spooldir, FileChannel | Source-Channel-Sink |
| Kafka | 消息缓冲 | 16分区, ~5万QPS | 按小时分区键路由 | 削峰填谷, 消费者组 |
| Flink | 流式ETL | 精确一次语义 | 60s checkpoint, Parquet | 状态管理, 微批写入 |
| HDFS | 分布式存储 @ 10.100.1.114:9000 | ~30亿事件(Parquet) | 副本3, 块128MB | 分布式文件系统 |
| Hive | 数据仓库 | ODS/DWD/DWS/ADS四层 | 外部表, ORC/Parquet | 表分区, SQL-on-Hadoop |
| Spark | 批量计算 | ~5000万用户标签 | 内存计算, BulkLoad | RDD/DF, Shuffle优化 |
| HBase | 人群包主存储 | 15种人群包, 千万级 | RowKey设计, 预分区 | 宽表, 范围Scan |
| Neo4j | 图关系主存储 | 用户+餐厅+关系图 | Bolt协议, Cypher | 图遍历, N度扩展 |
| MongoDB | 广告创意主存储 | 5000广告创意 | 嵌套文档, 副本集 | 文档模型, JSON查询 |
| DolphinScheduler | 批处理调度 | 11 个独立 Workflow | 定时触发, 独立重跑 | 工作流编排, 失败重试 |
| YARN (Serverless) | 资源调度 | NM/vCores/容量为示意值，以集群实际为准 | FairScheduler @ 10.100.1.114:8032 | 弹性 YARN 容器, K8s Pod |

> **DNS 后缀提示**：本集群 Service FQDN 使用 `svc.sspu.local` 后缀（**非** Kubernetes 默认的 `cluster.local`）。写 Spark / Flink 代码时连服务必须用 FQDN（如 `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000`），否则 DNS 解析失败。

---

## 7. 部署架构

### 7.1 K8s 单 Namespace 架构

```
                              INTERNET
                                  │
                                  ▼
               ┌──────────────────────────────────────┐
               │  Layer 1: Ingress Controller          │
               │  (nginx-ingress, DaemonSet × 2)       │
               │  SSL | WAF | 限速 | host-based routing │
               └──────────────┬───────────────────────┘
                              │
               ┌──────────────┴───────────────────────┐
               │  Layer 2: 策略 Nginx (Deployment × 2) │
               │  精细化路由 + 上游负载均衡              │
               └──┬──────────┬──────────┬────────────┘
                  │          │          │
     ┌────────────┼──────────┼──────────┼────────────┐
     │            ▼          ▼          ▼            │
     │   ┌─────────────┐ ┌─────────┐ ┌────────────┐ │
     │   │ 点餐平台      │ │ 人群包   │ │ 大数据管道   │ │
     │   │ dining-api   │ │ crowd   │ │ Flume,     │ │
     │   │ dining-front │ │ -api    │ │ Kafka,     │ │
     │   │ MySQL, Redis │ │ -front  │ │ Flink,     │ │
     │   │              │ │ HBase,  │ │ HDFS, Hive │ │
     │   │              │ │ Neo4j,  │ │ Dolphin    │ │
     │   │              │ │ MongoDB │ │ Scheduler  │ │
     │   └─────────────┘ └─────────┘ └────────────┘ │
     │              Namespace: bigdata-infra-mxk       │
     └────────────────────────────────────────────────┘
```

### 7.2 域名体系

> 下表为**规划/示意域名，以实际 Ingress 为准**；DolphinScheduler 生产访问地址为 `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`。

| 域名 | 目标服务 | 说明 |
|------|---------|------|
| `dine.cdp.bbt.sspu.edu.cn` | dining-frontend:5173 | 点餐平台前端 |
| `api.dine.cdp.bbt.sspu.edu.cn` | dining-api:8080 | 点餐平台 API |
| `ad.cdp.bbt.sspu.edu.cn` | crowd-frontend:5174 | 广告主后台 |
| `dashboard.cdp.bbt.sspu.edu.cn` | crowd-frontend:5174 | 实时数据看板 |
| `api.ad.cdp.bbt.sspu.edu.cn` | crowd-api:8081 | 人群包查询 API |
| `track.cdp.bbt.sspu.edu.cn` | dining-api:8080 | 埋点事件上报入口 |
| `scheduler.cdp.bbt.sspu.edu.cn` | dolphinscheduler:12345 | DolphinScheduler UI（示意端口，实际以 Ingress 为准） |

### 7.3 两层 Nginx 职能划分

| 功能 | Layer 1: Ingress Controller | Layer 2: 策略 Nginx |
|------|---------------------------|-------------------|
| SSL 卸载 | 通配符证书 + cert-manager | 不处理 |
| 全局限速 | `limit-rps: 100` | 不处理 |
| WAF | ModSecurity + OWASP CRS | 不处理 |
| 域名路由 | 按 `host` 分发 | 按 `server_name` 匹配 |
| 精细化路由 | 不处理 | 按 `location` 分发到 Service |
| 缓存策略 | 不处理 | `Cache-Control` 头 |
| 上游负载均衡 | 不处理 | K8s Service (kube-proxy) |

---

## 8. 数据规模

| 实体 | 数量 | 说明 |
|------|------|------|
| 注册用户 | 5000万 | 基于种子姓名+人口统计生成 |
| 设备 | 8000万 | 多设备/匿名设备 > 注册用户 |
| 城市 | 338个 | 所有地级市 |
| 餐厅 | 10万 | ~20道菜/店, 500品牌+独立餐厅 |
| 菜品 | 200万 | 基于菜系种子库 |
| 广告主 | 500 | 实际餐饮品牌 |
| 广告创意 | 5000 | MongoDB, 含多尺寸图片 |
| 每日埋点事件 | ~1亿 | 基于行为模型生成 |
| 30天埋点总量 | ~30亿 | 充分体现大数据场景 |
