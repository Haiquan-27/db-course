# 🍜 餐饮广告人群包计算与导出系统

> 教学导向的大数据实验平台，模拟"点餐平台 + 广告人群包平台"双系统解耦（类比美团点餐与美团广告）。
>
> **你的环境已由教师预部署好——不用搭集群、不用打包。** 你只做两件事：按输入/输出要求**填大数据 pipeline 代码**，并**观察不同数据库在各自擅长 / 不擅长场景下的性能差异**。

## 一张图看懂

```mermaid
flowchart LR
  DG["数据生成器<br/>模拟用户行为"] --> DINING["点餐平台 dining-api<br/>MySQL · Redis"]
  DINING -. "events.log" .-> FLUME["Flume"] --> KAFKA["Kafka<br/>track-raw-⟨id⟩"]
  KAFKA --> FLINK["Flink 实时 ETL"] --> HDFS["HDFS · Hive ODS"]
  KAFKA --> SPARK["Spark 批处理"]
  SPARK --> HBASE["HBase 人群包"] & NEO["Neo4j 图"] & ADS["Hive ADS"]
  HBASE & NEO & ADS --> CROWD["crowd-api<br/>6 后端可切换"]
  CROWD --> FE["crowd-frontend<br/>对比 DB 性能"]
```

> 完整数据流、技术栈、部署拓扑、后端切换（@StorageBackend）机制见 [数据流全景（架构）](architecture/data-flow.md)。

## 你要做什么

1. **填 pipeline 代码** —— 在 Spark / Flink 作业里按 I/O 要求补全核心算子（每个实验给出骨架和 `// TODO: 你来填`）。
2. **运行** —— 在 DolphinScheduler（`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`）运行对应 workflow。**jar 已由 CI 流水线自动打包并上传**，你不用打包、不用部署。
3. **观察对比** —— 切换数据库后端（HBase / MySQL / Neo4j / Mongo …），看同一业务在不同存储上的延迟与表达力。**这是本课程的核心目标。**

## 6 个实验（按顺序做）

| # | 实验 | 你将学到 |
|---|------|---------|
| 1 | [系统全貌与环境上手](tutorial/01-overview.md) | 系统在做什么、你的数据在哪、如何用 DolphinScheduler 跑作业 |
| 2 | [数据生成与埋点采集](tutorial/02-data-and-tracking.md) | 行为 → 埋点 → Kafka；数据形态与真实性 |
| 3 | [实时管道（Flink）](tutorial/03-flink-pipeline.md) | Kafka → HDFS/Hive；流式 ETL 与 exactly-once |
| 4 | [批处理管道（Spark）](tutorial/04-spark-pipeline.md) | ODS → 人群包/标签；38 种人群类型 |
| 5 | [存储后端性能对比 ⭐](tutorial/05-backend-compare.md) | **核心**：同一业务在 HBase / MySQL / Neo4j / Mongo 的性能差异 |
| 6 | [图扩展与推荐（进阶）](tutorial/06-graph-and-rec.md) | Neo4j vs MySQL 递归 CTE；ALS 推荐两后端 |

## 参考

- [数据流全景（架构）](architecture/data-flow.md) —— 技术栈 / 部署拓扑 / 后端切换（@StorageBackend） / 多后端延迟对比
- [中间件连接串](deployment/connection-strings.md) —— 公用 FQDN / 单实例 crowd-api / 三维后端选择（X-Crowd-Backend 等）
- [自行部署与打包（进阶 · 可选）](deployment/handbook.md) —— 有余力的同学自己玩

---

📄 MIT · 教学项目 · 数据规模约 5000 万用户、每日 ~1 亿埋点事件
