# 🍜 餐饮广告人群包计算与导出系统

> 教学导向的大数据实验平台，模拟"点餐平台 + 广告人群包平台"双系统解耦（类比美团点餐与美团广告）。
>
> **你的环境已由教师预部署好——不用搭集群、不用打包。** 你只做两件事：按输入/输出要求**填大数据 pipeline 代码**，并**观察不同数据库在各自擅长 / 不擅长场景下的性能差异**。

## 一张图看懂

```mermaid
flowchart LR
  DG["数据生成器<br/>模拟用户行为"] --> DINING["点餐平台 dining-api<br/>MySQL · Redis"]
  DINING -. "events.log" .-> FLUME["Flume"] --> KAFKA["Kafka<br/>track-raw-⟨id⟩"]
  KAFKA ==>|正常实时路径| FLINK["Flink 实时 ETL<br/>StreamingFileSink"] --> ODS["Hive ODS<br/>track_event"]
  KAFKA -.->|补数 backfill<br/>仅重跑/回填时| SPARK_ODS["Spark kafka-to-ods<br/>（补数用）"] --> ODS
  ODS --> SPARK["Spark 批处理<br/>DWD → DWS → ADS"]
  SPARK --> HBASE["HBase 人群包"] & NEO["Neo4j 图"] & ADS["Hive ADS"]
  HBASE & NEO & ADS --> CROWD["crowd-api<br/>6 后端可切换"]
  CROWD --> FE["crowd-frontend<br/>对比 DB 性能"]
```

> 完整数据流、技术栈、部署拓扑、后端切换（@StorageBackend）机制见 [数据流全景（架构）](architecture/data-flow.md)。

## 你要做什么

1. **构建管道** —— 按每个实验给的 I/O spec（输入表 schema / 输出表 schema），在自己的 fork 里**从零写**该阶段的 Spark / Flink job（仓库里的真实 job 是参考答案，写完对照）。
2. **运行** —— 在 DolphinScheduler（`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`）运行对应 workflow。**jar 已由 CI 流水线自动打包并上传**，你不用打包、不用部署。
3. **观察对比** —— 切换数据库后端（HBase / MySQL / Neo4j / Mongo …），看同一业务在不同存储上的延迟与表达力（贯穿各实验的观察点）。

## 8 个实验（按管道顺序）

| # | 实验 | 你将构建 / 学到 |
|---|------|---------|
| 1 | [上手与环境](tutorial/01-overview.md) | 管道全貌、你的数据在哪、如何用 DolphinScheduler 跑作业 |
| 2 | [数据生成与埋点](tutorial/02-data-source.md) | 行为 → 埋点 → Kafka；TrackEvent 21 字段（数据源头） |
| 3 | [Flink 消费程序](tutorial/03-flink-consumer.md) | Kafka → ODS；流式 ETL 与 exactly-once |
| 4 | [Spark ODS 落地](tutorial/04-spark-ods.md) | Kafka/MySQL → Hive ODS（批落地 + 维表） |
| 5 | [Spark DWD 明细层](tutorial/05-spark-dwd.md) | ODS → DWD；去重 / 校验 / 类型规范 |
| 6 | [Spark DWS 标签层](tutorial/06-spark-dws.md) | DWD → 标签宽表；RFM / 漏斗 / 生命周期 |
| 7 | [Spark ADS 人群包](tutorial/07-spark-ads.md) | DWS → 人群包（38 种）；HBase vs MySQL |
| 8 | [图扩展与推荐（进阶）](tutorial/08-graph-rec.md) | Neo4j N度 vs MySQL 递归 CTE；ALS 推荐 |

## 参考

- [数据流全景（架构）](architecture/data-flow.md) —— 技术栈 / 部署拓扑 / 后端切换（@StorageBackend） / 多后端延迟对比
- [定向广告投放与存储策略对比](architecture/targeted-ad.md) —— polyglot(HBase+Neo4j+Mongo) vs mysql-only 全链路投放 + 计费 + 压测对比
- [中间件连接串](deployment/connection-strings.md) —— 公用 FQDN / 单实例 crowd-api / 三维后端选择（X-Crowd-Backend 等）
- [自行部署与打包（进阶 · 可选）](deployment/handbook.md) —— 有余力的同学自己玩

---

📄 MIT · 教学项目 · 数据规模约 5000 万用户、每日 ~1 亿埋点事件
