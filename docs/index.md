# 餐饮广告人群包计算与导出系统

一个模拟"点餐平台 + 广告人群包平台"的教学大数据平台，类似美团点餐与美团广告的双系统结构。

环境由教师预部署，集群共享；HDFS/HBase/MySQL crowd/Hive 等按学号命名隔离，Kafka/MongoDB/Neo4j 为共享资源。你只做两件事：填大数据 pipeline 代码，看不同数据库在同一业务下的性能差异。

```
点餐平台 → 埋点 → Kafka → Flink(实时) → Spark(批处理 ODS→DWD→DWS→ADS)
                                              ↓
                                    HBase / MySQL / Neo4j / MongoDB
                                              ↓
                                        crowd-api（广告后台）
```

## 你做什么

1. **写管道**：按每个实验的 I/O spec（输入表 schema / 输出表 schema），从零写该阶段的 Spark / Flink job，写完对照仓库里的参考实现。
2. **跑作业**：在 DolphinScheduler 运行对应 workflow。jar 由 CI 打包上传，不用自己打包。
3. **看对比**：切换数据库后端（HBase / MySQL / Neo4j / MongoDB …），看同一查询在不同存储上的延迟差异。

## 8 个实验

按管道顺序排：

| # | 实验 | 内容 |
|---|------|------|
| 1 | [上手与环境](tutorial/01-overview.md) | 管道全貌、数据位置、DolphinScheduler 跑作业 |
| 2 | [数据生成与埋点](tutorial/02-data-source.md) | 行为 → 埋点 → Kafka；TrackEvent 21 字段 |
| 3 | [Flink 消费程序](tutorial/03-flink-consumer.md) | Kafka → ODS；流式 ETL 与 exactly-once |
| 4 | [Spark ODS 落地](tutorial/04-spark-ods.md) | Kafka/MySQL → Hive ODS（批落地 + 维表） |
| 5 | [Spark DWD 明细层](tutorial/05-spark-dwd.md) | ODS → DWD；去重 / 校验 / 类型规范 |
| 6 | [Spark DWS 标签层](tutorial/06-spark-dws.md) | DWD → 标签宽表；RFM / 漏斗 / 生命周期 |
| 7 | [Spark ADS 人群包](tutorial/07-spark-ads.md) | DWS → 人群包（38 种）；HBase vs MySQL |
| 8 | [图扩展与推荐（进阶）](tutorial/08-graph-rec.md) | Neo4j N度 vs MySQL 递归 CTE；ALS 推荐 |

## 参考

- [数据流全景（架构）](architecture/data-flow.md)：技术栈 / 部署拓扑 / 后端切换机制 / 多后端延迟对比
- [定向广告投放与存储策略对比](architecture/targeted-ad.md)：polyglot(HBase+Neo4j+Mongo) vs mysql-only 全链路投放 + 计费 + 压测
- [后端切换（前端入口）](architecture/frontend-backend-switch.md)：四个 UI 入口各管什么、怎么用
- [中间件连接串](deployment/connection-strings.md)：公用 FQDN / 单实例 crowd-api / 三维后端选择
- [自行部署与打包（进阶 · 可选）](deployment/handbook.md)

---

MIT · 教学项目 · 数据规模约 5000 万用户、每日约 1 亿埋点事件
