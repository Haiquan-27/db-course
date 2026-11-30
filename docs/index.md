# 用户行为分析平台

一个教学用的大数据实验平台：把一份 **365 天、16.9 亿条事件**的公开点餐行为数据集，
从采集一路算到分析看板，走完整套真实工业链路。

数据来源是 Kaggle 上的 [`jacksonxiu/dining-user-behavior`](https://www.kaggle.com/datasets/jacksonxiu/dining-user-behavior)
（CC-BY-4.0）—— **数据是下载来的，不是造出来的**。你要做的是把这条链路搭起来、
跑通、并把每一层的指标算对。

## 链路长什么样

```
                  ┌── 批腿（权威副本，T+1）──────────────────────────┐
数据集（只读 PVC） │  /data/parquet  ──Spark──>  ods.*（ORC，按 dt 分区）│
                  └──────────────────────────────────────────────────┘
                          │
                  ┌── 实时腿（当天增量）─────────────────────────────┐
                  │  回放器 → 日志 → Flume → Kafka → Flink + HBase    │
                  │                                  id-mapping 富化  │
                  │            → ods.track_stream / MySQL 实时表 / Redis│
                  └──────────────────────────────────────────────────┘
                          │
                          ▼
        dwd.*（两腿按 event_id 去重合并）→ dws.*（用户/餐厅粒度汇总）
                          │
                          ▼
        ads.*（九张分析结果表）──> MySQL db_course_analytics（+Redis 缓存）
                          │
                          ▼
        7 个分析页面（毫秒级）    ＋    单用户点查（Spark SQL 现算，秒级）
```

## 这个平台最值得看的一处对比

| | 与单个用户无关的统计 | 与单个用户相关的查询 |
|---|---|---|
| 例子 | 今天有多少人下单、漏斗每一步流失多少、上周的大 R 用户是谁 | 看某一个用户的所有信息 |
| 怎么算 | Spark 批处理**提前聚合**到 MySQL（前面还有 Redis 缓存） | Spark SQL 对 Hive 里的 `dws`/`dwd` **现算** |
| 速度 | **毫秒级** | **秒级**（慢两三个数量级） |

同一套数据，两种口径。前端把两条路径并排放在留存分析页上，快慢差异是**故意的**。

## 五大分析能力

| 分析 | 回答什么问题 |
|---|---|
| 事件分析 | 针对事件做统计，例如"今天登录的用户有多少、今天购买的用户有多少" —— 12 类事件，`login` / `order` 由 DWD 派生 |
| 漏斗分析 | 用户在 注册 → 登录 → 浏览 → 下单 → 支付 每一步流失多少 |
| 分布分析 | 按分析主体的事件完成次数/天数/事件属性聚合分区间，例如"上个月不同登录天数区间的用户占比" |
| 排行榜 | 指标值对维度排名，含名次与名次变化，例如"上周的大 R 用户都是谁" |
| 留存分析 | 队列留存曲线 + **单用户点查**（慢路径，见上表） |

## 8 个实验

按数据流的顺序排，每个实验对应一层：

| # | 实验 | 内容 |
|---|------|------|
| 1 | [全貌与数据集](tutorial/01-overview.md) | 链路全景、数据在哪、作业怎么跑 |
| 2 | [数据回放与采集](tutorial/02-data-source.md) | 回放器 → Flume → Kafka `track-raw` |
| 3 | [Flink 实时消费与 id-mapping](tutorial/03-flink-consumer.md) | 消费 + HBase 富化 + 三个 sink |
| 4 | [ODS 装载](tutorial/04-spark-ods.md) | 小文件重写、dt 分区、与 manifest 对账 |
| 5 | [DWD 明细层](tutorial/05-spark-dwd.md) | 两腿去重合并、维表衍生列、漏斗步 |
| 6 | [DWS 汇总层](tutorial/06-spark-dws.md) | 用户日汇总、画像、留存矩阵 |
| 7 | [ADS 与五类分析指标](tutorial/07-spark-ads.md) | 九张结果表的指标口径 |
| 8 | [点查与查询服务](tutorial/08-query-service.md) | Spark Thrift Server、快慢路径对比、SQL 护栏 |

## 参考

- [数据流全景（架构）](architecture/data-flow.md)：技术栈、分层、部署拓扑、存储基座
- [数据集说明](dataset/README.md)：数据字典与列映射
- [中间件连接串](deployment/connection-strings.md)：集群内地址与服务名
- [自行部署与打包（进阶·可选）](deployment/handbook.md)
- [教学指南（入门必读）](TEACHING_GUIDE.md)

---

MIT · 教学项目 · 数据集：365 天 / 100 万用户 / 16.9 亿条事件
