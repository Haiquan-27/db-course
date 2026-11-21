# 实验 1 · 系统全貌与环境上手

这个实验不写代码，只做两件事：跑一个 workflow，然后打开广告后台看自己的数据。

---

## 系统在做什么

一个模拟的点餐平台（系统 A），用户浏览餐厅、下单，产生行为埋点。这些埋点经过 Kafka → Flink → Spark 大数据管道，算出"人群包"（哪些用户属于哪个群体），最终写入多种数据库。另一个广告平台（系统 B）读这些人群包做投放。

这套系统的教学目标只有一个：**让你亲手对比 HBase、MySQL、Neo4j、MongoDB 等存储在真实业务场景下的性能差异**。

```
点餐平台 → 埋点 → Kafka → Flink(实时) → Spark(批处理 ODS→DWD→DWS→ADS)
                                              ↓
                                    HBase / MySQL / Neo4j / MongoDB
                                              ↓
                                        crowd-api（广告后台）
```

管道每一层的 job 对应仓库里的代码（参考答案，后续实验你要自己写）：

| 层 | job | 做什么 |
|----|-----|--------|
| Flink 实时 | `TrackEventEtlJob` | Kafka → HDFS 文本 |
| Spark ODS | `KafkaToOdsJob`（补数） | Kafka → Hive ODS Parquet |
| Spark DWD | `DwdJob` | ODS → DWD（去重、清洗） |
| Spark DWS | `TagExtractionJob` | DWD → DWS（用户标签宽表） |
| Spark ADS | `CrowdComputeJob` | DWS → 人群包 → HBase + MySQL |

---

## 你的数据在哪

环境已由教师预部署，所有中间件共享；HDFS/HBase/MySQL crowd/Hive 按你的学号命名隔离，Kafka/MongoDB/Neo4j 为共享资源。把 `<id>` 换成你的学号：

| 存储 | 你的资源 |
|------|---------|
| MySQL | `db_course_dining`（**共享**，所有人读同一份业务数据） / `db_course_crowd_<id>`（你的计算结果） |
| HBase | namespace `default`：`<id>_packet` / `<id>_tag` / `<id>_als_rec` |
| HDFS | `/db-course/<id>/` |
| Hive | `<id>_ods` / `<id>_dwd` / `<id>_dws` / `<id>_ads` |
| Kafka | topic **共享**（`track-raw` / `track-clean`），用消费组 `flink-track-etl-<id>` 隔离 |
| DolphinScheduler | 项目 `db-course-<id>` |

> 注意：当前 `init-hive-tables` 工作流只创建 ODS/DWS/ADS，**没有创建 `<id>_dwd`**；跑实验 5 前需要按 `config/hive-ddl.sql` 手工建 DWD 库表（见实验 5 的“已知差异”）。另外 onboarding 脚本还会创建一套 `db_course_dining_<id>` / `track-raw-<id>` / `crowd:<id>_*` 资源，但实际作业不读它们，以本表为准。

你不需要部署任何东西，jar 由 CI 打包上传。

---

## 动手：跑一个 workflow

1. 打开 DolphinScheduler：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，用学生账号 `student-<id>` 登录。
2. 左上角切到项目 `db-course-<id>`。
3. 工作流定义页找到 `crowd-compute`，点运行。
4. 等 2~5 分钟，状态变成功。
5. 这个 job 会从 Hive `<id>_dws` 读数据，算出人群包，写到 MySQL `t_crowd_meta` 和 HBase `<id>_packet`。

---

## 动手：看数据、切后端

1. 打开广告后台：`http://test3.bbt.sspu.edu.cn`
2. 顶栏「我的ID」填你的学号，回车。
3. 进「广告管理」或「数据看板」，看到的人群包就是你的数据。
4. 顶栏右上角有个后端切换器（默认显示 `HBase ⚡`），点一下，换成 `MySQL`，刷新页面。
5. 看延迟数字变了——同一个查询，换一个数据库后端，延迟差了一个量级。后续实验就是在不同场景下反复做这件事。

---

## 思考

- crowd-compute 为什么同时写 MySQL 和 HBase，不选一个？
- 你和同学的数据是怎么隔开的？另一位同学的库会污染你的吗？
- 如果你要查一个用户在不在某个人群里，HBase 怎么查？MySQL 怎么查？

---

下一步：[实验 2 · 数据生成与埋点](02-data-source.md)，从管道的数据源头开始写代码。
