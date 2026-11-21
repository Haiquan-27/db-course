# 实验 1 · 系统全貌与环境上手

这个实验不写代码，只做两件事：跑一个 作业脚本，然后打开广告后台看自己的数据。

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

## 数据在哪里

所有服务固定部署在 3 台 VM 上（N1/N2/N3），单实例、无学号隔离。

| 存储 | 位置 |
|------|------|
| MySQL | `db_course_dining`（业务数据）、`db_course_crowd`（计算结果）、`hive_metastore`（元数据） |
| HBase | namespace `crowd`：`crowd:crowd_packet` / `crowd:user_tag` / `crowd:als_rec` |
| HDFS | `/user/hive/warehouse`（Hive 表）、`/db-course/jars`（作业 JAR） |
| Hive | `ods` / `dwd` / `dws` / `ads` |
| Kafka | `track-raw` / `track-clean`（2 分区，固定消费组 `flink-track-etl`） |
| 作业脚本 | N1 上的 `~/db-course/scripts/jobs/` |

> `init-hive-tables` 作业创建 ODS/DWS/ADS；DWD 库表按 `config/hive-ddl.sql` 创建（见实验 5）。

你不需要在 VM 上部署任何东西：本地改完代码后运行 `bash deploy/native/sync.sh`，再在 N1 上运行 `bash ~/db-course/deploy/native/build.sh`。

---

## 动手：跑一个作业脚本

1. 在 N1 上运行：`bash ~/db-course/scripts/jobs/crowd-compute-crowd_compute.sh`
2. 或者运行全链路：`bash ~/db-course/scripts/run-all.sh`
3. 等 2~5 分钟，作业完成。
4. 该作业从 Hive `dws` 读数据，算出人群包，写到 MySQL `t_crowd_meta` 和 HBase `crowd:crowd_packet`。

---

## 动手：看数据

1. 打开广告后台：`http://192.168.122.31:8083`
2. 进「广告管理」或「数据看板」，看到的人群包就是 pipeline 产出的固定数据。
3. 本版本固定使用 HBase + Neo4j + MongoDB，没有后端切换器。

## 思考

- crowd-compute 为什么同时写 MySQL 和 HBase，不选一个？
- 你和同学的数据是怎么隔开的？另一位同学的库会污染你的吗？
- 如果你要查一个用户在不在某个人群里，HBase 怎么查？MySQL 怎么查？

---

下一步：[实验 2 · 数据生成与埋点](02-data-source.md)，从管道的数据源头开始写代码。
