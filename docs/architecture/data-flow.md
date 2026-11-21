# 数据流（原生 VM 单实例）

本系统由两个独立应用与一条大数据 pipeline 组成，全部部署在 3 台 VM 上。

```
用户点餐行为                     广告投放/实时看板
     │                                  ▲
     ▼                                  │
dining-api (:8080) ── events.log ──► Flume ──► Kafka (n2:9092)
     │                                        │
     │ MySQL db_course_dining                 ▼
     │                                   Flink ETL (常驻)
     │                                        │
     │                                        ▼
     │                              HDFS /user/hive/warehouse
     │                                        │
     │                                        ▼
     │                          Spark: ODS → DWD → 用户标签 → 人群包
     │                                        │
     │                                        ├──► HBase  crowd:crowd_packet
     │                                        ├──► Neo4j  图构建 / 图扩展
     │                                        └──► ALS 推荐结果
     │                                                    │
     └──────────────── HTTP ──────────────────────────────┘
                    crowd-api (:8081)
                    ├── HBase 人群/推荐查询
                    ├── Neo4j 图扩展
                    └── MongoDB 广告创意 / 计费
```

## 分层说明

| 层 | 组件 | 职责 |
|----|------|------|
| 业务 | dining-api + MySQL + Redis | 点餐、搜索、下单；埋点写 `events.log`；Redis 实时计数 |
| 采集 | Flume | TAILDIR 跟踪 `events.log`，File Channel → Kafka |
| 缓冲 | Kafka | `track-raw` topic，单副本，2 分区 |
| 流处理 | Flink | Kafka → 清洗 → HDFS（JSON）+ Redis 计数 + MySQL 热力图 |
| 离线 | Hive + Spark | ODS/DWD/标签/人群/ALS；Hive Metastore 在 N1 |
| 服务 | HBase / Neo4j / MongoDB | 人群包与推荐、关系图、广告创意与计费 |
| 应用 | crowd-api | 统一查询服务，供广告前端与 dining-api 调用 |

## 关键设计

- **单实例**：没有学生 ID、没有按租户拼库表名、没有存储后端切换；所有数据写入固定库表。
- **固定 HBase 表**：作业与 API 都使用 `crowd:crowd_packet`。
- **串行调度**：`scripts/run-all.sh` 按依赖顺序执行 15 个脚本；无 DolphinScheduler。
- **同时常驻**：所有服务在 3 台 VM 上同时运行，内存按 6 GiB 规划，不做分时启停。
- **寻址**：集群内部 `n1/n2/n3`；本地访问 `192.168.122.*`；HDFS authority `hdfs://n1:9000`。

各作业的具体参数见 [`../deployment/connection-strings.md`](../deployment/connection-strings.md) 与 `scripts/jobs/*.sh`。
