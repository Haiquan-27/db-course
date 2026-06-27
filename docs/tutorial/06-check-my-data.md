# 教程 6: 查看我的数据

> 目标：**一条命令看全自己在各存储中的数据量**——提交 spark/flink 作业后，直观确认数据已落库。

---

## 0. 为什么需要这个

大数据实验的核心体验是"提交作业 → 数据落库 → 看到结果"。但当前系统的数据量信息散落在 5 个 DolphinScheduler 日志页和 6 种存储的命令里，没有"一眼看完"的入口。

本教程提供两种方式查看数据量：

1. **零代码聚合脚本**（`scripts/student-data-volume.sh`）—— 一条命令查全所有存储
2. **前端"我的数据"看板**（`/dashboard/my-data`）—— 可视化展示数据量与趋势

---

## 1. 零代码聚合脚本

### 1.1 使用方法

```bash
# 基本用法：查全所有存储的数据量
./scripts/student-data-volume.sh <你的ID>

# 指定日期（用于 Redis key 中的 dt 部分，默认今天）
./scripts/student-data-volume.sh t01 20260626

# 只查某一个存储
./scripts/student-data-volume.sh t01 --store mysql
./scripts/student-data-volume.sh t01 --store hbase
./scripts/student-data-volume.sh t01 --store hive
./scripts/student-data-volume.sh t01 --store hdfs
./scripts/student-data-volume.sh t01 --store kafka
./scripts/student-data-volume.sh t01 --store redis
./scripts/student-data-volume.sh t01 --store mongo
./scripts/student-data-volume.sh t01 --store neo4j
```

### 1.2 输出示例

```
=== 学生数据量报告: t01 (2026-06-26) ===

[MySQL]
  db_course_dining_t01.t_user           523,847 行
  db_course_dining_t01.t_order          2,156,431 行
  db_course_crowd_t01.t_crowd_meta        38 行
  db_course_crowd_t01.t_job_run_stats      5 行

[HBase]
  crowd:t01_tag                         52,341 行
  crowd:t01_packet                    1,256,789 行

[Hive]
  t01_ods.ods_track_event              8,432,156 行
  t01_dws.dws_user_tag                   523,847 行
  t01_ads.ads_crowd_packet                38,421 行

[HDFS]
  /db-course/t01/                       12.4 GB

[Kafka]
  track-raw-t01                         2,156,432 消息 (offset lag: 0)

[Redis]
  track:counter:total:t01:20260626      2,156,432

[MongoDB]
  db_t01.ad_creatives                     128 文档

[Neo4j]   (单一全局 :User 标签, 无 student_id 属性; 此处为全局总数)
  :User 节点                              523,847
  CO_VISIT 边                           1,892,456
  CO_TASTE 边                             432,891
```

### 1.3 脚本工作原理

脚本在公用 ns 的 Pod 内用 `kubectl exec` 跑各存储的查询命令，按 `<id>` 拼接库名/表名/topic/key：

| 存储 | 查询方式 | 隔离键 |
|------|---------|--------|
| MySQL | `SELECT COUNT(*) FROM db_course_dining_<id>.t_user` 等 | 库名 `db_course_dining_<id>` / `db_course_crowd_<id>` |
| HBase | `count 'crowd:<id>_tag'` / `count 'crowd:<id>_packet'`（取近似值，限 1000 行采样） | 表名 `crowd:<id>_tag/packet` |
| Hive | `SELECT COUNT(*) FROM <id>_ods.ods_track_event` | 库名 `<id>_ods/dws/ads` |
| HDFS | `hdfs dfs -du -sh /db-course/<id>/` | 目录 `/db-course/<id>/` |
| Kafka | `kafka-run-class kafka.tools.GetOffsetShell --topic track-raw-<id>` | topic `track-raw-<id>` |
| Redis | `GET track:counter:total:<id>:<dt>` | key 前缀 `track:counter:total:<id>:` |
| MongoDB | `db_<id>.<collection>.countDocuments()` | db `db_<id>` |
| Neo4j | `MATCH (n:User) RETURN count(n.user_id)` | 无 `student_id` 属性; Neo4j 为共用实例, 隔离靠命名约定 (MySQL/HBase/Kafka/HDFS), 非 Neo4j 属性 |

!!! tip "HBase count 注意"
    `count 'crowd:<id>_packet'` 在大表上很慢（全表扫描）。脚本默认用 `{LIMIT => 1000}` 做近似采样。如需精确行数，看 `t_crowd_meta.user_count`（CrowdComputeJob 跑完后写入）。

---

## 2. 前端"我的数据"看板

### 2.1 使用方法

1. 打开 crowd-frontend（`https://crowd.cdp.bbt.sspu.edu.cn`）
2. 顶部输入 **我的 ID**（如 `t01`）
3. 左侧菜单进入 **我的数据** 页面（`/dashboard/my-data`）

### 2.2 看板内容

**数据量总览**：各存储当前数据量卡片（MySQL 行数、HBase 行数、Hive 行数、HDFS 大小、Kafka 消息数、Redis 计数、MongoDB 文档数、Neo4j 节点数）

**趋势图**：`t_job_run_stats` 表的作业运行趋势（每次 Spark Job 跑完的 input_rows / output_rows / run_ts）

**按存储分类**：MySQL / HBase / Hive / HDFS / Kafka / Redis / MongoDB / Neo4j 各自的详细数据

### 2.3 工作原理

```
① 前端"我的 ID"输入框 → localStorage 持久化
② axios 拦截器给每个请求加 header: X-Student-Id: <id>
③ my-data-api 后端校验 ID 格式 ^[a-z0-9_-]+$，拼表名查各存储
④ 返回聚合数据 → 前端展示
```

后端是独立的轻量服务 `db-course-my-data`，不污染 4 个 crowd-api 实例。查询时：

- MySQL：直接 `SELECT COUNT(*)` + `SELECT * FROM t_job_run_stats`
- HBase：走 `t_crowd_meta.user_count`（不实时 count）
- Hive：JDBC `SELECT COUNT(*)`
- HDFS：WebHDFS `ContentSummary` API
- Kafka：AdminClient `describeTopics(track-raw-<id>)`
- Redis：`GET track:counter:total:<id>:<dt>`
- MongoDB：`db_<id>.<collection>.countDocuments()`
- Neo4j：`MATCH (n:User) RETURN count(n.user_id)` (全局 :User 标签, 无 student_id 属性; 多学生共用同一 Neo4j 实例)

### 2.4 安全

后端对 `<id>` 做正则校验：`^[a-z0-9_-]+$`，长度 2-32。非法 ID 返回 400 Bad Request，防止 SQL 注入 / HBase 表名注入 / Kafka topic 注入。

---

## 3. 数据量趋势（t_job_run_stats）

每次 Spark Job 跑完，会往 `db_course_crowd_<id>.t_job_run_stats` 写一行记录：

| 列 | 类型 | 说明 |
|----|------|------|
| `id` | BIGINT PK | 自增 ID |
| `job_name` | VARCHAR(64) | 作业名（如 `CrowdComputeJob`） |
| `dt` | VARCHAR(8) | 日期（yyyyMMdd） |
| `input_rows` | BIGINT | 输入行数 |
| `output_rows` | BIGINT | 输出行数 |
| `target_store` | VARCHAR(32) | 目标存储（如 `hbase`、`mysql`、`hive`） |
| `run_ts` | DATETIME | 运行时间 |

查看趋势：

```bash
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_crowd_t01 -e \
  "SELECT job_name, dt, input_rows, output_rows, target_store, run_ts \
   FROM t_job_run_stats \
   ORDER BY run_ts DESC LIMIT 20;"
```

前端看板会自动展示这些数据的趋势图（按 `run_ts` 排序，`input_rows` / `output_rows` 双折线）。

---

## 4. 验证隔离

两个学生（如 `t01` 和 `li_si`）的数据应该完全隔离：

```bash
# t01 的 MySQL 数据
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_crowd_t01 -e \
  "SELECT crowd_id, user_count FROM t_crowd_meta LIMIT 5;"

# li_si 的 MySQL 数据（不同的库，不同的数据）
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot db_course_crowd_li_si -e \
  "SELECT crowd_id, user_count FROM t_crowd_meta LIMIT 5;"

# HBase 隔离
kubectl -n bigdata-infra-mxk exec sts/hbase -- hbase shell -n -e "scan 'crowd:t01_packet', {LIMIT => 3}"
kubectl -n bigdata-infra-mxk exec sts/hbase -- hbase shell -n -e "scan 'crowd:li_si_packet', {LIMIT => 3}"

# Kafka 隔离（不同 topic）
kubectl -n bigdata-infra-mxk exec sts/kafka -- \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw-t01
kubectl -n bigdata-infra-mxk exec sts/kafka -- \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw-li_si

# Neo4j 隔离说明: 单一全局 :User 标签, 节点带 user_id 属性, 没有 student_id 属性。
# 隔离靠命名约定 (MySQL 库名 / HBase 表名 / Kafka topic / HDFS 目录), Neo4j 本身是共用实例——
# 因此下面这种 "按 student_id 过滤" 的写法对所有人都返回 0 (属性不存在)。
kubectl -n bigdata-infra-mxk exec deploy/neo4j -- cypher-shell -u neo4j -p password \
  "MATCH (n:User) WHERE n.student_id='t01' RETURN count(n);   // 永远返回 0: 无此属性"
# 正确的查询是直接按全局 :User 计数 (所有人共享):
kubectl -n bigdata-infra-mxk exec deploy/neo4j -- cypher-shell -u neo4j -p password \
  "MATCH (n:User) RETURN count(n.user_id);"
```

---

## 5. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| 脚本报 `mysql: not found` | 执行位置不对 | 脚本需要 `kubectl exec` 到 mysql Pod 内执行，或从能连 MySQL 的机器跑 |
| HBase count 超时 | 大表全表扫描慢 | 用 `{LIMIT => 1000}` 近似采样，或查 `t_crowd_meta.user_count` |
| Kafka topic 不存在 | onboarding 没建 topic | 运行 `ds-onboard-student.py <id>` 或手动建 topic |
| Redis key 不存在 | Flink 作业未跑 / 日期不对 | 确认 Flink 在运行，检查 dt 参数是否正确 |
| Neo4j 返回 0 | 用了不存在的 `student_id` 属性过滤 | Neo4j 节点只有 `user_id`, 无 `student_id`; 用 `MATCH (n:User) RETURN count(n.user_id)` 查全局 |
| 前端"我的数据"页面空白 | my-data-api 未部署 / ID 未输入 | 确认 `my-data-api` 已部署；确认前端输入了 ID |

---

## 下一步

- 回到 [教程 2: 数据库对比实验](02-database-compare.md) 对比不同数据库的性能
- 阅读 [中间件连接串](../deployment/connection-strings.md) 了解所有连接串模板
- 阅读 [教程 3: 大数据全流程实操](03-bigdata-pipeline-walkthrough.md) 理解数据从生成到展示的完整链路
