# 实验 4: Spark ODS 落地层 — 把流式数据与维度表装进数仓

> 目标: 你【亲手构建】两个 Spark 批处理 job，把 Kafka 行为事件和 MySQL 维度表"落地"进 Hive ODS 层。这是数据仓库分层架构的入口——所有下游 DWD/DWS/ADS 都从 ODS 取数。本实验覆盖数仓分层里"原始数据落地"这一环，与实验 3 的实时 Flink 落盘形成对比。

> 架构一句话：Kafka `track-raw-<id>`（JSON 行为事件）+ MySQL `db_course_dining_<id>`（维度表）→ Spark 批 → Hive `<id>_ods`（ORC 分区表）。完整链路见 [数据流全景](../architecture/data-flow.md)。

---

## 1. 实验目标与 ODS 层职责

**ODS 层（Operational Data Store，原始数据层）做什么**

- 把"外部系统的数据"原封不动地复制一份进数仓，**不做业务加工**，只做最小限度的清洗（去空、类型规范、加分区）。
- 屏蔽上游异构来源（Kafka 流式 / MySQL 在线库），让下游只面对"一份 Hive 表"，不用关心数据从哪来。
- ODS 是数仓分层的入口闸门：一旦数据进入 ODS，后续 DWD/DWS/ADS 都在数仓内部流转，不再回查外部系统。

**你将做到**

- 构建 `KafkaToOdsJob`：从 Kafka `track-raw-<id>` 读 JSON 行为事件，落进 Hive `<id>_ods.ods_track_event`（ORC，按 dt/hour 分区）。
- 构建 `MySQLToOdsJob`：从 MySQL `db_course_dining_<id>` 抽三张维表（`t_restaurant` / `t_menu_item` / `t_order`），同步进 Hive `<id>_ods`。

**你不需要**

- 不部署 Spark / HDFS / Hive / Kafka / MySQL（全在公用层 `bigdata-infra-mxk`）
- 不打 jar（CI 已自动打包上传 DolphinScheduler）
- 不写 `spark-submit` 命令（在 DolphinScheduler 点 workflow 即可）
- 不在 fork 里跑作业时改 DS workflow 定义（DS workflow 已预置）

> 仓库里的 `KafkaToOdsJob.scala` / `MySQLToOdsJob.scala` 是【参考实现】。教学里你按下面的 I/O spec 从零写，写完再和它对照。

---

## 2. 输入 Spec

### (a) Kafka `track-raw-<id>` — 行为事件 JSON

每条 Kafka 消息 `value` 是一行 JSON，对应一个 TrackEvent（21 字段）。示例：

```json
{
  "event_id": "evt_001",
  "device_id": "dev_001",
  "user_id": "u001",
  "session_id": "sess_001",
  "event_type": "page_view",
  "page_url": "/r001",
  "element_id": "",
  "restaurant_id": "r001",
  "duration_ms": 5000,
  "city": "上海",
  "district": "浦东新区",
  "device_type": "mobile",
  "os_type": "android",
  "extra_data": "{}",
  "event_time": "2026-06-11T12:00:00",
  "ip": "",
  "user_agent": "",
  "referrer": "",
  "utm_source": "",
  "utm_medium": "",
  "utm_campaign": ""
}
```

字段清单（21 字段，按 Kafka JSON 顺序）：

| # | 字段 | 类型 | 说明 |
|---|------|------|------|
| 1 | event_id | STRING | 事件唯一 ID（主键候选） |
| 2 | device_id | STRING | 设备 ID |
| 3 | user_id | STRING | 用户 ID |
| 4 | session_id | STRING | 会话 ID |
| 5 | event_type | STRING | 事件类型（page_view/click/order …） |
| 6 | page_url | STRING | 页面 URL |
| 7 | element_id | STRING | 元素 ID |
| 8 | restaurant_id | STRING | 餐厅 ID |
| 9 | duration_ms | INT | 停留时长（毫秒） |
| 10 | city | STRING | 城市 |
| 11 | district | STRING | 区 |
| 12 | device_type | STRING | 设备类型（mobile/desktop/tablet） |
| 13 | os_type | STRING | 操作系统（ios/android/windows…） |
| 14 | extra_data | STRING | 扩展 JSON |
| 15 | event_time | STRING | 事件时间（ISO 字符串） |
| 16 | ip | STRING | IP |
| 17 | user_agent | STRING | UA |
| 18 | referrer | STRING | 来源页 |
| 19 | utm_source | STRING | 投放来源 |
| 20 | utm_medium | STRING | 投放媒介 |
| 21 | utm_campaign | STRING | 投放活动 |

> Kafka topic 是 `track-raw-<id>`（多租户下按学生隔离）。读时用 `startingOffsets=earliest, endingOffsets=latest` 的批模式。

### (b) MySQL `db_course_dining_<id>` — 维度表

| 维表 | 关键列（按参考实现选取的 ODS 子集） |
|------|-------------------------------------|
| `t_restaurant` | restaurant_id, name, cuisine_type, price_level, city, district, tags, avg_rating |
| `t_menu_item` | dish_id, restaurant_id, name, taste_tags, cuisine_tag, meal_time_tag, scene_tag, tags, price |
| `t_order` | order_id, user_id, device_id, restaurant_id, total_amount, actual_amount, status, create_time |

> 维度同步是"快照式"全量覆盖：每天用 `INSERT OVERWRITE` 把当天 MySQL 里的整张表搬进 Hive，下游基于快照做 join。

---

## 3. 输出 Spec

### (a) `<id>_ods.ods_track_event`（Hive，ORC，dt/hour 分区）

```text
CREATE EXTERNAL TABLE ods_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
    session_id      STRING,
    event_type      STRING,
    page_url        STRING,
    element_id      STRING,
    restaurant_id   STRING,
    duration_ms     INT,
    city            STRING,
    district        STRING,
    device_type     STRING,
    os_type         STRING,
    extra_data      STRING,
    event_time      STRING,        -- 注意：ODS 阶段仍是 STRING
    ip              STRING,
    user_agent      STRING,
    referrer        STRING,
    utm_source      STRING,
    utm_medium      STRING,
    utm_campaign    STRING
)
PARTITIONED BY (dt STRING, hour STRING)     -- dt=yyyyMMdd, hour=HH
STORED AS ORC
LOCATION 'hdfs:///warehouse/ods/track_event';
```

语义：

- **dt**：业务日期（yyyyMMdd），与 Kafka 批次的 `--dt` 参数对齐，作为一级分区。
- **hour**：从 `event_time` 抽出的小时（HH），二级分区。`event_time` 为空时退化成 `"00"`。
- **event_time 仍是 STRING**：ODS 不改类型，留给 DWD 层做 STRING→TIMESTAMP 规范化（见实验 5）。
- **ORC + 分区**：列存 + 分区裁剪，下游查某天/某小时的事件秒级返回。

### (b) `<id>_ods.t_restaurant` / `t_menu_item` / `t_order`（Hive，ORC）

结构与 MySQL 源表对齐（按 §2 (b) 的列子集），ORC 存储，无分区（维度表全量快照覆盖）。

---

## 4. 构建要点

### 子任务 (a): `KafkaToOdsJob`

1. **批读 Kafka**：用 `spark.read.format("kafka")` 配 `startingOffsets=earliest / endingOffsets=latest` 走批模式（不是 structured streaming）；用 `.limit(maxOffsets)` 防止海量消息一次拉爆内存。
2. **解析 JSON**：`from_json($"value".cast("string"), TRACK_EVENT_SCHEMA)` 把 Kafka 的二进制 `value` 列按预定义 StructType 解开成 21 列的 DataFrame。
3. **最小清洗**：`filter(col("event_id").isNotNull)`——只丢缺主键的脏行，**不**做业务过滤（ODS 的原则）。
4. **加分区列**：`withColumn("dt", lit(dt))`、`withColumn("hour", date_format(to_timestamp(col("event_time")), "HH"))`，`event_time` 为空时落到 `"00"`。
5. **INSERT OVERWRITE 分区表**：`INSERT OVERWRITE TABLE ods.ods_track_event PARTITION (dt, hour) SELECT ... FROM temp`。**按列名匹配**（不是 `insertInto` 的按位置匹配），因为 Kafka schema 的列数与 Hive 表列数不一定完全对齐。

> **思考题**
> - 为什么用 `INSERT OVERWRITE` 而不是 `INTO`？重跑同一天会不会丢其他天的数据？（提示：分区级覆盖）
> - 为什么 ODS 不在这里就把 `event_time` 转成 TIMESTAMP？（提示：分层职责，见实验 5）
> - `from_json` 解析失败的行会变成什么？这跟 `filter(event_id.isNotNull)` 怎么配合？

> **参考实现**：`db-course-spark/src/main/scala/com/db/course/spark/KafkaToOdsJob.scala`

### 子任务 (b): `MySQLToOdsJob`

1. **JDBC 读 MySQL**：`spark.read.format("jdbc")` 配 `url/user/password/dbtable/driver`，加 `numPartitions`（并发数）和 `fetchsize`（每次拉取行数）调吞吐。
2. **列对齐**：`.select(columns.map(col): _*)` 按 ODS schema 顺序投影，过滤掉源表里 ODS 不要的列（如 `latitude`、`is_open`）。
3. **全量覆盖写 Hive**：`df.write.mode(Overwrite).format("orc").insertInto(s"$hiveDb.$hiveTable")`。维度表无分区，整表覆盖。
4. **写后校验**：`SELECT COUNT(*) FROM ods.t_xxx` 对比读入行数，防止静默丢数。

> **思考题**
> - 维度表为什么用"每天全量覆盖"而不是 CDC 增量同步？（提示：教学简化 + 维表小）
> - JDBC 读 MySQL 慢，`numPartitions` / `fetchsize` 各起什么作用？为什么 `numPartitions` 需要 MySQL 表有**数值型主键**才生效？

> **参考实现**：`db-course-spark/src/main/scala/com/db/course/spark/MySQLToOdsJob.scala`

---

## 5. 运行验证（DolphinScheduler）

两个 job 都已注册成 DS workflow，由 CI 把 jar 上传到 DS worker，你在 DS Web 上点 workflow 即可。

| DS workflow | 触发时间 | 入口 class | 作用 |
|-------------|----------|-----------|------|
| `kafka-to-ods` | 02:00（每日） | `KafkaToOdsJob` | Kafka → Hive `<id>_ods.ods_track_event` |
| `mysql-to-ods-dim` | 02:10（每日） | `MySQLToOdsJob` | MySQL 维表 → Hive `<id>_ods.t_*` |

> DS 入口：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，项目 `db-course-<id>`。Workflow 的 spark-submit 参数（`--dt`、`--hive-db`、`--mysql-url` 等）已预置好。

**运行后用 spark-sql / beeline 查表验证：**

```bash
# 进入 spark-sql（公用 YARN 客户端，或在 DS 作业实例的日志里直接看 SELECT 输出）
spark-sql --master yarn --conf spark.sql.warehouse.dir=hdfs:///warehouse

-- 1) ods_track_event 当天有数据
USE <id>_ods;
SELECT COUNT(*) FROM ods_track_event WHERE dt='20260626';
-- 期望：返回 > 0 的事件数

-- 2) dt/hour 分区已写出
SHOW PARTITIONS ods_track_event;
-- 期望：partition (dt=20260626, hour=12) 等多个分区

-- 3) 维度表行数
SELECT COUNT(*) FROM t_restaurant;
SELECT COUNT(*) FROM t_menu_item;
SELECT COUNT(*) FROM t_order;
-- 期望：与 MySQL 源表行数一致
```

> **下一步**：ODS 落好后，进入 [实验 5 Spark DWD 明细清洗层](./05-spark-dwd.md)，把 ODS 的原始事件清洗成"去重 + 校验 + 类型规范"的事实表。

---

## 6. 观察与思考

1. **流式 vs 批式落 ODS**：实验 3 的 Flink 把事件**流式**写成 HDFS JSON part 文件（外部表映射成 `ods_track_event`），本实验的 `KafkaToOdsJob` 是**批式**用 `INSERT OVERWRITE` 覆盖写 ORC 分区。两条路写到的是同一张表吗？同一份数据吗？为什么平台两条路都要保留？
2. **`maxOffsetsPerTrigger` 失效**：参考实现里特意提醒"batch 模式下 `maxOffsetsPerTrigger` 不生效，必须用 `.limit()`"。这说明 Spark 批读 Kafka 与流读 Kafka 的一个本质差异——你能解释为什么吗？
3. **INSERT OVERWRITE 的列匹配语义**：`INSERT OVERWRITE TABLE ... PARTITION(...)` 是按**列名**匹配，而 `df.insertInto(table)` 是按**位置**匹配。参考实现刻意用前者并把 Kafka 的 21 列显式 SELECT 出来——为什么这里不能用 `insertInto`？
4. **ODS 的"原汁原味"边界**：本实验只做了 `event_id` 非空这一项清洗，`event_time` 也保留了 STRING。如果在这里多做清洗（去重、转 TIMESTAMP），会破坏 ODS 的什么设计原则？下游 DWD 层的存在意义又是什么？
