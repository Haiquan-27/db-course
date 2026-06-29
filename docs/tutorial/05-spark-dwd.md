# 实验 5: Spark DWD 明细清洗层 — 原始事件变成可信事实表

> 目标: 你【亲手构建】一个 Spark job，把 ODS 的原始事件清洗成数仓 DWD 明细层的事实表——做去重、做校验、做类型规范、做分区收敛。这是数仓分层教学最核心的一环：DWD 层把"脏乱的原始数据"变成"干净可信的一条事件一行"。

> 架构一句话：Hive `<id>_ods.ods_track_event`（ORC，dt/hour 分区，event_time STRING）→ Spark 清洗 → Hive `<id>_dwd.dwd_track_event`（ORC，dt 分区，event_time TIMESTAMP）。完整链路见 [数据流全景](../architecture/data-flow.md)。

---

## 1. 实验目标与 DWD 层职责

**DWD 层（Data Warehouse Detail，明细层）做什么**

- 把 ODS 里"原汁原味"的数据做**业务级清洗**：去重、字段校验、类型规范。
- 输出"一条业务事件一行"的明细事实表，**下游所有聚合（DWS 标签 / ADS 人群包）都从 DWD 取数**，不再碰 ODS。
- DWD 是数仓分层里"数据质量闸门"——一旦数据过了这层，就被下游当作"可信"使用。

**你将做到**

- 构建 `DwdJob`：读 `<id>_ods.ods_track_event` 当天分区（含 hour 子分区），写出 `<id>_dwd.dwd_track_event` 当天分区。

**你不需要**

- 不部署 Spark / HDFS / Hive（全在公用层 `bigdata-infra-mxk`）
- 不打 jar（CI 已自动打包上传 DolphinScheduler）
- 不改 DS workflow 定义（`dwd-build` workflow 已预置）

> 仓库里的 `DwdJob.scala` 是【参考实现】。教学里你按下面的 I/O spec 从零写，写完再对照它。

---

## 2. 输入 Spec

### `<id>_ods.ods_track_event`（Hive，ORC，dt/hour 分区）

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
    event_time      STRING,        -- ODS 阶段还是 STRING
    ip              STRING,
    user_agent      STRING,
    referrer        STRING,
    utm_source      STRING,
    utm_medium      STRING,
    utm_campaign    STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS ORC;
```

读取方式：`SELECT * FROM <id>_ods.ods_track_event WHERE dt = '$dt'`——一次读入当天所有 hour 子分区。21 个业务字段，`event_time` 是 STRING（ISO 字符串），分区粒度是 `(dt, hour)` 两级。

> 数据来源：实验 4 的 `KafkaToOdsJob`。所以本实验**必须在实验 4 之后跑**——ODS 没数据，DWD 就空。

---

## 3. 输出 Spec

### `<id>_dwd.dwd_track_event`（Hive，ORC，dt 分区）

```text
CREATE EXTERNAL TABLE dwd_track_event (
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
    event_time      TIMESTAMP,     -- DWD 阶段已规范为 TIMESTAMP
    ip              STRING,
    user_agent      STRING,
    referrer        STRING,
    utm_source      STRING,
    utm_medium      STRING,
    utm_campaign    STRING
)
PARTITIONED BY (dt STRING)         -- 分区从 (dt,hour) 收敛到 dt
STORED AS ORC
LOCATION 'hdfs:///warehouse/dwd/track_event';
```

DWD 与 ODS 的三处关键差异：

| 维度 | ODS | DWD | 为什么变 |
|------|-----|-----|---------|
| `event_time` 类型 | STRING | TIMESTAMP | 下游用时间窗口聚合，必须 TIMESTAMP |
| 分区粒度 | (dt, hour) | dt | 明细层按天分区足够，hour 维度放进字段即可 |
| 数据质量 | 原始（可能有重复/空值） | 去重 + 校验后 | DWD 是"可信明细"闸门 |

字段顺序与 ODS 一致（21 业务字段），只有 `event_time` 类型和分区键变了。

---

## 4. 构建要点

1. **去重**：`.dropDuplicates("event_id")` 按 `event_id` 保留一条。保证 DWD 的核心约束"一条业务事件一行"——上游 Kafka 可能因重试/重放产生重复消息，ODS 不去重，DWD 必须去。
2. **校验**：`.filter(col("event_type").isNotNull && col("event_type") =!= "")` 丢弃 `event_type` 为空/空白的脏数据。`event_type` 是事件分类的唯一依据，没有它下游算 PV/click/order 全错。
3. **类型规范**：`.withColumn("event_time", to_timestamp(col("event_time")))` 把 STRING 转 TIMESTAMP。这样下游能直接用 `window(event_time, "1 hour")` 做时间聚合。
4. **分区收敛**：从 ODS 的 `(dt, hour)` 两级分区收敛到 DWD 的 `dt` 一级分区。写入时 `INSERT OVERWRITE TABLE dwd.dwd_track_event PARTITION (dt) SELECT ..., '$dt' AS dt FROM temp`——把分区键作为常量列拼进去。
5. **写后验证**：`SELECT COUNT(*) FROM dwd.dwd_track_event WHERE dt='$dt'`，并和 ODS 当天行数对比。DWD 行数 **必须 ≤ ODS**（去重 + 过滤只会减不会增），如果 DWD ≥ ODS 说明去重没生效。

> **思考题（核心）**
>
> **为什么 DWD 要单独一层，而不直接 ODS → DWS？**
>
> 提示从三个角度想：
> - **职责单一**：ODS 只管"忠实复制外部数据"，DWS 只管"按维度聚合"。如果 ODS 直接喂 DWS，DWS 就得自己做去重/校验/类型转换——一个 SQL 里又清洗又聚合，难写难调难复用。
> - **复用**：DWD 是干净的明细事实，多个 DWS 宽表（标签、行为、漏斗）都从同一份 DWD 取数，清洗只做一次。
> - **可追溯**：出问题时先看 ODS（外部原貌）再看 DWD（清洗后），两表行数差就是被清洗掉的脏数据量。如果没有 DWD，脏数据和聚合结果混在一起，没法定位。
>
> 一句话：**DWD 是"清洗这一步"的独立产物，是数仓分层的质量闸门。**

> **思考题（进阶）**
> - `dropDuplicates("event_id")` 在 Spark 里需要 shuffle，为什么？如果 `event_id` 重复极多，会不会拖慢作业？能不能用 `groupBy + agg` 替代？
> - 为什么校验只过滤 `event_type` 而不过滤 `user_id` / `restaurant_id`？（提示：哪些字段是下游聚合的硬依赖，哪些允许为空做匿名用户/未关联餐厅）
> - 分区从 `(dt, hour)` 收敛到 `dt` 之后，想按小时聚合怎么办？（提示：`event_time` 已经是 TIMESTAMP，用 `hour(event_time)`）
> - 如果 ODS 当天某些 hour 子分区是空的（凌晨没事件），DWD 的去重会受影响吗？

> **参考实现**：`db-course-spark/src/main/scala/com/db/course/spark/DwdJob.scala`

---

## 5. 运行验证（DolphinScheduler）

| DS workflow | 触发时间 | 入口 class | 作用 |
|-------------|----------|-----------|------|
| `dwd-build` | 02:20（每日，新增） | `DwdJob` | `<id>_ods.ods_track_event` → `<id>_dwd.dwd_track_event` |

> DS 入口：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`，项目 `db-course-<id>`。Workflow 的 spark-submit 参数（`--dt`、`--ods-db`、`--dwd-db`）已预置好。
>
> 时序：`kafka-to-ods`(02:00) → `mysql-to-ods-dim`(02:10) → **`dwd-build`(02:20)** → `tag-extraction`(更后)。DWD 严格在 ODS 之后跑。

**运行后用 spark-sql / beeline 验证：**

```bash
spark-sql --master yarn --conf spark.sql.warehouse.dir=hdfs:///warehouse

USE <id>_dwd;

-- 1) DWD 当天有数据，且 count(*) 应 <= ODS 当天（去重+过滤）
SELECT COUNT(*) AS dwd_total,
       COUNT(DISTINCT event_id) AS dwd_distinct
FROM dwd_track_event
WHERE dt='20260626';
-- 期望：dwd_total == dwd_distinct（DWD 已去重，二者应相等）

USE <id>_ods;
SELECT COUNT(*) AS ods_total FROM ods_track_event WHERE dt='20260626';
-- 期望：dwd_total <= ods_total

-- 2) event_time 已是 TIMESTAMP，能做时间函数
USE <id>_dwd;
SELECT hour(event_time) AS h, COUNT(*) AS c
FROM dwd_track_event WHERE dt='20260626'
GROUP BY hour(event_time) ORDER BY h;
-- 期望：能跑通，且分布合理（午晚高峰更多）

-- 3) 分区只有 dt 一级
SHOW PARTITIONS dwd_track_event;
-- 期望：partition (dt=20260626)，没有 hour 子分区
```

> **下一步**：DWD 清洗好后，进入实验 6 DWS 标签聚合——把 DWD 的明细事件按用户聚合成标签宽表（`dws_user_tag`），再喂给 ADS 人群包计算。

---

## 6. 观察与思考

1. **DWD ≤ ODS 是硬约束**：DWD 当天行数严格小于等于 ODS 当天行数。如果你跑出来 DWD > ODS，去查 `dropDuplicates` 是不是没生效（比如写错了字段名，或者压根漏了这一步）。
2. **`event_time` 类型转换的代价**：STRING → TIMESTAMP 是逐行 CPU 操作。在百万级事件规模下，这一步在作业日志里占多少时间？它发生在 map 端还是 reduce 端？（提示：`withColumn` 是窄转换，map 端）
3. **分区收敛的取舍**：`(dt, hour)` → `dt` 让分区数减少（从 24 个/hour 变成 1 个/天），小文件更少，元数据更轻。但代价是按小时查时得扫整个 dt 分区——这就是为什么 `event_time` 必须是 TIMESTAMP（能下推谓词到 ORC 的 min/max 统计）。
4. **如果让你加一层 DWD'**：某些场景会在 DWD 上再分一层"行为事实表"（比如 `dwd_user_behavior`，按 user×hour 聚合 PV/click/order）。这一层和 `dwd_track_event` 是兄弟关系还是父子关系？参考 `config/hive-ddl.sql` 里的 `dwd_user_behavior` DDL 想想。
5. **DWD 的"幂等性"**：因为用 `INSERT OVERWRITE ... PARTITION(dt)`，重跑同一天会覆盖该分区、不动其他天。这意味着 DWD 可以安全地"按天补数"——这是数仓分层带来的运维便利，直接写 HDFS 文件就没这个保证。
