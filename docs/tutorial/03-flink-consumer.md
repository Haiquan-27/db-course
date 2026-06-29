# 实验 3：构建实时管道 — Flink 流式消费程序

> 目标：你**亲手从零构建**一条 Flink 流式 ETL job。给你一份 I/O 规格说明（输入是什么、输出写到哪里、字段长什么样），你在一个 fork 里照着规格写出反序列化、富化、落盘几个核心算子。仓库里的真实作业（`db-course-flink`）是**参考答案**，先自己写、写完再对照。写完后在 DolphinScheduler 运行 `flink-streaming-etl` workflow，看实时层怎么把埋点事件秒级落到 HDFS。

> 架构一句话：埋点事件从 Kafka `track-raw-<id>`（JSON 文本）流入 → 你的 Flink job 清洗+富化 → 同时落到 HDFS（Hive ODS 外部表 LOCATION）、Kafka `track-clean-<id>`、Redis、MySQL。完整链路见 [数据流全景](../architecture/data-flow.md)。

---

## 1. 目标与层职责

**你将做到**

- 按规格从零写一个 Flink 流式 job 的核心骨架：Kafka Source、富化 map、JSON 流式 Sink；
- 把作业交给 DolphinScheduler（CI 已自动打包），在公用 YARN 上跑起来；
- 用 Hive 和 `kafka-console-consumer` 验证四路输出都对。

**你不需要**

- ❌ 不部署 Flink 集群（跑在公用 YARN `10.100.1.114:8032`，没有常驻 8081）；
- ❌ 不打 jar（CI 自动打包上传到 DS，你只写代码 + push）；
- ❌ 不写 `flink run` 命令（DS workflow 已配好提交参数）。

**这一层在管道里的角色**

本实验是 **Lambda 架构的实时层**：数据来一条处理一条、秒级落盘，给下游"低延迟查询"。下一阶段的实验 4（Spark ODS）是**批层**：凌晨一次性读 ODS 全天数据做重计算。两层都写 HDFS，但延迟、语义、复杂度完全不同——你将在 §6 直观对比。

---

## 2. 输入 spec

**输入源**：Kafka topic `track-raw-<id>`（`<id>` 是你的学生命名空间，如 `t01`），16 分区。消息由 System A 的点餐前端经 Logback 日志 → Flume 推入。每条消息是一行 **JSON 文本**。

**TrackEvent 字段（21 个）**：

| 字段 | 类型 | 说明 |
|------|------|------|
| `event_id` | string | 事件唯一 ID |
| `device_id` | string | 设备 ID |
| `user_id` | string | 登录用户 ID（未登录为空） |
| `session_id` | string | 会话 ID |
| `event_type` | string | 事件类型（page_view / click / scroll / order / search） |
| `page_url` | string | 当前页 URL |
| `element_id` | string | 被点击元素 ID |
| `restaurant_id` | string | 关联餐厅 ID |
| `duration_ms` | int | 停留时长（毫秒） |
| `city` | string | 城市（前端常缺失，需富化） |
| `district` | string | 区县 |
| `device_type` | string | 设备类型（mobile/pc/tablet，常缺失） |
| `os_type` | string | 操作系统（ios/android/windows，常缺失） |
| `extra_data` | string | 扩展字段（JSON 字符串） |
| `event_time` | datetime | 事件发生时间 `yyyy-MM-dd'T'HH:mm:ss.SSS` |
| `ip` | string | 客户端 IP（用于富化 city） |
| `user_agent` | string | UA（用于富化 device/os） |
| `referrer` | string | 来源页 |
| `utm_source` | string | 渠道来源 |
| `utm_medium` | string | 渠道媒介 |
| `utm_campaign` | string | 渠道活动 |

**示例消息（2 行）**：

```json
{"event_id":"e_0001","device_id":"d_a1b2","user_id":"u_5001","session_id":"s_9001","event_type":"click","page_url":"/restaurant/1001","element_id":"btn-order","restaurant_id":"1001","duration_ms":0,"city":null,"district":"pudong","device_type":null,"os_type":null,"extra_data":"{\"x\":120,\"y\":45}","event_time":"2026-06-29T14:08:21.123","ip":"116.226.186.10","user_agent":"Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X)","referrer":"https://www.example.com","utm_source":"weixin","utm_medium":"social","utm_campaign":"summer"}
{"event_id":"e_0002","device_id":"d_a1b2","user_id":"u_5001","session_id":"s_9001","event_type":"page_view","page_url":"/","element_id":null,"restaurant_id":null,"duration_ms":3200,"city":"shanghai","district":"xuhui","device_type":"mobile","os_type":"ios","extra_data":"{}","event_time":"2026-06-29T14:08:25.456","ip":"116.226.186.10","user_agent":"Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X)","referrer":null,"utm_source":null,"utm_medium":null,"utm_campaign":null}
```

> 注意两条样本的差异：第一条 `city/device_type/os_type` 都缺，靠 IP 和 UA 才能补；第二条基本齐全。这正是你富化逻辑要处理的现实。

---

## 3. 输出 spec

你的 job 要同时写 **4 路**（其实是 5 个 sink，MySQL 那路分两张表）。

| # | 输出方向 | 目标 | 格式 / 语义 |
|---|----------|------|-------------|
| 1 | **HDFS** | `/db-course/<id>/warehouse/ods/track_event/` | JSON 文本流式文件，按 `dt=yyyyMMdd/hour=HH` 分桶。这是 Hive `ods.ods_track_event` 外部表的 LOCATION。 |
| 2 | **Kafka** | topic `track-clean-<id>`（8 分区） | 清洗富化后的 TrackEvent JSON，供下游（如风控、推荐实时召回）订阅消费。 |
| 3 | **Redis** | key `track:counter:total:<id>:<dt>` 等 | 实时计数器（日 PV/UV、事件类型计数）。key 带 `<id>` 前缀避免多学生共用 Redis 互相覆盖。 |
| 4 | **MySQL** | `db_course_dining_<id>.t_heatmap_grid`、`t_heatmap_element` | 5 分钟窗口聚合的点击热力图（按 `dt|page_url|grid_x|grid_y` keyBy + timeWindow）。 |
| 5 | **MySQL** | `db_course_dining_<id>.t_track_stats_daily` | 5 分钟窗口聚合的日维统计（按 `dt|page_url|event_type` keyBy + timeWindow）。 |

> HDFS 那路最重要——它是 Hive ODS 的数据来源，是后续所有批处理（Spark ODS/DWD/DWS/ADS）的输入。其他四路是"实时副产物"，给实时看板/风控用。

---

## 4. 构建要点（思路 + 思考题 + 参考实现）

下面是构建时要把握的 5 个关键点。**先自己想、自己写**，写不出来再去看参考实现的路径。

### 4.1 Source：老式 `FlinkKafkaConsumer` + 自定义反序列化

- 用 **老式 `FlinkKafkaConsumer<TrackEvent>`**（不是新版 `KafkaSource` builder API）。
- 自定义 `TrackEventDeserializationSchema implements KafkaDeserializationSchema<TrackEvent>`：把 Kafka 的 `byte[]` 用 Jackson `ObjectMapper`（注册 `JavaTimeModule` 处理 `LocalDateTime`、关闭 `FAIL_ON_UNKNOWN_PROPERTIES`）反序列化成 `TrackEvent`。
- **坏消息（JSON 解析失败）返回 `null` 静默跳过**，不要让作业崩溃——流式作业一崩，整条管道的实时性就断了。
- Kafka 参数：`bootstrap.servers` 用公用集群 FQDN `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092`；`group.id` 用 `flink-track-etl-<id>`；`auto.offset.reset=latest`。

### 4.2 富化 map：补齐缺失字段

写一个 `EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent>`，处理前端上报的两种典型缺失：

- **缺 `city`**：用 `Ip2CityResolver.resolve(ip)` 从 IP 反查（`ip` 非空时）；
- **缺 `device_type` / `os_type`**：用 `UserAgentParser.detectDeviceType(ua)` 和 `detectOsType(ua)` 从 UA 解析（`ua` 非空时）。

放在 `filter`（剔掉 null 事件和 `event_type` 为空的事件）之后、Sink 之前。在 filter 前还可以用 `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))` 处理 5 秒乱序。

### 4.3 HDFS Sink：`StreamingFileSink.forRowFormat` + `SimpleStringEncoder`

- 用 **`StreamingFileSink.forRowFormat` + `SimpleStringEncoder<String>("UTF-8")`** 写 **JSON 文本**（不是 Parquet bulk writer）；
- 分桶用 `DateTimeBucketAssigner("yyyyMMdd/HH")`，与 Hive ODS 的分区 `(dt, hour)` 对齐；
- `DefaultRollingPolicy`：10 分钟 rollover、5 分钟 inactivity、128MB 单文件上限；
- 写之前先用 `cleaned.map(TrackEvent::toJson)` 把对象转 JSON 字符串（`TrackEvent` 自带 `toJson()` 方法）。

### 4.4 Checkpoint：120s + EXACTLY_ONCE + RETAIN_ON_CANCELLATION

```java
env.enableCheckpointing(120000);                                   // 2 分钟
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().enableExternalizedCheckpoints(
    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
```

作业取消（不是失败）时保留 checkpoint，下次从 savepoint 启动可从上次提交的偏移量继续。

### 4.5 其他三路 Sink（思路）

- **Kafka `track-clean-<id>`**：`FlinkKafkaProducer<TrackEvent>` + `TrackEventSerializationSchema`（把 `TrackEvent` 序列化为 JSON `byte[]`）。
- **Redis 计数器**：自定义 `RedisCounterSink extends RichSinkFunction`，`invoke` 里 `INCR` 对应 key。学生 ID 通过 `--student-id` 参数注入到 key 前缀。
- **MySQL 两张表**：5 分钟 `timeWindow` 聚合后用自定义 `MysqlHeatmapSink` / `MysqlStatsSink`（JDBC `upsert`）。

> **版本说明（重要）**：pom 依赖是 **Flink 1.13.6**（`db-course-flink/pom.xml` 的 `<flink.version>`），但**运行镜像**是 `flink-hadoop:1.12.7`。源码按 1.13.6 编译、部署到 1.12.7 镜像跑（老式 `FlinkKafkaConsumer` 在两个版本都能用）。后续看到"1.12"指运行镜像、"1.13.6"指 pom 依赖。

### 思考题

1. **为什么 HDFS 这里写 JSON 文本，而不是 Parquet？**
   - 提示：流式作业每来一条写一条，JSON `SimpleStringEncoder` 是追加友好（按行 append）；Parquet 是列式 + 块格式，需要攒批维护 row group 才能写出合法文件，老式 `forRowFormat` API 不支持。

2. **这里的 `EXACTLY_ONCE` checkpoint 真的能保证端到端 exactly-once 吗？**
   - 提示：分两层看——checkpoint 模式保证的是 source 到算子之间状态一致；真正的端到端还需要 Sink 支持两阶段提交。HDFS `StreamingFileSink` 实际只到 at-least-once。语义分层是这题的核心。

### 参考实现

仓库真实作业（你的参考答案）：

- `db-course-flink/src/main/java/com/db/course/flink/TrackEventEtlJob.java`（main，5 个 sink 全在这里）
- `db-course-flink/src/main/java/com/db/course/flink/TrackEventDeserializationSchema.java`（反序列化）
- `db-course-flink/src/main/java/com/db/course/flink/EnrichmentFunction.java`（富化）
- `db-course-flink/src/main/java/com/db/course/flink/utils/Ip2CityResolver.java`、`UserAgentParser.java`（富化依赖）

> 提交作业的 main class 是 `com.db.course.flink.TrackEventEtlJob`（pom 的 `shade` 插件已配）。运行参数：`--topic track-raw-<id>`、`--sink-topic track-clean-<id>`、`--output-path hdfs://10.100.1.114:9000/db-course/<id>/warehouse/ods/track_event`、`--student-id <id>`、`--mysql-url jdbc:mysql://mysql-svc.db-course-<id>.svc.sspu.local:3306/db_course_dining_<id>...`。

---

## 5. 运行与验证

**在 DolphinScheduler 运行**

1. 打开 DS：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
2. 进入你的项目 `db-course-<id>`，找 workflow **`flink-streaming-etl`**
3. 点运行。DS 通过公用 YARN 提交作业，`topic` / `sink-topic` / `output-path` / `student-id` 参数已自动配好。

**观察 Flink WebUI**

Flink 跑在公用 YARN，没有常驻 8081。在 **YARN RM WebUI**（`http://10.100.1.114:8088`）的 Applications 列表里找到本作业的 `application_<ts>_<seq>`，点 Tracking URL 进 ApplicationMaster，重点看：

- `Kafka Source` 算子的 **Records/sec**（实时吞吐）
- **Checkpoints** tab：每 2 分钟一次，成功率与耗时
- `HDFS Sink` 的 part 文件从 `in-progress` → `pending` → `finished` 的状态变化

**验证 4 路输出**

```bash
# 路 1：HDFS 落盘（每行是一条 JSON 文本）
hdfs dfs -ls /db-course/<id>/warehouse/ods/track_event/
hdfs dfs -cat /db-course/<id>/warehouse/ods/track_event/20260629/14/.part-* | head -3

# 路 2：Kafka track-clean
kafka-console-consumer.sh --bootstrap-server kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-clean-<id> --from-beginning --max-messages 5

# 路 3：Redis 计数
redis-cli -h <redis-host> GET track:counter:total:<id>:20260629

# 路 4+5：MySQL 两张表
mysql -h <mysql-host> -u <user> -p db_course_dining_<id> \
  -e "SELECT dt, page_url, click_count FROM t_heatmap_grid ORDER BY click_count DESC LIMIT 5;
      SELECT dt, event_type, cnt FROM t_track_stats_daily WHERE dt='20260629' LIMIT 10;"
```

**验证 Hive ODS**

```bash
hive -e "
  MSCK REPAIR TABLE ods_track_event;
  SELECT dt, hour, event_type, COUNT(*) AS cnt
  FROM ods_track_event
  WHERE dt = '20260629'
  GROUP BY dt, hour, event_type
  ORDER BY dt, hour;
"
```

> **⚠️ 已知差异（如实告诉）**：`config/hive-ddl.sql` 中 `ods_track_event` 声明 `STORED AS PARQUET`，但 Flink 实际写的是 **JSON 文本**（`.part-*` 不是 Parquet）。这是流式落盘与表格式声明不对齐的真实案例——直接 `SELECT *` 可能因格式不匹配读不出数据。打通方式二选一：把 Flink sink 换成 `forBulkFormat` 的 Parquet writer（更复杂），或把 Hive 表改成 `STORED AS TEXTFILE` + JSON SerDe（更简单）。这个差异会在实验 4（Spark 读 ODS）里直接暴露。

---

## 6. 观察与思考（DB 对比贯穿 + 指标）

**核心指标观察**

| 指标 | 看哪里 | 期待现象 |
|------|--------|----------|
| 实时吞吐 | Flink WebUI Kafka Source Records/sec | 单分区数千 QPS，并行度 = 16 分区 |
| 端到端延迟 | Kafka 新消息 → HDFS part 文件出现 | 秒级（流式 vs 批处理本质差异） |
| checkpoint | Flink WebUI Checkpoints tab | 每 120s 成功一次，取消作业后 checkpoint 保留 |
| 4 路一致性 | 上面验证命令 | 同一段时间窗口内，4 路的记录数应该相等 |

**思考：实时层 vs 批处理层**

- 本实验 Flink **实时**消费 Kafka，秒级延迟，但每条数据只做轻量处理（清洗+富化+计数）；
- 实验 4 Spark **批处理**在凌晨一次性读 ODS 全天数据，做重计算（标签提取、人群包构建）。
- 两者都写 HDFS，但延迟、语义、复杂度完全不同——这就是 Lambda 架构"实时层 + 批处理层"的分工。

**思考：为什么需要 4 路 Sink 而不是 1 路？**

每种存储服务于不同的访问模式：HDFS 给离线批处理（Spark ODS 读）；Kafka 给下游实时订阅；Redis 给低延迟计数查询；MySQL 给结构化聚合查询（热力图、日报表）。**没有一种存储能同时满足所有访问模式**——这正是本课程"用 12 种中间件对比"的核心动机。

---

## 下一步

ODS 有了实时落盘的数据（即使格式不完美），下一步进入 **实验 4：Spark ODS 处理**，看批处理如何从 ODS 读出数据、清洗转换、为下游标签计算做准备。

- [实验 4：Spark ODS 处理](04-spark-ods.md)
- [数据流全景（架构）](../architecture/data-flow.md)
- [Hive 表清单：`config/hive-ddl.sql`]
