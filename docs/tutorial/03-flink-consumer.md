# 实验 3 · 实时管道（Flink 流式 ETL）

这个实验从零写一条 Flink 流式 ETL job。给你一份 I/O 规格（输入是什么、输出写到哪里、字段长什么样），你在一个 fork 里照着规格写出反序列化、富化、落盘几个核心算子。仓库里的真实作业（`db-course-flink`）是参考答案，先自己写，写完再对照。

写完后在 DolphinScheduler 运行 `flink-streaming-etl` workflow，看实时层怎么把埋点事件秒级落到 HDFS。

埋点事件从共享 Kafka `track-raw`（JSON 文本）流入 → 你的 Flink job 清洗 + 富化 → 同时落到 HDFS 的独立 JSON 目录（**不是** `init-hive-tables` 建的 ORC ODS 表 LOCATION）、共享 Kafka `track-clean`、Redis、MySQL（共享 `db_course_dining`）。完整链路见 [数据流全景](../architecture/data-flow.md)。

---

## 这一层在管道里的角色

你要做的事：

- 按规格从零写一个 Flink 流式 job 的核心骨架：Kafka Source、富化 map、JSON 流式 Sink。
- 把作业交给 DolphinScheduler（CI 已自动打包），在公用 YARN 上跑起来。
- 用 Hive 和 `kafka-console-consumer` 验证四路输出都对。

不需要你做的：

- 不部署 Flink 集群（跑在公用 YARN `10.100.1.114:8032`，没有常驻 8081）。
- 不打 jar（CI 自动打包上传到 DS，你只写代码 + push）。
- 不写 `flink run` 命令（DS workflow 已配好提交参数）。

这是 Lambda 架构的实时层：数据来一条处理一条、秒级落盘，给下游低延迟查询。实验 4（Spark ODS）是批层，凌晨一次性读 ODS 全天数据做重计算。两层都写 HDFS，但延迟、语义、复杂度完全不同——后面会直观对比。

---

## 输入 spec

Kafka topic `track-raw`（**共享**，16 分区）。所有学生消费同一条流，用消费组 `flink-track-etl-<id>` 隔离进度。消息由 System A 的点餐前端经 Logback 日志 → Flume 推入。每条消息是一行 JSON 文本。

TrackEvent 字段（21 个）：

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

示例消息（2 行）：

```json
{"event_id":"e_0001","device_id":"d_a1b2","user_id":"u_5001","session_id":"s_9001","event_type":"click","page_url":"/restaurant/1001","element_id":"btn-order","restaurant_id":"1001","duration_ms":0,"city":null,"district":"pudong","device_type":null,"os_type":null,"extra_data":"{\"x\":120,\"y\":45}","event_time":"2026-06-29T14:08:21.123","ip":"116.226.186.10","user_agent":"Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X)","referrer":"https://www.example.com","utm_source":"weixin","utm_medium":"social","utm_campaign":"summer"}
{"event_id":"e_0002","device_id":"d_a1b2","user_id":"u_5001","session_id":"s_9001","event_type":"page_view","page_url":"/","element_id":null,"restaurant_id":null,"duration_ms":3200,"city":"shanghai","district":"xuhui","device_type":"mobile","os_type":"ios","extra_data":"{}","event_time":"2026-06-29T14:08:25.456","ip":"116.226.186.10","user_agent":"Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X)","referrer":null,"utm_source":null,"utm_medium":null,"utm_campaign":null}
```

注意两条样本的差异：第一条 `city/device_type/os_type` 都缺，靠 IP 和 UA 才能补；第二条基本齐全。这正是富化逻辑要处理的现实。

---

## 输出 spec

你的 job 要同时写 4 路（其实是 5 个 sink，MySQL 那路分两张表）。

| # | 输出方向 | 目标 | 格式 / 语义 |
|---|----------|------|-------------|
| 1 | HDFS | `/db-course/<id>/warehouse/ods/track_event/` | JSON 文本流式文件，按 `yyyyMMdd/HH` 两级目录分桶（如 `20260629/14/`，目录名不带 `dt=`/`hour=` 前缀）。这是 Flink 自己的落盘目录，**不是** `init-hive-tables` 里 `<id>_ods.ods_track_event` 的 LOCATION（那张表是 ORC，位于 `/user/hive/warehouse/<id>_ods.db/...`）；若要让 Hive 直接读这里，需要另建 TEXTFILE/JSON SerDe 外部表，见文末“已知差异”。 |
| 2 | Kafka | 共享 topic `track-clean`（8 分区） | 清洗富化后的 TrackEvent JSON，供下游（风控、推荐实时召回）订阅消费。 |
| 3 | Redis | key `track:counter:total:<id>:<dt>` 等 | 实时计数器（日 PV/UV、事件类型计数）。key 带 `<id>` 前缀避免多学生共用 Redis 互相覆盖。 |
| 4 | MySQL | 共享 `db_course_dining.t_heatmap_grid`、`t_heatmap_element` | 5 分钟窗口聚合的点击热力图（按 `dt|page_url|grid_x|grid_y` keyBy + timeWindow）。 |
| 5 | MySQL | 共享 `db_course_dining.t_track_stats_daily` | 5 分钟窗口聚合的日维统计（按 `dt|page_url|event_type` keyBy + timeWindow）。 |

HDFS 那路用于流式落盘和排查（JSON 文本、按 checkpoint 提交文件）；它**不是**批处理链路的 ODS 输入——实验 4 的 `KafkaToOdsJob` 会从 Kafka 重新消费并写 16 列 ORC 表，两条路并列而不是上下游。其他四路是实时副产物，给实时看板/风控用。

---

## 构建要点

下面是 5 个关键点。先自己想、自己写，写不出来再去看参考实现的路径。

### 1. Source：老式 `FlinkKafkaConsumer` + 自定义反序列化

- 用老式 `FlinkKafkaConsumer<TrackEvent>`，不是新版 `KafkaSource` builder API。
- 自定义 `TrackEventDeserializationSchema implements KafkaDeserializationSchema<TrackEvent>`：把 Kafka 的 `byte[]` 用 Jackson `ObjectMapper`（注册 `JavaTimeModule` 处理 `LocalDateTime`、关闭 `FAIL_ON_UNKNOWN_PROPERTIES`）反序列化成 `TrackEvent`。
- JSON 解析失败时返回 `null` 静默跳过，不要让作业崩溃——流式作业一崩，整条管道的实时性就断了。
- Kafka 参数：`bootstrap.servers` 用公用集群 FQDN `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092`；`group.id` 用 `flink-track-etl-<id>`；`auto.offset.reset=latest`。

### 2. 富化 map：补齐缺失字段

写一个 `EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent>`，处理前端上报的两种典型缺失：

- 缺 `city`：用 `Ip2CityResolver.resolve(ip)` 从 IP 反查（`ip` 非空时）。
- 缺 `device_type` / `os_type`：用 `UserAgentParser.detectDeviceType(ua)` 和 `detectOsType(ua)` 从 UA 解析（`ua` 非空时）。

放在 `filter`（剔掉 null 事件和 `event_type` 为空的事件）之后、Sink 之前。filter 前还可以用 `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))` 处理 5 秒乱序。

### 3. HDFS Sink：`StreamingFileSink.forRowFormat` + `SimpleStringEncoder`

- 用 `StreamingFileSink.forRowFormat` + `SimpleStringEncoder<String>("UTF-8")` 写 JSON 文本，不是 Parquet bulk writer。
- 分桶用 `DateTimeBucketAssigner("yyyyMMdd/HH")`，与 Hive ODS 的分区 `(dt, hour)` 对齐。
- 参考实现用 `OnCheckpointRollingPolicy.build()`：只在 checkpoint 时提交/滚动文件，便于和 exactly-once checkpoint 对齐；代价是 checkpoint 间隔内会留下 `.inprogress` 文件。也可以按需换成 `DefaultRollingPolicy`（10 分钟 rollover、5 分钟 inactivity、128MB），但要接受更碎的文件。
- 写之前先用 `cleaned.map(TrackEvent::toJson)` 把对象转 JSON 字符串（`TrackEvent` 自带 `toJson()` 方法）。

### 4. Checkpoint：120s + EXACTLY_ONCE + RETAIN_ON_CANCELLATION

```java
env.enableCheckpointing(120000);                                   // 2 分钟
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().enableExternalizedCheckpoints(
    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
```

作业取消（不是失败）时保留 checkpoint，下次从 savepoint 启动可从上次提交的偏移量继续。

### 5. 其他三路 Sink（思路）

- Kafka 共享 `track-clean`：`FlinkKafkaProducer<TrackEvent>` + `TrackEventSerializationSchema`（把 `TrackEvent` 序列化为 JSON `byte[]`）。
- Redis 计数器：自定义 `RedisCounterSink extends RichSinkFunction`，`invoke` 里 `INCR` 对应 key。学生 ID 通过 `--student-id` 参数注入到 key 前缀。
- MySQL 两张表：5 分钟 `timeWindow` 聚合后用自定义 `MysqlHeatmapSink` / `MysqlStatsSink`（JDBC `upsert`）。

版本说明：`db-course-flink/pom.xml` 的 `<flink.version>` 和 `deploy/k8s/infra/Dockerfile.flink-hadoop` 的 `FROM flink:1.13.6-...` 都是 1.13.6，`deploy/k8s/infra/flink-deploy.yaml` 用的镜像也是 `1.13.6-p3`。老式 `FlinkKafkaConsumer` 在 1.13.x 仍可用。
> 已知差异：根 `pom.xml` 的 `<flink.version>` 和 `deploy/helm/db-course/values.yaml` 的 `image.flink` 仍写 1.12.7，是未同步的旧值；实际 Flink 模块编译以 `db-course-flink/pom.xml` 的 1.13.6 为准。

### 思考题

1. **为什么 HDFS 这里写 JSON 文本，而不是 Parquet？**
   提示：流式作业每来一条写一条，JSON `SimpleStringEncoder` 是追加友好（按行 append）；Parquet 是列式 + 块格式，需要攒批维护 row group 才能写出合法文件，老式 `forRowFormat` API 不支持。

2. **这里的 `EXACTLY_ONCE` checkpoint 真的能保证端到端 exactly-once 吗？**
   提示：分两层看——checkpoint 模式保证的是 source 到算子之间状态一致；真正的端到端还需要 Sink 支持两阶段提交。HDFS `StreamingFileSink` 实际只到 at-least-once。语义分层是这题的核心。

### 参考实现

仓库真实作业（参考答案）：

- `db-course-flink/src/main/java/com/db/course/flink/TrackEventEtlJob.java`（main，5 个 sink 全在这里）
- `db-course-flink/src/main/java/com/db/course/flink/TrackEventDeserializationSchema.java`（反序列化）
- `db-course-flink/src/main/java/com/db/course/flink/EnrichmentFunction.java`（富化）
- `db-course-flink/src/main/java/com/db/course/flink/utils/Ip2CityResolver.java`、`UserAgentParser.java`（富化依赖）

提交作业的 main class 是 `com.db.course.flink.TrackEventEtlJob`（pom 的 `shade` 插件已配）。运行参数：`--topic track-raw`、`--sink-topic track-clean`、`--output-path hdfs://10.100.1.114:9000/db-course/<id>/warehouse/ods/track_event`、`--student-id <id>`、`--mysql-url jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306/db_course_dining...`。

---

## 排障实录：MySQL sink 死锁会让整条管道重启

把 parallelism 从 4 提到 16 想加速消化 Kafka 积压，结果 Flink WebUI 里 job 开始反复 `RESTARTING`，JM 日志刷屏 `Deadlock found when trying to get lock`，HDFS 下全是 `.part-*.inprogress` 没有一个正式 `part-` 文件，MySQL 热力图 / 统计表也长时间没新数据。这是一个 **sink 算子的异常把整条管道拖垮**的典型案例，值得单独看。

### 现象（对得上号的几条）

- Flink WebUI：job 状态在 `RUNNING → RESTARTING → RUNNING` 之间抖，`numRestarts` 持续涨。
- JM 日志：`java.sql.BatchUpdateException: Deadlock found when trying to get lock; try restarting transaction`，紧接着 `RestartPipelinedRegionFailoverStrategy: 48 tasks should be restarted`。
- HDFS：`/db-course/<id>/warehouse/ods/track_event/<yyyymmdd>/<HH>/` 下几百上千个 `.part-{subtask}-{attempt}.inprogress.*` 隐藏文件，**0 个正式 `part-` 文件**（下游 Hive/Spark 读不到）。
- MySQL：`t_heatmap_grid` / `t_track_stats_daily` 不增长；Flink 两个 window 算子持续 `write=0`。

### 根因：一个 sink 抛异常 = 整图重启

MySQL 两路 sink（heatmap / stats）用 `INSERT ... ON DUPLICATE KEY UPDATE` 累加计数。parallelism=16 时，16 个 sink subtask 并发对同一批行加行锁，锁申请顺序不一致就触发 InnoDB 死锁。死锁本身是 transient（重试通常能成），但 sink 的 `flushWithRetry` 重试 3 次仍死锁后**把异常往上抛**：

- sink 算子抛异常 → Flink `RestartPipelinedRegionFailoverStrategy` 判定要恢复 → **把整条管道 48 个 task 全部 cancel 重启**（不是只重启那一个 sink）。
- 每次重启清空 event-time window 的累积 state → window 永远凑不够 5 分钟触发 → `write=0`、MySQL 表无数据。**window 不触发的真因是反复重启清状态，不是 watermark 时区问题**——这里走过弯路：一度以为是容器 UTC 时区导致 watermark 滞后，把 `ZoneId.systemDefault()` 改成 `Asia/Shanghai`，反而引入 8h 偏移；后来确认 `event_time = LocalDateTime.now()` 在 UTC 容器里本就是 UTC 值，原来的 `atZone(UTC)` 是对的，于是改回显式 `ZoneId.of("UTC")`。
- 每次 restart 把 `StreamingFileSink` 的 in-progress 文件丢成孤儿（`OnCheckpointRollingPolicy` 还没来得及在 checkpoint 时 commit，job 就被重启了）→ HDFS 堆满隐藏半成品。
- 并发越高死锁越频繁（parallelism=4 时几乎不死锁、272 次 checkpoint 全成功；parallelism=16 时每 10–30 秒一次死锁），所以"提并行度加速消费"反而让管道崩了。

### 修复：把 sink 改成 best-effort

`MysqlHeatmapSink` / `MysqlStatsSink` 的 `invoke` 改成：`flushWithRetry` 用尽重试后**不再抛异常**，只记一条 error 日志、丢弃当前 batch、尝试重连，然后继续处理下一条。下游 OLTP 写失败被**隔离在 sink 内部**，不冒泡成 job failover：

```java
if (batch.size() >= BATCH_SIZE) {
    try {
        flushWithRetry();
    } catch (Exception e) {
        // Best-effort：MySQL 失败（死锁/断连）不能拖垮整条 ETL。丢这批、重连、继续。
        LOG.error("MySQL sink flush failed after retries; dropping batch of {} to avoid job failover: {}",
                batch.size(), e.toString());
        try { connection.rollback(); } catch (SQLException ignored) {}
        batch.clear();
        try { reconnect(); } catch (Exception rc) { LOG.warn("reconnect also failed", rc); }
    }
}
```

取舍是明摆着的：热力图 / 日统计这种**聚合表丢几批窗口结果可以接受**（下一个 5 分钟窗口会补上），但 HDFS ODS 落盘 + Kafka `track-clean` + Redis 计数这几条主链路一分钟都不能断。流式 ETL 里把"必须成功的 sink"（HDFS/Kafka）和"best-effort 的 sink"（OLTP 聚合表）分开对待，是常见的容错边界。

### 治本（best-effort 只是兜底）

死锁是并发症状，根因是高并发 UPSERT 行锁冲突。要彻底预防：

- **降低 sink 并行度**：在 MySQL sink 上 `.setParallelism(2)` 让写近串行化，行锁不再交叉。
- **按 key 有序写**：batch 内按主键排序后再 `addBatch`，锁申请顺序一致就不会死锁。
- **MySQL 端**：保持事务尽量短，必要时调 `innodb_deadlock_detect`。

生产里通常两层都做：best-effort 兜底保证管道不崩，降并发 / 有序写从源头减少死锁。

---

## 运行与验证

### 在 DolphinScheduler 运行

1. 打开 DS：`http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
2. 进入你的项目 `db-course-<id>`，找 workflow `flink-streaming-etl`。
3. 点运行。DS 通过公用 YARN 提交作业，`topic` / `sink-topic` / `output-path` / `student-id` 参数已自动配好。

### 观察 Flink WebUI

Flink 跑在公用 YARN，没有常驻 8081。在 YARN RM WebUI（`http://10.100.1.114:8088`）的 Applications 列表里找到本作业的 `application_<ts>_<seq>`，点 Tracking URL 进 ApplicationMaster，重点看：

- `Kafka Source` 算子的 Records/sec（实时吞吐）。
- Checkpoints tab：每 2 分钟一次，成功率与耗时。
- `HDFS Sink` 的 part 文件从 `in-progress` → `pending` → `finished` 的状态变化。

### 验证 4 路输出

```bash
# 路 1：HDFS 落盘（每行是一条 JSON 文本）
hdfs dfs -ls /db-course/<id>/warehouse/ods/track_event/
hdfs dfs -cat /db-course/<id>/warehouse/ods/track_event/20260629/14/.part-* | head -3

# 路 2：Kafka track-clean（共享）
kafka-console-consumer.sh --bootstrap-server kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092 \
  --topic track-clean --from-beginning --max-messages 5

# 路 3：Redis 计数
redis-cli -h <redis-host> GET track:counter:total:<id>:20260629

# 路 4+5：MySQL 两张表（共享 db_course_dining）
mysql -h <mysql-host> -u <user> -p db_course_dining \
  -e "SELECT dt, page_url, click_count FROM t_heatmap_grid ORDER BY click_count DESC LIMIT 5;
      SELECT dt, event_type, cnt FROM t_track_stats_daily WHERE dt='20260629' LIMIT 10;"
```

### 验证 Hive ODS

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

已知差异（如实说）：`config/hive-ddl.sql` 中 `ods_track_event` 声明 **21 列 + PARQUET**，`init-hive-tables` 工作流内嵌的 DDL 是 **16 列 + ORC**，而 Flink 实际写的是 **JSON 文本**（`.part-*` 不是 Parquet/ORC）。这是流式落盘与表格式声明不对齐的真实案例——直接 `SELECT *` 可能因格式/列数不匹配读不出数据。

可选的打通方式：
1. 把 Hive 表改成 `STORED AS TEXTFILE` + JSON SerDe（最简单，保留 21 列）；
2. 把 Flink sink 换成 `forBulkFormat` 的 Parquet writer（更复杂，但列式存储更适合下游）；
3. 如果走实验 4 的 `KafkaToOdsJob` 批路径，则以 `init-hive-tables` 的 16 列 ORC 表为准，不要和 `config/hive-ddl.sql` 的 21 列参考表混用。

这个差异会在实验 4（Spark 读 ODS）里直接暴露。

---

## 观察与思考

核心指标：

| 指标 | 看哪里 | 期待现象 |
|------|--------|----------|
| 实时吞吐 | Flink WebUI Kafka Source Records/sec | 单分区数千 QPS，并行度 = 16 分区 |
| 端到端延迟 | Kafka 新消息 → HDFS part 文件出现 | 秒级（流式 vs 批处理本质差异） |
| checkpoint | Flink WebUI Checkpoints tab | 每 120s 成功一次，取消作业后 checkpoint 保留 |
| 4 路一致性 | 上面验证命令 | 同一段时间窗口内，4 路的记录数应该相等 |

思考实时层 vs 批处理层：

- 本实验 Flink 实时消费 Kafka，秒级延迟，但每条数据只做轻量处理（清洗+富化+计数）。
- 实验 4 Spark 批处理在凌晨一次性读 ODS 全天数据，做重计算（标签提取、人群包构建）。
- 两者都写 HDFS，但延迟、语义、复杂度完全不同——这就是 Lambda 架构"实时层 + 批处理层"的分工。

再想：为什么需要 4 路 Sink 而不是 1 路？每种存储服务于不同的访问模式：HDFS 给离线批处理（Spark ODS 读）；Kafka 给下游实时订阅；Redis 给低延迟计数查询；MySQL 给结构化聚合查询（热力图、日报表）。没有一种存储能同时满足所有访问模式——这正是本课程"用 12 种中间件对比"的核心动机。

---

下一步：[实验 4 · Spark ODS 处理](04-spark-ods.md)，看批处理如何从 ODS 读出数据、清洗转换、为下游标签计算做准备。
