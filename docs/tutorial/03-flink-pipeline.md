# 实验 3: 实时管道 — Flink 流式 ETL

> 目标: 阅读 Flink `TrackEventEtlJob` 骨架，理解一条埋点事件如何从 Kafka 被实时清洗、富化、JSON 流式落盘到 HDFS（Hive ODS 外部表 LOCATION）。你补全核心算子的 3 个 TODO，再在 DolphinScheduler 上运行 `flink-streaming-etl` workflow，观察实时性、吞吐与 exactly-once 语义。

> 架构一句话：埋点事件 `track-raw-<id>` (Kafka JSON) → Flink 算子 (filter / watermark / enrich / sink) → HDFS JSON 流式落盘 + Hive ODS `ods_track_event`。详见 [数据流全景](../architecture/data-flow.md)。

---

## 1. 实验目标与观察点

**你将做到**

- 读通 `db-course-flink` 的 `TrackEventEtlJob.java`（老式 connector API）核心骨架；
- 补全 3 处 `// TODO: 你来填`：反序列化、富化、Sink 路径；
- 在 DolphinScheduler 运行 `flink-streaming-etl` workflow，观察 Flink 作业在 YARN 上的实时消费行为。

**你不需要**

- ❌ 不部署 Flink 集群（Flink 跑在公用 YARN `10.100.1.114:8032`）
- ❌ 不打 jar（CI 已自动打包并上传到 DolphinScheduler）
- ❌ 不写 `spark-submit` / `flink run` 命令（在 DS 点 workflow 即可）

**核心观察点**

| 观察点 | 期待现象 | 为什么重要 |
|--------|----------|------------|
| 实时性 | Kafka 新消息几秒内进入 HDFS part 文件 | 流式 vs 批处理（实验 4）的本质差异 |
| 吞吐 | 单分区数千 QPS 也能跟上 | Flink 并行度 = Kafka 分区数 |
| exactly-once | 取消作业不丢数据（checkpoint） | checkpoint + EXACTLY_ONCE + RETAIN_ON_CANCELLATION 的实际意义 |
| 落盘格式 | `.part-*` 是 **JSON 文本**，不是 Parquet | 已知差异（见 §5）|

---

## 2. 背景与 I/O

埋点事件从浏览器出发，经 SpringBoot → Logback 日志 → Flume → Kafka `track-raw-<id>`（16 分区）。Flink 实时消费这个 topic，做清洗富化，再分两路写出。完整链路见 [数据流全景](../architecture/data-flow.md)。

```mermaid
flowchart LR
    K[Kafka<br/>track-raw-id<br/>JSON 行为事件] --> S[Source<br/>FlinkKafkaConsumer<br/>+ TrackEventDeserializationSchema]
    S --> F[filter + Watermark]
    F --> E[map EnrichmentFunction<br/>IP→city / UA→device]
    E --> H[HDFS Sink<br/>StreamingFileSink<br/>JSON 文本<br/>分桶 yyyyMMdd/HH]
    E --> R[Redis Sink<br/>实时计数器]
    H -. 映射 .-> ODS[(Hive ODS<br/>ods_track_event<br/>STORED AS PARQUET)]
```

**I/O 一览**

| 方向 | 数据 | 位置 |
|------|------|------|
| 输入 | `TrackEvent` JSON 行 | Kafka topic `track-raw-<id>`（`<id>` 为你的学生命名空间）|
| 输出 1 | JSON 文本流式落盘 | HDFS `/db-course/<id>/warehouse/ods/track_event/yyyyMMdd/HH/` |
| 输出 2 | 实时计数 | Redis（key 前缀带 `studentId`，避免互相覆盖）|
| 间接映射 | Hive 外部表 | `ods_track_event`（LOCATION 指向上面那个 HDFS 目录）|

---

## 3. 你的代码任务

源码骨架基于真实文件 `db-course-flink/src/main/java/com/db/course/flink/TrackEventEtlJob.java`。下面是去掉无关分支后的核心骨架，标了 3 处 `// TODO: 你来填`，请先尝试不看答案填出来。

### 3.1 反序列化（`TrackEventDeserializationSchema.java`）

Kafka 里的每条消息是字节，Flink 需要把它转成 `TrackEvent` 对象。注意源码用的是 **老式 `KafkaDeserializationSchema`**（不是新版 `KafkaRecordDeserializationSchema`），且 **坏消息静默跳过**（返回 `null`）。

```java
// TrackEventDeserializationSchema.java
public class TrackEventDeserializationSchema
        implements KafkaDeserializationSchema<TrackEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public TrackEvent deserialize(ConsumerRecord<byte[], byte[]> record)
            throws IOException {
        if (record.value() == null || record.value().length == 0) {
            return null;
        }
        try {
            // TODO: 你来填 —— 把 record.value()（byte[]）反序列化为 TrackEvent
            // 提示：使用上面的 MAPPER，目标类是 TrackEvent
            return ________(record.value(), TrackEvent.class);
        } catch (Exception e) {
            return null; // 坏消息静默跳过，不阻塞整个流
        }
    }

    @Override
    public boolean isEndOfStream(TrackEvent nextElement) {
        return false;   // 流式作业永不结束
    }

    @Override
    public TypeInformation<TrackEvent> getProducedType() {
        return TypeInformation.of(TrackEvent.class);
    }
}
```

> 提示：Jackson 的 `readValue(byte[], Class<T>)`。设计选择：为什么宁可吞异常也不让作业崩溃？流式作业一崩，整条管道的实时性就断了。

### 3.2 富化（`EnrichmentFunction.java`）

前端上报的事件经常缺失 `city` 或 `device_type`/`os_type`。富化算子在缺失时用 IP 库、UA 库补全。补全以下两段逻辑。

```java
// EnrichmentFunction.java
public class EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent> {

    @Override
    public TrackEvent map(TrackEvent event) {
        if (event == null) return null;

        // 1. 缺 city 时用 IP 反查
        if (event.getCity() == null && event.getIp() != null
                && !event.getIp().isEmpty()) {
            // TODO: 你来填 —— 用 Ip2CityResolver.resolve(ip) 设置 city
            event.setCity(__________________________(event.getIp()));
        }

        // 2. 缺 device_type / os_type 时用 UA 解析
        if ((event.getDeviceType() == null || event.getDeviceType().isEmpty())
                && event.getUserAgent() != null
                && !event.getUserAgent().isEmpty()) {
            // TODO: 你来填 —— 用 UserAgentParser.detectDeviceType(UA)
            //                  和 detectOsType(UA) 分别设置两个字段
            event.setDeviceType(UserAgentParser.__________________________(event.getUserAgent()));
            event.setOsType(UserAgentParser.__________________________(event.getUserAgent()));
        }
        return event;
    }
}
```

> 提示：方法名见 `db-course-flink/.../flink/utils/Ip2CityResolver.java` 与 `UserAgentParser.java`。

> **版本说明（重要）**：本项目 Flink 依赖版本是 **1.13.6**（见 `db-course-flink/pom.xml` 的 `<flink.version>1.13.6</flink.version>`），但**运行镜像**用的是 `flink-hadoop:1.12.7`（见 `deploy/helm/.../tenant` 及 CI 镜像）。也就是说：源码按 1.13.6 编译，部署到 1.12.7 镜像里跑（两者 API 高度兼容，老式 `FlinkKafkaConsumer` 在两个版本都能用）。后续看到"1.12"指的是运行镜像，"1.13.6"指的是 pom 依赖。

### 3.3 Sink 路径（`TrackEventEtlJob.java` 核心）

HDFS Sink 用的是 **`StreamingFileSink.forRowFormat` + `SimpleStringEncoder`** 写 **JSON 文本**（不是 Parquet bulk writer）。分桶策略是 `DateTimeBucketAssigner("yyyyMMdd/HH")`，与 Hive ODS 的分区 `(dt, hour)` 对齐。请补出 sink 路径与最后一步序列化。

```java
// TrackEventEtlJob.java （核心骨架，省略 Redis/MySQL 分支）
StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment();

// === Checkpoint: 120000ms = 2 分钟，EXACTLY_ONCE，取消作业保留 checkpoint ===
env.enableCheckpointing(120000);
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().enableExternalizedCheckpoints(
        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

// === Source: 老式 FlinkKafkaConsumer + 自定义反序列化（不是 KafkaSource builder）===
Properties kafkaProps = new Properties();
kafkaProps.setProperty("bootstrap.servers",
        params.get("bootstrap-servers",
                "kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092"));
kafkaProps.setProperty("group.id",
        params.get("group-id", "flink-track-etl"));
kafkaProps.setProperty("auto.offset.reset", "latest");

FlinkKafkaConsumer<TrackEvent> source = new FlinkKafkaConsumer<>(
        params.get("topic", "track-raw"),   // 实际运行时 DS 会传 track-raw-<id>
        new TrackEventDeserializationSchema(),
        kafkaProps);

DataStream<TrackEvent> stream = env
        .addSource(source)
        .name("Kafka Source").uid("kafka-source");

// === Transform: 过滤无效事件 → 水印（允许 5s 乱序）→ 富化 ===
DataStream<TrackEvent> cleaned = stream
        .filter(event -> event != null && event.getEventType() != null)
        .assignTimestampsAndWatermarks(
                WatermarkStrategy.<TrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((event, ts) ->
                                event.getEventTime() != null
                                        ? event.getEventTime()
                                                .atZone(ZoneId.systemDefault())
                                                .toInstant().toEpochMilli()
                                        : ts))
        .map(new EnrichmentFunction())
        .name("Enrichment").uid("enrichment");

// === Sink: HDFS JSON 流式落盘 ===
// 实际运行 DS 会传 --output-path 为你的学生目录
String outputPath = params.get("output-path",
        "hdfs://10.100.1.114:9000/warehouse/ods/track_event");

// TODO: 你来填 (1) —— outputPath 应该是上面那种 hdfs:// 路径，
//                    实际部署时 DS 会传 /db-course/<id>/warehouse/ods/track_event
//                    本地填空：请补上 SimpleStringEncoder 的字符集
StreamingFileSink<String> hdfsSink = StreamingFileSink
        .forRowFormat(new Path(________),
                new SimpleStringEncoder<String>("________"))
        .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
        .withRollingPolicy(
                DefaultRollingPolicy.builder()
                        .withRolloverInterval(TimeUnit.MINUTES.toMillis(10))
                        .withInactivityInterval(TimeUnit.MINUTES.toMillis(5))
                        .withMaxPartSize(128 * 1024 * 1024)   // 128MB
                        .build())
        .build();

// TODO: 你来填 (2) —— 把 TrackEvent 转成 JSON 字符串再交给 hdfsSink
//                    提示：TrackEvent 自带一个 toJson() 方法
cleaned.map(TrackEvent::________)
        .name("To JSON").uid("to-json")
        .addSink(hdfsSink)
        .name("HDFS Sink").uid("hdfs-sink");

env.execute("Track Event ETL Job (Flink 1.13.6)");
```

> ⚠️ 这段骨架刻意与真实源码一致：用 **`FlinkKafkaConsumer`**（不是新版 `KafkaSource` builder）；Sink 用 **`forRowFormat` + `SimpleStringEncoder`** 写 **JSON 文本**（不是 Parquet bulk writer）。这两点决定了下面的"已知差异"。

> 📝 **关于 checkpoint 模式（以代码为准）**：源码 `TrackEventEtlJob.java` line 47 的注释写着 `AT_LEAST_ONCE for simplicity with local state`，但 **line 49 实际是 `CheckpointingMode.EXACTLY_ONCE`**。注释是早期"先用最简模式跑通"留下的历史遗留错误，**以代码实际值为准：EXACTLY_ONCE**。练习时如果改到 `AT_LEAST_ONCE`，请同步把注释也改对——别再让注释和代码打架。

### 3.4 自检答案

| TODO | 答案 |
|------|------|
| 反序列化 | `MAPPER.readValue(record.value(), TrackEvent.class)` |
| 富化 city | `Ip2CityResolver.resolve(event.getIp())` |
| 富化 device/os | `UserAgentParser.detectDeviceType(...)` / `detectOsType(...)` |
| Sink path | `new Path(outputPath)` |
| Sink encoder | `new SimpleStringEncoder<String>("UTF-8")` |
| To JSON | `cleaned.map(TrackEvent::toJson)` |

---

## 4. 运行与验证

**在 DolphinScheduler 运行 Flink ETL workflow**

1. 打开 DolphinScheduler: `http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler`
2. 进入你的项目 `db-course-<id>`，找到 workflow `flink-streaming-etl`
3. 点 **运行**。DS 会通过公用 YARN 提交作业，topic 参数已自动设为 `track-raw-<id>`，output-path 自动设为 `/db-course/<id>/warehouse/ods/track_event`

**观察 Flink Web UI**

Flink 跑在公用 YARN，没有常驻 8081。在 **YARN RM Web UI** (`http://10.100.1.114:8088`) 的 Applications 列表里找到本作业的 `application_<ts>_<seq>`，点 Tracking URL 进 ApplicationMaster，就是 Flink WebUI。重点看：

- `Kafka Source` 算子的 **Records/sec**（实时吞吐）
- **Checkpoints** tab 的成功率与耗时（每 2 分钟一次，是否 RETAIN_ON_CANCELLATION）
- `HDFS Sink` 的 part 文件从 `in-progress` → `pending` → `finished` 的状态变化

**验证 HDFS 落盘**

```bash
# 在 K8s pod / jump host 上
hdfs dfs -ls /db-course/<id>/warehouse/ods/track_event/
# 应看到 yyyyMMdd/HH 形如 20260627/14 的分桶目录

hdfs dfs -ls /db-course/<id>/warehouse/ods/track_event/20260627/14/
# 看到 .part-<...>-0.in-progress 或 .part-<...>-0 文件

hdfs dfs -cat /db-course/<id>/warehouse/ods/track_event/20260627/14/.part-* | head -3
# 每行是一条 JSON 文本（注意是 JSON，不是 Parquet 二进制）
```

**验证 Hive ODS**

```bash
hive -e "
  MSCK REPAIR TABLE ods_track_event;
  SELECT dt, hour, event_type, COUNT(*) AS cnt
  FROM ods_track_event
  WHERE dt = '20260627'
  GROUP BY dt, hour, event_type
  ORDER BY dt, hour;
"
```

---

## 5. 观察与思考

### 思考 1：为什么这里用 JSON 而不是 Parquet？

> **⚠️ 已知差异（如实告诉学生）**：`config/hive-ddl.sql` 中 `ods_track_event` 声明 `STORED AS PARQUET`，但 Flink 实际写的是 **JSON 文本**（`.part-*` 文件不是 Parquet）。这是流式落盘与表格式声明不对齐的真实案例。
>
> - 流式作业每来一条写一条，JSON `SimpleStringEncoder` 是**追加友好**的（按行 append）；
> - Parquet 是**列式 + 块格式**，流式追加需要攒批、维护 row group、才能写出合法文件——老式 `forRowFormat` API 不支持。
>
> 结果：直接 `SELECT *` 可能因格式不匹配读不出数据。打通方式二选一：
> - 把 Flink sink 换成 BulkFormat 的 Parquet writer（更复杂，需要 `forBulkFormat`）；
> - 把 Hive 表改成 `STORED AS TEXTFILE` + JSON SerDe（更简单，牺牲列式压缩）。

### 思考 2：exactly-once 在这里意味着什么？

- `CheckpointingMode.EXACTLY_ONCE` + `RETAIN_ON_CANCELLATION`：作业取消（不是失败）时 checkpoint 保留，下次从同一个 savepoint 启动可以从上次提交的偏移量继续，不丢不重。
- 真正端到端 exactly-once 还需要 Sink 支持两阶段提交（这里 HDFS StreamingFileSink 只到 at-least-once）。教学价值：语义分层——source/exactly-once 不等于端到端 exactly-once。

### 思考 3：流式 vs 批处理

本实验 Flink **实时**消费 Kafka，秒级延迟；实验 4 Spark **批处理**在凌晨 02:00 一次性读 ODS 全天数据。两者都写 HDFS，但延迟、语义、复杂度完全不同。这就是 Lambda 架构的"实时层 vs 批处理层"。

---

## 下一步

ODS 有了实时落盘的数据（即使格式不完美），下一步进入 **实验 4: Spark 人群计算**，看批处理如何从 ODS 读出数据、提取标签、生成人群包。

- [实验 4: Spark 人群计算](04-spark-pipeline.md)
- [数据流全景（架构）](../architecture/data-flow.md)
- [Hive 表清单见 `config/hive-ddl.sql` / `architecture/data-flow.md`]
