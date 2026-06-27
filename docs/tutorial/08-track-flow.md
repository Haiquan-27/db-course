# 教程 8: 埋点数据流 — 浏览器到数据仓库的完整旅程

> 目标: 理解一条埋点事件从用户浏览器出发，经过 API → 日志 → Flume → Kafka → Flink → HDFS → Hive 的完整数据流。

---

## 1. 数据流全景

```
浏览器 (dine-tracker.js)
    │
    │ POST /api/v1/track/event
    ▼
SpringBoot (TrackController)
    │
    ├── 1. 生成 event_id (雪花算法)
    ├── 2. 写 MySQL t_track_event (基线对比)
    ├── 3. 异步写 Logback 日志文件 ─────────────┐
    ├── 4. 更新 Redis 实时计数                    │
    └── 5. 响应客户端 (< 5ms)                    │
                                                │
                    ┌───────────────────────────┘
                    ▼
    Logback 日志文件 /var/log/db-course/track/events.log
                    │
                    │ Flume Spooldir Source (监控目录)
                    ▼
    Flume Agent (File Channel + Kafka Sink)
                    │
                    │ 推送消息到 Kafka
                    ▼
    Kafka Topic: track-raw (16 partitions)
                    │
                    │ Flink 实时消费
                    ▼
    Flink ETL Job (解析 → 清洗 → 补全 → 分区)
                    │
                    ├──→ Redis 实时计数器 (HyperLogLog + Sorted Set)
                    │
                    └──→ HDFS JSON 文本文件 (/warehouse/ods/track_event/yyyyMMdd/HH/)
                           │  (forRowFormat + SimpleStringEncoder 写 JSON,
                           │   注意: Hive DDL 却声明 STORED AS PARQUET — 见 §5/§6 说明)
                           │ Hive 外部表映射
                           ▼
                    Hive ods_track_event (学生可SQL查询)
```

---

## 2. Logback 日志配置

SpringBoot 使用 Logback 将埋点事件写到本地日志文件，供 Flume 采集。

```xml
<!-- db-course-dining/resources/logback-spring.xml -->
<configuration>
    <!-- 埋点专用日志: 一行一条 JSON
         采用 FixedWindow + SizeBased: 仅当日志超过 64MB 时才滚动,
         避免 inode 频繁变化导致 Flume TAILDIR 跟踪失效。 -->
    <appender name="TRACK_FILE" class="ch.qos.logback.core.rolling.RollingFileAppender">
        <file>/var/log/db-course/track/events.log</file>
        <rollingPolicy class="ch.qos.logback.core.rolling.FixedWindowRollingPolicy">
            <fileNamePattern>/var/log/db-course/track/events.%i.log</fileNamePattern>
            <minIndex>1</minIndex>
            <maxIndex>5</maxIndex>
        </rollingPolicy>
        <triggeringPolicy class="ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy">
            <maxFileSize>64MB</maxFileSize>
        </triggeringPolicy>
        <encoder>
            <!-- 只有消息内容, 没有时间戳/级别等 (Flume 需要纯JSON) -->
            <pattern>%msg%n</pattern>
        </encoder>
    </appender>

    <!-- 埋点 Logger, 单独输出 -->
    <logger name="TRACK_LOGGER" level="INFO" additivity="false">
        <appender-ref ref="TRACK_FILE"/>
    </logger>
</configuration>
```

**日志内容示例** (每行一条JSON):

```json
{"event_id":"e_20260605A3F2B9C","device_id":"d_A3F2B9C01D04","user_id":"u_B4E3A1D02C05","event_type":"page_view","page_url":"/restaurant/r_001","restaurant_id":"r_001","duration_ms":45000,"city":"上海","district":"浦东新区","device_type":"mobile","os_type":"ios","extra_data":"{\"source\":\"ad_banner\"}","event_time":"2026-06-05T18:30:00.000Z"}
```

**关键设计要点**:
- 每行一条完整的 JSON，Flume 按行读取
- 无多余前缀 (时间戳/级别)，减少解析开销
- 采用 **FixedWindow + SizeBased** 滚动: 仅当单文件超过 **64MB** 才滚动 (而非按时间), 历史文件名 `events.%i.log` (最多保留 5 个窗口)。这样 inode 不频繁变化, 配合 Flume TAILDIR 采集更稳定。

```bash
# 查看实时日志 (相当于实时监控埋点)
tail -f /var/log/db-course/track/events.log

# 统计当前日志行数
wc -l /var/log/db-course/track/events.log
```

---

## 3. Flume: Spooldir → Kafka 管道

### 3.1 配置详解

```properties
# config/flume-track.conf
# Agent 名称: a1
a1.sources = r1
a1.sinks = k1
a1.channels = c1

# === Source: Spooldir (监控日志目录) ===
a1.sources.r1.type = spooldir
a1.sources.r1.spoolDir = /var/log/db-course/track/
a1.sources.r1.batchSize = 1000
a1.sources.r1.inputCharset = UTF-8
a1.sources.r1.deletePolicy = never    # 处理完不改动源文件
a1.sources.r1.fileHeader = false

# === Channel: File Channel (持久化, 崩溃不丢数据) ===
a1.channels.c1.type = file
a1.channels.c1.checkpointDir = /var/lib/flume/checkpoint
a1.channels.c1.dataDirs = /var/lib/flume/data
a1.channels.c1.capacity = 1000000         # 队列容量
a1.channels.c1.transactionCapacity = 5000 # 每事务处理量

# === Sink: Kafka (推送消息队列) ===
a1.sinks.k1.type = org.apache.flume.sink.kafka.KafkaSink
a1.sinks.k1.kafka.topic = track-raw
a1.sinks.k1.kafka.bootstrap.servers = localhost:9092
a1.sinks.k1.kafka.producer.acks = 1
a1.sinks.k1.kafka.producer.compression.type = snappy
a1.sinks.k1.kafka.producer.batch.size = 16384
a1.sinks.k1.kafka.producer.linger.ms = 5
a1.sinks.k1.flumeBatchSize = 1000
```

### 3.2 启动 Flume

```bash
# 启动 Flume Agent
flume-ng agent \
  --name a1 \
  --conf config/ \
  --conf-file config/flume-track.conf \
  -Dflume.root.logger=INFO,console

# 验证 Flume 日志 (应看到 Kafka Sink 启动)
tail -f /var/log/flume/flume.log
```

**Flume 各组件职责**:

| 组件 | 类型 | 职责 |
|------|------|------|
| Source | Spooldir | 监控目录中的文件，读取新行 |
| Channel | File | 缓冲数据到本地磁盘，保证不丢 |
| Sink | Kafka Sink | 将数据推送到 Kafka 指定 Topic |

---

## 4. Kafka: 主题设计与分区策略

### 4.1 创建 Topic

```bash
# 创建 Kafka Topic
kafka-topics.sh --create \
  --topic track-raw \
  --partitions 16 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092

# 查看 Topic 详情
kafka-topics.sh --describe \
  --topic track-raw \
  --bootstrap-server localhost:9092

# 预期输出:
# Topic: track-raw  PartitionCount: 16
#   Topic: track-raw  Partition: 0  Leader: 0 ...
#   Topic: track-raw  Partition: 1  Leader: 0 ...
#   ... (共 16 个分区)
```

### 4.2 分区策略

```
Key: YYYYMMDDHH (如 2026060518)
→ 同一小时的数据进入同一分区
→ 保证同一小时的埋点事件有序

16 分区设计原因:
  - 单分区 ~3000 msg/s → 16分区 ~48000 msg/s
  - 匹配 Flink 并行度 16
  - 覆盖晚高峰 ~25000 QPS
```

```bash
# 控制台消费者 (查看实时消息)
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic track-raw \
  --from-beginning \
  --max-messages 5

# 消费到的消息 (每行一条 JSON):
{"event_id":"e_20260605A3F2B9C","device_id":"d_A3F2B9C01D04","event_type":"page_view",...}
{"event_id":"e_20260605A3F2B9D","device_id":"d_A3F2B9C01D04","event_type":"click",...}
```

### 4.3 Kafka 在这个架构中的作用

| 特性 | 说明 |
|------|------|
| 削峰填谷 | 晚高峰 25000 QPS → Kafka 缓冲 → Flink 匀速消费 |
| 多消费者 | Flink 消费做 ETL, 另一消费者可做实时告警 |
| 回溯重放 | 修改 Flink 逻辑后可从头消费历史数据 |
| 数据持久化 | 默认保留 7 天，支持故障恢复 |

---

## 5. Flink: 流式 ETL Job

### 5.1 Job 架构

```java
// TrackEventEtlJob.java — 核心 ETL 逻辑 (Flink 1.12 / 老式 connector API)

public class TrackEventEtlJob {
    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // === Checkpoint (EXACTLY_ONCE, 120s) ===
        env.enableCheckpointing(120000);   // 120000ms = 2 分钟
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // === Source: 老式 FlinkKafkaConsumer + 自定义反序列化 schema ===
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", params.get("bootstrap-servers", "...:9092"));
        kafkaProps.setProperty("group.id", params.get("group-id", "flink-track-etl"));
        kafkaProps.setProperty("auto.offset.reset", "latest");

        FlinkKafkaConsumer<TrackEvent> source = new FlinkKafkaConsumer<>(
            params.get("topic", "track-raw"),
            new TrackEventDeserializationSchema(),   // JSON → TrackEvent (非 KafkaSource builder)
            kafkaProps);

        DataStream<TrackEvent> stream = env.addSource(source).name("Kafka Source");

        // === Transform: 过滤 → 水印 → 补全 ===
        DataStream<TrackEvent> cleaned = stream
            .filter(e -> e != null && e.getEventType() != null)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<TrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withTimestampAssigner((e, ts) -> /* epoch millis */))
            .map(new EnrichmentFunction());

        // === Sink 1: HDFS —— forRowFormat + SimpleStringEncoder, 写的是 JSON 文本 (不是 Parquet) ===
        StreamingFileSink<String> hdfsSink = StreamingFileSink
            .forRowFormat(new Path(outputPath), new SimpleStringEncoder<String>("UTF-8"))
            .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
            .withRollingPolicy(DefaultRollingPolicy.builder()
                .withRolloverInterval(TimeUnit.MINUTES.toMillis(10))
                .withInactivityInterval(TimeUnit.MINUTES.toMillis(5))
                .withMaxPartSize(128 * 1024 * 1024)   // 128MB
                .build())
            .build();
        cleaned.map(TrackEvent::toJson).addSink(hdfsSink);   // 序列化为 JSON 文本写入

        // === Sink 2: Redis 实时计数 ===
        cleaned.map(new TrackEventToCounterMapper())
               .addSink(new RedisCounterSink(studentId));

        env.execute("Track Event ETL Job (Flink 1.12)");
    }
}
```

> **⚠️ 已知差异 (供学生注意)**: `config/hive-ddl.sql` 中 `ods_track_event` 声明为 `STORED AS PARQUET`, 但 Flink 实际用的是 `StreamingFileSink.forRowFormat + SimpleStringEncoder` 写 **JSON 文本** (`.part-...` 文件不是 Parquet)。这意味着 Hive 外部表直接 `SELECT *` 可能因格式不匹配而读不出数据——教学时可作为"流式 sink 与表格式声明需对齐"的一个真实案例。

### 5.2 补全逻辑 (EnrichmentFunction)

```java
static class EnrichmentFunction implements MapFunction<TrackEvent, TrackEvent> {
    @Override
    public TrackEvent map(TrackEvent event) {
        // 1. 如果前端已上报 city/device_type, 直接透传
        // 2. 否则通过 IP 库 / UA 库补全
        if (event.getCity() == null && event.getIp() != null) {
            event.setCity(Ip2CityResolver.resolve(event.getIp()));
        }
        return event;
    }
}
```

### 5.3 启动 Flink Job

```bash
# 提交 Flink 作业到公用 YARN (Flink 不在 k8s 内跑集群, 而是提交到 YARN SESSION/PER-JOB)
flink run -m yarn-cluster \
  -c com.db.course.flink.TrackEventEtlJob \
  db-course-flink/target/db-course-flink-1.0.0.jar
```

> **注意 Web UI**: Flink 跑在公用 YARN 上, 集群内**没有常驻的 JobManager Web UI**。
> - 不要去找 `http://localhost:8081` —— 8081 是 crowd-api 的端口, 不是 Flink。
> - 作业的 JM 通过 **YARN ApplicationMaster 代理** 暴露, 地址形如:
>   `http://<rm-proxy>:8088/proxy/<application_id>/` (例: `http://10.100.1.114:8088/proxy/application_169..._0001/`)。
> - 先在 YARN RM Web UI (`:8088`) 的 Applications 列表里找到这个 `application_id`, 再点 Tracking URL 进 AM 即 Flink WebUI。

---

## 6. Hive 外部表映射

### 6.1 为什么用外部表

```
外部表 (EXTERNAL) vs 内部表 (MANAGED):

外部表:
  - Hive 不管理数据生命周期
  - 删除表不会删 HDFS 文件
  - Flink 直接写 HDFS → Hive 自动可见 (前提: 文件格式与 STORED AS 声明一致, 见下方说明)
  - 适合与 Flink/Spark 共享数据

内部表:
  - Hive 完全管理数据
  - 删除表会删 HDFS 文件和元数据
  - 适合 Hive 独占的数据
```

### 6.2 创建外部表

```sql
CREATE EXTERNAL TABLE ods_track_event (
    event_id        STRING,
    device_id       STRING,
    user_id         STRING,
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
    event_time      STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs:///warehouse/ods/track_event';
```

> **⚠️ 格式一致性提示**: 这份 DDL (来自 `config/hive-ddl.sql`) 声明 `STORED AS PARQUET`, 但当前 Flink `TrackEventEtlJob` 实际用 `forRowFormat + SimpleStringEncoder` 写 **JSON 文本** (见 §5)。两者格式不匹配, 直接 `SELECT *` 会读不出数据。教学时可作为"流式 sink 与 Hive 表声明需对齐"的真实案例; 如需打通, 要么把 Flink sink 换成 BulkFormat 的 Parquet writer, 要么把 Hive 表改成 `STORED AS TEXTFILE` + JSON SerDe。

### 6.3 分区发现

Flink 写入新分区后，Hive 不会自动识别。需要手动或定时添加分区：

```sql
-- 方式1: MSCK REPAIR (扫描 HDFS 目录, 自动注册分区)
MSCK REPAIR TABLE ods_track_event;

-- 方式2: 手动添加分区
ALTER TABLE ods_track_event ADD PARTITION (dt='20260605', hour='18');
```

---

## 7. Redis 实时计数器

Flink 在处理数据的同时，更新 Redis 中的实时指标：

```
# 事件计数 (Sorted Set, 按小时统计)
Key:   track:counter:page_view:20260605
Value: { "2026060518": 125000, "2026060519": 98000 }
TTL:   7天

# 在线设备 (HyperLogLog, 去重计数)
Key:   track:online:2026060518
Value: ~230万 (近似值)
TTL:   24小时
```

```bash
# 查看实时计数
docker exec db-course-redis redis-cli ZRANGE "track:counter:page_view:20260605" 0 -1 WITHSCORES

# 查看在线设备数
docker exec db-course-redis redis-cli PFCOUNT "track:online:2026060518"
```

---

## 8. 验证数据在各阶段

### 阶段1: 验证埋点日志

```bash
# SpringBoot 日志文件
tail -5 /var/log/db-course/track/events.log
# 应看到 JSON 行
```

### 阶段2: 验证 Kafka

```bash
# 消费 Kafka 消息
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic track-raw \
  --from-beginning \
  --max-messages 3
# 应看到与日志文件相同的 JSON
```

### 阶段3: 验证 HDFS

```bash
# 查看 Flink 写入的文件 (forRowFormat 按日期/小时分桶, 路径形如 yyyyMMdd/HH)
hdfs dfs -ls /warehouse/ods/track_event/20260605/18/
# 应看到 .part-* 文件, 内容是 JSON 文本 (SimpleStringEncoder 写出, 非 Parquet)
# 可直接取一个文件验证内容:
hdfs dfs -cat /warehouse/ods/track_event/20260605/18/.part-*.0 | head -3
```

### 阶段4: 验证 Hive

```bash
# 进入 Hive 命令行
hive

# 修复分区
hive> MSCK REPAIR TABLE ods_track_event;

# 查询数据
hive> SELECT dt, hour, event_type, COUNT(*) as cnt
      FROM ods_track_event
      WHERE dt = '20260605'
      GROUP BY dt, hour, event_type
      ORDER BY dt, hour;
```

### 阶段5: 验证 Redis

```bash
# 实时计数
docker exec db-course-redis redis-cli --scan --pattern 'track:counter:*'
```

---

## 9. 端到端验证脚本

```bash
#!/bin/bash
# 验证埋点数据端到端流程

echo "=== 1. 发送测试埋点 ==="
curl -s -X POST http://localhost:8080/api/v1/track/event \
  -H "Content-Type: application/json" \
  -d '{"device_id":"d_test_valid","event_type":"page_view","page_url":"/test","event_time":"2026-06-05T12:00:00Z"}'

echo "=== 2. 检查日志文件 ==="
tail -1 /var/log/db-course/track/events.log | grep "d_test_valid"
echo "  结果: $?"

echo "=== 3. 检查 Kafka ==="
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic track-raw --max-messages 1 --timeout-ms 5000 | grep "d_test_valid"
echo "  结果: $?"

echo "=== 4. 检查 HDFS (等待 Flink 写入, 可能需要几分钟) ==="
hdfs dfs -ls /warehouse/ods/track_event/dt=20260605/ 2>/dev/null && echo "  HDFS 文件存在" || echo "  HDFS 暂未写入"

echo "=== 5. 检查 Hive ==="
hive -e "MSCK REPAIR TABLE ods_track_event; SELECT COUNT(*) FROM ods_track_event WHERE dt='20260605';"

echo "=== 6. 检查 Redis ==="
docker exec db-course-redis redis-cli GET "track:counter:page_view:20260605" && echo "Redis 计数存在" || echo "Redis 暂无计数"
```

---

## 10. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| Flume 检测不到日志文件 | 目录权限或路径错误 | `chmod 755 /var/log/db-course/track/` |
| Kafka 消息为空 | Flume 配置错误 | 检查 `flume-track.conf` 的 topic 名称 |
| Flink 无法连接 Kafka | bootstrap.servers 配置错误 | 确认 Kafka 监听端口 9092 |
| Hive 查询不到数据 | 分区未修复 | 执行 `MSCK REPAIR TABLE` |
| Parquet 文件乱码 | 直接 cat 了二进制文件 | 使用 `parquet-tools cat file.parquet` |

---

## 下一步

了解了完整数据流后，进入 [教程 9: Hive 数据仓库](09-hive-warehouse.md) 学习 ODS/DWD/DWS/ADS 四层架构。
