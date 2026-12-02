package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.parquet.avro.ParquetAvroWriters;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;

import java.time.Duration;
import java.time.ZoneId;
import java.util.Properties;

/**
 * 实时腿的 Flink 作业（Flink 1.13.6 / JDK 8）。
 *
 * 链路：Kafka track-raw → 解析 → HBase id-mapping 富化 → 六个出口
 *   1. Kafka track-clean —— 富化后的 JSON，给下游消费者
 *   2. Parquet（ods.track_stream）—— 实时腿的落库，DWD 会和批腿 union 去重
 *   3. Redis 计数器 —— 小时级在线量（HyperLogLog）
 *   4. MySQL 实时日统计 —— t_rt_event_stats_daily
 *   5. MySQL 实时小时统计 —— t_rt_event_stats_hourly
 *   6. MySQL 分钟级在线设备 —— t_rt_online_devices（窗口内精确去重）
 *
 * 存储基座是 NFS 共享盘（file:///warehouse/...），与批腿同源：ods.track_stream
 * 就是数仓里的一张外表，LOCATION 指向那份共享盘。检查点/保存点仍走对象存储 ——
 * 那是作业自身的运行状态，不是数仓的数据（见 deploy/k8s/infra/flink-deploy.yaml
 * 的 flink-conf.yaml）。JM/TM 都必须把那个卷挂在 /warehouse，否则 sink 会安静地
 * 写进容器本地盘。
 */
public class TrackEventEtlJob {

    /** Timezone used to interpret event_time. 数据集里的时间是 UTC 墙钟值，
     *  按 UTC 解释 —— 按 Asia/Shanghai 解释会让水位线整体偏 8 小时。 */
    private static final ZoneId EVENT_TIME_ZONE = ZoneId.of("UTC");

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // 让 open() 里能拿到命令行参数（DimEnrichmentFunction 需要 HBase 地址）。
        // 不这么做就只能把 ZK 地址硬编码进类里，换个环境就得改代码重编译。
        env.getConfig().setGlobalJobParameters(params);

        // === Checkpoint config ===
        env.enableCheckpointing(120000);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(60000);
        env.getCheckpointConfig().setCheckpointTimeout(600000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // === Source: Kafka consumer ===
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers",
                params.get("bootstrap-servers", "kafka-svc:9092"));

        kafkaProps.setProperty("group.id",
                params.get("group-id", "flink-track-etl"));
        kafkaProps.setProperty("auto.offset.reset", "latest");

        FlinkKafkaConsumer<TrackEvent> source = new FlinkKafkaConsumer<>(
                params.get("topic", "track-raw"),
                new TrackEventDeserializationSchema(),
                kafkaProps);

        // ================================================================
        // IMPORTANT: Starting position
        // - When restoring from checkpoint/savepoint, Flink uses stored offsets.
        // - On FIRST run (no state), use group.id offset or earliest.
        // ================================================================
        String startPos = params.get("start-position", "group-offsets");
        switch (startPos) {
            case "earliest":
                source.setStartFromEarliest();
                break;
            case "latest":
                source.setStartFromLatest();
                break;
            default:
                // default: use committed group offsets
                break;
        }

        DataStream<TrackEvent> stream = env
                .addSource(source)
                .name("Kafka Source")
                .uid("kafka-source");

        // === Transform: filter + watermark + HBase id-mapping ===
        // 富化放在水位线之后：算子链里富化是纯逐条操作，不影响时间语义，
        // 但排在前面能让下游拿到的每条记录都已经带全属性（sink 不用各自再查一遍）。
        DataStream<TrackEvent> cleaned = stream
                .filter(event -> event != null && event.getEventType() != null)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<TrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, ts) ->
                                        event.getEventTime() != null
                                                ? event.getEventTime().atZone(EVENT_TIME_ZONE).toInstant().toEpochMilli()
                                                : ts)
                )
                .map(new DimEnrichmentFunction())
                .name("HBase id-mapping")
                .uid("dim-enrichment");

        // === Sink 1: Kafka track-clean（富化后的 JSON，下游消费者的入口）===
        FlinkKafkaProducer<TrackEvent> kafkaSink = new FlinkKafkaProducer<>(
                params.get("sink-topic", "track-clean"),
                new TrackEventSerializationSchema(),
                kafkaProps);
        cleaned.addSink(kafkaSink)
                .name("Kafka Sink")
                .uid("kafka-sink");

        // === Sink 2: Parquet → ods.track_stream（Hive 外表）===
        //
        // 为什么用 forReflectRecord(Class) 而不是 forGenericRecord(Schema)：
        //   历史坑 —— GenericRecord 在 Flink 里没有 TypeInformation，会退化成 Kryo
        //   序列化，作业一跑就炸。
        //   forReflectRecord 走 Avro 的 ReflectData 从 POJO 生成 schema，
        //   而 TrackEventRow 是一个合格的 Flink POJO（public 类 + public 无参构造 +
        //   public 字段），于是类型信息正常推导，不经过 Kryo。
        //   TrackEventRow 为什么只有公开字段、没有 getter，见那个类的注释 ——
        //   有 getter 会让 Parquet 列名从 event_id 变成 eventId。
        //
        // 分桶按**事件时间**切出 Hive 风格的分区目录 dt=YYYY-MM-DD，配合
        // MSCK REPAIR TABLE 让 ods.track_stream 认出分区。
        //
        // 刻意不用 DateTimeBucketAssigner：它按 currentProcessingTime() 分桶，
        // 而回放器是倍速补历史的，那样会把某一整天的数据写进"今天"的分区；
        // dwd-build 又是按事件日分区读的，于是那批数据永远读不到 ——
        // 作业照样 RUNNING，实时腿却一行都进不了 dwd_event。
        // 详见 EventTimeBucketAssigner 的类注释。
        //
        // 文件只在 checkpoint 完成时才 finalize 可见（bulk sink 的固有语义），
        // 所以刚起作业的头两分钟目录里看不到东西 —— 那是正常的，不是没写。
        //
        // 路径是本机路径：数仓在 NFS 共享盘上，JM/TM 都把它挂在 /warehouse。
        // 与批腿、Spark Thrift Server 一致，最终以表 LOCATION 为准
        // （file:///warehouse/ods/track_stream，见 config/hive-ddl.sql）。
        String outputPath = params.get("output-path",
                "file:///warehouse/ods/track_stream");

        StreamingFileSink<TrackEventRow> odsSink = StreamingFileSink
                .forBulkFormat(new Path(outputPath), ParquetAvroWriters.forReflectRecord(TrackEventRow.class))
                .withBucketAssigner(new EventTimeBucketAssigner())
                .build();

        cleaned.map(new TrackEventToRowMapper())
                .name("To ODS Row")
                .uid("to-ods-row")
                .addSink(odsSink)
                .name("Parquet Sink (ods.track_stream)")
                .uid("ods-parquet-sink");

        // === Sink 3: Redis counters ===
        cleaned.map(new TrackEventToCounterMapper())
                .addSink(new RedisCounterSink(params.get("redis-host", "redis-svc")))
                .name("Redis Counter Sink")
                .uid("redis-sink");

        // === Sink 4/5: MySQL 实时看板 ===
        String mysqlUrl = params.get("mysql-url",
                "jdbc:mysql://mysql-svc:3306/db_course_analytics?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC");
        String mysqlUser = params.get("mysql-user", "root");
        String mysqlPassword = params.get("mysql-password", "root");

        DataStream<TrackStatsRecord> statsStream = cleaned
                .flatMap(new TrackStatsAggregator())
                .name("Stats Aggregator")
                .uid("stats-aggregator");

        // ================================================================
        // 为什么是**处理时间**窗口，而不是事件时间 timeWindow()
        // ================================================================
        // 这两张实时表服务于「现在正在发生什么」，必须按墙钟每 5 分钟出数。
        // `timeWindow(Time.minutes(5))` 走 TumblingEventTimeWindows + EventTimeTrigger，
        // 只有水位线越过窗口末尾才关窗；而源端 parallelism=1，16 个 Kafka 分区在同一个
        // source subtask 里合成一条水位线（取各分区最小值）——**只要有一个分区空闲或落后，
        // 这条水位线就永久停在该分区最后一条事件的时间**。
        // 实测碰到过：8 小时读了 26 万条事件、水位线一动不动、两张统计表 0 写入，
        // 而 Parquet sink 按 checkpoint 滚动照旧落盘，于是 ODS「看着在长」、
        // 看板却停在批回填的最后一小时。
        // 换成处理时间后由 ProcessingTimeTrigger 按墙钟触发，不受水位线影响；
        // 行的 dt/hour 仍由 TrackStatsAggregator 从事件自身取，正确性不变
        // （只是"按处理时刻聚合"）。
        // ================================================================

        // daily：dt × event_name
        statsStream
                .keyBy(s -> s.getDt() + "|" + s.getEventName())
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .process(new StatsWindowFunction())
                .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword))
                .name("MySQL Realtime Daily Stats")
                .uid("mysql-rt-daily");

        // hourly：dt × hour × event_name（同一份 statsStream，只多一个 hour 维度）
        statsStream
                .keyBy(s -> s.getDt() + "|" + s.getHour() + "|" + s.getEventName())
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .process(new StatsWindowFunction())
                .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword, MysqlStatsSink.Granularity.HOURLY))
                .name("MySQL Realtime Hourly Stats")
                .uid("mysql-rt-hourly");

        // === Sink 6: MySQL 分钟级在线设备数（t_rt_online_devices）===
        //
        // 与上面两张统计表一样用处理时间窗口（水位线冻结的原因见上）：key 是
        // (dt, 事件时间的分钟)，窗口长度 1 分钟。窗口里把 deviceId 装进集合再计数，
        // 得到的是**精确去重**，不是 Redis HLL 的估计值；Redis 的小时级 HLL 保留不动。
        //
        // 注意 key 用的是事件时间里的 dt/minute，不是窗口的墙钟时间 —— 回放器以
        // 60x 加速（模拟 1 分钟 ≈ 墙钟 1 秒），但边界仍会漂移；用墙钟切会让同一
        // 事件分钟的设备被拆进两个窗口。窗口只决定"什么时候落盘"，不决定"是哪一分钟"。
        DataStream<TrackDeviceRecord> deviceStream = cleaned
                .flatMap(new TrackEventToDeviceMapper())
                .name("To Device-Minute")
                .uid("to-device-minute");

        deviceStream
                .keyBy(r -> r.getDt() + "|" + r.getMinuteOfDay())
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .process(new MinuteOnlineWindowFunction())
                .name("Minute Online Distinct")
                .uid("minute-online-distinct")
                .addSink(new MysqlOnlineDevicesSink(mysqlUrl, mysqlUser, mysqlPassword))
                .name("MySQL Realtime Online Devices")
                .uid("mysql-rt-online");

        env.execute("Track Event ETL Job (Flink 1.13)");
    }
}
