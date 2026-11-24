package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.avro.typeutils.AvroTypeInfo;
import org.apache.flink.formats.parquet.avro.ParquetAvroWriters;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;

import java.time.Duration;
import java.time.ZoneId;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Flink 1.12 streaming ETL job (JDK 8 compatible).
 *
 * Consumes TrackEvent JSON from Kafka track-raw,
 * cleanses/enriches, and writes to:
 * 1. Kafka track-clean (for downstream consumption)
 * 2. HDFS as JSON files (partitioned by dt/hour for Hive external table)
 * 3. Redis real-time counters
 * 4. MySQL heatmap grid + element ranking (t_heatmap_grid, t_heatmap_element)
 * 5. MySQL daily stats (t_track_stats_daily)
 */
public class TrackEventEtlJob {

    /** Timezone used to interpret event_time. dining-api sets event_time = LocalDateTime.now(),
     *  and the dining-api container runs in UTC, so event_time is already a UTC wall-clock value.
     *  Interpret it as UTC — NOT the business zone (Asia/Shanghai) — or watermarks drift 8h. */
    private static final ZoneId EVENT_TIME_ZONE = ZoneId.of("UTC");

    /** Avro schema mirroring ods.ods_track_event (snake_case columns, event_time as string).
     *  Written to Parquet so the Hive ODS table + Spark pipeline read it directly. */
    private static final String ODS_AVRO_SCHEMA =
            "{\"type\":\"record\",\"name\":\"TrackEvent\",\"namespace\":\"com.db.course\","
          + "\"fields\":["
          + "{\"name\":\"event_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"device_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"user_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"session_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"event_type\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"page_url\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"element_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"restaurant_id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"duration_ms\",\"type\":[\"null\",\"int\"],\"default\":null},"
          + "{\"name\":\"city\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"district\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"device_type\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"os_type\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"extra_data\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"event_time\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"ip\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"user_agent\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"referrer\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"utm_source\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"utm_medium\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"utm_campaign\",\"type\":[\"null\",\"string\"],\"default\":null}"
          + "]}";

    /**
     * Maps TrackEvent → Avro GenericRecord for the Parquet bulk sink.
     * Avro Schema is not Serializable, so it's parsed in open() (not captured
     * in a closure) and stored as transient (re-created on each TM after failover).
     */
    public static class TrackEventToAvroMapper extends RichMapFunction<TrackEvent, GenericRecord> {
        private transient Schema schema;

        @Override
        public void open(org.apache.flink.configuration.Configuration cfg) {
            schema = new Schema.Parser().parse(ODS_AVRO_SCHEMA);
        }

        @Override
        public GenericRecord map(TrackEvent te) throws Exception {
            GenericRecord rec = new GenericData.Record(schema);
            rec.put("event_id", te.getEventId());
            rec.put("device_id", te.getDeviceId());
            rec.put("user_id", te.getUserId());
            rec.put("session_id", te.getSessionId());
            rec.put("event_type", te.getEventType());
            rec.put("page_url", te.getPageUrl());
            rec.put("element_id", te.getElementId());
            rec.put("restaurant_id", te.getRestaurantId());
            rec.put("duration_ms", te.getDurationMs());
            rec.put("city", te.getCity());
            rec.put("district", te.getDistrict());
            rec.put("device_type", te.getDeviceType());
            rec.put("os_type", te.getOsType());
            rec.put("extra_data", te.getExtraData());
            rec.put("event_time", te.getEventTime() != null ? te.getEventTime().toString() : null);
            rec.put("ip", te.getIp());
            rec.put("user_agent", te.getUserAgent());
            rec.put("referrer", te.getReferrer());
            rec.put("utm_source", te.getUtmSource());
            rec.put("utm_medium", te.getUtmMedium());
            rec.put("utm_campaign", te.getUtmCampaign());
            return rec;
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // === Checkpoint config (AT_LEAST_ONCE for simplicity with local state) ===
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

        // === Transform: filter + enrich ===
        DataStream<TrackEvent> cleaned = stream
                .filter(event -> event != null && event.getEventType() != null)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<TrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, ts) ->
                                        event.getEventTime() != null
                                                ? event.getEventTime().atZone(EVENT_TIME_ZONE).toInstant().toEpochMilli()
                                                : ts)
                )
                .map(new EnrichmentFunction())
                .name("Enrichment")
                .uid("enrichment");

        // === Sink 1: Kafka track-clean (JSON, for downstream consumers) ===
        FlinkKafkaProducer<TrackEvent> kafkaSink = new FlinkKafkaProducer<>(
                params.get("sink-topic", "track-clean"),
                new TrackEventSerializationSchema(),
                kafkaProps);
        cleaned.addSink(kafkaSink)
                .name("Kafka Sink")
                .uid("kafka-sink");

        // === Sink 2: HDFS Parquet (Hive ODS external table) ===
        // Bulk Parquet via Avro GenericRecord so columns are snake_case (match ods.ods_track_event)
        // and Spark reads columnar, compacted data. Replaces the prior text/row sink that created
        // ~46k tiny orphaned files. Default output uses the HA nameservice.
        String outputPath = params.get("output-path",
                "hdfs://serverless-yarn-hdfs/warehouse/ods/track_event");

        // Text sink (JSON rows) — Flink writes text; Spark CompactionJob converts
        // text→Parquet for the ODS table. (Flink bulk-Parquet sink hit GenericRecord
        // serialization issues with Kryo; text + Spark conversion is the reliable split.)
        StreamingFileSink<String> hdfsSink = StreamingFileSink
                .forRowFormat(new Path(outputPath), new SimpleStringEncoder<String>("UTF-8"))
                .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();
        cleaned.map(TrackEvent::toJson)
                .name("To JSON")
                .uid("to-json")
                .addSink(hdfsSink)
                .name("HDFS Sink")
                .uid("hdfs-sink");

        // === Sink 3: Redis counters ===
        cleaned.map(new TrackEventToCounterMapper())
                .addSink(new RedisCounterSink(params.get("redis-host", "redis-svc")))
                .name("Redis Counter Sink")
                .uid("redis-sink");

        // === Sink 4: MySQL heatmap grid + element ranking ===
        DataStream<HeatmapGridPoint> heatmapStream = cleaned
                .flatMap(new HeatmapAggregator())
                .name("Heatmap Aggregator")
                .uid("heatmap-aggregator");

        String mysqlUrl = params.get("mysql-url",
                "jdbc:mysql://mysql-svc:3306/db_course_dining?useSSL=false&allowPublicKeyRetrieval=true");
        String mysqlUser = params.get("mysql-user", "dbcourse");
        String mysqlPassword = params.get("mysql-password", "dbcourse123");

        // Key by dt|pageUrl|gridX|gridY, window 5min, reduce to sum click_count
        //
        // === 为什么是处理时间窗口，而不是 timeWindow() ===
        // 下面三个 MySQL 看板 sink（热力网格 / 日统计 / 小时统计）为「现在正在发生什么」服务，
        // 必须按**墙钟**每 5 分钟出数。`timeWindow(Time.minutes(5))` 在事件时间语义下会走
        // TumblingEventTimeWindows + EventTimeTrigger，只有水位线越过窗口末尾才关窗；而源端
        // parallelism=1、16 个 Kafka 分区在同一个 source subtask 里合成一条水位线（取各分区最小值），
        // **只要有一个分区空闲或落后，这条水位线就永久停在该分区最后一条事件的时间** ——
        // 实测堆上出现过：8 小时读了 26 万条事件、水位线一动不动、两张统计表 0 写入，
        // 而文本 sink 按 checkpoint 滚动照旧落盘，于是 ODS「看着在长」、看板却停在批回填的最后一小时。
        // 换成处理时间后窗口由 ProcessingTimeTrigger 按墙钟触发，不受水位线影响；
        // 行的 dt/hour 仍由 TrackStatsAggregator 从事件自身取，正确性不变（只是"按处理时刻聚合"）。
        heatmapStream
                .keyBy(h -> h.getDt() + "|" + h.getPageUrl() + "|" + h.getGridX() + "|" + h.getGridY())
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .reduce((a, b) -> {
                    a.setClickCount(a.getClickCount() + b.getClickCount());
                    return a;
                })
                .addSink(new MysqlHeatmapSink(mysqlUrl, mysqlUser, mysqlPassword))
                .name("MySQL Heatmap Sink")
                .uid("mysql-heatmap-sink");

        // === Sink 5: MySQL daily stats ===
        DataStream<TrackStatsRecord> statsStream = cleaned
                .flatMap(new TrackStatsAggregator())
                .name("Stats Aggregator")
                .uid("stats-aggregator");

        statsStream
                .keyBy(s -> s.getDt() + "|" + s.getPageUrl() + "|" + s.getEventType())
                // 处理时间窗口，理由见上方热力网格处的注释（事件时间窗口会被空闲分区冻住水位线）
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .process(new StatsWindowFunction())
                .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword))
                .name("MySQL Stats Sink")
                .uid("mysql-stats-sink");

        // === Sink 6: MySQL hourly stats ===
        // 与 daily 同一份 statsStream，只多一个 hour 维度：看板「今日按小时趋势」需要小时粒度，
        // 而 t_track_stats_daily 没有小时列；小时表同时被批处理回填（dwd → t_track_stats_hourly），
        // 实时/历史两条路都指向同一张表。键形状 4 段，StatsWindowFunction 按段数区分粒度。
        statsStream
                .keyBy(s -> s.getDt() + "|" + s.getHour() + "|" + s.getPageUrl() + "|" + s.getEventType())
                // 处理时间窗口：「今日按小时趋势」必须跟墙钟走（理由见上方热力网格处的注释）
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .process(new StatsWindowFunction())
                .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword, MysqlStatsSink.Granularity.HOURLY))
                .name("MySQL Hourly Stats Sink")
                .uid("mysql-hourly-stats-sink");

        env.execute("Track Event ETL Job (Flink 1.12)");
    }
}
