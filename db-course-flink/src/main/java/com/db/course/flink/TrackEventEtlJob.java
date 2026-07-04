package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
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
                params.get("bootstrap-servers", "kafka-svc.bigdata-infra-mxk.svc.cluster.local:9092"));
        // Per-student isolation: --student-id drives Redis key prefix (track:counter:total:<studentId>:<dt>)
        // and is independent of the Kafka consumer group (--group-id).
        String studentId = params.get("student-id", "");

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
                                                ? event.getEventTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()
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

        // === Sink 2: HDFS JSON (Hive external table format) ===
        String outputPath = params.get("output-path",
                "hdfs://10.100.1.114:9000/warehouse/ods/track_event");

        StreamingFileSink<String> hdfsSink = StreamingFileSink
                .forRowFormat(new Path(outputPath),
                        new SimpleStringEncoder<String>("UTF-8"))
                .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
                .withRollingPolicy(
                        DefaultRollingPolicy.builder()
                                // Roll hourly (not every 10 min) to avoid creating a flood of
                                // tiny files per (dt/hour) bucket × parallel subtask — the prior
                                // 10-min roll produced ~46k small files (~45MB avg) in the ODS path,
                                // bloating the NameNode. Files still close at 128MB max part size.
                                .withRolloverInterval(TimeUnit.MINUTES.toMillis(60))
                                .withInactivityInterval(TimeUnit.MINUTES.toMillis(15))
                                .withMaxPartSize(128 * 1024 * 1024) // 128MB
                                .build())
                .build();

        // Convert TrackEvent to JSON string for HDFS sink
        cleaned.map(TrackEvent::toJson)
                .name("To JSON")
                .uid("to-json")
                .addSink(hdfsSink)
                .name("HDFS Sink")
                .uid("hdfs-sink");

        // === Sink 3: Redis counters ===
        // studentId injects the per-student key prefix so counters don't collide
        // across students sharing the same Redis instance. Empty studentId falls
        // back to the legacy key (track:counter:total:<dt>) for backward compatibility.
        cleaned.map(new TrackEventToCounterMapper())
                .addSink(new RedisCounterSink(studentId))
                .name("Redis Counter Sink")
                .uid("redis-sink");

        // === Sink 4: MySQL heatmap grid + element ranking ===
        DataStream<HeatmapGridPoint> heatmapStream = cleaned
                .flatMap(new HeatmapAggregator())
                .name("Heatmap Aggregator")
                .uid("heatmap-aggregator");

        String mysqlUrl = params.get("mysql-url",
                "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.cluster.local:3306/db_course_dining?useSSL=false&allowPublicKeyRetrieval=true");
        String mysqlUser = params.get("mysql-user", "dbcourse");
        String mysqlPassword = params.get("mysql-password", "dbcourse123");

        // Key by dt|pageUrl|gridX|gridY, window 5min, reduce to sum click_count
        heatmapStream
                .keyBy(h -> h.getDt() + "|" + h.getPageUrl() + "|" + h.getGridX() + "|" + h.getGridY())
                .timeWindow(Time.minutes(5))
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
                .timeWindow(Time.minutes(5))
                .process(new StatsWindowFunction())
                .addSink(new MysqlStatsSink(mysqlUrl, mysqlUser, mysqlPassword))
                .name("MySQL Stats Sink")
                .uid("mysql-stats-sink");

        env.execute("Track Event ETL Job (Flink 1.12)");
    }
}
