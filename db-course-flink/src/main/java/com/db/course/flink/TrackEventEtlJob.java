package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.parquet.avro.ParquetAvroWriters;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.CheckpointRollingPolicy;

import java.io.IOException;
import java.time.Duration;

/**
 * Flink streaming ETL job that consumes TrackEvent messages from Kafka,
 * cleanses/enriches them, and writes to:
 * 1. HDFS as Parquet files (partitioned by dt/hour for Hive external table)
 * 2. Redis real-time counters (total, per-type, online HLL)
 */
public class TrackEventEtlJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // === Checkpoint configuration (EXACTLY_ONCE semantics) ===
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointingMode(
                CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setCheckpointTimeout(600000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // RocksDB state backend
        env.setStateBackend(new EmbeddedRocksDBStateBackend());
        env.getCheckpointConfig().setCheckpointStorage("hdfs:///flink/checkpoints");

        // === Source: Kafka (new KafkaSource API) ===
        KafkaSource<TrackEvent> source = KafkaSource.<TrackEvent>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("track-raw")
                .setGroupId("flink-track-etl")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new TrackEventDeserializationSchema())
                .build();

        DataStream<TrackEvent> stream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // === Transform: filter null events + enrich ===
        DataStream<TrackEvent> cleaned = stream
                .filter(event -> event != null && event.getEventType() != null)
                .map(new EnrichmentFunction());

        // === Sink 1: HDFS Parquet (Hive external table format) ===
        String outputPath = "hdfs:///warehouse/ods/track_event";

        final FileSink<TrackEvent> hdfsSink = FileSink
                .forBulkFormat(
                        new Path(outputPath),
                        ParquetAvroWriters.forReflectRecord(TrackEvent.class))
                .withBucketAssigner(new DateTimeBucketAssigner<>("yyyyMMdd/HH"))
                .withRollingPolicy(
                        new TrackEventRollingPolicy(
                                MemorySize.ofMebiBytes(128).getBytes(),
                                Duration.ofMinutes(10).toMillis(),
                                Duration.ofMinutes(5).toMillis()))
                .build();

        cleaned.sinkTo(hdfsSink).name("HDFS Parquet Sink");

        // === Sink 2: Redis real-time counters ===
        cleaned.map(new TrackEventToCounterMapper())
                .addSink(new RedisCounterSink()).name("Redis Counter Sink");

        env.execute("Track Event ETL Job");
    }

    /**
     * Custom rolling policy that mimics the behavior of the old DefaultRollingPolicy.
     * Rolls files based on: max partition size, rollover interval, and inactivity interval.
     */
    public static class TrackEventRollingPolicy extends CheckpointRollingPolicy<TrackEvent, String> {

        private static final long serialVersionUID = 1L;

        private final long maxPartSize;
        private final long rolloverIntervalMillis;
        private final long inactivityIntervalMillis;

        public TrackEventRollingPolicy(long maxPartSize, long rolloverIntervalMillis,
                                       long inactivityIntervalMillis) {
            this.maxPartSize = maxPartSize;
            this.rolloverIntervalMillis = rolloverIntervalMillis;
            this.inactivityIntervalMillis = inactivityIntervalMillis;
        }

        @Override
        public boolean shouldRollOnEvent(PartFileInfo<String> partFileInfo,
                                          TrackEvent event) throws IOException {
            return partFileInfo.getSize() > maxPartSize;
        }

        @Override
        public boolean shouldRollOnProcessingTime(PartFileInfo<String> partFileInfo,
                                                   long currentProcessingTime) {
            return currentProcessingTime - partFileInfo.getCreationTime()
                    > rolloverIntervalMillis;
        }

        @Override
        public boolean shouldRollOnCheckpoint(PartFileInfo<String> partFileInfo) {
            return System.currentTimeMillis() - partFileInfo.getLastUpdateTime()
                    > inactivityIntervalMillis;
        }
    }
}
