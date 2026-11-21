package com.db.course.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * ETL job: Kafka track-raw → Hive ods.ods_track_event (ORC, partitioned by dt/hour).
 *
 * Consumes TrackEvent JSON from Kafka, validates and cleanses, writes to Hive ODS.
 * Fallback mode: if Kafka is empty, uses bundled seed data to populate the table
 * so downstream TagExtractionJob and CrowdComputeJob can still run.
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.KafkaToOdsJob \
 *     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
 *     db-course-spark.jar --dt 20260611 --bootstrap-servers n2:9092
 */
object KafkaToOdsJob {

  private val TRACK_EVENT_SCHEMA = StructType(Seq(
    StructField("event_id", StringType),
    StructField("device_id", StringType),
    StructField("user_id", StringType),
    StructField("session_id", StringType),
    StructField("event_type", StringType),
    StructField("page_url", StringType),
    StructField("element_id", StringType),
    StructField("restaurant_id", StringType),
    StructField("duration_ms", IntegerType),
    StructField("city", StringType),
    StructField("district", StringType),
    StructField("device_type", StringType),
    StructField("os_type", StringType),
    StructField("extra_data", StringType),
    StructField("event_time", StringType),
    StructField("ip", StringType),
    StructField("user_agent", StringType),
    StructField("referrer", StringType),
    StructField("utm_source", StringType),
    StructField("utm_medium", StringType),
    StructField("utm_campaign", StringType)
  ))

  def main(args: Array[String]): Unit = {
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs("--dt")
    val bootstrapServers = parsedArgs.getOrElse("--bootstrap-servers", "n2:9092")
    val topic = parsedArgs.getOrElse("--topic", "track-raw")
    val odsDb = parsedArgs.getOrElse("--ods-db", "ods")
    val odsTable = parsedArgs.getOrElse("--ods-table", "ods_track_event")
    val maxOffsets = parsedArgs.getOrElse("--max-offsets-per-trigger", "500000").toLong
    // Target MySQL for t_job_run_stats write. Optional.
    // if absent, the stats write is skipped (job still runs normally).
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url", "")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", sys.env.getOrElse("MYSQL_USER", "dbcourse"))
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", sys.env.getOrElse("MYSQL_PASSWORD", ""))
    val jobStartMs = System.currentTimeMillis()

    val spark = SparkSession.builder()
      .appName(s"KafkaToOdsJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    try {
      // Step 1: Read from Kafka
      println(s"[KafkaToOdsJob] Reading from Kafka $bootstrapServers topic=$topic")
      val kafkaDf = readKafka(spark, bootstrapServers, topic, maxOffsets)

      val trackEvents: DataFrame = if (kafkaDf.isEmpty) {
        println("[KafkaToOdsJob] Kafka is empty, using fallback seed data")
        createFallbackSeedData(spark)
      } else {
        val count = kafkaDf.count()
        println(s"[KafkaToOdsJob] Read $count raw messages from Kafka")
        parseKafkaMessages(spark, kafkaDf)
      }

      // Capture input row count for stats (rows before validation/cleansing).
      val inputCount = trackEvents.count()

      // Step 2: Validate
      val cleaned = trackEvents.filter(col("event_id").isNotNull)

      // Step 3: Add partition columns
      val withPartition = cleaned
        .withColumn("dt", lit(dt))
        .withColumn("hour", when(col("event_time").isNotNull,
          date_format(to_timestamp(col("event_time")), "HH")).otherwise(lit("00")))

      // Step 4: Write to Hive ODS using SQL INSERT OVERWRITE (POSITIONAL matching).
      // The ODS table carries the full 21-column track-event schema (same as the
      // Kafka payload), so select ALL data columns in table order before dt/hour.
      println(s"[KafkaToOdsJob] Writing to ${odsDb}.${odsTable} via INSERT OVERWRITE")
      withPartition.createOrReplaceTempView("kafka_events_temp")
      spark.sql(s"""
        INSERT OVERWRITE TABLE ${odsDb}.${odsTable} PARTITION (dt, hour)
        SELECT event_id, device_id, user_id, session_id, event_type, page_url,
               element_id, restaurant_id, duration_ms, city, district,
               device_type, os_type, extra_data, event_time, ip, user_agent,
               referrer, utm_source, utm_medium, utm_campaign,
               dt, hour
        FROM kafka_events_temp
      """)

      // Step 5: Verify
      val finalCount = spark.sql(
        s"SELECT COUNT(*) FROM ${odsDb}.${odsTable} WHERE dt = '$dt'"
      ).collect()(0).getLong(0)
      println(s"[KafkaToOdsJob] Success: $finalCount rows in ${odsDb}.${odsTable} for dt=$dt")

      // Step 6: Record one row in t_job_run_stats (non-fatal on failure)
      val durationMs = System.currentTimeMillis() - jobStartMs
      val summary = JobRunStatsWriter.summaryJson(
        "bootstrap_servers" -> bootstrapServers,
        "topic" -> topic,
        "ods_table" -> s"$odsDb.$odsTable",
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(mysqlUrl, mysqlUser, mysqlPass),
        jobName = "KafkaToOdsJob",
        dt = dt,
        inputRows = inputCount,
        outputRows = finalCount,
        targetStore = "hive",
        durationMs = durationMs,
        summary = summary
      )

    } finally {
      spark.stop()
    }
  }

  private def readKafka(spark: SparkSession, servers: String, topic: String, maxOffsets: Long): DataFrame = {
    // NOTE: maxOffsetsPerTrigger is streaming-only; in batch mode Spark reads
    // ALL data from startingOffsets to endingOffsets. Use .limit() to cap the
    // actual number of records processed (otherwise 32M messages → OOM/timeout).
    spark.read.format("kafka")
      .option("kafka.bootstrap.servers", servers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()
      .limit(maxOffsets.toInt)
  }

  private def parseKafkaMessages(spark: SparkSession, kafkaDf: DataFrame): DataFrame = {
    import spark.implicits._
    val parsed = kafkaDf
      .select(from_json($"value".cast("string"), TRACK_EVENT_SCHEMA).as("data"))
      .select("data.*")

    // Older generated messages lack event_id. Backfill a deterministic id from the
    // payload fields so those rows survive the event_id NOT NULL filter and the
    // downstream DwdJob dedup (same payload always maps to the same id).
    parsed.withColumn("event_id",
      when(col("event_id").isNull || col("event_id") === "",
        sha2(concat_ws("|", col("device_id"), col("user_id"), col("session_id"),
          col("event_type"), col("page_url"), col("element_id"), col("restaurant_id"),
          col("event_time")), 256))
        .otherwise(col("event_id")))
  }

  private def createFallbackSeedData(spark: SparkSession): DataFrame = {
    import spark.implicits._

    Seq(
      ("evt_001","dev_001","u001","sess_001","page_view","/r001","","r001",5000,"上海","浦东新区","mobile","android","{}","2026-06-11T12:00:00","","","","",""),
      ("evt_002","dev_001","u001","sess_001","click","/r001/menu","menu","r001",2000,"上海","浦东新区","mobile","android","{}","2026-06-11T12:01:00","","","","",""),
      ("evt_003","dev_001","u001","sess_001","order","/order","confirm","r001",3000,"上海","浦东新区","mobile","android","{}","2026-06-11T12:05:00","","","","",""),
      ("evt_004","dev_001","u001","sess_001","page_view","/r004","","r004",3000,"上海","浦东新区","mobile","android","{}","2026-06-11T18:00:00","","","","",""),
      ("evt_005","dev_002","u002","sess_002","page_view","/r002","","r002",8000,"上海","黄浦区","mobile","ios","{}","2026-06-11T12:30:00","","","","",""),
      ("evt_006","dev_002","u002","sess_002","click","/r002/menu","dish","r002",1500,"上海","黄浦区","mobile","ios","{}","2026-06-11T12:31:00","","","","",""),
      ("evt_007","dev_002","u002","sess_002","order","/order","confirm","r002",2000,"上海","黄浦区","mobile","ios","{}","2026-06-11T12:40:00","","","","",""),
      ("evt_008","dev_002","u002","sess_002","page_view","/r005","","r005",5000,"上海","黄浦区","mobile","ios","{}","2026-06-11T19:00:00","","","","",""),
      ("evt_009","dev_003","u003","sess_003","page_view","/r001","","r001",6000,"上海","松江区","desktop","windows","{}","2026-06-11T18:30:00","","","","",""),
      ("evt_010","dev_003","u003","sess_003","click","/menu","dish","r001",1000,"上海","松江区","desktop","windows","{}","2026-06-11T18:31:00","","","","",""),
      ("evt_011","dev_003","u003","sess_003","order","/order","confirm","r001",2500,"上海","松江区","desktop","windows","{}","2026-06-11T18:40:00","","","","",""),
      ("evt_012","dev_004","u004","sess_004","page_view","/r004","","r004",3000,"上海","徐汇区","mobile","android","{}","2026-06-11T07:00:00","","","","",""),
      ("evt_013","dev_004","u004","sess_004","order","/order","confirm","r004",1500,"上海","徐汇区","mobile","android","{}","2026-06-11T07:10:00","","","","",""),
      ("evt_014","dev_005","u005","sess_005","page_view","/r001","","r001",7000,"上海","静安区","tablet","ios","{}","2026-06-11T19:00:00","","","","",""),
      ("evt_015","dev_005","u005","sess_005","order","/order","confirm","r001",3000,"上海","静安区","tablet","ios","{}","2026-06-11T19:10:00","","","","",""),
      ("evt_016","dev_006","u006","sess_006","page_view","/r007","","r007",4000,"上海","闵行区","mobile","android","{}","2026-06-11T11:00:00","","","","",""),
      ("evt_017","dev_006","u006","sess_006","order","/order","confirm","r007",4000,"上海","闵行区","mobile","android","{}","2026-06-11T11:30:00","","","","",""),
      ("evt_018","dev_006","u006","sess_006","page_view","/r009","","r009",2000,"上海","闵行区","mobile","android","{}","2026-06-11T12:00:00","","","","",""),
      ("evt_019","dev_007","u007","sess_007","page_view","/r008","","r008",6000,"上海","虹口区","mobile","ios","{}","2026-06-11T18:00:00","","","","",""),
      ("evt_020","dev_007","u007","sess_007","order","/order","confirm","r008",3000,"上海","虹口区","mobile","ios","{}","2026-06-11T18:40:00","","","","",""),
      ("evt_021","dev_008","u008","sess_008","page_view","/r010","","r010",8000,"上海","长宁区","desktop","windows","{}","2026-06-11T19:00:00","","","","",""),
      ("evt_022","dev_008","u008","sess_008","click","/menu","dish","r010",1000,"上海","长宁区","desktop","windows","{}","2026-06-11T19:15:00","","","","",""),
      ("evt_023","dev_008","u008","sess_008","order","/order","confirm","r010",3000,"上海","长宁区","desktop","windows","{}","2026-06-11T19:30:00","","","","",""),
      ("evt_024","dev_008","u008","sess_008","page_view","/r002","","r002",3000,"上海","长宁区","desktop","windows","{}","2026-06-11T12:00:00","","","","",""),
      ("evt_025","dev_009","u009","sess_009","page_view","/r005","","r005",5000,"上海","静安区","tablet","ios","{}","2026-06-11T19:00:00","","","","",""),
      ("evt_026","dev_009","u009","sess_009","order","/order","confirm","r005",2000,"上海","静安区","tablet","ios","{}","2026-06-11T19:10:00","","","","",""),
      ("evt_027","dev_009","u009","sess_009","page_view","/r001","","r001",4000,"上海","静安区","tablet","ios","{}","2026-06-11T11:00:00","","","","",""),
      ("evt_028","dev_010","u010","sess_010","page_view","/r003","","r003",3000,"上海","松江区","mobile","android","{}","2026-06-11T11:00:00","","","","",""),
      ("evt_029","dev_010","u010","sess_010","page_view","/r006","","r006",2000,"上海","松江区","mobile","android","{}","2026-06-11T17:00:00","","","","",""),
      ("evt_030","dev_010","u010","order","/order","confirm","r007",2000,"上海","松江区","mobile","android","{}","2026-06-11T18:00:00","","","","",""),
    ).toDF("event_id","device_id","user_id","session_id","event_type","page_url","element_id",
      "restaurant_id","duration_ms","city","district","device_type","os_type",
      "extra_data","event_time","ip","user_agent","referrer","utm_source","utm_medium","utm_campaign")
  }

  private def parseArgs(args: Array[String]): Map[String, String] = {
    args.sliding(2, 2).collect {
      case Array(key, value) if key.startsWith("--") => key -> value
    }.toMap
  }
}
