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
 * 分区列 dt 由 event_time **派生**（不再一律取 --dt 字面量）：
 *   回灌历史数据时，一次读 Kafka 就会跨很多天，若整批打同一个 dt，Hive 里只有
 *   一个分区、下游 WHERE dt=… 全部落空。派生之后一次 INSERT 就把各天落到
 *   各自的 dt=/hour= 分区，并把分区注册进 metastore（这是 Flink StreamingFileSink
 *   那条路做不到的：它按处理时间落 20261123/10/part-0-*，既不是 Hive 分区形态，
 *   也没有任何地方注册分区）。
 *   event_time 缺失或无法解析时回退到 --dt 字面量，不丢数据。
 *   可选 --start-dt/--end-dt（yyyyMMdd）限定只装载某个窗口，避免重算全部历史。
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.KafkaToOdsJob \
 *     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
 *     db-course-spark.jar --dt 20260611 --bootstrap-servers kafka-svc:9092
 *   限定窗口：… --start-dt 20261025 --end-dt 20261123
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
    val bootstrapServers = parsedArgs.getOrElse("--bootstrap-servers", "kafka-svc:9092")
    val topic = parsedArgs.getOrElse("--topic", "track-raw")
    val odsDb = parsedArgs.getOrElse("--ods-db", "ods")
    val odsTable = parsedArgs.getOrElse("--ods-table", "ods_track_event")
    val maxOffsets = parsedArgs.getOrElse("--max-offsets-per-trigger", "500000").toLong
    // 可选装载窗口（yyyyMMdd）。留空 = 不限制（Kafka 里全部历史都装）。
    val startDt = parsedArgs.getOrElse("--start-dt", "").trim
    val endDt = parsedArgs.getOrElse("--end-dt", "").trim
    // Target MySQL for t_job_run_stats write (db_course_crowd_<id>). Optional:
    // if absent, the stats write is skipped (job still runs normally).
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url", "")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "root")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    val spark = SparkSession.builder()
      .appName(s"KafkaToOdsJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      // 全动态分区（dt/hour 都来自数据）。Hive 默认 strict 模式要求至少一个静态分区，
      // 这里显式放开，免得依赖 Spark HiveSessionState 的默认值。
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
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

      // Step 3: Add partition columns.
      // dt 从 event_time 派生；to_timestamp 解析不出来时返回 null，coalesce 回退到 --dt。
      val eventTs = to_timestamp(col("event_time"))
      val withPartition = cleaned
        .withColumn("dt", coalesce(date_format(eventTs, "yyyyMMdd"), lit(dt)))
        .withColumn("hour", coalesce(date_format(eventTs, "HH"), lit("00")))

      // Step 3b: 可选窗口过滤。yyyyMMdd 定长十进制，字符串比较即时间比较。
      val windowed = {
        val conds = Seq(
          if (startDt.nonEmpty) Some(col("dt") >= lit(startDt)) else None,
          if (endDt.nonEmpty) Some(col("dt") <= lit(endDt)) else None
        ).flatten
        if (conds.isEmpty) withPartition else withPartition.filter(conds.reduce(_ && _))
      }
      if (startDt.nonEmpty || endDt.nonEmpty) {
        println(s"[KafkaToOdsJob] Window filter: ${if (startDt.nonEmpty) startDt else "(earliest)"} .. ${if (endDt.nonEmpty) endDt else "(latest)"}")
      }

      // Step 4: Write to Hive ODS using SQL INSERT OVERWRITE (POSITIONAL order).
      // ODS 表与 Kafka payload 同为 21 列完整埋点 schema，因此按表顺序选出全部数据列，
      // 再补分区列 dt/hour。
      //
      // DISTRIBUTE BY dt, hour 不是可有可无的优化：Kafka 只有 8 个分区，直接写的话
      // 8 个 task 每个都要写它见到的**全部** 744 个 (dt,hour) 分区 → 744×8 ≈ 6000 个文件
      // 落在 _temporary/<task>/dt=.../hour=.../ 下。提交阶段要逐文件 rename（S3 = copy+delete），
      // 在这套 NFS 上的 rustfs 上实测约 0.7 个文件/分钟 —— 一个月回灌永远提交不完
      // （曾观察到 8 个 task 27 分钟写完、提交 40 分钟只挪了 3 个文件）。
      // 先按分区键打散，保证一个 (dt,hour) 只由一个 task 写 → 每个分区恰好 1 个文件（744 个），
      // 提交量降一个数量级（实测 744 分区的写入+提交 ≈ 15 分钟）。
      println(s"[KafkaToOdsJob] Writing to ${odsDb}.${odsTable} via INSERT OVERWRITE (dynamic dt/hour, repartition by dt,hour)")
      // repartition(dt, hour) 等价于 SQL 的 DISTRIBUTE BY dt, hour：先打散再写。
      windowed.repartition(col("dt"), col("hour")).createOrReplaceTempView("kafka_events_temp")
      spark.sql(s"""
        INSERT OVERWRITE TABLE ${odsDb}.${odsTable} PARTITION (dt, hour)
        SELECT event_id, device_id, user_id, session_id, event_type, page_url,
               element_id, restaurant_id, duration_ms, city, district,
               device_type, os_type, extra_data, event_time, ip, user_agent,
               referrer, utm_source, utm_medium, utm_campaign,
               dt, hour
        FROM kafka_events_temp
      """)

      // Step 5: Verify —— dt 现在是动态分区，逐日打印才是"落出多少个 dt 分区"的判据。
      val finalCount = spark.sql(s"SELECT COUNT(*) FROM ${odsDb}.${odsTable}").collect()(0).getLong(0)
      println(s"[KafkaToOdsJob] Success: $finalCount rows in ${odsDb}.${odsTable}")

      val dtCounts = spark.sql(
        s"SELECT dt, COUNT(*) AS c FROM ${odsDb}.${odsTable} GROUP BY dt ORDER BY dt"
      ).collect()
      println(s"[KafkaToOdsJob] dt partitions written: ${dtCounts.length}")
      dtCounts.foreach { r =>
        println(s"[KafkaToOdsJob]   dt=${r.getString(0)} rows=${r.getLong(1)}")
      }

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
    // ALL data from startingOffsets to endingOffsets, so a cap has to be applied
    // explicitly. maxOffsets <= 0 means "no cap" and is the normal case for the
    // one-shot monthly load.
    //
    // If a cap IS given, do NOT use DataFrame.limit(): in Spark that is a
    // GlobalLimit, which exchanges every partition into a SINGLE task. For a
    // month of events (~70M rows) that funnels the entire read through one core
    // and never finishes (observed: stage stuck >40min, executors cycling).
    // Cap per Kafka partition instead, which keeps the read fully parallel.
    val raw = spark.read.format("kafka")
      .option("kafka.bootstrap.servers", servers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()

    if (maxOffsets <= 0) {
      raw
    } else {
      import org.apache.spark.sql.expressions.Window
      import org.apache.spark.sql.functions.row_number
      raw
        .withColumn("__rn",
          row_number().over(Window.partitionBy("partition").orderBy("offset")))
        .filter(col("__rn") <= maxOffsets)
        .drop("__rn")
    }
  }

  private def parseKafkaMessages(spark: SparkSession, kafkaDf: DataFrame): DataFrame = {
    import spark.implicits._
    val parsed = kafkaDf
      .select(from_json($"value".cast("string"), TRACK_EVENT_SCHEMA).as("data"))
      .select("data.*")

    // 早期生成的埋点消息没有 event_id。下游 ODS/DWD 有 event_id IS NOT NULL 过滤，
    // 这些行会被整批丢掉（ODS 空 → DWD 空 → 标签作业失败）。这里用 payload 字段
    // 派生出确定性的 id 回填，保证同样的 payload 永远映射到同一个 id，
    // DwdJob 的去重仍然幂等。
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
