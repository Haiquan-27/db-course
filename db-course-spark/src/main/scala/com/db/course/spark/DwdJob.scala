package com.db.course.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * DWD builder job: Hive `ods.ods_track_event` → Hive `dwd.dwd_track_event`（明细清洗层）。
 *
 * 数据仓库明细层（DWD, Data Warehouse Detail）：把 ODS 原始事件清洗成一条
 * "已校验、去重、类型规范"的事件事实表，供下游 DWS 标签聚合直接消费。
 *
 * 本 job 体现 DWD 层的三个教学要点：
 *   1. 去重 —— 按 `event_id` 用 `dropDuplicates` 去重，保证"一条事件一行"；
 *   2. 校验 —— 过滤 `event_type` 为空/空白 的脏数据；
 *   3. 规范 —— `event_time` 由 STRING 转成 TIMESTAMP；分区粒度从 (dt,hour) 收敛到 dt。
 *
 * 输入: `ods.ods_track_event`（21 字段，event_time STRING，按 dt/hour 分区）
 * 输出: `dwd.dwd_track_event`（21 字段，event_time TIMESTAMP，按 dt 分区，ORC）
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.DwdJob \
 *     db-course-spark.jar --dt 20260611 --ods-db ods --dwd-db dwd
 *
 * 注：本文件是【参考实现】。教学实验里学生只在 fork 里按 I/O spec 从零写，
 * 本文件用作对照答案（见 docs/tutorial/04-spark-dwd.md）。
 */
object DwdJob {

  def main(args: Array[String]): Unit = {
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs("--dt")
    val odsDb = parsedArgs.getOrElse("--ods-db", "ods")
    val odsTable = parsedArgs.getOrElse("--ods-table", "ods_track_event")
    val dwdDb = parsedArgs.getOrElse("--dwd-db", "dwd")
    val dwdTable = parsedArgs.getOrElse("--dwd-table", "dwd_track_event")
    // 可选：t_job_run_stats 写入目标（db_course_crowd_<id>）。缺省则跳过统计写入。
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url", "")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "root")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "root")
    val studentId = parsedArgs.getOrElse("--student-id", "")
    val jobStartMs = System.currentTimeMillis()

    val spark = SparkSession.builder()
      .appName(s"DwdJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    try {
      // Step 1: 读 ODS 当天分区（含 hour 子分区）
      println(s"[DwdJob] Reading ${odsDb}.${odsTable} WHERE dt='$dt'")
      val odsDf = spark.sql(s"SELECT * FROM ${odsDb}.${odsTable} WHERE dt = '$dt'")
      val inputCount = odsDf.count()
      println(s"[DwdJob] Read $inputCount raw rows from ODS")

      // Step 2: 清洗 —— 去重 + 校验 + 类型规范
      val cleaned = odsDf
        // 2a. 去重：按 event_id 保留一条（明细层"一条事件一行"的保证）
        .dropDuplicates("event_id")
        // 2b. 校验：丢弃 event_type 为空/空白的脏数据
        .filter(col("event_type").isNotNull && col("event_type") =!= "")
        // 2c. 规范：event_time STRING → TIMESTAMP（DWD schema 要求）
        .withColumn("event_time", to_timestamp(col("event_time")))

      cleaned.createOrReplaceTempView("dwd_events_temp")

      // Step 3: 写 DWD（INSERT OVERWRITE，按 dt 分区；列按 DDL 顺序按名匹配）
      println(s"[DwdJob] Writing to ${dwdDb}.${dwdTable} via INSERT OVERWRITE")
      spark.sql(s"""
        INSERT OVERWRITE TABLE ${dwdDb}.${dwdTable} PARTITION (dt)
        SELECT event_id, device_id, user_id, session_id, event_type, page_url,
               element_id, restaurant_id, duration_ms, city, district,
               device_type, os_type, extra_data, event_time, ip, user_agent,
               referrer, utm_source, utm_medium, utm_campaign, '$dt' AS dt
        FROM dwd_events_temp
      """)

      // Step 4: 验证
      val finalCount = spark.sql(
        s"SELECT COUNT(*) FROM ${dwdDb}.${dwdTable} WHERE dt = '$dt'"
      ).collect()(0).getLong(0)
      println(s"[DwdJob] Success: $finalCount rows in ${dwdDb}.${dwdTable} for dt=$dt " +
        s"(清洗前 $inputCount → 后 $finalCount)")

      // Step 5: 记录运行统计（失败不致命）
      val durationMs = System.currentTimeMillis() - jobStartMs
      val summary = JobRunStatsWriter.summaryJson(
        "student_id" -> studentId,
        "ods_table" -> s"$odsDb.$odsTable",
        "dwd_table" -> s"$dwdDb.$dwdTable",
        "input_rows" -> inputCount.toString,
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(mysqlUrl, mysqlUser, mysqlPass),
        jobName = "DwdJob",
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

  private def parseArgs(args: Array[String]): Map[String, String] = {
    args.sliding(2, 2).collect {
      case Array(key, value) if key.startsWith("--") => key -> value
    }.toMap
  }
}
