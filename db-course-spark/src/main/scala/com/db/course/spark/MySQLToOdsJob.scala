package com.db.course.spark

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * MySQLToOdsJob — Sync dimension tables from MySQL (db_course_dining) into Hive ODS.
 *
 * <p>Reads t_restaurant, t_menu_item, t_order from the dining MySQL schema via JDBC
 * and writes them into the Hive ods database (ORC), aligning columns to the ODS
 * schema. This provides the dimension tables that TagExtractionJob joins against
 * the ods_track_event stream.
 *
 * <p>Usage:
 * <pre>
 * spark-submit --class com.db.course.spark.MySQLToOdsJob db-course-spark.jar \
 *   --dt 20260618 \
 *   --mysql-url "jdbc:mysql://mysql-svc:3306/db_course_dining?user=dbcourse&password=dbcourse123" \
 *   --hive-db ods
 * </pre>
 */
object MySQLToOdsJob {

  def main(args: Array[String]): Unit = {
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs.getOrElse("--dt", java.time.LocalDate.now.toString.replace("-", ""))
    val mysqlUrl = parsedArgs.getOrElse(
      "--mysql-url",
      "jdbc:mysql://mysql-svc.bigdata-infra-mxk.svc.cluster.local:3306/db_course_dining"
    )
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "dbcourse")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "dbcourse123")
    val hiveDb = parsedArgs.getOrElse("--hive-db", "ods")
    val numPartitions = parsedArgs.getOrElse("--num-partitions", "4").toInt
    // Source mysql-url above points at db_course_dining. Stats are written to the
    // student's crowd db, so a separate --stats-mysql-url is required (points at
    // db_course_crowd_<id>). If absent, stats write is skipped (non-fatal).
    val statsMysqlUrl = parsedArgs.getOrElse("--stats-mysql-url", "")
    val statsMysqlUser = parsedArgs.getOrElse("--stats-mysql-user", mysqlUser)
    val statsMysqlPass = parsedArgs.getOrElse("--stats-mysql-password", mysqlPass)
    val studentId = parsedArgs.getOrElse("--student-id", "")
    val jobStartMs = System.currentTimeMillis()

    val spark = SparkSession.builder()
      .appName(s"MySQLToOdsJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()

    try {
      println(s"[MySQLToOdsJob] Syncing dimensions from MySQL to Hive $hiveDb for dt=$dt")

      // t_restaurant: ODS cols = restaurant_id, name, cuisine_type, price_level, city, district, tags, avg_rating
      val restaurantRows = syncTable(spark, mysqlUrl, mysqlUser, mysqlPass, hiveDb, "t_restaurant", "t_restaurant",
        Seq("restaurant_id", "name", "cuisine_type", "price_level",
            "city", "district", "tags", "avg_rating"), numPartitions)

      // t_menu_item: ODS cols = dish_id, restaurant_id, name, taste_tags, cuisine_tag, meal_time_tag, scene_tag, tags, price
      val menuItemRows = syncTable(spark, mysqlUrl, mysqlUser, mysqlPass, hiveDb, "t_menu_item", "t_menu_item",
        Seq("dish_id", "restaurant_id", "name", "taste_tags",
            "cuisine_tag", "meal_time_tag", "scene_tag", "tags", "price"), numPartitions)

      // t_order: ODS cols = order_id, user_id, device_id, restaurant_id, total_amount, actual_amount, status, create_time
      val orderRows = syncTable(spark, mysqlUrl, mysqlUser, mysqlPass, hiveDb, "t_order", "t_order",
        Seq("order_id", "user_id", "device_id", "restaurant_id",
            "total_amount", "actual_amount", "status", "create_time"), numPartitions)

      println(s"[MySQLToOdsJob] Dimension sync completed successfully for dt=$dt")

      // Record one row in t_job_run_stats (non-fatal on failure).
      val totalRead = restaurantRows + menuItemRows + orderRows
      val durationMs = System.currentTimeMillis() - jobStartMs
      val summary = JobRunStatsWriter.summaryJson(
        "student_id" -> studentId,
        "source_mysql" -> mysqlUrl,
        "hive_db" -> hiveDb,
        "tables" -> JobRunStatsWriter.summaryJson(
          "t_restaurant" -> restaurantRows,
          "t_menu_item" -> menuItemRows,
          "t_order" -> orderRows
        ).stripPrefix("{").stripSuffix("}"),
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(statsMysqlUrl, statsMysqlUser, statsMysqlPass),
        jobName = "MySQLToOdsJob",
        dt = dt,
        inputRows = totalRead,
        outputRows = totalRead,
        targetStore = "hive",
        durationMs = durationMs,
        summary = summary
      )

    } finally {
      spark.stop()
    }
  }

  /** Read a MySQL table, project to the given ODS columns, overwrite the Hive table.
   *  Returns the number of rows read from MySQL. */
  private def syncTable(spark: SparkSession, mysqlUrl: String, mysqlUser: String,
                        mysqlPass: String, hiveDb: String,
                        mysqlTable: String, hiveTable: String,
                        columns: Seq[String], numPartitions: Int): Long = {
    println(s"[MySQLToOdsJob] Syncing $mysqlTable -> $hiveDb.$hiveTable")
    val df = spark.read
      .format("jdbc")
      .option("url", mysqlUrl)
      .option("user", mysqlUser)
      .option("password", mysqlPass)
      .option("dbtable", mysqlTable)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("numPartitions", numPartitions)
      .option("fetchsize", "10000")
      .load()
      // Project + order columns to match the Hive ODS schema exactly
      .select(columns.map(col): _*)

    val count = df.count()
    println(s"[MySQLToOdsJob]   Read $count rows from MySQL $mysqlTable")

    df.write
      .mode(SaveMode.Overwrite)
      .format("orc")
      .insertInto(s"$hiveDb.$hiveTable")

    val verify = spark.sql(s"SELECT COUNT(*) FROM $hiveDb.$hiveTable").collect()(0).getLong(0)
    println(s"[MySQLToOdsJob]   Written $verify rows to $hiveDb.$hiveTable")
    count
  }

  private def parseArgs(args: Array[String]): Map[String, String] = {
    args.sliding(2, 2).collect {
      case Array(key, value) if key.startsWith("--") => key -> value
    }.toMap
  }
}
