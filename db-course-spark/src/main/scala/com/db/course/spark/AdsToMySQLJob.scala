package com.db.course.spark

import java.sql.{Connection => JdbcConnection, ResultSet}

import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * ADS 汇总层 → MySQL。
 *
 * 这一层存在的原因就是"快"：ADS 表里全是**与具体用户无关**的统计量（事件量、
 * 漏斗各步人数、分布区间占比、榜单名次），前端查 MySQL + 前面一层 Redis 缓存
 * ⇒ 毫秒级。**与单个用户相关**的问题不在这里，走 Spark Thrift Server 对 Hive 里的
 * DWS/DWD 现算 ⇒ 秒级。两条路径的差距就是这门课要讲的东西，别把它抹平。
 *
 * ---------------------------------------------------------------------------
 * 为什么是"通用同步作业"而不是每张表写一段
 * ---------------------------------------------------------------------------
 * 列清单**不写在 Scala 里**，而是从 MySQL 的 `information_schema.columns` 读出来 ——
 * 权威的列定义只有一处：`files/schema/analytics.sql` 里那份 DDL。作业只负责
 * "把 Hive 里同名的列按 MySQL 的顺序搬过去"。
 *
 * 好处是加一列只改 DDL（和新列的计算），同步作业不用动；坏处是列名写错在
 * Scala 侧不再编译期报错 —— 所以每次同步都做一次**列核对**：Hive 表的列集合必须与
 * MySQL 表（去掉 updated_at）完全相同，且**非 dt 列**的相对顺序一致，否则直接失败。
 *
 *   顺序只比"非 dt 列"：Spark 把分区列放在最后（`spark.table(t).columns` = 数据列 ++
 *   分区列），而 MySQL 的 DDL 里 dt 是主键首列、必须排第一 —— 两边都对，直接比整体
 *   顺序会把六张带 dt 的表全部误判成不一致。
 *
 *   updated_at 要排除：它是 MySQL 自己维护的（ON UPDATE CURRENT_TIMESTAMP），
 *   Spark 往里写等于把一个外部时钟塞进数据里，而且会让同一份输入产生不同输出。
 *
 * ---------------------------------------------------------------------------
 * 幂等：按范围删、再追加
 * ---------------------------------------------------------------------------
 * 带 dt 的表：`DELETE WHERE dt BETWEEN ? AND ?` 之后 append。用范围删而不是
 * TRUNCATE，是因为补跑某一天时不该把其它天抹掉。
 * 不带 dt 的表（留存队列、元数据、维表）：TRUNCATE 之后 append —— 它们本来就是
 * 全量重算的快照。
 *
 * **不用** `df.write.mode("overwrite")`：JDBC 的 overwrite 是 DROP+CREATE，
 * 会把 DDL 里手写的索引、COMMENT、精确列宽换成 Spark 反推的版本，索引全丢。
 * 表还在、数据也对，只是下一个查询从毫秒变秒级，而且没人会想到是同步作业干的。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.AdsToMySQLJob db-course-spark.jar \
 *     --mysql-url jdbc:mysql://mysql-svc:3306/db_course_analytics \
 *     --mysql-user root --mysql-password root \
 *     --dt-from 2026-11-01 --dt-to 2026-11-30
 *   只同步几张表： … --tables ads_event_daily,ads_overview_daily
 *   只看会做什么、不写： … --dry-run
 */
object AdsToMySQLJob {

  /**
   * 默认同步的表。
   *
   * 不含 dim_user / dim_restaurant / dim_menu_item：那三张由 DwdBuildJob 直接写
   * （它是维表的生产者，顺手写最省事，也避免 100 万行搬两遍）。要用本作业刷它们，
   * 显式 `--tables dim_user,dim_restaurant,dim_menu_item`。
   */
  private val DEFAULT_TABLES = Seq(
    "ads_overview_daily", "ads_event_daily", "ads_funnel_daily", "ads_distribution",
    "ads_leaderboard", "ads_retention_cohort", "ads_click_grid",
    "ads_dimension_meta", "ads_board_meta")
  private val DIM_TABLES = Seq("dim_user", "dim_restaurant", "dim_menu_item")

  /** 由 MySQL 自己维护、Spark 绝不能写的列。 */
  private val SERVER_MANAGED = Set("updated_at")

  def main(args: Array[String]): Unit = {
    val a = SparkSupport.parseArgs(args)
    val adsDb     = a.getOrElse("--ads-db", "ads")
    val dtTo      = SparkSupport.parseDt(SparkSupport.required(a, "--dt-to"))
    val dtFrom    = a.get("--dt-from").filter(_.trim.nonEmpty).map(SparkSupport.parseDt).getOrElse(dtTo)
    val mysqlUrl  = SparkSupport.required(a, "--mysql-url")
    val mysqlUser = a.getOrElse("--mysql-user", "root")
    val mysqlPass = a.getOrElse("--mysql-password", "root")
    val dryRun    = SparkSupport.flag(a, "--dry-run")
    val jobStartMs = System.currentTimeMillis()

    val tables: Seq[String] = a.get("--tables") match {
      case Some(csv) => csv.split(",").map(_.trim).filter(_.nonEmpty).toSeq
      case None      => DEFAULT_TABLES
    }
    val unknown = tables.filterNot(t => DEFAULT_TABLES.contains(t) || DIM_TABLES.contains(t))
    require(unknown.isEmpty, s"未知表名 ${unknown.mkString(",")}")

    val spark = SparkSupport.session("AdsToMySQLJob")
    var inputRows = 0L
    var outputRows = 0L
    val failures = scala.collection.mutable.ArrayBuffer.empty[String]

    try {
      val conn = MySQLSync.connect(mysqlUrl, mysqlUser, mysqlPass)
      try {
        sync(spark, conn, adsDb, mysqlUrl, mysqlUser, mysqlPass,
             tables, dtFrom.toString, dtTo.toString, dryRun,
             n => { inputRows += n; outputRows += n },
             msg => failures += msg)
      } finally conn.close()

      SparkSupport.recordStats(mysqlUrl, mysqlUser, mysqlPass,
        jobName = "AdsToMySQLJob", dt = dtTo.toString,
        inputRows = inputRows, outputRows = outputRows,
        targetStore = "mysql", durationMs = System.currentTimeMillis() - jobStartMs,
        summary = JobRunStatsWriter.summaryJson(
          "window" -> s"$dtFrom..$dtTo",
          "tables" -> tables.mkString(","),
          "failed" -> failures.mkString(",")))

      if (failures.nonEmpty) {
        System.err.println(s"[AdsToMySQLJob] ${failures.length} 张表同步失败: ${failures.mkString("; ")}")
        sys.exit(1)
      }
    } finally {
      spark.stop()
    }
  }

  private def sync(spark: SparkSession, conn: JdbcConnection, adsDb: String,
                   url: String, user: String, pass: String,
                   tables: Seq[String], dtFrom: String, dtTo: String, dryRun: Boolean,
                   addRows: Long => Unit, fail: String => Unit): Unit = {
    tables.foreach { table =>
      try {
        val mysqlCols = columnsOf(conn, table)
        val hiveTable = s"$adsDb.$table"
        if (!spark.catalog.tableExists(hiveTable)) {
          throw new IllegalStateException(
            s"$hiveTable 不存在 —— AdsBuildJob 跑过吗？（本作业只搬，不造）")
        }
        // 权威列定义在 MySQL 的 DDL 里：两侧必须**列名集合完全相同**，且非 dt 列的
        // **相对顺序**一致（下面按 MySQL 的顺序 select —— Spark 的写入是位置匹配，
        // 顺序错了就是静默错位）。
        //
        // 为什么不能直接比 `hiveCols != mysqlCols`：Spark 把分区列放在**最后**
        // （spark.table(t).columns = 数据列 ++ 分区列），而 MySQL 的 DDL 里 dt 是
        // 主键首列，必须排第一。两边都是对的，直接比顺序会 100% 失败 —— 六张带 dt
        // 的 ADS 表全部会被判成"列名相同但顺序不同"。要比的是"除了 dt 这个必然
        // 位置不同的列之外，其余列有没有人偷偷插过一个"。
        val hiveCols = spark.table(hiveTable).columns.toSeq
        val missing = mysqlCols.filterNot(hiveCols.contains)
        val extra = hiveCols.filterNot(mysqlCols.contains)
        val hiveDataCols = hiveCols.filterNot(_ == "dt")
        val mysqlDataCols = mysqlCols.filterNot(_ == "dt")
        if (missing.nonEmpty || extra.nonEmpty || hiveDataCols != mysqlDataCols) {
          throw new IllegalStateException(
            s"$hiveTable 与 MySQL $table 的列不一致。" +
              (if (missing.nonEmpty) s" Hive 缺少 ${missing.mkString("[", ",", "]")}。" else "") +
              (if (extra.nonEmpty) s" Hive 多出 ${extra.mkString("[", ",", "]")}。" else "") +
              (if (missing.isEmpty && extra.isEmpty)
                s" 非 dt 列的顺序不同：Hive=${hiveDataCols.mkString(",")} " +
                  s"MySQL=${mysqlDataCols.mkString(",")}" else "") +
              s" 以 files/schema/analytics.sql 为准改 Hive 侧。")
        }

        val hasDt = mysqlCols.contains("dt")
        val df = spark.table(hiveTable).select(mysqlCols.map(c => col(s"`$c`")): _*)
        val scoped =
          if (hasDt) df.filter(col("dt").between(lit(dtFrom).cast("date"), lit(dtTo).cast("date")))
          else df
        val n = scoped.count()

        println(s"[AdsToMySQLJob] $table：${if (hasDt) s"窗口 $dtFrom..$dtTo" else "全量"} " +
          s"$n 行，${mysqlCols.length} 列" + (if (dryRun) "（dry-run，不写）" else ""))
        if (!dryRun) {
          if (hasDt) deleteRange(conn, table, dtFrom, dtTo)
          else MySQLSync.truncate(url, user, pass, table)
          MySQLSync.append(scoped, url, user, pass, table)
        }
        addRows(n)
      } catch {
        case NonFatal(e) =>
          val msg = s"$table: ${e.getMessage}"
          System.err.println(s"[AdsToMySQLJob] !!! $msg")
          fail(msg)
      }
    }
  }

  /**
   * 读 MySQL 侧的列清单（顺带校验表存不存在）。
   *
   * 用 `information_schema.columns` 而不是 `SELECT * LIMIT 0` 的 ResultSetMetaData：
   * 后者在 MySQL 8 上会把 `rank` 这类保留字列名原样返回，但列顺序在驱动版本之间
   * 并不保证稳定；ORDINAL_POSITION 是明确的。
   */
  private def columnsOf(conn: JdbcConnection, table: String): Seq[String] = {
    val sql =
      """SELECT COLUMN_NAME FROM information_schema.columns
        |WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
        |ORDER BY ORDINAL_POSITION""".stripMargin
    val ps = conn.prepareStatement(sql)
    try {
      ps.setString(1, table)
      val rs: ResultSet = ps.executeQuery()
      val buf = scala.collection.mutable.ArrayBuffer.empty[String]
      while (rs.next()) {
        val c = rs.getString(1)
        if (!SERVER_MANAGED.contains(c)) buf += c
      }
      rs.close()
      if (buf.isEmpty) throw new IllegalStateException(
        s"MySQL 里没有表 $table（或它没有任何列）—— files/schema/analytics.sql 跑过了吗？")
      buf.toSeq
    } finally ps.close()
  }

  /** 只删本作业负责的那个日期范围；补跑单日不会把其它天抹掉。 */
  private def deleteRange(conn: JdbcConnection, table: String, from: String, to: String): Unit = {
    val ps = conn.prepareStatement(s"DELETE FROM `$table` WHERE `dt` BETWEEN ? AND ?")
    try {
      ps.setString(1, from)
      ps.setString(2, to)
      val n = ps.executeUpdate()
      if (n > 0) println(s"[AdsToMySQLJob]   先删 $table 范围内 $n 行旧数据")
    } finally ps.close()
  }
}
