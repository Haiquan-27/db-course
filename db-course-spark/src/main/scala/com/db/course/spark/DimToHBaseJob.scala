package com.db.course.spark

import java.time.LocalDate

import scala.util.control.NonFatal

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 把三张维表灌进 HBase —— 这就是"id-mapping"里的 **mapping 表**。
 *
 *   ods.users        →  dim:user          rowkey = user_id        (100 万行)
 *   ods.restaurants  →  dim:restaurant    rowkey = restaurant_id  (2.09 万行)
 *   ods.menu_items   →  dim:item          rowkey = item_id        (41.9 万行)
 *
 * 第四张 HBase 映射表 `dim:id_map`（device_id → user_id）不在这里建：它的数据源是
 * 行为事件而不是维表，规则也完全不同，由 IdMapBuildJob 单独算。写入部分共用
 * HBaseBulkWriter。
 *
 * 为什么维表要进 HBase，而不是留在 Hive 里 join：
 *   实时腿（Flink）每来一条行为事件，只有一个 user_id / restaurant_id，需要**点查**
 *   它的属性再盖章到事件上。这是逐条的、低延迟的随机读 —— Hive 是扫批量的，
 *   一条一次查询会被 SQL 编译和文件打开的开销吃掉；MySQL 在十几亿条事件的
 *   吞吐下会成为全局瓶颈。HBase 的 rowkey 就是业务 id，单条 Get 毫秒级，
 *   而且三张表都是全量覆盖写、不需要事务、不需要 join。
 *
 * 为什么不用 BulkLoad：
 *   BulkLoad 要先把 HFile 落到 region server 能读到的地方（通常要求同集群 HDFS），
 *   这套集群的 HBase 是单实例 + 本地 PVC，没有那个共享位置。改用 Put API 从
 *   executor 上并行写：每个分区一个 BufferedMutator（8 MB 缓冲），144 万行分钟级
 *   完成 —— 足够，而且 rowkey 已按 id 预分区，写入天然打散。
 *
 * 幂等：同一条 id 重复写是覆盖同一个 rowkey，不会产生重复行。维表属性天天变
 *   （last_active_time / monthly_sales / sales_count），所以是**最新值覆盖**：
 *   不比较时间戳，VERSIONS=1 的表里每次 Put 就是一次覆盖。
 *
 * 前置：DatasetToOdsJob 跑完（本作业从 ods.* 读，不直接碰数据集）。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.DimToHBaseJob db-course-spark.jar \
 *     --hbase-zk-quorum hbase-master-svc:2181
 *   只灌一张： … --tables users
 */
object DimToHBaseJob {

  /**
   * 年龄分段的参考年。用固定参考年而不是"当前年"：否则同一天跑两次的结果可能不同，
   * 而这批衍生列是要能重放的。取值 = 数据集的结束年（2026-11-25）。
   */
  private val AGE_REFERENCE_YEAR = 2026

  /**
   * 一张维表的规格：源表 → HBase 表、rowkey 列、要写的属性列、由代码算出的衍生列。
   *
   * 属性列在 ods 和 HBase 里**同名**（都是数据集的公开列名）—— 中间再起一套
   * 别名，等于每次查问题都要做一次中英互译，收益是零。
   *
   * 列清单必须和 config/hbase-create.txt 里 describe 出来的列一致：
   * 那边是给人看的表和预分区，这边决定往表里写什么，改一处要改两处。
   */
  private case class DimSpec(
      name: String,
      odsTable: String,
      hbaseTable: String,
      rowKeyCol: String,
      columns: Seq[String],
      derived: Seq[String]
  )

  private val SPECS: Seq[DimSpec] = Seq(
    DimSpec(
      name = "users", odsTable = "users", hbaseTable = "dim:user", rowKeyCol = "user_id",
      columns = Seq(
        "register_time", "register_channel", "gender", "birth_year",
        "city", "province", "district", "device_type", "os_type",
        "price_level", "cuisine_pref_top", "activity_tier",
        "is_anonymous", "last_active_time"
      ),
      derived = Seq("register_dt", "age_band", "updated_at")
    ),
    DimSpec(
      name = "restaurants", odsTable = "restaurants", hbaseTable = "dim:restaurant",
      rowKeyCol = "restaurant_id",
      columns = Seq(
        "restaurant_name", "brand_name", "is_chain", "cuisine", "price_level",
        "city", "province", "district", "avg_rating", "rating_count",
        "monthly_sales", "status"
      ),
      derived = Seq("price_band", "updated_at")
    ),
    DimSpec(
      name = "menu_items", odsTable = "menu_items", hbaseTable = "dim:item",
      rowKeyCol = "item_id",
      columns = Seq(
        "restaurant_id", "item_name", "category", "cuisine",
        "price", "original_price", "is_signature", "is_available", "sales_count"
      ),
      derived = Seq("updated_at")
    )
  )

  def main(args: Array[String]): Unit = {
    val a = parseArgs(args)
    val odsDb       = a.getOrElse("--ods-db", "ods")
    val zkQuorum    = a.getOrElse("--hbase-zk-quorum", "hbase-master-svc:2181")
    val znodeParent = a.getOrElse("--zookeeper-znode-parent", "/hbase")
    val sampleN     = a.getOrElse("--verify-sample", "5").toInt
    val mysqlUrl    = a.getOrElse("--mysql-url", "")
    val mysqlUser   = a.getOrElse("--mysql-user", "root")
    val mysqlPass   = a.getOrElse("--mysql-password", "root")
    val jobStartMs  = System.currentTimeMillis()

    val specs = a.get("--tables") match {
      case Some(csv) =>
        val want = csv.split(",").map(_.trim).filter(_.nonEmpty).toSet
        val hit = SPECS.filter(s => want.contains(s.name))
        require(hit.nonEmpty, s"未知的表名: $csv；可选 ${SPECS.map(_.name).mkString(", ")}")
        hit
      case None => SPECS
    }

    val spark = SparkSession.builder()
      .appName("DimToHBaseJob")
      .enableHiveSupport()
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    val summary = scala.collection.mutable.ArrayBuffer.empty[(String, Long, Long)]
    try {
      specs.foreach { spec =>
        println(s"[DimToHBaseJob] === ${spec.name} → ${spec.hbaseTable} ===")
        val src = spark.table(s"$odsDb.${spec.odsTable}")

        val missing = (spec.columns :+ spec.rowKeyCol).distinct.filterNot(src.columns.contains)
        require(missing.isEmpty,
          s"$odsDb.${spec.odsTable} 缺少列 ${missing.mkString(", ")} —— " +
            "先跑 DatasetToOdsJob，或检查 hive-ddl.sql 是不是改了列名")

        val prepared = prepare(src, spec)
        val total = prepared.count()
        println(s"[DimToHBaseJob]   $total 行待写（${spec.columns.length} 个属性列 + " +
          s"${spec.derived.length} 个衍生列）")

        val written = HBaseBulkWriter.write(spark, prepared, spec.hbaseTable, zkQuorum, znodeParent, "DimToHBaseJob")
        println(s"[DimToHBaseJob]   写入 $written 行")

        // 抽查 5 条：逐列比对回读值。updated_at 每次都不一样，不参与比对。
        val checked = spec.columns ++ spec.derived.filterNot(_ == "updated_at")
        HBaseBulkWriter.verify(prepared, spec.hbaseTable, checked, zkQuorum, znodeParent, sampleN,
          "DimToHBaseJob")
        summary += ((spec.hbaseTable, total, written))
      }

      println()
      println("[DimToHBaseJob] ============== id-mapping 维表 ==============")
      summary.foreach { case (t, in, out) =>
        val flag = if (in == out) "OK" else "MISMATCH"
        println(f"${t}%-18s 源 $in%10d 写 $out%10d  $flag")
      }
      println("[DimToHBaseJob] ===========================================")

      recordStats(mysqlUrl, mysqlUser, mysqlPass, jobStartMs, summary.toSeq)
      if (summary.exists { case (_, in, out) => in != out }) sys.exit(1)
    } finally {
      spark.close()
    }
  }

  // ---------------------------------------------------------------------------
  // 准备：所有属性统一成字符串
  // ---------------------------------------------------------------------------
  /**
   * 统一转 string 不是偷懒。HBase 存的本来就是 byte[]，"类型"是读的人约定的：
   * 写的时候按各自物理类型序列化，读的时候只要有一处理解不同（int 的字节序、
   * boolean 写成 "1" 还是 "true"），就会出现"查得到但值是乱码"这类最难查的问题。
   * 统一成字符串，只在读取端 parse 一次，口径只有一种。
   *
   * null 保持 null（写的时候跳过），不写空串 —— 否则"字段缺失"和"字段是空"
   * 在 HBase 里分不出来。
   */
  private def prepare(src: DataFrame, spec: DimSpec): DataFrame = {
    val base = src.select(
      (spec.rowKeyCol +: spec.columns).map(c => col(s"`$c`").cast("string").as(c)): _*
    )
    spec.name match {
      case "users" =>
        base
          .withColumn("register_dt", date_format(to_timestamp(col("register_time")), "yyyy-MM-dd"))
          .withColumn("age_band", ageBand(col("birth_year")))
          .withColumn("updated_at", current_timestamp().cast("string"))
      case "restaurants" =>
        base
          .withColumn("price_band", priceBand(col("price_level")))
          .withColumn("updated_at", current_timestamp().cast("string"))
      case _ =>
        base.withColumn("updated_at", current_timestamp().cast("string"))
    }
  }

  /**
   * 年龄分段。birth_year 有 8% 是空的 —— 归到"未知"，**不要丢掉这些行**：
   * 丢掉会让"按年龄段分布"的分母对不上总用户数，而分母对不上是分布分析里
   * 最常见、也最难解释的一类错。
   */
  private def ageBand(birthYear: Column): Column = {
    val age = lit(AGE_REFERENCE_YEAR) - birthYear.cast("int")
    when(birthYear.isNull, lit("未知"))
      .when(age < 18, lit("<18"))
      .when(age < 25, lit("18-24"))
      .when(age < 35, lit("25-34"))
      .when(age < 45, lit("35-44"))
      .when(age < 55, lit("45-54"))
      .otherwise(lit("55+"))
  }

  /**
   * 价格档位 → 可读标签。分布分析的下拉里显示的是"人均 20-40 元"这类标签，
   * 不是 price_level=2。映射放在这里而不是前端，是为了让 ADS 里的分桶和
   * 维表里的标签永远同源。
   */
  private def priceBand(priceLevel: Column): Column = {
    val lv = priceLevel.cast("int")
    when(priceLevel.isNull, lit("未知"))
      .when(lv <= 1, lit("人均 20 元以下"))
      .when(lv === 2, lit("人均 20-40 元"))
      .when(lv === 3, lit("人均 40-70 元"))
      .when(lv === 4, lit("人均 70-120 元"))
      .otherwise(lit("人均 120 元以上"))
  }


  private def recordStats(url: String, user: String, pass: String, startMs: Long,
                          summary: Seq[(String, Long, Long)]): Unit = {
    if (url.isEmpty) return
    var conn: java.sql.Connection = null
    try {
      conn = JobRunStatsWriter.openConnection(url, user, pass)
      JobRunStatsWriter.insertJobRunStats(
        conn,
        jobName = "DimToHBaseJob",
        dt = LocalDate.now(java.time.ZoneOffset.UTC).toString,
        inputRows = summary.map(_._2).sum,
        outputRows = summary.map(_._3).sum,
        targetStore = "hbase",
        durationMs = System.currentTimeMillis() - startMs,
        summary = JobRunStatsWriter.summaryJson(
          "tables" -> summary.map(_._1).mkString(",")
        )
      )
    } catch {
      case NonFatal(e) => System.err.println(s"[DimToHBaseJob] 写 t_job_run_stats 失败（忽略）: ${e.getMessage}")
    } finally {
      if (conn != null) conn.close()
    }
  }

  /** 与 DatasetToOdsJob 同一套解析：`--flag` 不会被当成下一个选项的值。 */
  private def parseArgs(args: Array[String]): Map[String, String] = {
    val out = scala.collection.mutable.LinkedHashMap.empty[String, String]
    var i = 0
    while (i < args.length) {
      if (args(i).startsWith("--")) {
        if (i + 1 < args.length && !args(i + 1).startsWith("--")) {
          out(args(i)) = args(i + 1); i += 2
        } else { out(args(i)) = ""; i += 1 }
      } else i += 1
    }
    out.toMap
  }
}
