package com.db.course.spark


import java.sql.{Connection => JdbcConnection}

import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 批腿的起点：把数据集（PVC 上只读的 parquet）装进 ODS。
 *
 *   读  file:///data/parquet/<table>            （8,629 个小 parquet，zstd）
 *   写  s3a://db-course/warehouse/ods/<table>   （ORC，events 按 dt 分区）
 *
 * 这个作业存在的唯一理由：**小文件**。
 *   数据集的 events 是 365 天 × 23 个分片 = 8,395 个文件，平均每个 5.7 MB。
 *   直接拿它当数仓的表用，每次查询都要开几万个 task，光调度开销就压死后端；
 *   而且集群的 S3 网关在小文件 PUT 上是瓶颈（≈1.5 文件/秒，且对象越多越慢）。
 *   重写成 ~256 MB 的大文件之后，文件数是**两个数量级**的下降，下游每一层都受益。
 *
 * 三件事必须一起做对，缺一个就会慢到跑不完：
 *   1. 输出文件数按源数据字节数算，不是拍脑袋定的（见 planPartitions）
 *   2. events 按 dt 重分区 ⇒ 每个 dt 恰好 1 个文件（不是"一天一个 task 各写一份"）
 *   3. S3 上用 magic committer + 关掉 multiobject delete
 *      （NFS 后端的 S3 网关上，默认 committer 的逐文件 rename 是纯 copy+delete，
 *       实测 245s → 45s；而 overwrite 时的批量删除会挂在 multi-object delete 上）
 *
 * 对账：装完逐表 count(*) 必须等于 manifest.json 里 tables.<t>.rows，九张表都要过。
 *   这是这个作业唯一能自证"没装丢、没装重"的手段 —— 数据集本身有 0.3% 的事件是
 *   重复上报的（同一 event_id 出现两次），所以**行数相等**才是对的，
 *   去重是 DWD 层的事，不是这一层的事。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.DatasetToOdsJob db-course-spark.jar \
 *     --dataset-root /data --target-file-mb 256
 *   只装几张表： … --tables users,orders
 *   只装一段事件： … --tables events --dt-from 2026-11-01 --dt-to 2026-11-25
 *   只看计划不写： … --dry-run
 */
object DatasetToOdsJob {

  /** 数据集里的九张表。顺序 = 装载顺序（小的先，失败时能早点发现环境问题）。 */
  private val ALL_TABLES = Seq(
    "users", "restaurants", "menu_items",
    "orders", "order_items", "reviews",
    "ad_impressions", "ad_clicks", "events"
  )

  def main(args: Array[String]): Unit = {
    val a = parseArgs(args)
    val datasetRoot   = a.getOrElse("--dataset-root", "/data")
    val parquetSubdir = a.getOrElse("--parquet-subdir", "parquet")
    val manifestPath  = a.getOrElse("--manifest", s"$datasetRoot/manifest.json")
    val odsDb         = a.getOrElse("--ods-db", "ods")
    val targetFileMb  = a.getOrElse("--target-file-mb", "256").toLong
    val dtFrom        = a.getOrElse("--dt-from", "").trim
    val dtTo          = a.getOrElse("--dt-to", "").trim
    val dryRun        = a.contains("--dry-run")
    val skipVerify    = a.contains("--skip-verify")
    // 显式标注类型：两个分支一个是 Array[String]、一个是 Seq[String]，
    // Array 不是 Seq 的子类型（只有隐式转换），Scala 求 LUB 会退化成 Object，
    // 于是下面 tables.foreach 直接编译不过。
    val tables: Seq[String] = a.get("--tables") match {
      case Some(csv) =>
        val want = csv.split(",").map(_.trim).filter(_.nonEmpty).toSeq
        val unknown = want.filterNot(ALL_TABLES.contains)
        require(unknown.isEmpty, s"未知的表名: ${unknown.mkString(", ")}；可选: ${ALL_TABLES.mkString(", ")}")
        want
      case None => ALL_TABLES
    }

    val mysqlUrl  = a.getOrElse("--mysql-url", "")
    val mysqlUser = a.getOrElse("--mysql-user", "root")
    val mysqlPass = a.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    val expectedRows = readManifestRows(manifestPath)

    val spark = SparkSession.builder()
      .appName("DatasetToOdsJob")
      .enableHiveSupport()
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      // 全动态分区：events 一次 INSERT 就落到各自的 dt= 分区，并注册进 metastore。
      // strict 模式要求至少一个静态分区，这里放开。
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      // 只覆盖本次写到的分区：单日补数不会把另外 364 天抹掉。
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      // ORC 外表走 datasource 写入路径（Spark 默认就是 true，这里写明，
      // 因为它一旦为 false 就退回 Hive 的 committer，下面那套 S3A committer 全部失效）。
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      // ---- S3A 提交：magic committer ----
      .config("spark.hadoop.fs.s3a.committer.name", "magic")
      .config("spark.hadoop.fs.s3a.committer.magic.enabled", "true")
      .config("spark.sql.sources.commitProtocolClass",
              "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
      .config("spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a",
              "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory")
      // 这台 S3 网关后面是 NFS，multi-object delete 会让大目录的 overwrite 卡住
      // （删 8,000 个对象时挂起）。逐个删慢但会完成。
      .config("spark.hadoop.fs.s3a.multiobjectdelete.enable", "false")
      .getOrCreate()

    val results = scala.collection.mutable.ArrayBuffer.empty[TableResult]
    try {
      tables.foreach { t =>
        val srcPath = s"$datasetRoot/$parquetSubdir/$t"
        val target  = s"$odsDb.$t"
        val expected = expectedRows.getOrElse(t,
          throw new IllegalArgumentException(
            s"manifest.json 里没有 tables.$t.rows —— 对账无依据，拒绝盲装"))

        // 用路径自己解析 FS：数据集在本地 PVC（file://），数仓在 s3a。
        // 不能图省事用默认 FS —— 集群里 fs.defaultFS 是 s3a，拿它去找 /data 会找不到。
        val srcFs = new Path(srcPath).getFileSystem(spark.sparkContext.hadoopConfiguration)
        if (!srcFs.exists(new Path(srcPath))) {
          throw new IllegalArgumentException(s"源目录不存在: $srcPath（PVC 挂上了吗？）")
        }

        // 目标表的列定义来自 metastore（hive-ddl.sql 建的）。按**名字**选列，
        // 顺序跟随目标表 —— Spark 的 INSERT 是位置匹配，靠这一步把"列错位"这类
        // 静默事故变成"改名即报错"。
        //
        // 用 catalog.listColumns 而不是 DataFrame.columns：DataFrame 上根本没有
        // partitionColumns 这个公开 API（只有 internals 里的），而 listColumns 返回的
        // Column 带 isPartition 标志，正是"哪些是分区列"的权威答案。
        val cols = spark.catalog.listColumns(target).collect()
        require(cols.nonEmpty, s"$target 不存在或没有列 —— hive-ddl.sql 跑过了吗？")
        val partCols = cols.filter(_.isPartition).map(_.name)
        val dataCols = cols.filterNot(_.isPartition).map(_.name)

        val raw = spark.read.parquet(srcPath)
        // 源里分区列叫 event_date，目标里叫 dt（和下游各层统一）。
        val src = if (partCols.contains("dt") && raw.columns.contains("event_date"))
          raw.withColumnRenamed("event_date", "dt") else raw

        val missing = (dataCols ++ partCols).filterNot(src.columns.contains)
        require(missing.isEmpty,
          s"$t: 源数据缺少目标列 ${missing.mkString(", ")} —— " +
            s"要么 DDL 改了列名，要么源路径指错了。不要改这里的映射，改 hive-ddl.sql。")

        val filtered = applyDtWindow(src, partCols, dtFrom, dtTo)

        val plan = planPartitions(spark, filtered, partCols, srcPath, targetFileMb)
        println(s"[DatasetToOdsJob] === $t ===")
        println(s"[DatasetToOdsJob]   源     $srcPath")
        println(s"[DatasetToOdsJob]   目标   $target（${dataCols.length} 数据列" +
          (if (partCols.nonEmpty) s" + 分区 ${partCols.mkString(",")}" else "") + "）")
        println(s"[DatasetToOdsJob]   计划   ${plan.describe}")
        println(s"[DatasetToOdsJob]   期望   $expected 行（manifest.json）")

        if (dryRun) {
          results += TableResult(t, expected, -1L, plan.describe, None)
        } else {
          writeTable(spark, filtered, target, dataCols, partCols, plan)
          // 对账用 count(*)：ORC 的 count(*) 只读 footer 的行数统计，不扫数据
          // （前提是没有 filter、不需要投影），所以 17 亿行的表也是秒级。
          val actual = if (skipVerify) -1L else spark.table(target).count()
          val diff = if (actual < 0) None else Some(actual - expected)
          println(s"[DatasetToOdsJob]   实际   ${if (actual < 0) "(跳过)" else actual.toString} 行" +
            diff.map(d => if (d == 0) "  ✓ 与 manifest 一致" else s"  ✗ 差 $d 行").getOrElse(""))
          results += TableResult(t, expected, actual, plan.describe, diff)
        }
      }

      report(results, dryRun)
      recordStats(mysqlUrl, mysqlUser, mysqlPass, jobStartMs, results)

      // 对账失败 = 退出码非 0。调度脚本据此拦住下游 —— 数仓里装错的行数
      // 会一路传到 ADS 的每一个指标上，越晚发现越贵。
      val bad = results.filter(r => r.diff.exists(_ != 0))
      if (bad.nonEmpty) {
        System.err.println(s"[DatasetToOdsJob] 对账失败 ${bad.length} 张表: ${bad.map(_.table).mkString(", ")}")
        sys.exit(1)
      }
    } finally {
      spark.stop()
    }
  }

  // ---------------------------------------------------------------------------
  // 输出文件数：按源数据**实际字节数**算，不猜
  // ---------------------------------------------------------------------------
  /**
   * events 是分区表，按 dt 重分区 ⇒ 每个 dt 一个文件（365 个）。
   *   为什么不是 COALESCE(n)：COALESCE 只减 task 数，不减"每个 task 写它见到的
   *   所有分区"这个事实，结果是 n×分区数 个小文件。repartition(dt) 先按分区键
   *   打散，保证一个 dt 只由一个 task 写，才是真的"一天一个文件"。
   *   代价是一次全量 shuffle；单日补数时数据本来就只有一天，shuffle 可忽略。
   *
   * 非分区表：n = ceil(源字节 / 目标文件大小)。源目录里的文件大小直接跟数据集
   *   落盘时的大小一致，比从 manifest 里的 gzip 字节数推算准（编解码不同）。
   */
  private case class PartitionPlan(partitions: Int, describe: String)

  private def planPartitions(spark: SparkSession, df: DataFrame, partCols: Array[String],
                             srcPath: String, targetFileMb: Long): PartitionPlan = {
    if (partCols.nonEmpty) {
      PartitionPlan(-1, s"按 ${partCols.mkString(",")} 重分区（每个分区 1 个文件）")
    } else {
      val bytes = sourceBytes(spark, srcPath)
      val target = math.max(1L, targetFileMb) * 1024L * 1024L
      val n = math.max(1, math.ceil(bytes.toDouble / target).toInt)
      PartitionPlan(n, s"${human(bytes)} ÷ ${targetFileMb}MB ⇒ $n 个文件")
    }
  }

  private def sourceBytes(spark: SparkSession, srcPath: String): Long = {
    val path = new Path(srcPath)
    val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    // 递归求和的现成实现，不用自己遍历 —— 8,395 个文件手写 listFiles 也一样，
    // 但 getContentSummary 在本地文件系统上是单次目录树遍历，省一次迭代器适配。
    fs.getContentSummary(path).getLength
  }

  private def human(bytes: Long): String =
    if (bytes >= 1024L * 1024 * 1024) f"${bytes / 1073741824.0}%.1f GB"
    else if (bytes >= 1024L * 1024) f"${bytes / 1048576.0}%.0f MB"
    else f"${bytes / 1024.0}%.0f KB"

  // ---------------------------------------------------------------------------
  // 写
  // ---------------------------------------------------------------------------
  private def writeTable(spark: SparkSession, src: DataFrame, target: String,
                         dataCols: Array[String], partCols: Array[String],
                         plan: PartitionPlan): Unit = {
    // 列名带反引号：城乡/状态这类列名在 SQL 里是常见关键字风险点，统一引起来最省事。
    val selectList = (dataCols ++ partCols).map(c => s"`$c`").mkString(", ")
    val partitionClause =
      if (partCols.nonEmpty) s"PARTITION (${partCols.mkString(", ")})" else ""

    val reshaped =
      if (plan.partitions > 0) src.repartition(plan.partitions)
      else src.repartition(partCols.map(col): _*)

    reshaped.createOrReplaceTempView("__ods_source")
    // INSERT 是**命令**，spark.sql() 调用时就已经执行完（不是惰性的 DataFrame），
    // 所以这里不需要（也不能）从返回值里取行数 —— 行数由调用方 count 目标表来对账。
    spark.sql(s"INSERT OVERWRITE TABLE $target $partitionClause SELECT $selectList FROM __ods_source")
    ()
  }

  private def applyDtWindow(src: DataFrame, partCols: Array[String],
                            dtFrom: String, dtTo: String): DataFrame = {
    if (!partCols.contains("dt") || (dtFrom.isEmpty && dtTo.isEmpty)) src
    else {
      val conds = Seq(
        if (dtFrom.nonEmpty) Some(to_date(col("dt")) >= to_date(lit(dtFrom))) else None,
        if (dtTo.nonEmpty)   Some(to_date(col("dt")) <= to_date(lit(dtTo)))   else None
      ).flatten
      println(s"[DatasetToOdsJob]   dt 窗口 ${if (dtFrom.nonEmpty) dtFrom else "(最早)"}" +
        s" .. ${if (dtTo.nonEmpty) dtTo else "(最新)"}")
      src.filter(conds.reduce(_ && _))
    }
  }

  // ---------------------------------------------------------------------------
  // 对账
  // ---------------------------------------------------------------------------
  /**
   * 读 manifest.json 的 tables.<t>.rows。文件 ~6 MB，直接整棵读进来即可
   * （里面逐文件的 sha256 只占空间，不参与判断）。
   */
  private def readManifestRows(path: String): Map[String, Long] = {
    val p = new Path(path)
    val fs = p.getFileSystem(new org.apache.hadoop.conf.Configuration())
    require(fs.exists(p), s"找不到 manifest: $path —— 对账是这个作业的核心，没有它就别装")
    val in = fs.open(p)
    try {
      val root: JsonNode = new ObjectMapper().readTree(in)
      val tables = root.path("tables")
      require(!tables.isMissingNode, s"$path 里没有 tables 节点，格式变了？")
      import scala.jdk.CollectionConverters._
      tables.fields().asScala.map { e =>
        e.getKey -> e.getValue.path("rows").asLong(-1L)
      }.toMap.filter(_._2 >= 0)
    } finally in.close()
  }

  private case class TableResult(table: String, expected: Long, actual: Long,
                                 plan: String, diff: Option[Long])

  // 参数类型用 scala.collection.Seq（不是默认的 immutable.Seq）：调用方传的是
  // mutable.ArrayBuffer，在 Scala 2.13 里它不是 immutable.Seq 的子类型。
  private def report(results: scala.collection.Seq[TableResult], dryRun: Boolean): Unit = {
    println()
    println("[DatasetToOdsJob] ================ 装载报告 ================")
    println(f"${"table"}%-16s ${"expected"}%14s ${"actual"}%14s  ${"status"}%-8s plan")
    results.foreach { r =>
      val (status, actual) = if (dryRun) ("dry-run", "-") else if (r.actual < 0) ("skipped", "-") else {
        (if (r.diff.contains(0L)) "OK" else "MISMATCH", r.actual.toString)
      }
      println(f"${r.table}%-16s ${r.expected}%14d ${actual}%14s  $status%-8s ${r.plan}")
    }
    println("[DatasetToOdsJob] ==========================================")
    if (!dryRun) {
      val total = results.filter(_.actual >= 0).map(_.actual).sum
      val totalExpected = results.filter(_.actual >= 0).map(_.expected).sum
      println(s"[DatasetToOdsJob] 合计 $total 行（manifest 期望 $totalExpected）")
    }
  }

  private def recordStats(url: String, user: String, pass: String, startMs: Long,
                          results: scala.collection.Seq[TableResult]): Unit = {
    if (url.isEmpty) return
    var conn: JdbcConnection = null
    try {
      conn = JobRunStatsWriter.openConnection(url, user, pass)
      JobRunStatsWriter.insertJobRunStats(
        conn,
        jobName = "DatasetToOdsJob",
        dt = java.time.LocalDate.now(java.time.ZoneOffset.UTC).toString,
        inputRows = results.map(_.expected).sum,
        outputRows = results.filter(_.actual >= 0).map(_.actual).sum,
        targetStore = "hive",
        durationMs = System.currentTimeMillis() - startMs,
        summary = JobRunStatsWriter.summaryJson(
          "tables" -> results.map(_.table).mkString(","),
          "mismatched" -> results.filter(r => r.diff.exists(_ != 0)).map(_.table).mkString(",")
        )
      )
    } catch {
      // 统计写失败绝不能让装好的数据前功尽弃。
      case NonFatal(e) => System.err.println(s"[DatasetToOdsJob] 写 t_job_run_stats 失败（忽略）: ${e.getMessage}")
    } finally {
      if (conn != null) conn.close()
    }
  }

  // ---------------------------------------------------------------------------
  /**
   * `--key value` 成对解析，`--flag`（后面不是另一个 --opt）解析成空串开关。
   * 不能照搬其它作业的 `sliding(2,2)`：那样 `--dry-run --tables users` 会把
   * `--tables` 当成 `--dry-run` 的值。
   */
  private def parseArgs(args: Array[String]): Map[String, String] = {
    val out = scala.collection.mutable.LinkedHashMap.empty[String, String]
    var i = 0
    while (i < args.length) {
      if (args(i).startsWith("--")) {
        if (i + 1 < args.length && !args(i + 1).startsWith("--")) {
          out(args(i)) = args(i + 1); i += 2
        } else {
          out(args(i)) = ""; i += 1
        }
      } else i += 1
    }
    out.toMap
  }
}
