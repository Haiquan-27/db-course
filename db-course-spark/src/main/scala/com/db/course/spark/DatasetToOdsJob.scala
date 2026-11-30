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
 *      例外：**分区表**（只有 events）在写的时候临时退回经典 FileOutputCommitter ——
 *      magic 属于 PathOutputCommitter 系，Spark 不允许它做动态分区覆盖（见 writeTable）。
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
 *
 * `--dataset-root` 写本地目录就行（`/data`），不带 scheme 的会被补成 `file://`：
 * 集群的默认 FS 是 s3a，裸路径会指到 S3 上的同名目录（见 withLocalScheme）。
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
    val datasetRoot   = withLocalScheme(a.getOrElse("--dataset-root", "/data"))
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

    val manifest = readManifest(manifestPath)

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

        // 路径必须带 scheme，且这里**救不了**：cluster 的 driver 配置里
        // spark.hadoop.fs.defaultFS=s3a://db-course（见 spark-stage-job.yaml.tmpl 的
        // spark-submit），而 Hadoop 对不带 scheme 的路径一律按默认 FS 解析
        //   ⇒ new Path("/data/parquet/users") 会变成 s3a://db-course/data/parquet/users，
        //     exists() 永远 false，报"源目录不存在（PVC 挂上了吗？）" —— 而 PVC 其实
        //     挂得好好的，人去查挂载只会白查一轮。所以 --dataset-root 在 main 里
        //     就被 withLocalScheme 补成 file://（见那里的注释）。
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

        // 期望行数：没给 dt 窗口就是 manifest 的全量 rows；给了窗口（此时只有分区表
        // events 会真的被裁）就用窗口内各文件的 rows 之和 —— 见 expectedRowsFor。
        val expected = expectedRowsFor(manifest, t, partCols, dtFrom, dtTo)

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
        println(s"[DatasetToOdsJob]   期望   $expected 行（manifest.json" +
          (if (partCols.contains("dt") && (dtFrom.nonEmpty || dtTo.nonEmpty)) "，dt 窗口内" else "，全量") + "）")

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

    // 分区表必须临时关掉 magic committer —— 这是 Spark 的硬限制，不是配置没调对：
    //   spark.sql.sources.partitionOverwriteMode=dynamic 时，Spark 在执行 INSERT 前会
    //   检查 committer 能不能"只覆盖有数据的那些分区"，而 PathOutputCommitter 系的
    //   committer（magic / directory）不实现这个语义，直接抛
    //     IOException: PathOutputCommitter does not support dynamicPartitionOverwrite
    //   （实测撞在 ods.events 上，前面 8 张非分区表全部正常 —— 所以问题只在分区表）。
    // → 分区表退回经典 FileOutputCommitter（Spark 默认的 SQLHadoopMapReduceCommitProtocol），
    //   它支持动态覆盖。代价是提交阶段逐文件 rename = S3 上 copy+delete（非原子、更慢），
    //   但 events 一个 dt 一个文件、30 天窗口才 30 个文件，可以接受；而"补一天的数据
    //   不抹掉其余 364 天"是动态覆盖给的**语义**，不能为了提交速度丢掉。
    // 非分区表（前面的 8 张，都是整表重写）继续用 magic。
    val partitioned = partCols.nonEmpty
    if (partitioned) {
      spark.conf.set("spark.sql.sources.commitProtocolClass",
        "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol")
      // 双保险：即使有哪条路径还会去问 S3ACommitterFactory，也别让它挑到 magic。
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.committer.name", "file")
    }
    try {
      // INSERT 是**命令**，spark.sql() 调用时就已经执行完（不是惰性的 DataFrame），
      // 所以这里不需要（也不能）从返回值里取行数 —— 行数由调用方 count 目标表来对账。
      spark.sql(s"INSERT OVERWRITE TABLE $target $partitionClause SELECT $selectList FROM __ods_source")
    } finally {
      if (partitioned) {
        spark.conf.set("spark.sql.sources.commitProtocolClass",
          "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
        spark.sparkContext.hadoopConfiguration.set("fs.s3a.committer.name", "magic")
      }
    }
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

  /**
   * 给本地路径补 `file://`。
   *
   * driver 的 `fs.defaultFS` 是 `s3a://db-course`，Hadoop 对**不带 scheme**的路径
   * 一律按默认 FS 解析 —— `/data/parquet/users` 会变成
   * `s3a://db-course/data/parquet/users`。只补 `--dataset-root` 一处就够了：源目录、
   * 默认 manifest 路径都是从它拼出来的。
   *
   * 带 scheme 的照样放行（`file:///data`、`s3a://…` 都能直接用）。
   */
  private def withLocalScheme(p: String): String =
    if (p.contains("://")) p else "file://" + p

  // ---------------------------------------------------------------------------
  // 对账
  // ---------------------------------------------------------------------------
  /**
   * 读 manifest.json 整棵树。文件 ~6 MB，直接整棵读进来即可
   * （里面逐文件的 sha256 只占空间，不参与判断）。
   *
   * 用的是**新建的** Configuration（不是 Spark 那个），所以这里的相对路径按
   * 默认的 file:/// 解析。仍然给 manifestPath 补 file://（见 withLocalScheme），
   * 免得哪天有人把它改成带 scheme 之外的写法时行为又跟着默认 FS 变。
   */
  private def readManifest(path: String): JsonNode = {
    val p = new Path(path)
    val fs = p.getFileSystem(new org.apache.hadoop.conf.Configuration())
    require(fs.exists(p), s"找不到 manifest: $path —— 对账是这个作业的核心，没有它就别装")
    val in = fs.open(p)
    try {
      val root: JsonNode = new ObjectMapper().readTree(in)
      require(!root.path("tables").isMissingNode, s"$path 里没有 tables 节点，格式变了？")
      root
    } finally in.close()
  }

  /** 从文件名里抠日期：`events/dt=2025-11-26/part-00.csv.gz`。 */
  private val DAY_IN_PATH = """dt=(\d{4}-\d{2}-\d{2})""".r

  /**
   * 这张表在本次装载范围内**应该**有多少行。
   *
   * 不分区 / 没给窗口 → manifest 的全量 `tables.<t>.rows`。
   * 分区表（只有 events）+ 给了 dt 窗口 → manifest 里**窗口内**各文件的 rows 之和。
   *
   * 为什么必须按窗口对账：把窗口内的 days 装载后拿全量 total 去比，差额恒等于
   * "窗口外那些天"，于是所有写入都对、却在对账收尾时 sys.exit(1) —— 一个只在
   * 最后一秒炸的假失败。之前脚本注释里写的"events 差值是预期内的，不是失败"
   * 本身就是错的：代码会把它当失败并退出 1。
   *
   * 日期是 ISO（yyyy-MM-dd），字典序即时间序，所以直接字符串比较。
   */
  private def expectedRowsFor(manifest: JsonNode, table: String,
                              partCols: Array[String],
                              dtFrom: String, dtTo: String): Long = {
    val node = manifest.path("tables").path(table)
    require(!node.isMissingNode, s"manifest.json 里没有 tables.$table —— 对账无依据，拒绝盲装")
    val total = node.path("rows").asLong(-1L)
    require(total >= 0, s"manifest.json 里没有 tables.$table.rows —— 对账无依据，拒绝盲装")

    val windowed = partCols.contains("dt") && (dtFrom.nonEmpty || dtTo.nonEmpty)
    if (!windowed) total
    else {
      import scala.jdk.CollectionConverters._
      val byDay = scala.collection.mutable.Map.empty[String, Long]
      node.path("files").elements().asScala.foreach { f =>
        DAY_IN_PATH.findFirstMatchIn(f.path("path").asText("")).foreach { m =>
          val d = m.group(1)
          if ((dtFrom.isEmpty || d >= dtFrom) && (dtTo.isEmpty || d <= dtTo))
            byDay(d) = byDay.getOrElse(d, 0L) + f.path("rows").asLong(0L)
        }
      }
      require(byDay.nonEmpty,
        s"manifest.json 的 tables.$table.files 里没有 dt=yyyy-MM-dd 形式的路径，" +
          s"没法按窗口对账 —— 要么给全量窗口，要么改这里的解析规则；不要静默放过")
      byDay.values.sum
    }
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
