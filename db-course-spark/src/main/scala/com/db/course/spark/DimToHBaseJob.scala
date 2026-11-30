package com.db.course.spark

import java.time.LocalDate

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{BufferedMutator, Connection, ConnectionFactory, Get, Put}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 把三张维表灌进 HBase —— 这就是"id-mapping"里的 **mapping 表**。
 *
 *   ods.users        →  dim:user          rowkey = user_id        (100 万行)
 *   ods.restaurants  →  dim:restaurant    rowkey = restaurant_id  (2.09 万行)
 *   ods.menu_items   →  dim:item          rowkey = item_id        (41.9 万行)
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

  private val CF = Bytes.toBytes("cf")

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

        val written = writeToHBase(spark, prepared, spec.hbaseTable, zkQuorum, znodeParent)
        println(s"[DimToHBaseJob]   写入 $written 行")

        if (sampleN > 0) verify(prepared, spec, zkQuorum, znodeParent, sampleN)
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

  // ---------------------------------------------------------------------------
  // 写：executor 上按分区并行 + BufferedMutator
  // ---------------------------------------------------------------------------
  private def writeToHBase(spark: SparkSession, df: DataFrame, hbaseTable: String,
                           zkQuorum: String, znodeParent: String): Long = {
    val schema = df.schema.fieldNames
    val rowKeyCol = schema.head
    // updated_at 单独写（不参与抽样比对，值每次都不一样）
    val qualifiers = schema.drop(1).filterNot(_ == "updated_at")

    // 至少 24 个分区，让所有 executor 一起写：数据量小的表（2 万行餐厅）
    // 也不能只用一两个分区，那会把一次集群写退化成单线程。
    val partitions = math.max(24, spark.sparkContext.defaultParallelism)
    val rowsWritten = spark.sparkContext.longAccumulator(s"hbase_rows_${hbaseTable.replace(':', '_')}")
    val failedParts = spark.sparkContext.longAccumulator(s"hbase_parts_${hbaseTable.replace(':', '_')}")
    val bc = spark.sparkContext.broadcast((zkQuorum, znodeParent, hbaseTable))

    // 显式标注 rows 的类型：Dataset.foreachPartition 有 SAM 和函数两个重载，
    // 配合 spark.implicits._ 时 Scala 推不出来（CI 上真炸过一次）。
    df.repartition(partitions).foreachPartition { (rows: Iterator[org.apache.spark.sql.Row]) =>
      val (zk, zn, table) = bc.value
      val conf = HBaseConfiguration.create()
      conf.set("hbase.zookeeper.quorum", zk)
      conf.set("zookeeper.znode.parent", zn)
      conf.setLong("hbase.client.write.buffer", 8L * 1024 * 1024)
      conf.setInt("hbase.client.retries.number", 5)

      var conn: Connection = null
      var mutator: BufferedMutator = null
      var n = 0L
      var pending = 0
      try {
        conn = ConnectionFactory.createConnection(conf)
        mutator = conn.getBufferedMutator(TableName.valueOf(table))
        rows.foreach { row =>
          val key = row.getString(0)
          // 没有 rowkey 的行直接跳过：写进去也只是一个永远查不到的垃圾行，
          // 而且 null rowkey 会在 Put 构造时 NPE。
          if (key != null && key.nonEmpty) {
            val ts = System.currentTimeMillis()
            val put = new Put(Bytes.toBytes(key))
            qualifiers.foreach { q =>
              val v = row.getAs[String](q)
              if (v != null) put.addColumn(CF, Bytes.toBytes(q), ts, Bytes.toBytes(v))
            }
            val ua = row.getAs[String]("updated_at")
            if (ua != null) put.addColumn(CF, Bytes.toBytes("updated_at"), ts, Bytes.toBytes(ua))

            mutator.mutate(put)
            pending += 1
            n += 1
            // 攒到 2000 条主动 flush：mutate() 只进缓冲，flush() 才发 RPC。
            // 不主动 flush 的话，一个分区几万行会一直堆到 close() 才一次性发出去。
            if (pending >= 2000) { mutator.flush(); pending = 0 }
          }
        }
        mutator.flush()
        rowsWritten.add(n)
      } catch {
        // 单个分区失败不拖垮整张表，但必须计数 —— 静默吞掉就变成
        // "作业成功、表里却是空的"，这种最难发现。
        case NonFatal(e) =>
          failedParts.add(1)
          System.err.println(s"[DimToHBaseJob] $table 分区写入失败: ${e.getMessage}")
      } finally {
        if (mutator != null) try mutator.close() catch { case NonFatal(_) => }
        if (conn != null) try conn.close() catch { case NonFatal(_) => }
      }
    }

    val failed = failedParts.value
    if (failed > 0) {
      System.err.println(s"[DimToHBaseJob] !!! $hbaseTable 部分写入：${rowsWritten.value} 行，" +
        s"$failed/$partitions 个分区失败")
    }
    rowsWritten.value
  }

  // ---------------------------------------------------------------------------
  // 抽查：写完 Get 回来几条，确认"写进去的"和"读出来的"一致
  // ---------------------------------------------------------------------------
  /**
   * 不做全表 count（144 万行的 Scan 是纯浪费），改成抽样回读：抽到的 id 逐列比对，
   * 任何一列对不上都说明写/读的类型约定不一致。这是 HBase 这种 schema-less 存储上
   * 唯一能在自动流程里做的正确性检查。
   */
  private def verify(df: DataFrame, spec: DimSpec, zkQuorum: String,
                     znodeParent: String, n: Int): Unit = {
    val samples = df.select(col(s"`${spec.rowKeyCol}`")).limit(n).collect()
      .map(_.getString(0)).filter(_ != null)
    if (samples.isEmpty) return

    val expected = df.filter(col(s"`${spec.rowKeyCol}`").isin(samples: _*)).collect()
      .map(r => r.getString(0) -> r).toMap

    val conf: Configuration = HBaseConfiguration.create()
    conf.set("hbase.zookeeper.quorum", zkQuorum)
    conf.set("zookeeper.znode.parent", znodeParent)
    var conn: Connection = null
    try {
      conn = ConnectionFactory.createConnection(conf)
      val table = conn.getTable(TableName.valueOf(spec.hbaseTable))
      val checked = spec.columns ++ spec.derived.filterNot(_ == "updated_at")
      var ok = 0
      var bad = 0
      samples.foreach { id =>
        val res = table.get(new Get(Bytes.toBytes(id)))
        expected.get(id).foreach { row =>
          val mismatches = checked.flatMap { q =>
            val want = Option(row.getAs[String](q))
            val got = Option(res.getValue(CF, Bytes.toBytes(q))).map(Bytes.toString)
            if (want == got) None
            else Some(s"$q: 期望=${want.getOrElse("(null)")} 实得=${got.getOrElse("(null)")}")
          }
          if (mismatches.isEmpty) ok += 1
          else {
            bad += 1
            System.err.println(s"[DimToHBaseJob]   抽查不一致 $id → ${mismatches.mkString("; ")}")
          }
        }
      }
      println(s"[DimToHBaseJob]   抽查 ${samples.length} 条: $ok 条一致" +
        (if (bad > 0) s"，$bad 条不一致 ✗" else " ✓"))
      table.close()
    } catch {
      // 抽查失败不该让已经写完的数据作废，但要把话说清楚。
      case NonFatal(e) => System.err.println(s"[DimToHBaseJob]   抽查失败（忽略）: ${e.getMessage}")
    } finally {
      if (conn != null) try conn.close() catch { case NonFatal(_) => }
    }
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
