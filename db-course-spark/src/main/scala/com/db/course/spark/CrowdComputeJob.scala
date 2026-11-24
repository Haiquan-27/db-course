package com.db.course.spark

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.hbase.{HBaseConfiguration, KeyValue, TableName}
import org.apache.hadoop.hbase.client.{BufferedMutator, Connection, ConnectionFactory, Put, RegionLocator, Table}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.{HFileOutputFormat2, LoadIncrementalHFiles}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.mapreduce.Job
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

import java.sql.{Connection => JdbcConnection, DriverManager, PreparedStatement, Timestamp}
import java.time.LocalDateTime
import java.util.UUID
import scala.collection.mutable

/**
 * Spark job for crowd packet computation.
 *
 * Reads user tags from Hive DWS layer, applies 15+ crowd definitions,
 * writes matched users to HBase via BulkLoad, persists to Hive ADS table,
 * and updates crowd metadata in MySQL.
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.CrowdComputeJob \
 *     db-course-spark.jar --dt 20260605 --hbase-namespace crowd --hbase-table crowd_packet
 */
object CrowdComputeJob {

  // Column family name for HBase
  private val CF = Bytes.toBytes("cf")

  // HFile staging directory on HDFS
  private val HFILE_TMP_DIR = "/tmp/hfile-staging"

  // Row key separator
  private val ROW_KEY_SEP: Byte = 0x00

  case class CrowdDef(
    name: String,
    category: String,
    description: String,
    filterExpr: String,
    extraColumns: Seq[String] = Seq.empty
  )

  def main(args: Array[String]): Unit = {
    // --- Parse arguments ---
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs("--dt")
    val hbaseNamespace = parsedArgs.getOrElse("--hbase-namespace", "crowd")
    val hbaseTable = parsedArgs.getOrElse("--hbase-table", "crowd_packet")
    val hbaseNsTable = s"${hbaseNamespace}:${hbaseTable}"
    val hiveDb = parsedArgs.getOrElse("--hive-db", "dws")
    val adsDb = parsedArgs.getOrElse("--ads-db", "ads")
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url",
      "jdbc:mysql://localhost:3306/db_course?useSSL=false&serverTimezone=Asia/Shanghai")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "root")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    // --- Build SparkSession ---
    val spark = SparkSession.builder()
      .appName(s"CrowdComputeJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .getOrCreate()

    // --- HBase configuration ---
    val hbaseConf = HBaseConfiguration.create()
    hbaseConf.set("hbase.zookeeper.quorum",
      parsedArgs.getOrElse("--hbase-zookeeper-quorum", "localhost"))
    hbaseConf.set("zookeeper.znode.parent",
      parsedArgs.getOrElse("--zookeeper-znode-parent", "/hbase"))

    var userTags: DataFrame = null

    try {
      // =====================================================================
      // Step 1: Read user tags table
      // =====================================================================
      userTags = readUserTags(spark, hiveDb, dt)
      val totalUsers = userTags.count()
      println(s"[CrowdComputeJob] Loaded $totalUsers user tags for dt=$dt")

      if (totalUsers == 0) {
        println(s"[CrowdComputeJob] No user tags found for dt=$dt. Aborting.")
        return
      }

      userTags.persist(StorageLevel.MEMORY_AND_DISK)

      // =====================================================================
      // Step 2: Define crowd definitions (15+ crowd types)
      // =====================================================================
      val crowds = Seq(
        // ========== Original cuisine/taste/meal crowds ==========
        CrowdDef("晚餐辣味偏好人群", "dinner_spicy",
          "活跃餐段为晚餐且口味含辣的偏好辣味的用户",
          "active_meal LIKE '%dinner%' AND taste_tags LIKE '%辣%'"),

        CrowdDef("午餐办公人群", "lunch_office",
          "午餐时段活跃，场景为商务办公的用户",
          "active_meal LIKE '%lunch%' AND meal_scene = 'business'"),

        CrowdDef("家庭周末聚餐人群", "family_weekend",
          "场景标签为家庭聚餐的用户",
          "meal_scene = 'family'"),

        CrowdDef("高价值用户人群", "high_value",
          "客单价等级4-5，月订单>=5笔的高价值用户",
          "price_level >= 4 AND total_orders_30d >= 5"),

        CrowdDef("流失风险人群", "churn_risk",
          "30天未下单但仍保持高频访问的用户（需重点唤回）",
          "(order_freq = 'churn' OR order_freq = 'low') AND total_events_30d >= 29"),

        CrowdDef("甜味偏好人群", "sweet_tooth",
          "口味标签含甜的用户",
          "taste_tags LIKE '%甜%'"),

        CrowdDef("夜宵活跃人群", "latenight",
          "活跃餐段含夜宵的用户",
          "active_meal LIKE '%latenight%'"),

        CrowdDef("火锅爱好者人群", "cuisine_hotpot",
          "菜系偏好含火锅的用户",
          "cuisine_tags LIKE '%火锅%'"),

        CrowdDef("川菜爱好者人群", "cuisine_sichuan",
          "菜系偏好含川菜的用户",
          "cuisine_tags LIKE '%川菜%'"),

        CrowdDef("约会场景人群", "date_night",
          "晚餐时段活跃且场景标签为约会的用户",
          "active_meal LIKE '%dinner%' AND meal_scene = 'date'"),

        CrowdDef("早餐爱好者人群", "breakfast_lover",
          "早餐时段活跃的用户",
          "active_meal LIKE '%breakfast%'"),

        CrowdDef("烧烤爱好者人群", "bbq_fan",
          "菜系偏好含烧烤的用户",
          "cuisine_tags LIKE '%烧烤%' OR cuisine_tags LIKE '%烤肉%'"),

        CrowdDef("日料爱好者人群", "japanese_lover",
          "菜系偏好含日料的用户",
          "cuisine_tags LIKE '%日料%' OR cuisine_tags LIKE '%日本料理%'"),

        CrowdDef("平价实惠人群", "budget_diner",
          "价格等级1-2、活跃度中等的用户",
          "price_level <= 2 AND total_events_30d BETWEEN 26 AND 28"),

        CrowdDef("高端精致人群", "premium_diner",
          "价格等级5，追求高端品质的用户",
          "price_level >= 5"),

        // ========== RFM segmentation crowds ==========
        CrowdDef("RFM冠军用户", "rfm_champions",
          "RFM三维度均>=4的高价值高忠诚用户",
          "rfm_segment = 'champions'"),

        CrowdDef("RFM忠诚用户", "rfm_loyal",
          "RFM三维度均>=3的稳定忠诚用户",
          "rfm_segment = 'loyal'"),

        CrowdDef("RFM流失风险", "rfm_at_risk",
          "近期活跃下降但历史消费高的流失风险用户",
          "rfm_segment = 'at_risk'"),

        CrowdDef("RFM新客潜力", "rfm_new_promising",
          "近期活跃但频次待提升的新用户",
          "rfm_segment = 'new_promising'"),

        CrowdDef("RFM已流失", "rfm_lost",
          "长期未活跃的低频低消费用户",
          "rfm_segment = 'lost'"),

        // ========== Lifecycle crowds ==========
        CrowdDef("新用户", "lifecycle_new",
          "注册7天内、行为记录较少的新用户",
          "lifecycle_stage = 'new' AND total_events_30d <= 25"),

        CrowdDef("活跃用户", "lifecycle_active",
          "7天内有活跃的忠实用户",
          "lifecycle_stage = 'active'"),

        CrowdDef("休眠用户", "lifecycle_dormant",
          "7-30天未活跃的沉默用户",
          "lifecycle_stage = 'dormant'"),

        CrowdDef("流失用户", "lifecycle_lost",
          "30天以上未活跃的流失用户",
          "lifecycle_stage = 'lost'"),

        // ========== Funnel/conversion crowds ==========
        CrowdDef("高转化用户", "high_converter",
          "搜索到支付整体转化率>=30%的用户",
          "overall_conversion_rate >= 0.3"),

        CrowdDef("低转化用户", "low_converter",
          "有搜索行为但转化率<5%的用户",
          "overall_conversion_rate > 0 AND overall_conversion_rate < 0.05"),

        CrowdDef("购物车放弃者", "cart_abandoner",
          "加购但下单率低于30%的用户",
          "cart_to_order_rate < 0.3 AND cart_count > 3"),

        CrowdDef("纯浏览用户", "browser_only",
          "多次搜索但从未下单的用户",
          "search_count > 5 AND order_count = 0"),

        // ========== Temporal crowds ==========
        CrowdDef("周末食客", "temporal_weekend",
          "周末活跃占比超过60%的用户",
          "temporal_pattern = 'weekend_oriented'"),

        CrowdDef("工作日食客", "temporal_weekday",
          "工作日活跃为主的用户",
          "temporal_pattern = 'weekday_oriented'"),

        // ========== Graph-enriched crowds ==========
        CrowdDef("社交影响者", "social_influencer",
          "在共访/共味图中邻居节点数>10的影响者",
          "graph_segment = 'social_influencer'"),

        CrowdDef("社区核心", "community_hub",
          "社交图中边数>20的社区中心节点",
          "graph_segment = 'community_hub'"),

        // ========== Geographic crowds ==========
        CrowdDef("同城用户群", "geo_same_city",
          "城市可识别、近期活跃度较高的用户群",
          "city IS NOT NULL AND city != '' AND city != 'unknown' AND total_events_30d >= 26"),

        // ========== Composite crowds ==========
        CrowdDef("高价值活跃周末用户", "high_value_active_weekend",
          "RFM冠军/忠诚+活跃+周末偏好的复合人群",
          "rfm_segment IN ('champions', 'loyal') AND lifecycle_stage = 'active' AND temporal_pattern = 'weekend_oriented'"),

        CrowdDef("流失唤醒人群", "dormant_reactivate",
          "休眠但有历史高消费的唤醒目标人群",
          "lifecycle_stage = 'dormant' AND m_score >= 3"),

        CrowdDef("高价值流失预警", "high_value_churn_warning",
          "RFM流失风险且有高端消费历史的用户",
          "rfm_segment = 'at_risk' AND m_score >= 4"),

        CrowdDef("新客转化提升", "new_user_conversion_boost",
          "新用户中浏览多但转化低的培育对象",
          "lifecycle_stage = 'new' AND search_count > 3 AND overall_conversion_rate < 0.1"),

        CrowdDef("社交扩散种子", "social_diffusion_seed",
          "社交影响者且活跃的种子传播人群",
          "graph_segment = 'social_influencer' AND lifecycle_stage = 'active'")
      )

      println(s"[CrowdComputeJob] Defined ${crowds.size} crowd types")

      // =====================================================================
      // Step 3: Compute each crowd type
      // =====================================================================
      val crowdResults = computeCrowds(spark, userTags, crowds, dt)

      println(s"[CrowdComputeJob] Computed ${crowdResults.size} crowd results")

      // =====================================================================
      // Step 4: Write to Hive ads_crowd_packet table
      // =====================================================================
      writeToHive(spark, crowdResults, adsDb, dt)
      // Total output rows = sum of per-crowd user counts (also what Hive/HBase received).
      val totalOutputRows = crowdResults.map(_.count).sum

      // =====================================================================
      // Step 5: Write to HBase (graceful fallback on failure)
      // =====================================================================
      try {
        writeToHBaseBulkLoad(spark, crowdResults, hbaseConf, hbaseNsTable, dt)
      } catch {
        case e: Exception =>
          println(s"[CrowdComputeJob] HBase write failed (non-fatal): ${e.getMessage}")
          println(s"[CrowdComputeJob] Hive ADS data is still available.")
      }

      // =====================================================================
      // Step 6: Update t_crowd_meta in MySQL
      // =====================================================================
      updateCrowdMetaInMysql(crowdResults, dt, mysqlUrl, mysqlUser, mysqlPass)

      // =====================================================================
      // Step 6b: Backfill t_crowd_user detail rows in MySQL
      // (mirrors HBase crowd:*_packet data so the MySQL CrowdQuery backend has
      //  real per-user rows to paginate over -- the slow LIMIT/OFFSET path that
      //  is the teaching point of the mysql profile). Non-fatal on failure.
      // =====================================================================
      backfillCrowdUsersToMysql(crowdResults, dt, mysqlUrl, mysqlUser, mysqlPass)

      println(s"[CrowdComputeJob] Successfully completed for dt=$dt")

      // =====================================================================
      // Step 7: Record one row in t_job_run_stats (non-fatal on failure)
      // =====================================================================
      val durationMs = System.currentTimeMillis() - jobStartMs
      val summary = JobRunStatsWriter.summaryJson(
        "crowd_types" -> crowdResults.size,
        "hive_db" -> adsDb,
        "hbase_table" -> hbaseNsTable,
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(mysqlUrl, mysqlUser, mysqlPass),
        jobName = "CrowdComputeJob",
        dt = dt,
        inputRows = totalUsers,
        outputRows = totalOutputRows,
        targetStore = "hive/hbase",
        durationMs = durationMs,
        summary = summary
      )

    } finally {
      if (userTags != null) userTags.unpersist()
      spark.stop()
    }
  }

  // ==========================================================================
  // Argument parsing
  // ==========================================================================

  private def parseArgs(args: Array[String]): Map[String, String] = {
    val argMap = scala.collection.mutable.Map.empty[String, String]
    var i = 0
    while (i < args.length) {
      if (args(i).startsWith("--") && i + 1 < args.length && !args(i + 1).startsWith("--")) {
        argMap(args(i)) = args(i + 1)
        i += 2
      } else if (args(i).startsWith("--") && args(i).contains("=")) {
        val splitIdx = args(i).indexOf("=")
        argMap(args(i).substring(0, splitIdx)) = args(i).substring(splitIdx + 1)
        i += 1
      } else {
        i += 1
      }
    }
    val required = Seq("--dt")
    required.foreach { key =>
      require(argMap.contains(key), s"Missing required argument: $key")
    }
    argMap.toMap
  }

  // ==========================================================================
  // Data reader
  // ==========================================================================

  private def readUserTags(spark: SparkSession, hiveDb: String, dt: String): DataFrame = {
    import spark.implicits._

    spark.sql(
      s"""
         |SELECT
         |  user_id,
         |  COALESCE(device_id, user_id) AS device_id,
         |  city,
         |  district,
         |  cuisine_tags,
         |  taste_tags,
         |  active_meal,
         |  price_level,
         |  order_freq,
         |  meal_scene,
         |  device_type,
         |  os_type,
         |  total_events_30d,
         |  total_orders_30d,
         |  total_spend_30d,
         |  avg_order_value,
         |  -- 高级特征由 TagExtractionJob 计算并已落在 dws_user_tag 里，直接读真实值。
         |  -- 原来用 CAST(0 AS ...) 之类的常量，会让不相关的人群对所有用户都命中。
         |  recency_days,
         |  frequency_30d,
         |  monetary_30d,
         |  r_score,
         |  f_score,
         |  m_score,
         |  rfm_segment,
         |  lifecycle_stage,
         |  days_since_last_event,
         |  days_since_last_order,
         |  days_since_first_event,
         |  search_count,
         |  detail_count,
         |  cart_count,
         |  order_count,
         |  pay_count,
         |  search_to_detail_rate,
         |  detail_to_cart_rate,
         |  cart_to_order_rate,
         |  order_to_pay_rate,
         |  overall_conversion_rate,
         |  weekend_pct,
         |  temporal_pattern,
         |  graph_segment,
         |  tag_gen_date
         |FROM ${hiveDb}.dws_user_tag
         |WHERE dt = '$dt'
         |""".stripMargin
    )
  }

  // ==========================================================================
  // Crowd computation
  // ==========================================================================

  /**
   * Apply crowd definitions to user tags and compute result DataFrames.
   */
  private def computeCrowds(
    spark: SparkSession,
    userTags: DataFrame,
    crowdDefs: Seq[CrowdDef],
    dt: String
  ): Seq[CrowdResult] = {
    import spark.implicits._

    crowdDefs.map { crowd =>
      val filtered = userTags.filter(crowd.filterExpr)
      val count = filtered.count()

      // crowd_id 由「分类 + 日期」唯一确定：同一天重跑不再产生重复人群行。
      val crowdId = s"crowd_${crowd.category}_${dt}"

      println(s"[CrowdComputeJob] ${crowdId}: $count users (${crowd.description})")

      val freshnessScore = 1.0 // Fresh on generation day

      // Build result DataFrame with user_id, device_id, tags
      val crowdDf = filtered.select(
        lit(crowdId).as("crowd_id"),
        $"user_id",
        $"device_id",
        lit(crowd.name).as("crowd_name"),
        lit(freshnessScore).as("freshness_score"),
        // Store matched tags as JSON-like string
        concat_ws(",",
          when($"cuisine_tags" =!= "", concat(lit("cuisine:"), $"cuisine_tags")),
          when($"taste_tags" =!= "", concat(lit("taste:"), $"taste_tags")),
          when($"active_meal" =!= "", concat(lit("meal:"), $"active_meal")),
          when($"meal_scene" =!= "", concat(lit("scene:"), $"meal_scene"))
        ).as("tags"),
        lit(Timestamp.valueOf(LocalDateTime.now())).as("add_time")
      )

      CrowdResult(crowd, crowdId, count, crowdDf, freshnessScore)
    }
  }

  // ==========================================================================
  // Write to Hive ADS table
  // ==========================================================================

  private def writeToHive(
    spark: SparkSession,
    results: Seq[CrowdResult],
    adsDb: String,
    dt: String
  ): Unit = {
    import spark.implicits._

    if (results.isEmpty) {
      println("[CrowdComputeJob] No crowd results to write to Hive.")
      return
    }

    // Union all crowd DataFrames
    val allCrowds = results.map(_.df).reduce(_.unionAll(_))

    val withPartition = allCrowds
      .withColumn("dt", lit(dt))

    // Write to Hive ads_crowd_packet using SQL INSERT OVERWRITE (column NAME matching,
    // not positional like insertInto). The allCrowds DataFrame carries a
    // freshness_score column that the deployed t01_ads.ads_crowd_packet table (see
    // scripts/dolphinscheduler-orchestrate.py init DDL) does NOT have (the shared
    // `ads` database table does, but per-student tables do not). Positional
    // insertInto would therefore raise INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS.
    // SELECT projects exactly the 6 table non-partition columns (in table order) + dt.
    // tags 与 freshness_score 的顺序必须跟 config/hive-ddl.sql 的 ads_crowd_packet 一致：
    // 表定义是 (crowd_id, user_id, device_id, crowd_name, tags STRING, freshness_score DOUBLE,
    // add_time)。Spark 的 Hive INSERT OVERWRITE 是**按位置**映射的，写反了就是
    // tags(STRING) 落到 freshness_score(DOUBLE) 上 → INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST。
    println(s"[CrowdComputeJob] Writing to ${adsDb}.ads_crowd_packet via INSERT OVERWRITE for dt=$dt")
    withPartition.createOrReplaceTempView("ads_crowd_packet_temp")
    spark.sql(s"""
      INSERT OVERWRITE TABLE ${adsDb}.ads_crowd_packet PARTITION (dt)
      SELECT crowd_id, user_id, device_id, crowd_name, tags, freshness_score, add_time, dt
      FROM ads_crowd_packet_temp
    """)

    val totalRows = withPartition.count()
    println(s"[CrowdComputeJob] Wrote $totalRows rows to ${adsDb}.ads_crowd_packet for dt=$dt")
  }

  // ==========================================================================
  // Write to HBase via BulkLoad
  // ==========================================================================

  /**
   * Write crowd results to HBase with the Put API, from executors, in parallel.
   *
   * Rows are written per Spark partition via BufferedMutator (8MB buffer, flushed every 2000
   * rows), so all executor cores participate and the RPCs are batched. An earlier revision
   * collected every row to the driver and issued one synchronous Put per row, which cost
   * 7–16 minutes per day (~1M rows) on a single thread while the HBase region server sat at
   * 13% CPU; the Spark side of a day is only 1–2 minutes.
   *
   * (A true HFile BulkLoad would be faster still, but it needs the HFiles staged where the
   *  region server can read them — this cluster's HBase is standalone on a local PVC.)
   */
  private def writeToHBase(
    spark: SparkSession,
    results: Seq[CrowdResult],
    hbaseConf: Configuration,
    hbaseNsTable: String,
    dt: String
  ): Unit = {
    import spark.implicits._

    if (results.isEmpty) {
      println("[CrowdComputeJob] No crowd results to write to HBase.")
      return
    }

    // Union all crowd results
    val allCrowds = results.map(_.df).reduce(_.unionAll(_))
    val totalRows = allCrowds.count()
    println(s"[CrowdComputeJob] Writing $totalRows rows to HBase table $hbaseNsTable")

    // 每条人群包的 freshness_score 只与 crowd_id 有关（就 38 条），先在 driver 上做成小映射广播
    // 出去，替掉原来在 1M 行循环里对 38 个结果做线性 find 的写法。
    val freshnessByCrowd = results.map(r => r.crowdId -> r.freshnessScore).toMap
    val expireTime = computeExpireTime(dt)
    val zkQuorum = hbaseConf.get("hbase.zookeeper.quorum")
    val znodeParent = hbaseConf.get("zookeeper.znode.parent", "/hbase")
    val bcConf = spark.sparkContext.broadcast((zkQuorum, znodeParent))
    val bcFreshness = spark.sparkContext.broadcast(freshnessByCrowd)
    val rowsWritten = spark.sparkContext.longAccumulator("hbase_rows_written")
    val failedParts = spark.sparkContext.longAccumulator("hbase_failed_partitions")

    // 并行度跟着 executor 核数走（至少 24 个分区），让所有 executor 一起写。
    val partitions = math.max(24, spark.sparkContext.defaultParallelism)

    // 原来这里是把 ~1M 行 collect() 拉到 driver，再一行一个 table.put() 串行写：
    // 实测每天 7~16 分钟纯 driver 串行 RPC —— 而同期**全部** Spark 作业加起来才 1~2 分钟，
    // HBase 服务端进程 CPU 也只有 13%。整月作业的真实瓶颈就在这几行。
    // 改成 executor 上按分区并行 + BufferedMutator 批量提交：mutate() 只进 8MB 缓冲，
    // flush()/close() 才真正发 RPC，所以按 2000 行显式 flush 一次，批量且不至于堆太多内存。
    // 显式写参数类型：Dataset.foreachPartition 有两个重载（SAM 的 ForeachPartitionFunction
    // 和函数类型），配合 spark.implicits._ 时 Scala 推不出 rows 的类型，会报
    // "missing parameter type"（CI 上真炸过一次）。
    allCrowds.repartition(partitions).foreachPartition { (rows: Iterator[Row]) =>
      val (zk, zn) = bcConf.value
      val freshness = bcFreshness.value
      val conf = HBaseConfiguration.create()
      conf.set("hbase.zookeeper.quorum", zk)
      conf.set("zookeeper.znode.parent", zn)
      conf.setLong("hbase.client.write.buffer", 8L * 1024 * 1024)
      conf.setInt("hbase.client.retries.number", 5)

      var conn: Connection = null
      var mutator: BufferedMutator = null
      var n = 0
      try {
        conn = ConnectionFactory.createConnection(conf)
        mutator = conn.getBufferedMutator(TableName.valueOf(hbaseNsTable))
        var pending = 0
        rows.foreach { row =>
          val crowdId = row.getAs[String]("crowd_id")
          val userId = row.getAs[String]("user_id")
          val deviceId = row.getAs[String]("device_id")
          val tags = Option(row.getAs[String]("tags")).getOrElse("")
          val addTime = Option(row.getAs[Timestamp]("add_time"))
            .map(_.toString).getOrElse(LocalDateTime.now().toString)
          val ts = System.currentTimeMillis()

          val put = new Put(buildRowKey(crowdId, userId))
          put.addColumn(CF, Bytes.toBytes("device_id"), ts, Bytes.toBytes(deviceId))
          put.addColumn(CF, Bytes.toBytes("tags"), ts, Bytes.toBytes(tags))
          put.addColumn(CF, Bytes.toBytes("add_time"), ts, Bytes.toBytes(addTime))
          put.addColumn(CF, Bytes.toBytes("expire_time"), ts, Bytes.toBytes(expireTime))
          freshness.get(crowdId).foreach { fs =>
            put.addColumn(CF, Bytes.toBytes("freshness_score"), ts, Bytes.toBytes(String.valueOf(fs)))
          }

          mutator.mutate(put)
          pending += 1
          n += 1
          if (pending >= 2000) { mutator.flush(); pending = 0 }
        }
        mutator.flush()
        rowsWritten.add(n)
      } catch {
        // 单个分区失败不拖垮整天，但也不能像旧写法那样静默吞掉 —— 计数 + 打日志，
        // 最后汇总成 "写了几行 / 几个分区失败"，避免又出现"看着成功其实一行没写"。
        case e: Exception =>
          failedParts.add(1)
          println(s"[CrowdComputeJob] HBase partition write FAILED: ${e.getMessage}")
      } finally {
        if (mutator != null) try { mutator.close() } catch { case _: Exception => }
        if (conn != null) try { conn.close() } catch { case _: Exception => }
      }
    }

    val wrote = rowsWritten.value
    val failed = failedParts.value
    if (failed > 0) {
      println(s"[CrowdComputeJob] !!! HBase write PARTIAL dt=$dt: $wrote/$totalRows rows, $failed/$partitions partitions failed")
    } else {
      println(s"[CrowdComputeJob] HBase write successful: $wrote/$totalRows rows in $partitions partitions")
    }

    println(s"[CrowdComputeJob] HBase write completed for $hbaseNsTable, dt=$dt")
  }

  /**
   * (Deprecated) Old BulkLoad approach — kept for reference.
   * Complex serialization issues with KeyValue/HFile in Spark.
   */
  private def writeToHBaseBulkLoad(
    spark: SparkSession,
    results: Seq[CrowdResult],
    hbaseConf: Configuration,
    hbaseNsTable: String,
    dt: String
  ): Unit = {
    println(s"[CrowdComputeJob] Using simple Put-based HBase write instead of BulkLoad")
    writeToHBase(spark, results, hbaseConf, hbaseNsTable, dt)
  }

  /**
   * Build HBase row key: reversed(crowd_id) + \x00 + reversed(user_id).
   * Reversing helps with region distribution and hot-spot avoidance.
   */
  private def buildRowKey(crowdId: String, userId: String): Array[Byte] = {
    val crowdBytes = Bytes.toBytes(crowdId)
    val userBytes = Bytes.toBytes(userId)

    // Reverse strings for better distribution
    val reversedCrowd = crowdBytes.reverse
    val reversedUser = userBytes.reverse

    val rowKey = new Array[Byte](reversedCrowd.length + 1 + reversedUser.length)
    System.arraycopy(reversedCrowd, 0, rowKey, 0, reversedCrowd.length)
    rowKey(reversedCrowd.length) = ROW_KEY_SEP
    System.arraycopy(reversedUser, 0, rowKey, reversedCrowd.length + 1, reversedUser.length)

    rowKey
  }

  /**
   * Compute default expire time: 90 days after the given dt.
   */
  private def computeExpireTime(dt: String): String = {
    val dtLocal = java.time.LocalDate.parse(dt, java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"))
    val expire = dtLocal.plusDays(90)
    expire.atStartOfDay().toString
  }

  // ==========================================================================
  // Update MySQL t_crowd_meta
  // ==========================================================================

  /**
   * Update t_crowd_meta table in MySQL with crowd packet metadata.
   */
  private def updateCrowdMetaInMysql(
    results: Seq[CrowdResult],
    dt: String,
    mysqlUrl: String,
    mysqlUser: String,
    mysqlPass: String
  ): Unit = {
    if (results.isEmpty) {
      println("[CrowdComputeJob] No crowd results to update in MySQL.")
      return
    }

    var conn: JdbcConnection = null
    var pstmt: PreparedStatement = null

    try {
      conn = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPass)

      val sql =
        """
          |INSERT INTO t_crowd_meta (crowd_id, name, description, dimensions, user_count, gen_time, expire_time, storage_type, freshness_score)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          |ON DUPLICATE KEY UPDATE
          |  user_count = VALUES(user_count),
          |  gen_time = VALUES(gen_time),
          |  expire_time = VALUES(expire_time),
          |  freshness_score = VALUES(freshness_score)
          |""".stripMargin

      pstmt = conn.prepareStatement(sql)

      val now = Timestamp.valueOf(LocalDateTime.now())
      val expireDate = computeExpireTime(dt)

      results.foreach { crowdResult =>
        val dims = s"""{"tags":["${crowdResult.crowd.category}"]}"""

        pstmt.setString(1, crowdResult.crowdId)
        pstmt.setString(2, crowdResult.crowd.name)
        pstmt.setString(3, crowdResult.crowd.description)
        pstmt.setString(4, dims)
        pstmt.setLong(5, crowdResult.count)
        pstmt.setTimestamp(6, now)
        pstmt.setString(7, expireDate)
        pstmt.setString(8, "hbase")
        pstmt.setDouble(9, crowdResult.freshnessScore)
        pstmt.addBatch()
      }

      val batchResults = pstmt.executeBatch()
      val updatedCount = batchResults.length
      println(s"[CrowdComputeJob] Updated $updatedCount rows in t_crowd_meta table")

    } catch {
      case e: Exception =>
        println(s"[CrowdComputeJob] Error updating MySQL t_crowd_meta: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      if (pstmt != null) try { pstmt.close() } catch { case _: Exception => }
      if (conn != null) try { conn.close() } catch { case _: Exception => }
    }
  }

  // ==========================================================================
  // Backfill MySQL t_crowd_user (mirror of HBase crowd packet detail rows)
  // ==========================================================================

  /**
   * Mirror the in-memory crowd packet results into MySQL `t_crowd_user`.
   *
   * Why this exists: the MySQL CrowdQuery backend (`CrowdQueryServiceMysqlImpl`)
   * paginates over `t_crowd_user` with `LIMIT/OFFSET` + `ORDER BY user_id`. On an
   * empty table the query returns in milliseconds and the "MySQL vs HBase"
   * comparison has no teaching value. By backfilling one row per matched user
   * (mirroring what HBase/Hive received), large crowds produce real big-table
   * pagination latency -- the slow path students are meant to observe.
   *
   * Strategy:
   *   - INSERT IGNORE INTO t_crowd_user (crowd_id, user_id, device_id, tags, add_time)
   *     The table PK is an auto-increment `id`; INSERT IGNORE tolerates re-runs
   *     producing duplicate (crowd_id, user_id) pairs without erroring. crowd_id
   *     is now deterministic (`crowd_<category>_<dt>`), so replaying the job for
   *     the same dt deliberately targets the same crowd_id.
   *   - JDBC batch insert, 1000 rows per executeBatch().
   *   - Per-crowd: clear existing rows for this crowd_id first, so a replay for
   *     the same dt replaces rather than doubles up.
   *   - All failures are swallowed (warn only) -- this step must never fail the
   *     Spark job. Hive/HBase are the source of truth; MySQL mirror is a bonus.
   *
   * Rows written per crowd == crowd.count (the same number HBase/Hive got).
   */
  private def backfillCrowdUsersToMysql(
    results: Seq[CrowdResult],
    dt: String,
    mysqlUrl: String,
    mysqlUser: String,
    mysqlPass: String
  ): Unit = {
    if (results.isEmpty) {
      println("[CrowdComputeJob] No crowd results to backfill into t_crowd_user.")
      return
    }

    val batchSize = 1000
    var conn: JdbcConnection = null
    var totalInserted: Long = 0L
    var crowdsWritten = 0

    try {
      conn = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPass)
      // Avoid loading every row into memory at commit -- flush batches as we go.
      conn.setAutoCommit(false)

      // INSERT IGNORE: tolerant of duplicate (crowd_id, user_id) on replay.
      // Columns match t_crowd_user DDL exactly (id is auto-increment PK).
      val insertSql =
        """
          |INSERT IGNORE INTO t_crowd_user (crowd_id, user_id, device_id, tags, add_time)
          |VALUES (?, ?, ?, ?, ?)
          |""".stripMargin

      val nowTs = Timestamp.valueOf(LocalDateTime.now())

      results.foreach { cr =>
        var pstmt: PreparedStatement = null
        try {
          // Wipe any prior rows for this crowd_id (defensive: idempotent reruns
          // for the same crowd_id; harmless for fresh crowd_ids).
          val del = conn.prepareStatement("DELETE FROM t_crowd_user WHERE crowd_id = ?")
          try {
            del.setString(1, cr.crowdId)
            del.executeUpdate()
          } finally del.close()

          pstmt = conn.prepareStatement(insertSql)

          // Collect the matched users from the in-DataFrame (same rows that went
          // to Hive/HBase). df is small enough to collect because each crowd is
          // a filtered slice; if a crowd is huge this is bounded by Spark driver
          // memory and the batched insert dominates wall time, not the collect.
          val rows = cr.df.select("user_id", "device_id", "tags").collect()
          var inBatch = 0

          rows.foreach { row =>
            val userId = row.getAs[String]("user_id")
            val deviceId = Option(row.getAs[String]("device_id")).orNull
            val tags = Option(row.getAs[String]("tags")).orNull

            pstmt.setString(1, cr.crowdId)
            pstmt.setString(2, userId)
            pstmt.setString(3, deviceId)
            pstmt.setString(4, tags)
            pstmt.setTimestamp(5, nowTs)
            pstmt.addBatch()
            inBatch += 1

            if (inBatch >= batchSize) {
              val r = pstmt.executeBatch()
              conn.commit()
              totalInserted += r.count(_ > 0)
              pstmt.clearBatch()
              inBatch = 0
            }
          }

          if (inBatch > 0) {
            val r = pstmt.executeBatch()
            conn.commit()
            totalInserted += r.count(_ > 0)
          }

          crowdsWritten += 1
          println(s"[CrowdComputeJob] t_crowd_user backfill: ${cr.crowdId} <- ${rows.length} rows")
        } catch {
          case e: Exception =>
            // Per-crowd failure: roll back this crowd only, keep going.
            try { conn.rollback() } catch { case _: Exception => }
            println(s"[CrowdComputeJob] WARN t_crowd_user backfill failed for crowd ${cr.crowdId}: ${e.getMessage}")
        } finally {
          if (pstmt != null) try { pstmt.close() } catch { case _: Exception => }
        }
      }

      println(s"[CrowdComputeJob] t_crowd_user backfill done: crowds=$crowdsWritten, rows~=$totalInserted")
    } catch {
      case e: Exception =>
        // Whole-step failure (e.g. can't reach MySQL, table missing): non-fatal.
        println(s"[CrowdComputeJob] WARN t_crowd_user backfill skipped (non-fatal): ${e.getMessage}")
    } finally {
      if (conn != null) try { conn.setAutoCommit(true); conn.close() } catch { case _: Exception => }
    }
  }

  /**
   * Result container for a single crowd computation.
   */
  case class CrowdResult(
    crowd: CrowdDef,
    crowdId: String,
    count: Long,
    df: DataFrame,
    freshnessScore: Double
  )
}
