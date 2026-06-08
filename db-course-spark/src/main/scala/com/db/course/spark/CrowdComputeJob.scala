package com.db.course.spark

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.hbase.{HBaseConfiguration, KeyValue, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, RegionLocator, Table}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.{HFileOutputFormat2, LoadIncrementalHFiles}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.mapreduce.Job
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

import java.sql.{Connection => JdbcConnection, DriverManager, PreparedStatement, Timestamp}
import java.time.LocalDateTime
import java.util.UUID
import scala.collection.mutable
import scala.util.Random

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

    // derandomize: 4 hex chars for crowd ID
    val randomHex = Random.nextInt(0x10000).toHexString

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

    try {
      // =====================================================================
      // Step 1: Read user tags table
      // =====================================================================
      val userTags = readUserTags(spark, hiveDb, dt)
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
          "30天未下单或仅1-2单的低频用户",
          "order_freq = 'churn' OR order_freq = 'low'"),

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
          "价格等级1-2，追求性价比的用户",
          "price_level <= 2"),

        CrowdDef("高端精致人群", "premium_diner",
          "价格等级5，追求高端品质的用户",
          "price_level >= 5")
      )

      println(s"[CrowdComputeJob] Defined ${crowds.size} crowd types")

      // =====================================================================
      // Step 3: Compute each crowd type
      // =====================================================================
      val crowdResults = computeCrowds(spark, userTags, crowds, dt, randomHex)

      println(s"[CrowdComputeJob] Computed ${crowdResults.size} crowd results")

      // =====================================================================
      // Step 4: Write to Hive ads_crowd_packet table
      // =====================================================================
      writeToHive(spark, crowdResults, adsDb, dt)

      // =====================================================================
      // Step 5: Write to HBase via BulkLoad
      // =====================================================================
      writeToHBaseBulkLoad(spark, crowdResults, hbaseConf, hbaseNsTable, dt)

      // =====================================================================
      // Step 6: Update t_crowd_meta in MySQL
      // =====================================================================
      updateCrowdMetaInMysql(crowdResults, dt, mysqlUrl, mysqlUser, mysqlPass)

      println(s"[CrowdComputeJob] Successfully completed for dt=$dt")

    } finally {
      userTags.unpersist()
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
         |  device_id,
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
         |  total_orders_30d,
         |  total_spend_30d,
         |  avg_order_value,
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
    dt: String,
    randomHex: String
  ): Seq[CrowdResult] = {
    import spark.implicits._

    crowdDefs.map { crowd =>
      val filtered = userTags.filter(crowd.filterExpr)
      val count = filtered.count()

      // Generate crowd_id
      val crowdId = s"crowd_${crowd.category}_${dt}_${randomHex}"

      println(s"[CrowdComputeJob] ${crowdId}: $count users (${crowd.description})")

      // Build result DataFrame with user_id, device_id, tags
      val crowdDf = filtered.select(
        lit(crowdId).as("crowd_id"),
        $"user_id",
        $"device_id",
        lit(crowd.name).as("crowd_name"),
        // Store matched tags as JSON-like string
        concat_ws(",",
          when($"cuisine_tags".=!="", concat(lit("cuisine:"), $"cuisine_tags")),
          when($"taste_tags".=!="", concat(lit("taste:"), $"taste_tags")),
          when($"active_meal".=!="", concat(lit("meal:"), $"active_meal")),
          when($"meal_scene".=!="", concat(lit("scene:"), $"meal_scene"))
        ).as("tags"),
        lit(Timestamp.valueOf(LocalDateTime.now())).as("add_time")
      )

      CrowdResult(crowd, crowdId, count, crowdDf)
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

    withPartition
      .write
      .mode("overwrite")
      .format("orc")
      .partitionBy("dt")
      .option("orc.compress", "snappy")
      .insertInto(s"${adsDb}.ads_crowd_packet")

    val totalRows = withPartition.count()
    println(s"[CrowdComputeJob] Wrote $totalRows rows to ${adsDb}.ads_crowd_packet for dt=$dt")
  }

  // ==========================================================================
  // Write to HBase via BulkLoad
  // ==========================================================================

  /**
   * Write crowd results to HBase using HFile BulkLoad approach.
   *
   * Process:
   * 1. Convert crowd results to RDD of (RowKey, columns)
   * 2. RowKey = reversed_crowd_id + \x00 + reversed_user_id
   * 3. Sort by RowKey
   * 4. Generate HFiles
   * 5. Load into HBase via LoadIncrementalHFiles
   */
  private def writeToHBaseBulkLoad(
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

    val hbaseTableName = TableName.valueOf(hbaseNsTable)
    val stagingPath = new Path(s"${HFILE_TMP_DIR}/${hbaseNsTable.replace(':', '_')}_${dt}_${UUID.randomUUID().toString.take(8)}")
    val fs = FileSystem.get(hbaseConf)
    try {
      // Union all crowd results
      val allCrowds = results.map(_.df).reduce(_.unionAll(_))

      // Convert to RDD of (ImmutableBytesWritable, KeyValue) for HFileOutputFormat2
      val kvRdd = allCrowds.rdd.flatMap { row =>
        val crowdId = row.getAs[String]("crowd_id")
        val userId = row.getAs[String]("user_id")
        val deviceId = row.getAs[String]("device_id")
        val tags = Option(row.getAs[String]("tags")).getOrElse("")
        val addTime = Option(row.getAs[Timestamp]("add_time"))
          .map(_.toString).getOrElse(LocalDateTime.now().toString)

        // RowKey: reversed(crowd_id) + \x00 + reversed(user_id)
        val rowKey = buildRowKey(crowdId, userId)
        val rowKeyWritable = new ImmutableBytesWritable(rowKey)

        val ts = System.currentTimeMillis()

        Seq(
          // cf:device_id
          (rowKeyWritable, new KeyValue(rowKey, CF, Bytes.toBytes("device_id"), ts, Bytes.toBytes(deviceId))),
          // cf:tags
          (rowKeyWritable, new KeyValue(rowKey, CF, Bytes.toBytes("tags"), ts, Bytes.toBytes(tags))),
          // cf:add_time
          (rowKeyWritable, new KeyValue(rowKey, CF, Bytes.toBytes("add_time"), ts, Bytes.toBytes(addTime))),
          // cf:expire_time (dt + 90 days for default expiry)
          (rowKeyWritable, new KeyValue(rowKey, CF, Bytes.toBytes("expire_time"), ts, Bytes.toBytes(computeExpireTime(dt))))
        )
      }

      // Sort by row key for HFileOutputFormat2
      implicit val ordering: Ordering[ImmutableBytesWritable] =
        Ordering.by[ImmutableBytesWritable, Array[Byte]](_.get(), Ordering.by(_.toIterable))

      val sortedKvRdd = kvRdd.sortByKey()

      // Configure job for HFileOutputFormat2
      val job = Job.getInstance(hbaseConf, "HBase Bulk Load")
      job.setMapOutputKeyClass(classOf[ImmutableBytesWritable])
      job.setMapOutputValueClass(classOf[KeyValue])

      // Configure and write HFiles using a connection for region information
      val conn = ConnectionFactory.createConnection(hbaseConf)
      val table: Table = conn.getTable(hbaseTableName)
      val regionLocator: RegionLocator = conn.getRegionLocator(hbaseTableName)
      try {
        HFileOutputFormat2.configureIncrementalLoad(job, table.getDescriptor, regionLocator)
      } finally {
        // We keep regionLocator open for bulkLoad below; close table only
        table.close()
      }

      // Write HFiles
      sortedKvRdd.saveAsNewAPIHadoopFile(
        stagingPath.toString,
        classOf[ImmutableBytesWritable],
        classOf[KeyValue],
        classOf[HFileOutputFormat2],
        job.getConfiguration
      )

      // Load HFiles into HBase
      val loader = new LoadIncrementalHFiles(hbaseConf)
      val admin = conn.getAdmin
      try {
        loader.doBulkLoad(stagingPath, admin, hbaseTableName, regionLocator)
      } finally {
        admin.close()
        regionLocator.close()
      }
      conn.close()

      println(s"[CrowdComputeJob] HBase BulkLoad completed for $hbaseNsTable, dt=$dt")

    } finally {
      // Clean up staging directory
      if (fs.exists(stagingPath)) {
        fs.delete(stagingPath, true)
        println(s"[CrowdComputeJob] Cleaned up staging path: $stagingPath")
      }
    }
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
          |INSERT INTO t_crowd_meta (crowd_id, name, description, dimensions, user_count, gen_time, expire_time, storage_type)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          |ON DUPLICATE KEY UPDATE
          |  user_count = VALUES(user_count),
          |  gen_time = VALUES(gen_time),
          |  expire_time = VALUES(expire_time)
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

  /**
   * Result container for a single crowd computation.
   */
  case class CrowdResult(
    crowd: CrowdDef,
    crowdId: String,
    count: Long,
    df: DataFrame
  )
}
