package com.db.course.spark

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Scan, ResultScanner, Table}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.ml.feature.{IndexToString, StringIndexer, StringIndexerModel}
import org.apache.spark.ml.recommendation.{ALS, ALSModel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

import java.sql.{Connection => JdbcConnection, DriverManager, PreparedStatement}
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ListBuffer

/**
 * Spark ALS recommendation training job.
 *
 * Reads user behavior from Hive ODS (track events + orders), generates
 * crowd-augmented pseudo-ratings from HBase crowd membership, trains
 * an ALS model with implicit feedback, and writes top-N restaurant
 * recommendations to Hive ADS and HBase.
 *
 * Core design: crowd packets participate as AUGMENTED TRAINING DATA,
 * not as post-hoc score boosts. Pseudo-ratings are injected into the
 * implicit feedback matrix before ALS factorization, so latent factors
 * inherently encode crowd preferences.
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.ALSRecJob \
 *     db-course-spark.jar --dt 20260605 --als-rank 10 --top-n 50
 */
object ALSRecJob {

  private val CF_CROWD = Bytes.toBytes("cf")
  private val CF_REC = Bytes.toBytes("rec")

  def main(args: Array[String]): Unit = {
    // --- Parse arguments ---
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs("--dt")
    val recWindow = parsedArgs.getOrElse("--rec-window", "30").toInt
    val alsRank = parsedArgs.getOrElse("--als-rank", "10").toInt
    val alsIter = parsedArgs.getOrElse("--als-iter", "10").toInt
    val topN = parsedArgs.getOrElse("--top-n", "50").toInt
    val maxPseudoPerUser = parsedArgs.getOrElse("--max-pseudo-per-user", "200").toInt
    val odsDb = parsedArgs.getOrElse("--hive-ods-db", "ods")
    val adsDb = parsedArgs.getOrElse("--hive-ads-db", "ads")
    val hbaseNamespace = parsedArgs.getOrElse("--hbase-namespace", "crowd")
    val hbaseTableCrowd = parsedArgs.getOrElse("--hbase-table-crowd", "crowd_packet")
    val hbaseTableAls = parsedArgs.getOrElse("--hbase-table-als", "als_rec")
    val hbaseNsTableCrowd = s"$hbaseNamespace:$hbaseTableCrowd"
    val hbaseNsTableAls = s"$hbaseNamespace:$hbaseTableAls"
    // Target MySQL for t_job_run_stats write (db_course_crowd_<id>). Optional.
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url", "")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "root")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "root")
    val studentId = parsedArgs.getOrElse("--student-id", "")
    val jobStartMs = System.currentTimeMillis()

    // --- Build SparkSession ---
    val spark = SparkSession.builder()
      .appName(s"ALSRecJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.crossJoin.enabled", "true")
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .getOrCreate()

    // --- HBase configuration ---
    val hbaseConf = HBaseConfiguration.create()
    hbaseConf.set("hbase.zookeeper.quorum",
      parsedArgs.getOrElse("--hbase-zookeeper-quorum", "localhost"))
    hbaseConf.set("zookeeper.znode.parent",
      parsedArgs.getOrElse("--zookeeper-znode-parent", "/hbase"))

    var behaviorDF: DataFrame = null

    try {
      // ===================================================================
      // Step 1: Read behavior ratings (track events + completed orders)
      // ===================================================================
      behaviorDF = readBehaviorRatings(spark, odsDb, dt, recWindow)
      val behaviorCount = behaviorDF.count()
      println(s"[ALSRecJob] Loaded $behaviorCount behavior ratings for dt=$dt")

      if (behaviorCount == 0) {
        println(s"[ALSRecJob] No behavior ratings found for dt=$dt. Aborting.")
        return
      }

      behaviorDF.persist(StorageLevel.MEMORY_AND_DISK)

      // ===================================================================
      // Step 2: Generate crowd-augmented pseudo-ratings
      // ===================================================================
      val crowdDF = generateCrowdRatings(
        spark, behaviorDF, dt, hbaseConf, hbaseNsTableCrowd, maxPseudoPerUser, odsDb)
      val crowdCount = crowdDF.count()
      println(s"[ALSRecJob] Generated $crowdCount crowd-augmented ratings")

      // ===================================================================
      // Step 3: Merge behavior and crowd ratings
      // ===================================================================
      val allRatings = mergeRatings(behaviorDF, crowdDF)
      val mergedCount = allRatings.count()
      println(s"[ALSRecJob] Merged ratings: $mergedCount total")

      if (mergedCount == 0) {
        println(s"[ALSRecJob] No ratings to train on after merge. Aborting.")
        return
      }

      // ===================================================================
      // Step 4: Train ALS model
      // ===================================================================
      println(s"[ALSRecJob] Training ALS (rank=$alsRank, iter=$alsIter, topN=$topN)")
      val (userIndexer, itemIndexer, alsModel) = trainALS(allRatings, alsRank, alsIter)
      println(s"[ALSRecJob] ALS model trained successfully")

      // ===================================================================
      // Step 5: Generate top-N recommendations
      // ===================================================================
      val recsDF = generateRecs(alsModel, userIndexer, itemIndexer, allRatings, dt, topN)
      val recsCount = recsDF.count()
      println(s"[ALSRecJob] Generated $recsCount recommendations")

      if (recsCount == 0) {
        println(s"[ALSRecJob] No recommendations generated. Aborting.")
        return
      }

      // ===================================================================
      // Step 6: Write to Hive ADS table
      // ===================================================================
      writeToHive(spark, recsDF, adsDb, dt)

      // ===================================================================
      // Step 7: Write to HBase (non-fatal)
      // ===================================================================
      try {
        writeToHBase(spark, recsDF, dt, hbaseConf, hbaseNsTableAls)
      } catch {
        case e: Exception =>
          println(s"[ALSRecJob] HBase write failed (non-fatal): ${e.getMessage}")
          println(s"[ALSRecJob] Hive ADS data is still available.")
      }

      // ===================================================================
      // Step 7b: Backfill recommendations into MySQL ads_als_rec (non-fatal)
      // ===================================================================
      // Closes the HBase-vs-MySQL benchmark loop: the @Profile("mysql")
      // RecQueryServiceMysqlImpl paginates over ads_als_rec, so without this
      // backfill the MySQL backend always returns an empty list and the
      // teaching comparison has no value. Mirrors writeToHive/writeToHBase.
      if (mysqlUrl.nonEmpty) {
        try {
          backfillAlsRecToMysql(recsDF, dt, mysqlUrl, mysqlUser, mysqlPass)
        } catch {
          case e: Exception =>
            println(s"[ALSRecJob] MySQL backfill failed (non-fatal): ${e.getMessage}")
        }
      } else {
        println(s"[ALSRecJob] MySQL backfill skipped (--mysql-url not provided)")
      }

      println(s"[ALSRecJob] Successfully completed for dt=$dt")

      // ===================================================================
      // Step 8: Record one row in t_job_run_stats (non-fatal on failure)
      // ===================================================================
      val durationMs = System.currentTimeMillis() - jobStartMs
      val totalInput = behaviorCount + crowdCount
      val summary = JobRunStatsWriter.summaryJson(
        "student_id" -> studentId,
        "behavior_ratings" -> behaviorCount,
        "crowd_ratings" -> crowdCount,
        "als_rank" -> alsRank,
        "als_iter" -> alsIter,
        "top_n" -> topN,
        "ads_db" -> adsDb,
        "hbase_table_als" -> hbaseNsTableAls,
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(mysqlUrl, mysqlUser, mysqlPass),
        jobName = "ALSRecJob",
        dt = dt,
        inputRows = totalInput,
        outputRows = recsCount,
        targetStore = "hive/hbase",
        durationMs = durationMs,
        summary = summary
      )

    } finally {
      if (behaviorDF != null) behaviorDF.unpersist()
      spark.stop()
    }
  }

  // ========================================================================
  // Argument parsing
  // ========================================================================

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

  // ========================================================================
  // Behavior ratings reader
  // ========================================================================

  private def readBehaviorRatings(
    spark: SparkSession, odsDb: String, dt: String, windowDays: Int): DataFrame = {
    import spark.implicits._

    val dtLocal = LocalDate.parse(dt, DateTimeFormatter.ofPattern("yyyyMMdd"))
    val startDt = dtLocal.minusDays(windowDays)
      .format(DateTimeFormatter.ofPattern("yyyyMMdd"))

    val trackRatings = spark.sql(
      s"""
         |SELECT COALESCE(user_id, device_id) AS user_key, restaurant_id,
         |  CASE event_type
         |    WHEN 'order' THEN 5.0
         |    WHEN 'click' THEN 3.0
         |    WHEN 'search' THEN 2.0
         |    WHEN 'page_view' THEN LEAST(1.0 + COALESCE(duration_ms, 0) / 60000.0 * 0.5, 2.0)
         |    ELSE 0.0
         |  END AS rating,
         |  'behavior' AS source
         |FROM $odsDb.ods_track_event
         |WHERE restaurant_id IS NOT NULL
         |  AND dt >= '$startDt' AND dt <= '$dt'
         |  AND event_type IN ('order', 'click', 'search', 'page_view')
         |""".stripMargin)

    val orderRatings = spark.sql(
      s"""
         |SELECT COALESCE(user_id, device_id) AS user_key, restaurant_id,
         |  5.0 AS rating, 'behavior' AS source
         |FROM $odsDb.t_order
         |WHERE status = 'completed'
         |  AND create_time >= '$startDt'
         |""".stripMargin)

    val trackCount = trackRatings.count()
    val orderCount = orderRatings.count()
    println(s"[ALSRecJob] Raw track ratings: $trackCount, order ratings: $orderCount")

    trackRatings.unionAll(orderRatings)
      .groupBy("user_key", "restaurant_id")
      .agg(max("rating").as("rating"))
      .withColumn("source", lit("behavior"))
  }

  // ========================================================================
  // Crowd membership reader (HBase scan)
  // ========================================================================

  private def readCrowdMembershipFromHBase(
    spark: SparkSession, dt: String, hbaseConf: Configuration,
    hbaseNsTable: String): DataFrame = {
    import spark.implicits._

    val hbaseTableName = TableName.valueOf(hbaseNsTable)
    var conn: Connection = null
    var table: Table = null
    var scanner: ResultScanner = null

    try {
      conn = ConnectionFactory.createConnection(hbaseConf)
      table = conn.getTable(hbaseTableName)

      val scan = new Scan()
      scan.addFamily(CF_CROWD)
      scanner = table.getScanner(scan)

      val buffer = new ListBuffer[(String, String)]

      val iter = scanner.iterator()
      while (iter.hasNext) {
        val result = iter.next()
        val rowKey = result.getRow

        // RowKey layout (CrowdComputeJob.buildRowKey):
        //   reversed(crowd_id_bytes) + 0x00 + reversed(user_id_bytes)
        // We MUST reverse each segment independently, NOT the whole key,
        // otherwise the two segments swap places.
        var sepIdx = -1
        var idx = 0
        while (idx < rowKey.length && sepIdx == -1) {
          if (rowKey(idx) == 0x00.toByte) sepIdx = idx
          idx += 1
        }

        if (sepIdx > 0 && sepIdx < rowKey.length - 1) {
          val crowdId = Bytes.toString(rowKey.slice(0, sepIdx).reverse)
          val userId = Bytes.toString(rowKey.slice(sepIdx + 1, rowKey.length).reverse)

          // crowd_id format: crowd_<category>_<YYYYMMDD>_<4hex>
          // category itself may contain underscores (cuisine_hotpot, dinner_spicy, ...),
          // so split from the tail: hex, dt, then everything between "crowd" and dt is the category.
          val parts = crowdId.split("_")
          if (parts.length >= 4 && parts(parts.length - 2) == dt) {
            val category = parts.slice(1, parts.length - 2).mkString("_")
            buffer += ((userId, category)) // (user_id, crowd_category)
          }
        }
      }

      println(s"[ALSRecJob] Scanned HBase $hbaseNsTable, " +
        s"extracted ${buffer.size} crowd memberships for dt=$dt")
      buffer.toSeq.toDF("user_key", "crowd_category")

    } finally {
      if (scanner != null) try { scanner.close() } catch { case _: Exception => }
      if (table != null) try { table.close() } catch { case _: Exception => }
      if (conn != null) try { conn.close() } catch { case _: Exception => }
    }
  }

  // ========================================================================
  // Restaurant features reader
  // ========================================================================

  private def readRestaurantFeatures(spark: SparkSession, odsDb: String): DataFrame = {
    import spark.implicits._

    val raw = spark.sql(
      s"""
         |SELECT r.restaurant_id, r.cuisine_type, r.price_level,
         |       r.tags AS restaurant_tags, r.avg_rating,
         |       m.taste_tags, m.meal_time_tag
         |FROM $odsDb.t_restaurant r
         |LEFT JOIN $odsDb.t_menu_item m ON r.restaurant_id = m.restaurant_id
         |""".stripMargin)

    val deduped = raw
      .groupBy("restaurant_id", "cuisine_type", "price_level",
        "restaurant_tags", "avg_rating")
      .agg(
        first("taste_tags", ignoreNulls = true).as("taste_tags"),
        first("meal_time_tag", ignoreNulls = true).as("meal_time_tag"))
      .na.fill("")

    println(s"[ALSRecJob] Loaded ${deduped.count()} restaurant features from $odsDb")
    deduped
  }

  // ========================================================================
  // Crowd-augmented pseudo-rating generation
  // ========================================================================

  private def generateCrowdRatings(
    spark: SparkSession, behaviorDF: DataFrame, dt: String,
    hbaseConf: Configuration, hbaseNsTableCrowd: String,
    maxPseudoPerUser: Int, odsDb: String): DataFrame = {
    import spark.implicits._

    val crowdDF = readCrowdMembershipFromHBase(spark, dt, hbaseConf, hbaseNsTableCrowd)
    if (crowdDF.count() == 0) {
      println(s"[ALSRecJob] No crowd membership for dt=$dt. Skipping crowd-augmented ratings.")
      return spark.emptyDataFrame
    }

    val restaurantFeatures = readRestaurantFeatures(spark, odsDb)
    if (restaurantFeatures.count() == 0) {
      println(s"[ALSRecJob] No restaurant features found. Skipping crowd-augmented ratings.")
      return spark.emptyDataFrame
    }

    restaurantFeatures.persist(StorageLevel.MEMORY_AND_DISK)
    val behaviorPairs = behaviorDF.select("user_key", "restaurant_id").distinct()
    behaviorPairs.persist(StorageLevel.MEMORY_AND_DISK)

    val categories = crowdDF.select("crowd_category").distinct().as[String].collect()
    println(s"[ALSRecJob] Found ${categories.length} crowd categories: ${categories.mkString(", ")}")

    // Cap each side of the per-category crossJoin to bound the cartesian product.
    // Without these limits, a popular category (e.g. 'premium_diner' with 200k users)
    // joined against thousands of matching restaurants would produce a 1B+ row
    // intermediate DataFrame and OOM executors.
    val MAX_USERS_PER_CATEGORY = 50000
    val MAX_RESTAURANTS_PER_CATEGORY = 2000

    val pseudoResults = categories.flatMap { category =>
      val filterExpr = getFilterExpr(category)
      if (filterExpr == "skip") {
        None
      } else {
        val usersInCat = crowdDF.filter($"crowd_category" === category)
          .select("user_key").distinct()
          .limit(MAX_USERS_PER_CATEGORY)
        val userCt = usersInCat.count()
        if (userCt == 0) {
          None
        } else {
          val matchedRest = restaurantFeatures.filter(filterExpr)
            .limit(MAX_RESTAURANTS_PER_CATEGORY)
          val matchedCt = matchedRest.count()
          if (matchedCt == 0) {
            None
          } else {
            println(s"[ALSRecJob] Category '$category': $userCt users (capped $MAX_USERS_PER_CATEGORY) "
              + s"x $matchedCt restaurants (capped $MAX_RESTAURANTS_PER_CATEGORY)")
            Some(usersInCat.crossJoin(matchedRest)
              .withColumn("rating", lit(2.0f))
              .withColumn("source", lit("crowd_aug"))
              .select("user_key", "restaurant_id", "rating", "source"))
          }
        }
      }
    }

    restaurantFeatures.unpersist()

    if (pseudoResults.isEmpty) {
      behaviorPairs.unpersist()
      println(s"[ALSRecJob] No pseudo-ratings generated from any category.")
      return spark.emptyDataFrame
    }

    val allPseudo = pseudoResults.reduce(_.unionAll(_))

    // Anti-join: skip restaurants the user already interacted with
    val crowdAug = allPseudo.join(behaviorPairs, Seq("user_key", "restaurant_id"), "left_anti")
    behaviorPairs.unpersist()

    // Per-user limit
    val windowUser = Window.partitionBy("user_key").orderBy($"rating".desc)
    val limited = crowdAug
      .withColumn("rn", row_number().over(windowUser))
      .filter($"rn" <= maxPseudoPerUser)
      .drop("rn")

    println(s"[ALSRecJob] Final crowd-augmented ratings: ${limited.count()} " +
      s"(max $maxPseudoPerUser per user)")
    limited
  }

  // ========================================================================
  // Rating merger
  // ========================================================================

  private def mergeRatings(behaviorDF: DataFrame, crowdDF: DataFrame): DataFrame = {
    import behaviorDF.sparkSession.implicits._

    val hasCrowd = crowdDF.columns.nonEmpty && crowdDF.count() > 0

    val all = if (hasCrowd) {
      behaviorDF.select("user_key", "restaurant_id", "rating", "source")
        .unionAll(crowdDF.select("user_key", "restaurant_id", "rating", "source"))
    } else {
      behaviorDF.select("user_key", "restaurant_id", "rating", "source")
    }

    val merged = all
      .groupBy("user_key", "restaurant_id")
      .agg(
        max("rating").as("rating"),
        when(
          sum(when($"source" === "behavior", 1).otherwise(0)) > 0 &&
            sum(when($"source" === "crowd_aug", 1).otherwise(0)) > 0,
          lit("mixed"))
          .when(sum(when($"source" === "behavior", 1).otherwise(0)) > 0, lit("behavior"))
          .otherwise(lit("crowd_aug"))
          .as("source"))

    println(s"[ALSRecJob] Merged ${merged.count()} ratings " +
      s"(behavior=${behaviorDF.count()}, crowd=${if (hasCrowd) crowdDF.count() else 0})")
    merged
  }

  // ========================================================================
  // ALS training
  // ========================================================================

  private def trainALS(
    ratingsDF: DataFrame, alsRank: Int, alsIter: Int
  ): (StringIndexerModel, StringIndexerModel, ALSModel) = {
    import ratingsDF.sparkSession.implicits._

    val userIndexer = new StringIndexer()
      .setInputCol("user_key").setOutputCol("user_idx")
      .setHandleInvalid("keep").fit(ratingsDF)

    val itemIndexer = new StringIndexer()
      .setInputCol("restaurant_id").setOutputCol("restaurant_idx")
      .setHandleInvalid("keep").fit(ratingsDF)

    val indexed = itemIndexer.transform(userIndexer.transform(ratingsDF))

    val userCount = indexed.select("user_idx").distinct().count()
    val itemCount = indexed.select("restaurant_idx").distinct().count()
    println(s"[ALSRecJob] Training ALS: $userCount users x $itemCount items")

    val als = new ALS()
      .setRank(alsRank)
      .setMaxIter(alsIter)
      .setRegParam(0.1)
      .setAlpha(40.0)
      .setImplicitPrefs(true)
      .setColdStartStrategy("drop")
      .setUserCol("user_idx")
      .setItemCol("restaurant_idx")
      .setRatingCol("rating")

    val model = als.fit(indexed)
    (userIndexer, itemIndexer, model)
  }

  // ========================================================================
  // Recommendation generation
  // ========================================================================

  private def generateRecs(
    model: ALSModel, userIndexer: StringIndexerModel,
    itemIndexer: StringIndexerModel, trainingDF: DataFrame,
    dt: String, topN: Int): DataFrame = {
    import trainingDF.sparkSession.implicits._

    val userRecs = model.recommendForAllUsers(topN)

    val recsExploded = userRecs
      .withColumn("rec", explode($"recommendations"))
      .select($"user_idx",
        $"rec.restaurant_idx".as("restaurant_idx"),
        $"rec.rating".as("predicted_rating"))

    val userConverter = new IndexToString()
      .setInputCol("user_idx").setOutputCol("user_key")
      .setLabels(userIndexer.labels)

    val itemConverter = new IndexToString()
      .setInputCol("restaurant_idx").setOutputCol("restaurant_id")
      .setLabels(itemIndexer.labels)

    val withUserKey = userConverter.transform(recsExploded)
    val withKeys = itemConverter.transform(withUserKey)

    // Join with training data to determine data_source provenance
    val trainingPairs = trainingDF.select("user_key", "restaurant_id", "source").distinct()

    val withSource = withKeys
      .join(trainingPairs, Seq("user_key", "restaurant_id"), "left_outer")
      .withColumn("data_source",
        when($"source".isNull, lit("behavior")).otherwise($"source"))
      .drop("source")

    val window = Window.partitionBy("user_key").orderBy($"predicted_rating".desc)

    withSource
      .withColumn("rank", row_number().over(window))
      .withColumn("model_version", lit("als_v1"))
      .withColumn("rec_gen_date", lit(dt))
      .select($"user_key", $"restaurant_id", $"predicted_rating",
        $"data_source", $"rank", $"model_version", $"rec_gen_date")
      .orderBy($"user_key", $"rank")
  }

  // ========================================================================
  // Hive ADS writer
  // ========================================================================

  private def writeToHive(
    spark: SparkSession, recsDF: DataFrame, adsDb: String, dt: String): Unit = {
    import spark.implicits._

    // Write to Hive ads_als_rec using SQL INSERT OVERWRITE (column NAME matching,
    // not positional like insertInto). recsDF carries provenance columns
    // (data_source / model_version / rec_gen_date) consumed by the HBase and MySQL
    // sinks below, but the deployed t01_ads.ads_als_rec Hive table (see
    // scripts/dolphinscheduler-orchestrate.py init DDL) only has 5 non-partition
    // columns (user_id, device_id, restaurant_id, predicted_score, rank) and uses
    // different names (predicted_score vs predicted_rating). Positional insertInto
    // would mis-map by position and raise INSERT_COLUMN_ARITY_MISMATCH. We project
    // to the table columns here: user_key→user_id, user_key→device_id (mirrors the
    // dws_user_tag device_id=user_id convention; recsDF has no separate device_id),
    // predicted_rating→predicted_score, and drop the provenance columns.
    val projected = recsDF.select(
      $"user_key".as("user_id"),
      $"user_key".as("device_id"),
      $"restaurant_id",
      $"predicted_rating".as("predicted_score"),
      $"rank"
    ).withColumn("dt", lit(dt))

    println(s"[ALSRecJob] Writing to $adsDb.ads_als_rec via INSERT OVERWRITE for dt=$dt")
    // INSERT OVERWRITE with explicit column list + PARTITION(dt) — insertInto (positional)
    // raised INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS (didn't recognize dt as the
    // partition column). Same pattern as TagExtractionJob/CrowdComputeJob writeToHive.
    projected.createOrReplaceTempView("als_rec_temp")
    spark.sql(s"""
      INSERT OVERWRITE TABLE ${adsDb}.ads_als_rec PARTITION (dt)
      SELECT user_id, device_id, restaurant_id, predicted_score, rank, dt
      FROM als_rec_temp
    """)

    println(s"[ALSRecJob] Wrote to $adsDb.ads_als_rec for dt=$dt")

    val count = spark.sql(
      s"SELECT COUNT(*) AS cnt FROM $adsDb.ads_als_rec WHERE dt = '$dt'")
      .select("cnt").as[Long].first()
    require(count > 0, s"$adsDb.ads_als_rec has 0 rows after write for dt=$dt. Aborting.")
    println(s"[ALSRecJob] Verified: $count rows in $adsDb.ads_als_rec for dt=$dt")
  }

  // ========================================================================
  // HBase writer (non-fatal)
  // ========================================================================

  private def writeToHBase(
    spark: SparkSession, recsDF: DataFrame, dt: String,
    hbaseConf: Configuration, hbaseNsTable: String): Unit = {

    val hbaseTableName = TableName.valueOf(hbaseNsTable)

    // Pre-compute JSON columns in Spark (uses Spark's internal Jackson) so the
    // writer closure never has to call Java serializers and avoids hand-rolled
    // mkString that doesn't escape special characters.
    val grouped = recsDF
      .groupBy("user_key")
      .agg(
        to_json(collect_list("restaurant_id")).as("restaurant_ids_json"),
        to_json(collect_list("predicted_rating")).as("scores_json"),
        to_json(collect_list("data_source")).as("data_sources_json"),
        count("*").as("num_recs"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    val totalUsers = grouped.count()
    println(s"[ALSRecJob] Writing $totalUsers user recommendations to HBase $hbaseNsTable")

    val putCountAccum = spark.sparkContext.longAccumulator("hbasePuts")

    try {
      // foreachPartition avoids pulling the full grouped result to the driver,
      // which would OOM at scale (e.g. 1M users × 50 recs).
      grouped.foreachPartition { partition: Iterator[org.apache.spark.sql.Row] =>
        var conn: Connection = null
        var table: Table = null
        try {
          conn = ConnectionFactory.createConnection(hbaseConf)
          table = conn.getTable(hbaseTableName)
          partition.foreach { row =>
            val userId = row.getAs[String]("user_key")
            val restaurantIdsJson = row.getAs[String]("restaurant_ids_json")
            val scoresJson = row.getAs[String]("scores_json")
            val dataSourcesJson = row.getAs[String]("data_sources_json")
            val numRecs = row.getAs[Long]("num_recs")

            val ts = System.currentTimeMillis()
            val rowKey = Array(0x02.toByte) ++ Bytes.toBytes(userId).reverse
            val put = new Put(rowKey)

            put.addColumn(CF_REC, Bytes.toBytes("restaurant_ids"), ts, Bytes.toBytes(restaurantIdsJson))
            put.addColumn(CF_REC, Bytes.toBytes("scores"), ts, Bytes.toBytes(scoresJson))
            put.addColumn(CF_REC, Bytes.toBytes("data_sources"), ts, Bytes.toBytes(dataSourcesJson))
            put.addColumn(CF_REC, Bytes.toBytes("gen_date"), ts, Bytes.toBytes(dt))
            put.addColumn(CF_REC, Bytes.toBytes("model_version"), ts, Bytes.toBytes("als_v1"))
            put.addColumn(CF_REC, Bytes.toBytes("num_recs"), ts, Bytes.toBytes(numRecs.toString))

            table.put(put)
            putCountAccum.add(1)
          }
        } finally {
          if (table != null) try { table.close() } catch { case _: Exception => }
          if (conn != null) try { conn.close() } catch { case _: Exception => }
        }
      }

      println(s"[ALSRecJob] HBase write successful: ${putCountAccum.value} rows to $hbaseNsTable")

    } catch {
      case e: Exception =>
        println(s"[ALSRecJob] HBase write error: ${e.getMessage}")
        throw e
    } finally {
      grouped.unpersist()
    }
  }

  // ========================================================================
  // MySQL ads_als_rec backfill (non-fatal)
  // ========================================================================

  /**
   * Mirror ALS recommendations into the MySQL `ads_als_rec` table so the
   * `@Profile("mysql")` RecQueryServiceMysqlImpl has real data to paginate.
   *
   * Why this exists: the MySQL ALS query backend paginates over ads_als_rec
   * (`SELECT ... FROM ads_als_rec WHERE user_id=? AND dt=? ORDER BY rank LIMIT ?`).
   * Without this backfill the MySQL backend always returns an empty list and
   * the HBase-vs-MySQL teaching comparison has no value. Mirrors what Hive/HBase
   * received, so each store sees the same number of recommendation rows.
   *
   * Strategy (same shape as CrowdComputeJob.backfillCrowdUsersToMysql):
   *   - CREATE TABLE IF NOT EXISTS ads_als_rec (...) so the job is self-bootstrapping.
   *   - DELETE WHERE dt=? first for idempotent reruns of the same day's partition,
   *     then bulk INSERT.
   *   - JDBC batch insert, 1000 rows per executeBatch().
   *   - All failures are swallowed (warn only) -- this step must never fail the
   *     Spark job. Hive/HBase are the source of truth; MySQL mirror is a bonus.
   *
   * Columns match RecQueryServiceMysqlImpl.QUERY exactly:
   *   user_id, restaurant_id, predicted_rating, rank, data_source,
   *   model_version, rec_gen_date  (+ dt as the partition/mirror column).
   */
  private def backfillAlsRecToMysql(
      recsDF: DataFrame,
      dt: String,
      mysqlUrl: String,
      mysqlUser: String,
      mysqlPass: String
  ): Unit = {
    val batchSize = 1000
    var conn: JdbcConnection = null
    var totalInserted: Long = 0L

    try {
      conn = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPass)
      conn.setAutoCommit(false)

      // --- Bootstrap the table if missing (idempotent). Column names/types
      // mirror the Hive ads.ads_als_rec DDL + the MySQL reader's SELECT list.
      val createSql =
        """
          |CREATE TABLE IF NOT EXISTS ads_als_rec (
          |  id               BIGINT AUTO_INCREMENT PRIMARY KEY,
          |  user_id          VARCHAR(128) NOT NULL,
          |  restaurant_id    VARCHAR(128) NOT NULL,
          |  predicted_rating DOUBLE       NOT NULL,
          |  `rank`           INT          NOT NULL,
          |  data_source      VARCHAR(64),
          |  model_version    VARCHAR(64),
          |  rec_gen_date     VARCHAR(16),
          |  dt               VARCHAR(16)  NOT NULL,
          |  KEY idx_user_dt (user_id, dt),
          |  KEY idx_dt (dt)
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
          |""".stripMargin

      var stmt = conn.createStatement()
      try {
        stmt.executeUpdate(createSql)
        conn.commit()
      } finally stmt.close()

      // --- Idempotent reruns for this partition: wipe before re-insert.
      var delStmt = conn.prepareStatement("DELETE FROM ads_als_rec WHERE dt = ?")
      try {
        delStmt.setString(1, dt)
        delStmt.executeUpdate()
        conn.commit()
      } finally delStmt.close()

      // --- Bulk insert. `rank` is a reserved word in MySQL → backtick-quote it.
      val insertSql =
        """
          |INSERT INTO ads_als_rec
          |  (user_id, restaurant_id, predicted_rating, `rank`,
          |   data_source, model_version, rec_gen_date, dt)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          |""".stripMargin

      // IMPORTANT: do NOT collect() recsDF to the driver. At teaching scale this
      // is ~(numUsers × topN) rows — ~10^7 for the current dataset — and pulling
      // them all into the 4g driver OOMs the job right after the ~10-min ALS
      // training (this is the als-rec workflow's daily failure). Write per
      // partition from the executors instead: each partition opens its own JDBC
      // connection and batch-inserts. The driver `conn` above is only used for
      // the idempotent CREATE TABLE + partition wipe.
      val insertSqlLocal = insertSql
      val batchSizeLocal = batchSize
      val dtLocal = dt
      val mysqlUrlLocal = mysqlUrl
      val mysqlUserLocal = mysqlUser
      val mysqlPassLocal = mysqlPass

      recsDF.select(
          "user_key", "restaurant_id", "predicted_rating",
          "rank", "data_source", "model_version", "rec_gen_date"
        ).foreachPartition { (iter: Iterator[org.apache.spark.sql.Row]) =>
          var pconn: JdbcConnection = null
          var ps: PreparedStatement = null
          try {
            pconn = DriverManager.getConnection(mysqlUrlLocal, mysqlUserLocal, mysqlPassLocal)
            pconn.setAutoCommit(false)
            ps = pconn.prepareStatement(insertSqlLocal)
            var n = 0
            while (iter.hasNext) {
              val row = iter.next()
              ps.setString(1, row.getAs[String]("user_key"))
              ps.setString(2, row.getAs[String]("restaurant_id"))
              // ALS predicted_rating is a float in the model; cast to Double for DOUBLE col.
              ps.setDouble(3, row.getAs[Double]("predicted_rating"))
              ps.setInt(4, row.getAs[Int]("rank"))
              ps.setString(5, Option(row.getAs[String]("data_source")).orNull)
              ps.setString(6, Option(row.getAs[String]("model_version")).orNull)
              ps.setString(7, Option(row.getAs[String]("rec_gen_date")).orNull)
              ps.setString(8, dtLocal)
              ps.addBatch()
              n += 1
              if (n >= batchSizeLocal) {
                ps.executeBatch()
                pconn.commit()
                ps.clearBatch()
                n = 0
              }
            }
            if (n > 0) {
              ps.executeBatch()
              pconn.commit()
            }
          } finally {
            if (ps != null) try { ps.close() } catch { case _: Exception => }
            if (pconn != null)
              try { pconn.setAutoCommit(true); pconn.close() } catch { case _: Exception => }
          }
        }

      println(s"[ALSRecJob] ads_als_rec backfill done (foreachPartition) for dt=$dt")
    } catch {
      case e: Exception =>
        // Whole-step failure (e.g. can't reach MySQL, permission denied):
        // non-fatal. Hive/HBase are source of truth.
        try { if (conn != null) conn.rollback() } catch { case _: Exception => }
        println(s"[ALSRecJob] WARN ads_als_rec backfill skipped (non-fatal): ${e.getMessage}")
    } finally {
      if (conn != null) try { conn.setAutoCommit(true); conn.close() } catch { case _: Exception => }
    }
  }

  // ========================================================================
  // Crowd category → restaurant filter mapping
  // ========================================================================

  private def getFilterExpr(category: String): String = category match {
    case "cuisine_hotpot"  => "cuisine_type = '火锅'"
    case "cuisine_sichuan" => "cuisine_type = '川菜'"
    case "bbq_fan"         => "cuisine_type IN ('烧烤', '烤肉')"
    case "japanese_lover"  => "cuisine_type IN ('日料', '日本料理')"
    case "sweet_tooth"     => "taste_tags LIKE '%甜%'"
    case "dinner_spicy"    => "taste_tags LIKE '%辣%'"
    case "latenight"       => "meal_time_tag = '夜宵'"
    case "breakfast_lover" => "meal_time_tag = '早餐'"
    case "premium_diner"   => "price_level >= 4"
    case "budget_diner"    => "price_level <= 2"
    case "high_value"      => "avg_rating >= 4.5"
    case "family_weekend"  => "restaurant_tags LIKE '%family%'"
    case "date_night"      => "restaurant_tags LIKE '%date%'"
    case "lunch_office"    => "restaurant_tags LIKE '%business%'"
    case "churn_risk"      => "skip"
    case _ =>
      println(s"[ALSRecJob] Unknown crowd category: $category, skipping")
      "skip"
  }
}
