package com.db.course.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

// Additional imports for new feature extraction steps
import org.apache.spark.sql.functions.{dayofweek, datediff, max, min}

/**
 * Spark job for user tag extraction.
 *
 * Reads raw tracking events from Hive ODS layer, extracts user behavior
 * preferences, and writes the consolidated user tag table (dws_user_tag).
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.TagExtractionJob \
 *     db-course-spark.jar --dt 20260605 --hive-db dws
 */
object TagExtractionJob {

  def main(args: Array[String]): Unit = {
    // --- Parse arguments ---
    val parsedArgs = parseArgs(args)
    val dt = parsedArgs("--dt")
    val hiveDb = parsedArgs.getOrElse("--hive-db", "dws")
    val odsDb = parsedArgs.getOrElse("--ods-db", "ods")
    val dwdDb = parsedArgs.getOrElse("--dwd-db", "dwd")
    // Target MySQL for t_job_run_stats write (db_course_crowd_<id>). Optional.
    val mysqlUrl = parsedArgs.getOrElse("--mysql-url", "")
    val mysqlUser = parsedArgs.getOrElse("--mysql-user", "root")
    val mysqlPass = parsedArgs.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    // --- Build SparkSession ---
    val spark = SparkSession.builder()
      .appName(s"TagExtractionJob_dt=$dt")
      .enableHiveSupport()
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.orc.filterPushdown", "true")
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .getOrCreate()

    var trackEvents: DataFrame = null
    var restaurants: DataFrame = null
    var menuItems: DataFrame = null

    try {
      // Validate Hive table existence
      validateHiveTables(spark, dwdDb, dt)

      // =====================================================================
      // Step 1: Read source tables
      // =====================================================================
      trackEvents = readTrackEvents(spark, dwdDb, dt)
      restaurants = readRestaurants(spark, odsDb)
      menuItems = readMenuItems(spark, odsDb)
      val orders = readOrders(spark, odsDb, dt)

      // Cache frequently used data
      trackEvents.persist(StorageLevel.MEMORY_AND_DISK)
      restaurants.persist(StorageLevel.MEMORY_AND_DISK)
      menuItems.persist(StorageLevel.MEMORY_AND_DISK)

      // =====================================================================
      // Step 2: Extract cuisine preferences
      // =====================================================================
      // Join track events with restaurant table to get cuisine_type per event,
      // count per user per cuisine, then normalize to 0-1 weights.
      val cuisinePrefs = extractCuisinePreferences(trackEvents, restaurants)

      // =====================================================================
      // Step 3: Extract taste preferences
      // =====================================================================
      // From menu items visited (via order/click events), extract taste_tags,
      // compute word frequency, normalize to 0-1.
      val tastePrefs = extractTastePreferences(trackEvents, menuItems)

      // =====================================================================
      // Step 4: Extract active meal time
      // =====================================================================
      // Count events by hour, classify into breakfast (6-9), lunch (11-14),
      // dinner (17-21), latenight (21-2), pick the top 2 active meal periods.
      val activeMeal = extractActiveMealTime(trackEvents)

      // =====================================================================
      // Step 5: Extract price level
      // =====================================================================
      // Average order amount per user, categorize into 1-5 levels.
      val priceLevel = extractPriceLevel(orders)

      // =====================================================================
      // Step 6: Extract order frequency
      // =====================================================================
      // Count orders in recent window, classify as high/medium/low/churn.
      val orderFreq = extractOrderFrequency(orders)

      // =====================================================================
      // Step 7: Extract meal scene
      // =====================================================================
      // From order context and restaurant scene_tag, classify into
      // family/business/date/solo.
      val mealScene = extractMealScene(trackEvents, restaurants)

      // =====================================================================
      // Step 8: Extract device_type and os_type
      // =====================================================================
      // Pick most frequently used device and OS per user.
      val deviceInfo = extractDeviceInfo(trackEvents)

      // =====================================================================
      // Step 8.5: Extract RFM segmentation
      // =====================================================================
      val rfm = extractRFM(orders, dt)

      // =====================================================================
      // Step 8.6: Extract user lifecycle
      // =====================================================================
      val lifecycle = extractLifecycle(trackEvents, orders, dt)

      // =====================================================================
      // Step 8.7: Extract funnel conversion
      // =====================================================================
      val funnelConversion = extractFunnelConversion(trackEvents)

      // =====================================================================
      // Step 8.8: Extract temporal patterns
      // =====================================================================
      val temporalPatterns = extractTemporalPatterns(trackEvents)

      // =====================================================================
      // Step 9: Compute aggregated statistics
      // =====================================================================
      val userStats = computeUserStats(trackEvents, orders)

      // =====================================================================
      // Step 10: Join all user-level features into one wide table
      // =====================================================================
      // 用户基座 = 当天有行为的用户，直接取自 dwd 事件，**不依赖餐厅维表**。
      // 原来的基座是 features(0)（cuisine 偏好），而它是 trackEvents LEFT JOIN
      // ods.t_restaurant 之后 filter(cuisine_type IS NOT NULL) 的结果 —— 前提是
      // 事件里的 restaurant_id 在维表里存在。实测有过这样的天：全天事件带的是维表
      // 里根本没有的 restaurant_id（模拟器旧版 seed 兜底编出来的 r_287400 这类 id，
      // 3663/3663 个 id 全部匹配不上），于是基座直接塌成 0 行 → 整分区不落盘
      // （JobRunStatsWriter in=1352700 out=0，S3 上连分区目录都没有）。
      // 改成从事件里取用户后，维表 join 只影响 cuisine_tags 是否为空，不再让整天归零。
      val baseUsers = trackEvents
        .select(col("user_key").as("join_key"))
        .where(col("join_key").isNotNull && col("join_key") =!= "")
        .distinct()

      val userTags = joinUserFeatures(
        spark,
        baseUsers,
        Seq(
          cuisinePrefs,
          tastePrefs,
          activeMeal,
          priceLevel,
          orderFreq,
          mealScene,
          deviceInfo,
          userStats,
          rfm,
          lifecycle,
          funnelConversion,
          temporalPatterns
        ),
        dt
      )

      // =====================================================================
      // Step 11: Write to Hive dws_user_tag table (ORC, partitioned by dt)
      // =====================================================================
      val outputRows = writeUserTags(spark, userTags, hiveDb, dt)

      // Input rows = dwd_track_event partition size for this dt.
      val inputRows = spark.sql(
        s"SELECT COUNT(*) AS cnt FROM ${dwdDb}.dwd_track_event WHERE dt = '$dt'"
      ).collect()(0).getLong(0)

      println(s"[TagExtractionJob] Successfully completed for dt=$dt")

      // =====================================================================
      // Step 12: Record one row in t_job_run_stats (non-fatal on failure)
      // =====================================================================
      val durationMs = System.currentTimeMillis() - jobStartMs
      val summary = JobRunStatsWriter.summaryJson(
        "ods_db" -> odsDb,
        "dws_db" -> hiveDb,
        "finished_at" -> JobRunStatsWriter.nowTs
      )
      JobRunStatsWriter.insertJobRunStats(
        JobRunStatsWriter.openConnection(mysqlUrl, mysqlUser, mysqlPass),
        jobName = "TagExtractionJob",
        dt = dt,
        inputRows = inputRows,
        outputRows = outputRows,
        targetStore = "hive",
        durationMs = durationMs,
        summary = summary
      )
    } finally {
      if (trackEvents != null) trackEvents.unpersist()
      if (restaurants != null) restaurants.unpersist()
      if (menuItems != null) menuItems.unpersist()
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
  // Validation
  // ==========================================================================

  private def validateHiveTables(spark: SparkSession, dwdDb: String, dt: String): Unit = {
    import spark.implicits._

    // Check ODS partition
    val count = spark.sql(
      s"SELECT COUNT(*) AS cnt FROM ${dwdDb}.dwd_track_event WHERE dt = '$dt'"
    ).select("cnt").as[Long].first()

    require(count > 0, s"dwd_track_event has 0 records for dt=$dt. " +
      s"Check if Flink ETL has completed writing data for this partition.")
    println(s"[TagExtractionJob] dwd_track_event dt=$dt has $count records.")
  }

  // ==========================================================================
  // Data readers
  // ==========================================================================

  private def readTrackEvents(spark: SparkSession, dwdDb: String, dt: String): DataFrame = {
    spark.sql(
      s"""
         |SELECT
         |  COALESCE(user_id, device_id) AS user_key,
         |  device_id,
         |  user_id,
         |  event_type,
         |  element_id,
         |  restaurant_id,
         |  device_type,
         |  os_type,
         |  extra_data,
         |  event_time,
         |  hour(event_time) AS hour,
         |  city,
         |  district
         |FROM ${dwdDb}.dwd_track_event
         |WHERE dt = '$dt'
         |""".stripMargin
    )
  }

  private def readRestaurants(spark: SparkSession, odsDb: String): DataFrame = {
    spark.sql(
      s"""
         |SELECT
         |  restaurant_id,
         |  name,
         |  cuisine_type,
         |  price_level          AS restaurant_price_level,
         |  city,
         |  district,
         |  tags                 AS restaurant_tags,
         |  avg_rating
         |FROM ${odsDb}.t_restaurant
         |""".stripMargin
    )
  }

  private def readMenuItems(spark: SparkSession, odsDb: String): DataFrame = {
    spark.sql(
      s"""
         |SELECT
         |  dish_id,
         |  restaurant_id,
         |  name                 AS dish_name,
         |  taste_tags,
         |  cuisine_tag,
         |  scene_tag            AS menu_scene_tag,
         |  tags                 AS dish_tags,
         |  price
         |FROM ${odsDb}.t_menu_item
         |""".stripMargin
    )
  }

  private def readOrders(spark: SparkSession, odsDb: String, dt: String): DataFrame = {
    spark.sql(
      s"""
         |SELECT
         |  COALESCE(o.user_id, o.device_id)  AS user_key,
         |  o.order_id,
         |  o.user_id,
         |  o.device_id,
         |  o.restaurant_id,
         |  o.total_amount,
         |  o.actual_amount,
         |  o.status,
         |  o.create_time
         |FROM ${odsDb}.t_order o
         |WHERE o.create_time >= '${dt.substring(0,4)}-${dt.substring(4,6)}-${dt.substring(6,8)}' AND o.create_time < DATE_ADD('${dt.substring(0,4)}-${dt.substring(4,6)}-${dt.substring(6,8)}', 30)
         |""".stripMargin
    )
  }

  // ==========================================================================
  // Feature extraction steps
  // ==========================================================================

  /**
   * Extract cuisine preferences per user.
   * Count events per cuisine_type, normalize to 0-1 weights.
   */
  private def extractCuisinePreferences(trackEvents: DataFrame, restaurants: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    val eventsWithCuisine = trackEvents
      .join(restaurants.select("restaurant_id", "cuisine_type"), Seq("restaurant_id"), "left_outer")
      .filter($"cuisine_type".isNotNull)

    val userCuisineCounts = eventsWithCuisine
      .groupBy($"user_key", $"cuisine_type")
      .agg(count("*").as("cnt"))

    // Normalize to 0-1 per user
    val windowUser = Window.partitionBy($"user_key")
    val cuisineNormalized = userCuisineCounts
      .withColumn("total", sum($"cnt").over(windowUser))
      .withColumn("weight", round($"cnt" / $"total", 4))
      .filter($"weight" >= 0.01) // filter noise
      .orderBy($"user_key", $"weight".desc)

    // Aggregate into comma-separated string "cuisine_type:weight,..."
    val cuisineAgg = cuisineNormalized
      .groupBy($"user_key")
      .agg(
        concat_ws(",",
          collect_list(
            concat($"cuisine_type", lit(":"), $"weight")
          )
        ).as("cuisine_tags")
      )

    cuisineAgg
  }

  /**
   * Extract taste preferences from menu item taste_tags.
   * Split taste_tags into individual taste words, compute frequency, normalize.
   */
  private def extractTastePreferences(trackEvents: DataFrame, menuItems: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    // Get dish-level events (order, click on dish)
    val dishEvents = trackEvents
      .filter($"event_type".isin("order", "click", "add_to_cart"))
      .withColumn("dish_id", get_json_object($"extra_data", "$.dish_id"))
      .filter($"dish_id".isNotNull && $"dish_id" =!= "")
      .join(menuItems.select("dish_id", "taste_tags"), Seq("dish_id"), "left_outer")
      .filter($"taste_tags".isNotNull && $"taste_tags" =!= "")

    // Split taste_tags (comma separated) into individual taste words
    val tasteWords = dishEvents
      .withColumn("taste", explode(split($"taste_tags", ",")))
      .filter($"taste" =!= "")

    // Count per user per taste word
    val userTasteCounts = tasteWords
      .groupBy($"user_key", $"taste")
      .agg(count("*").as("cnt"))

    val windowUser = Window.partitionBy($"user_key")
    val tasteNormalized = userTasteCounts
      .withColumn("total", sum($"cnt").over(windowUser))
      .withColumn("weight", round($"cnt" / $"total", 4))
      .filter($"weight" >= 0.01)

    val tasteAgg = tasteNormalized
      .groupBy($"user_key")
      .agg(
        concat_ws(",",
          collect_list(
            concat($"taste", lit(":"), $"weight")
          )
        ).as("taste_tags")
      )

    tasteAgg
  }

  /**
   * Extract active meal time periods per user.
   * Count events by hour bucket, classify into breakfast/lunch/dinner/latenight,
   * return the top active meal periods as comma-separated string.
   */
  private def extractActiveMealTime(trackEvents: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    // Classify hour into meal period
    val withMealPeriod = trackEvents
      .withColumn("hour_int", $"hour".cast("int"))
      .withColumn("meal_period",
        when($"hour_int".between(6, 9), lit("breakfast"))
          .when($"hour_int".between(11, 14), lit("lunch"))
          .when($"hour_int".between(17, 21), lit("dinner"))
          .when($"hour_int" >= 21 || $"hour_int" < 3, lit("latenight"))
          .otherwise(lit("other"))
      )
      .filter($"meal_period" =!= "other")

    // Count events per user per meal period
    val userMealCounts = withMealPeriod
      .groupBy($"user_key", $"meal_period")
      .agg(count("*").as("cnt"))

    // Rank meal periods per user, take top 2
    val windowUser = Window.partitionBy($"user_key").orderBy($"cnt".desc)

    val topMeals = userMealCounts
      .withColumn("rn", row_number().over(windowUser))
      .filter($"rn" <= 2)
      .orderBy($"user_key", $"rn")

    // Concatenate top meal periods
    val mealAgg = topMeals
      .groupBy($"user_key")
      .agg(concat_ws(",", collect_list($"meal_period")).as("active_meal"))

    mealAgg
  }

  /**
   * Extract price level (1-5) based on average order amount.
   */
  private def extractPriceLevel(orders: DataFrame): DataFrame = {
    import orders.sparkSession.implicits._

    val userAvgOrder = orders
      .filter($"status" =!= "cancelled")
      .groupBy($"user_key")
      .agg(
        avg($"actual_amount").as("avg_order_amount"),
        count("*").as("order_count")
      )
      .filter($"order_count" > 0)

    // Categorize into 5 levels based on average order amount
    val withPriceLevel = userAvgOrder
      .withColumn("price_level",
        when($"avg_order_amount" < 20, lit(1))
          .when($"avg_order_amount" < 50, lit(2))
          .when($"avg_order_amount" < 100, lit(3))
          .when($"avg_order_amount" < 200, lit(4))
          .otherwise(lit(5))
      )
      .select($"user_key", $"price_level", $"avg_order_amount")

    withPriceLevel
  }

  /**
   * Extract order frequency classification.
   */
  private def extractOrderFrequency(orders: DataFrame): DataFrame = {
    import orders.sparkSession.implicits._

    val userOrderCounts = orders
      .filter($"status" =!= "cancelled")
      .groupBy($"user_key")
      .agg(count("*").as("order_count_30d"))

    // Classify: high (>=20), medium (5-19), low (1-4), churn (0)
    val withFreq = userOrderCounts
      .withColumn("order_freq",
        when($"order_count_30d" >= 20, lit("high"))
          .when($"order_count_30d" >= 5, lit("medium"))
          .when($"order_count_30d" >= 1, lit("low"))
          .otherwise(lit("churn"))
      )

    withFreq
  }

  /**
   * Extract RFM (Recency-Frequency-Monetary) segmentation per user.
   */
  private def extractRFM(orders: DataFrame, dt: String): DataFrame = {
    import orders.sparkSession.implicits._

    val dtDate = java.time.LocalDate.parse(dt, java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"))

    val userRFM = orders
      .filter($"status" =!= "cancelled")
      .groupBy($"user_key")
      .agg(
        datediff(lit(dtDate.toString), max($"create_time")).as("recency_days"),
        count("*").as("frequency_30d"),
        round(sum($"actual_amount"), 2).as("monetary_30d")
      )
      .na.fill(Map("recency_days" -> 999, "frequency_30d" -> 0, "monetary_30d" -> 0.0))

    val rfmScored = userRFM
      .withColumn("r_score",
        when($"recency_days" <= 7, lit(5))
          .when($"recency_days" <= 14, lit(4))
          .when($"recency_days" <= 21, lit(3))
          .when($"recency_days" <= 30, lit(2))
          .otherwise(lit(1))
      )
      .withColumn("f_score",
        when($"frequency_30d" >= 20, lit(5))
          .when($"frequency_30d" >= 10, lit(4))
          .when($"frequency_30d" >= 5, lit(3))
          .when($"frequency_30d" >= 2, lit(2))
          .otherwise(lit(1))
      )
      .withColumn("m_score",
        when($"monetary_30d" >= 1000, lit(5))
          .when($"monetary_30d" >= 500, lit(4))
          .when($"monetary_30d" >= 200, lit(3))
          .when($"monetary_30d" >= 50, lit(2))
          .otherwise(lit(1))
      )
      .withColumn("rfm_segment",
        when($"r_score" >= 4 && $"f_score" >= 4 && $"m_score" >= 4, lit("champions"))
          .when($"r_score" >= 3 && $"f_score" >= 3 && $"m_score" >= 3, lit("loyal"))
          .when($"r_score" >= 4 && $"f_score" <= 2, lit("new_promising"))
          .when($"r_score" >= 3 && $"f_score" >= 3, lit("potential_loyal"))
          .when($"r_score" <= 2 && $"f_score" >= 3, lit("at_risk"))
          .when($"r_score" <= 2 && $"f_score" <= 2 && $"m_score" >= 3, lit("cant_lose"))
          .when($"r_score" <= 2 && $"f_score" <= 2, lit("lost"))
          .otherwise(lit("average"))
      )
      .select($"user_key", $"recency_days", $"frequency_30d", $"monetary_30d",
              $"r_score", $"f_score", $"m_score", $"rfm_segment")

    rfmScored
  }

  /**
   * Extract user lifecycle stage based on activity recency.
   */
  private def extractLifecycle(trackEvents: DataFrame, orders: DataFrame, dt: String): DataFrame = {
    import trackEvents.sparkSession.implicits._

    val dtDate = java.time.LocalDate.parse(dt, java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"))

    val lastActivity = trackEvents
      .groupBy($"user_key")
      .agg(max($"event_time").as("last_event_time"))

    val lastOrder = orders
      .filter($"status" =!= "cancelled")
      .groupBy($"user_key")
      .agg(max($"create_time").as("last_order_time"))

    val firstEvent = trackEvents
      .groupBy($"user_key")
      .agg(min($"event_time").as("first_event_time"))

    val lifecycle = lastActivity
      .join(lastOrder, Seq("user_key"), "left_outer")
      .join(firstEvent, Seq("user_key"), "left_outer")
      .withColumn("days_since_last_event",
        datediff(lit(dtDate.toString), coalesce($"last_event_time", $"first_event_time")))
      .withColumn("days_since_last_order",
        datediff(lit(dtDate.toString), $"last_order_time"))
      .withColumn("days_since_first_event",
        datediff(lit(dtDate.toString), $"first_event_time"))
      .withColumn("lifecycle_stage",
        when($"days_since_first_event" <= 7, lit("new"))
          .when($"days_since_last_event" <= 7, lit("active"))
          .when($"days_since_last_event" <= 30, lit("dormant"))
          .otherwise(lit("lost"))
      )
      .select($"user_key", $"lifecycle_stage", $"days_since_last_event",
              $"days_since_last_order", $"days_since_first_event")

    lifecycle
  }

  /**
   * Extract funnel conversion metrics per user.
   */
  private def extractFunnelConversion(trackEvents: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    val searchEvents = trackEvents.filter($"event_type" === "search")
      .groupBy($"user_key").agg(count("*").as("search_count"))
    val detailEvents = trackEvents.filter($"event_type" === "page_view" && $"restaurant_id".isNotNull && $"restaurant_id" =!= "")
      .groupBy($"user_key").agg(count("*").as("detail_count"))
    val cartEvents = trackEvents.filter($"event_type".isin("add_to_cart", "cart_view"))
      .groupBy($"user_key").agg(count("*").as("cart_count"))
    val orderEvents = trackEvents.filter($"event_type".isin("order", "form_submit"))
      .groupBy($"user_key").agg(count("*").as("order_count"))
    val payEvents = trackEvents.filter($"event_type" === "pay")
      .groupBy($"user_key").agg(count("*").as("pay_count"))

    val funnel = searchEvents
      .join(detailEvents, Seq("user_key"), "full_outer")
      .join(cartEvents, Seq("user_key"), "full_outer")
      .join(orderEvents, Seq("user_key"), "full_outer")
      .join(payEvents, Seq("user_key"), "full_outer")
      .na.fill(0, Seq("search_count", "detail_count", "cart_count", "order_count", "pay_count"))
      .withColumn("search_to_detail_rate",
        when($"search_count" > 0, round($"detail_count" / $"search_count", 4)).otherwise(lit(0.0)))
      .withColumn("detail_to_cart_rate",
        when($"detail_count" > 0, round($"cart_count" / $"detail_count", 4)).otherwise(lit(0.0)))
      .withColumn("cart_to_order_rate",
        when($"cart_count" > 0, round($"order_count" / $"cart_count", 4)).otherwise(lit(0.0)))
      .withColumn("order_to_pay_rate",
        when($"order_count" > 0, round($"pay_count" / $"order_count", 4)).otherwise(lit(0.0)))
      .withColumn("overall_conversion_rate",
        when($"search_count" > 0, round($"pay_count" / $"search_count", 4)).otherwise(lit(0.0)))

    funnel.select($"user_key",
      $"search_count", $"detail_count", $"cart_count", $"order_count", $"pay_count",
      $"search_to_detail_rate", $"detail_to_cart_rate", $"cart_to_order_rate",
      $"order_to_pay_rate", $"overall_conversion_rate")
  }

  /**
   * Extract temporal activity patterns (weekend vs weekday).
   */
  private def extractTemporalPatterns(trackEvents: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    val withDayOfWeek = trackEvents
      .withColumn("is_weekend", when(dayofweek($"event_time").isin(1, 7), lit(1)).otherwise(lit(0)))

    val temporalPatterns = withDayOfWeek
      .groupBy($"user_key")
      .agg(
        (avg($"is_weekend") * 100).as("weekend_pct")
      )
      .withColumn("temporal_pattern",
        when($"weekend_pct" > 60, lit("weekend_oriented"))
          .when($"weekend_pct" < 30, lit("weekday_oriented"))
          .otherwise(lit("balanced"))
      )
      .select($"user_key", $"weekend_pct", $"temporal_pattern")

    temporalPatterns
  }

  /**
   * Extract meal scene preferences (family/business/date/solo).
   */
  private def extractMealScene(trackEvents: DataFrame, restaurants: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    // Join with restaurant to get scene_tag
    val sceneEvents = trackEvents
      .join(
        restaurants.select("restaurant_id", "restaurant_tags"),
        Seq("restaurant_id"),
        "left_outer"
      )
      .filter($"event_type" === "order")

    // Extract scene from restaurant tags (JSON or comma-separated scene tags)
    val sceneWords = sceneEvents
      .withColumn("scene", explode(split($"restaurant_tags", ",")))
      .filter(lower($"scene").isin("family", "business", "date", "solo"))

    val userSceneCounts = sceneWords
      .groupBy($"user_key", $"scene")
      .agg(count("*").as("cnt"))

    // Pick the top scene per user
    val windowUser = Window.partitionBy($"user_key").orderBy($"cnt".desc)
    val topScene = userSceneCounts
      .withColumn("rn", row_number().over(windowUser))
      .filter($"rn" === 1)
      .select($"user_key", $"scene".as("meal_scene"))

    topScene
  }

  /**
   * Extract device_type and os_type from most recent/frequent device.
   */
  private def extractDeviceInfo(trackEvents: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    // Get most frequent device_type and os_type per user
    val deviceCounts = trackEvents
      .groupBy($"user_key", $"device_type", $"os_type")
      .agg(count("*").as("cnt"))

    val windowUser = Window.partitionBy($"user_key").orderBy($"cnt".desc)

    val topDevice = deviceCounts
      .withColumn("rn", row_number().over(windowUser))
      .filter($"rn" === 1)
      .select(
        $"user_key",
        coalesce($"device_type", lit("unknown")).as("device_type"),
        coalesce($"os_type", lit("unknown")).as("os_type")
      )

    topDevice
  }

  /**
   * Compute aggregated user statistics.
   */
  private def computeUserStats(trackEvents: DataFrame, orders: DataFrame): DataFrame = {
    import trackEvents.sparkSession.implicits._

    // Total events in the period
    val eventStats = trackEvents
      .groupBy($"user_key")
      .agg(
        count("*").as("total_events_30d")
      )

    // Order stats
    val orderStats = orders
      .filter($"status" =!= "cancelled")
      .groupBy($"user_key")
      .agg(
        count("*").as("total_orders_30d"),
        round(sum($"actual_amount"), 2).as("total_spend_30d"),
        round(avg($"actual_amount"), 2).as("avg_order_value")
      )

    // City and district from track events (populated after Flink enrichment)
    val cityInfo = trackEvents
      .filter($"city".isNotNull && $"city" =!= "" && $"city" =!= "unknown")
      .groupBy($"user_key")
      .agg(
        first($"city", ignoreNulls = true).as("city"),
        first($"district", ignoreNulls = true).as("district")
      )

    val userStats = eventStats
      .join(orderStats, Seq("user_key"), "left_outer")
      .join(cityInfo, Seq("user_key"), "left_outer")
      .na.fill(0)

    userStats
  }

  // ==========================================================================
  // Feature joining
  // ==========================================================================

  /**
   * Join all feature DataFrames into one wide user_tag table.
   */
  private def joinUserFeatures(
    spark: SparkSession,
    baseUsers: DataFrame,
    features: Seq[DataFrame],
    dt: String
  ): DataFrame = {
    import spark.implicits._

    // 基座由调用方传入（当天有事件的用户），不再从 features(0) 推导 —— 见 main 里的注释：
    // 用 cuisine 偏好当基座会把"维表 join 不上"的一天整体清空。
    // features(0) 现在只是 12 个待 left join 的特征表之一。

    // Sequential left outer joins: feature 0 = cuisine, 1 = taste, 2 = meal, 3 = price,
    // 4 = freq, 5 = scene, 6 = device, 7 = stats, 8 = rfm, 9 = lifecycle,
    // 10 = funnel, 11 = temporal
    val result = baseUsers
      .join(
        features(0).select($"user_key".as("cuisine_user_key"), $"cuisine_tags"),
        $"join_key" === $"cuisine_user_key", "left_outer"
      )
      .join(
        features(1).select($"user_key".as("taste_user_key"), $"taste_tags"),
        $"join_key" === $"taste_user_key", "left_outer"
      )
      .join(
        features(2).select($"user_key".as("meal_user_key"), $"active_meal"),
        $"join_key" === $"meal_user_key", "left_outer"
      )
      .join(
        features(3).select($"user_key".as("price_user_key"), $"price_level"),
        $"join_key" === $"price_user_key", "left_outer"
      )
      .join(
        features(4).select($"user_key".as("freq_user_key"), $"order_freq"),
        $"join_key" === $"freq_user_key", "left_outer"
      )
      .join(
        features(5).select($"user_key".as("scene_user_key"), $"meal_scene"),
        $"join_key" === $"scene_user_key", "left_outer"
      )
      .join(
        features(6).select($"user_key".as("dev_user_key"), $"device_type", $"os_type"),
        $"join_key" === $"dev_user_key", "left_outer"
      )
      .join(
        features(7).select(
          $"user_key".as("stats_user_key"),
          $"total_events_30d",
          $"total_orders_30d",
          $"total_spend_30d",
          $"avg_order_value",
          $"city",
          $"district"
        ),
        $"join_key" === $"stats_user_key", "left_outer"
      )
      .join(
        features(8).select($"user_key".as("rfm_user_key"), $"recency_days", $"frequency_30d", $"monetary_30d",
          $"r_score", $"f_score", $"m_score", $"rfm_segment"),
        $"join_key" === $"rfm_user_key", "left_outer"
      )
      .join(
        features(9).select($"user_key".as("lc_user_key"), $"lifecycle_stage", $"days_since_last_event",
          $"days_since_last_order", $"days_since_first_event"),
        $"join_key" === $"lc_user_key", "left_outer"
      )
      .join(
        features(10).select($"user_key".as("funnel_user_key"), $"search_count", $"detail_count", $"cart_count",
          $"order_count", $"pay_count", $"search_to_detail_rate", $"detail_to_cart_rate",
          $"cart_to_order_rate", $"order_to_pay_rate", $"overall_conversion_rate"),
        $"join_key" === $"funnel_user_key", "left_outer"
      )
      .join(
        features(11).select($"user_key".as("temp_user_key"), $"weekend_pct", $"temporal_pattern"),
        $"join_key" === $"temp_user_key", "left_outer"
      )

    result.select(
      $"join_key".as("user_id"),
      $"join_key".as("device_id"),  // device_id = user_id for simplicity
      coalesce($"cuisine_tags", lit("")).as("cuisine_tags"),
      coalesce($"taste_tags", lit("")).as("taste_tags"),
      coalesce($"active_meal", lit("")).as("active_meal"),
      coalesce($"price_level", lit(0)).as("price_level"),
      coalesce($"order_freq", lit("churn")).as("order_freq"),
      coalesce($"meal_scene", lit("solo")).as("meal_scene"),
      coalesce($"device_type", lit("unknown")).as("device_type"),
      coalesce($"os_type", lit("unknown")).as("os_type"),
      coalesce($"total_events_30d", lit(0)).as("total_events_30d"),
      coalesce($"total_orders_30d", lit(0)).as("total_orders_30d"),
      coalesce($"total_spend_30d", lit(0.0)).as("total_spend_30d"),
      coalesce($"avg_order_value", lit(0.0)).as("avg_order_value"),
      coalesce($"city", lit("unknown")).as("city"),
      coalesce($"district", lit("unknown")).as("district"),
      coalesce($"recency_days", lit(999)).as("recency_days"),
      coalesce($"frequency_30d", lit(0)).as("frequency_30d"),
      coalesce($"monetary_30d", lit(0.0)).as("monetary_30d"),
      coalesce($"r_score", lit(1)).as("r_score"),
      coalesce($"f_score", lit(1)).as("f_score"),
      coalesce($"m_score", lit(1)).as("m_score"),
      coalesce($"rfm_segment", lit("average")).as("rfm_segment"),
      coalesce($"lifecycle_stage", lit("new")).as("lifecycle_stage"),
      coalesce($"days_since_last_event", lit(999)).as("days_since_last_event"),
      coalesce($"days_since_last_order", lit(999)).as("days_since_last_order"),
      coalesce($"days_since_first_event", lit(0)).as("days_since_first_event"),
      coalesce($"search_count", lit(0)).as("search_count"),
      coalesce($"detail_count", lit(0)).as("detail_count"),
      coalesce($"cart_count", lit(0)).as("cart_count"),
      coalesce($"order_count", lit(0)).as("order_count"),
      coalesce($"pay_count", lit(0)).as("pay_count"),
      coalesce($"search_to_detail_rate", lit(0.0)).as("search_to_detail_rate"),
      coalesce($"detail_to_cart_rate", lit(0.0)).as("detail_to_cart_rate"),
      coalesce($"cart_to_order_rate", lit(0.0)).as("cart_to_order_rate"),
      coalesce($"order_to_pay_rate", lit(0.0)).as("order_to_pay_rate"),
      coalesce($"overall_conversion_rate", lit(0.0)).as("overall_conversion_rate"),
      coalesce($"weekend_pct", lit(50.0)).as("weekend_pct"),
      coalesce($"temporal_pattern", lit("balanced")).as("temporal_pattern"),
      lit(null).cast("int").as("device_switch_count"),
      lit(null).cast("int").as("neighbor_count"),
      lit(null).cast("double").as("influence_score"),
      lit(null).cast("string").as("graph_segment"),
      lit(dt).as("tag_gen_date")
    )
  }

  // ==========================================================================
  // Write output
  // ==========================================================================

  /**
   * Write user tags to Hive dws_user_tag table (ORC, partitioned by dt).
   */
  private def writeUserTags(spark: SparkSession, userTags: DataFrame, hiveDb: String, dt: String): Long = {
    import spark.implicits._

    // Add partition column
    val withPartition = userTags
      .withColumn("dt", lit(dt))

    // Write to Hive dws_user_tag using SQL INSERT OVERWRITE. NOTE: this is **positional**
    // (Hive InsertIntoHiveTable maps SELECT columns to table columns by ordinal), NOT
    // column-name matching. So the SELECT must list ALL non-partition columns in exactly
    // the order of config/hive-ddl.sql's dws_user_tag: device_id, user_id, city, district,
    // cuisine_tags, taste_tags, active_meal, price_level, order_freq, meal_scene, ...
    // (An earlier revision had user_id/device_id swapped and city/district pushed down to
    // after avg_order_value, so ordinal 7 — price_level INT — received meal_scene STRING:
    // INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST. Even where types happened to line up
    // the rows would have been silently misaligned.)
    println(s"[TagExtractionJob] Writing to ${hiveDb}.dws_user_tag via INSERT OVERWRITE for dt=$dt")
    withPartition.createOrReplaceTempView("dws_user_tag_temp")
    spark.sql(s"""
      INSERT OVERWRITE TABLE ${hiveDb}.dws_user_tag PARTITION (dt)
      SELECT device_id, user_id, city, district, cuisine_tags, taste_tags, active_meal,
             price_level, order_freq, meal_scene, device_type, os_type,
             total_events_30d, total_orders_30d, total_spend_30d, avg_order_value,
             recency_days, frequency_30d, monetary_30d,
             r_score, f_score, m_score, rfm_segment,
             lifecycle_stage, days_since_last_event, days_since_last_order, days_since_first_event,
             search_count, detail_count, cart_count, order_count, pay_count,
             search_to_detail_rate, detail_to_cart_rate, cart_to_order_rate, order_to_pay_rate,
             overall_conversion_rate, weekend_pct, temporal_pattern,
             device_switch_count, neighbor_count, influence_score, graph_segment,
             tag_gen_date, dt
      FROM dws_user_tag_temp
    """)

    println(s"[TagExtractionJob] Wrote ${hiveDb}.dws_user_tag for dt=$dt")

    // Verify write
    val count = spark.sql(
      s"SELECT COUNT(*) AS cnt FROM ${hiveDb}.dws_user_tag WHERE dt = '$dt'"
    ).select("cnt").as[Long].first()
    println(s"[TagExtractionJob] Verified: $count rows in dws_user_tag for dt=$dt")
    count
  }
}
