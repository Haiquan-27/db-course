package com.db.course.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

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
    val odsDb = "ods"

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

    try {
      // Validate Hive table existence
      validateHiveTables(spark, odsDb, dt)

      // =====================================================================
      // Step 1: Read source tables
      // =====================================================================
      val trackEvents = readTrackEvents(spark, odsDb, dt)
      val restaurants = readRestaurants(spark, odsDb)
      val menuItems = readMenuItems(spark, odsDb)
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
      // Step 9: Compute aggregated statistics
      // =====================================================================
      val userStats = computeUserStats(trackEvents, orders)

      // =====================================================================
      // Step 10: Join all user-level features into one wide table
      // =====================================================================
      val userTags = joinUserFeatures(
        spark,
        Seq(
          cuisinePrefs.withColumnRenamed("cuisine_tags", "feature_value"),
          tastePrefs.withColumnRenamed("taste_tags", "feature_value"),
          activeMeal.withColumnRenamed("active_meal", "feature_value"),
          priceLevel.withColumnRenamed("price_level", "feature_value_pricelvl"),
          orderFreq.withColumnRenamed("order_freq", "feature_value"),
          mealScene.withColumnRenamed("meal_scene", "feature_value"),
          deviceInfo.withColumnRenamed("device_type", "feature_value_devtype")
            .withColumnRenamed("os_type", "feature_value_ostype"),
          userStats
        ),
        dt
      )

      // =====================================================================
      // Step 11: Write to Hive dws_user_tag table (ORC, partitioned by dt)
      // =====================================================================
      writeUserTags(spark, userTags, hiveDb, dt)

      println(s"[TagExtractionJob] Successfully completed for dt=$dt")
    } finally {
      trackEvents.unpersist()
      restaurants.unpersist()
      menuItems.unpersist()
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

  private def validateHiveTables(spark: SparkSession, odsDb: String, dt: String): Unit = {
    import spark.implicits._

    // Check ODS partition
    val count = spark.sql(
      s"SELECT COUNT(*) AS cnt FROM ${odsDb}.ods_track_event WHERE dt = '$dt'"
    ).select("cnt").as[Long].first()

    require(count > 0, s"ods_track_event has 0 records for dt=$dt. " +
      s"Check if Flink ETL has completed writing data for this partition.")
    println(s"[TagExtractionJob] ods_track_event dt=$dt has $count records.")
  }

  // ==========================================================================
  // Data readers
  // ==========================================================================

  private def readTrackEvents(spark: SparkSession, odsDb: String, dt: String): DataFrame = {
    spark.sql(
      s"""
         |SELECT
         |  COALESCE(user_id, device_id) AS user_key,
         |  device_id,
         |  user_id,
         |  event_type,
         |  restaurant_id,
         |  device_type,
         |  os_type,
         |  extra_data,
         |  event_time,
         |  hour
         |FROM ${odsDb}.ods_track_event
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
         |WHERE o.create_time >= '$dt' AND o.create_time < DATE_ADD('$dt', 30)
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
      .filter($"event_type".isin("order", "click"))
      .withColumn("dish_id", $"extra_data") // simplified: in real data, parse JSON from extra_data
      .join(menuItems.select("dish_id", "taste_tags"), Seq("dish_id"), "left_outer")
      .filter($"taste_tags".isNotNull && $"taste_tags".=!="")

    // Split taste_tags (comma separated) into individual taste words
    val tasteWords = dishEvents
      .withColumn("taste", explode(split($"taste_tags", ",")))
      .filter($"taste".=!="")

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
      .filter($"meal_period".=!="other")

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
      .filter($"status".=!="cancelled")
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
      .filter($"status".=!="cancelled")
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
      .filter($"status".=!="cancelled")
      .groupBy($"user_key")
      .agg(
        count("*").as("total_orders_30d"),
        round(sum($"actual_amount"), 2).as("total_spend_30d"),
        round(avg($"actual_amount"), 2).as("avg_order_value")
      )

    // City and district from most frequent event location
    val cityInfo = trackEvents
      .groupBy($"user_key")
      .agg(
        // In real data, city/district come from extra_data or IP. We derive from
        // the most common restaurant's city. Here we use a placeholder approach.
        first(lit("unknown")).as("city"),
        first(lit("unknown")).as("district")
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
    features: Seq[DataFrame],
    dt: String
  ): DataFrame = {
    import spark.implicits._

    // Start with the base user list from the first feature DataFrame
    val baseUsers = features(0).select($"user_key".as("join_key"))

    // Sequential left outer joins: feature 0 = cuisine, 1 = taste, 2 = meal, 3 = price,
    // 4 = freq, 5 = scene, 6 = device, 7 = stats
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

    result.select(
      $"join_key".as("user_key"),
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
      lit(dt).as("tag_gen_date")
    )
  }

  // ==========================================================================
  // Write output
  // ==========================================================================

  /**
   * Write user tags to Hive dws_user_tag table (ORC, partitioned by dt).
   */
  private def writeUserTags(spark: SparkSession, userTags: DataFrame, hiveDb: String, dt: String): Unit = {
    import spark.implicits._

    // Add partition column
    val withPartition = userTags
      .withColumn("dt", lit(dt))

    // Write in overwrite mode for the specific partition
    withPartition
      .write
      .mode("overwrite")
      .format("orc")
      .partitionBy("dt")
      .option("orc.compress", "snappy")
      .insertInto(s"${hiveDb}.dws_user_tag")

    println(s"[TagExtractionJob] Wrote ${hiveDb}.dws_user_tag for dt=$dt")

    // Verify write
    val count = spark.sql(
      s"SELECT COUNT(*) AS cnt FROM ${hiveDb}.dws_user_tag WHERE dt = '$dt'"
    ).select("cnt").as[Long].first()
    println(s"[TagExtractionJob] Verified: $count rows in dws_user_tag for dt=$dt")
  }
}
