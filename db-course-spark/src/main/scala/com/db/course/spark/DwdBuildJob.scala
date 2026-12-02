package com.db.course.spark

import scala.util.control.NonFatal

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * DWD 明细层：ODS 的两条腿合成一张"已校验、去重、类型规范"的明细事实表。
 *
 * 输入（两腿汇到同一层）
 *   ods.events        批腿：数据集 parquet 经 DatasetToOdsJob 重写成的 ORC，按 dt 分区
 *   ods.track_stream  实时腿：回放器 → Flume → Kafka → Flink(+HBase id-mapping) 直写
 * 输出
 *   dwd.dwd_event / dwd_order / dwd_order_item / dwd_review / dwd_ad_event
 *   dwd.dwd_user / dwd_restaurant / dwd_menu_item        （维表快照，不分区）
 *   dwd.dwd_funnel_step                                  （漏斗事实，按 dt）
 *
 * ---------------------------------------------------------------------------
 * 为什么两腿必须在这里合、而不是各留一张表
 * ---------------------------------------------------------------------------
 * 批腿是**权威副本**（数据集里有什么就是什么），实时腿是"当天正在发生"的增量，
 * 两边按 event_id 天然重叠 —— 回放器重放的那一天，批腿里早就有了。合成规则是：
 * **同 event_id 时批腿赢**（`_prio` 小的先留）。这不是花哨的去重，而是明确回答
 * "谁是事实来源"。反过来（实时腿赢）会让补过的历史被半截实时数据覆盖。
 *
 * 两腿的富化列（user_city / restaurant_cuisine 等 5 列）来源不同：实时腿由 Flink
 * 现查 HBase 盖上去，批腿在本作业里 join 维表补 —— 同一个字段两条生产路径，
 * 所以 dwd_event 额外记一列 `event_source`，出问题时能一眼看出是采集错了还是
 * join 错了。
 *
 * ---------------------------------------------------------------------------
 * 时间口径：全程 UTC
 * ---------------------------------------------------------------------------
 * 数据集所有时间戳都是 UTC；SparkSession 固定 `spark.sql.session.timeZone=UTC`。
 * 分区列 dt 一律是 UTC 日期，`--dt-from/--dt-to` 也按 UTC 解释。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.DwdBuildJob db-course-spark.jar \
 *     --dt-from 2026-11-01 --dt-to 2026-11-30
 *   只建几张表： … --tables event,order,funnel
 *   维表已在库、不想重刷： … --skip-dims
 */
object DwdBuildJob {

  /** 会建的对象，顺序 = 依赖顺序（维表在前，事件表 join 它们）。 */
  private val DIM_TABLES = Seq("user", "restaurant", "menu_item")
  private val ALL_TABLES = DIM_TABLES ++ Seq("event", "order", "order_item", "review", "ad_event", "funnel")

  def main(args: Array[String]): Unit = {
    val a = SparkSupport.parseArgs(args)
    val odsDb   = a.getOrElse("--ods-db", "ods")
    val dwdDb   = a.getOrElse("--dwd-db", "dwd")
    val dtTo    = SparkSupport.parseDt(SparkSupport.required(a, "--dt-to"))
    val dtFrom  = a.get("--dt-from").filter(_.trim.nonEmpty).map(SparkSupport.parseDt).getOrElse(dtTo)
    val skipDims  = SparkSupport.flag(a, "--skip-dims")
    val mysqlUrl  = a.getOrElse("--mysql-url", "")
    val mysqlUser = a.getOrElse("--mysql-user", "root")
    val mysqlPass = a.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    require(!dtFrom.isAfter(dtTo), s"--dt-from $dtFrom 晚于 --dt-to $dtTo")

    val want: Seq[String] = a.get("--tables") match {
      case Some(csv) =>
        val w = csv.split(",").map(_.trim).filter(_.nonEmpty).toSeq
        val unknown = w.filterNot(ALL_TABLES.contains)
        require(unknown.isEmpty, s"未知表名 ${unknown.mkString(",")}；可选 ${ALL_TABLES.mkString(",")}")
        if (skipDims) w.filterNot(DIM_TABLES.contains) else w
      case None =>
        if (skipDims) ALL_TABLES.filterNot(DIM_TABLES.contains) else ALL_TABLES
    }

    val spark = SparkSupport.session("DwdBuildJob")
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $dwdDb")

      // 实时腿的分区是**外表**的分区：Flink 把新目录写到对象存储之后，metastore 并不知道
      // 多了一个 dt=。不 repair 的话 `WHERE dt='...'` 会安静地读到 0 行 —— "实时腿明明
      // 在跑、DWD 里就是没有"这种问题最难查，因为两边单独看都正常。
      // 构建前刷一次（365 个分区的上限，纯 metastore 操作）。
      if (want.contains("event") && spark.catalog.tableExists(s"$odsDb.track_stream")) {
        println(s"[DwdBuildJob] MSCK REPAIR TABLE $odsDb.track_stream（发现实时腿新落的分区）")
        spark.sql(s"MSCK REPAIR TABLE $odsDb.track_stream")
      }

      val ctx = Ctx(spark, odsDb, dwdDb, dtFrom.toString, dtTo.toString)

      if (want.contains("user"))       buildUser(ctx, mysqlUrl, mysqlUser, mysqlPass)
      if (want.contains("restaurant")) buildRestaurant(ctx, mysqlUrl, mysqlUser, mysqlPass)
      if (want.contains("menu_item"))  buildMenuItem(ctx, mysqlUrl, mysqlUser, mysqlPass)
      if (want.contains("order"))      buildOrder(ctx)
      if (want.contains("order_item")) buildOrderItem(ctx)
      if (want.contains("review"))     buildReview(ctx)
      if (want.contains("ad_event"))   buildAdEvent(ctx)
      if (want.contains("event"))      buildEvent(ctx)
      if (want.contains("funnel"))     buildFunnel(ctx)

      SparkSupport.recordStats(mysqlUrl, mysqlUser, mysqlPass,
        jobName = "DwdBuildJob", dt = ctx.dtTo,
        inputRows = ctx.inputRows, outputRows = ctx.outputRows,
        targetStore = "hive", durationMs = System.currentTimeMillis() - jobStartMs,
        summary = JobRunStatsWriter.summaryJson(
          "window" -> s"${ctx.dtFrom}..${ctx.dtTo}",
          "tables" -> want.mkString(","),
          "notes"  -> ctx.notes.mkString(" | ")))
    } finally {
      spark.stop()
    }
  }

  // ---------------------------------------------------------------------------
  private case class Ctx(spark: SparkSession, odsDb: String, dwdDb: String,
                         dtFrom: String, dtTo: String) {
    var inputRows: Long = 0L
    var outputRows: Long = 0L
    val notes = scala.collection.mutable.ArrayBuffer.empty[String]
    def t(name: String): String = s"$dwdDb.$name"
    def o(name: String): String = s"$odsDb.$name"
    /** 分区裁剪谓词，带表别名：`e.dt BETWEEN DATE'..' AND DATE'..'`。 */
    def dtRange(alias: String): String = {
      val p = if (alias.isEmpty) "dt" else s"$alias.dt"
      s"$p BETWEEN DATE'$dtFrom' AND DATE'$dtTo'"
    }
    /** 按日期列裁剪（非分区但带日期列的表，如 ods.orders 的 create_time）。 */
    def dayRange(expr: String): String =
      s"to_date($expr) BETWEEN DATE'$dtFrom' AND DATE'$dtTo'"

    def requireTable(name: String, hint: String): Unit =
      if (!spark.catalog.tableExists(t(name)))
        throw new IllegalStateException(s"${t(name)} 不存在 —— $hint")
  }

  /** 全量快照表：建壳 → INSERT OVERWRITE → 数一遍。 */
  private def writeSnapshot(c: Ctx, table: String, ddl: String, cols: Seq[String],
                            selectSql: String): Unit = {
    SparkSupport.ensureTable(c.spark, ddl, c.t(table), cols)
    c.spark.sql(selectSql)
    val n = c.spark.table(c.t(table)).count()
    c.outputRows += n
    println(s"[DwdBuildJob]   ${c.t(table)} 快照 $n 行（列 ${cols.length}）")
  }

  // ===========================================================================
  // 维表
  // ===========================================================================
  private val USER_COLS = Seq(
    "user_id", "nickname", "gender", "birth_year", "age_band",
    "city", "province", "district",
    "register_time", "register_dt", "register_channel",
    "device_type", "os_type", "price_level", "cuisine_pref_top",
    "activity_tier", "is_anonymous", "last_active_time")

  private def buildUser(c: Ctx, url: String, user: String, pass: String): Unit = {
    val src = c.spark.table(c.o("users")).count()
    c.inputRows += src
    println(s"[DwdBuildJob] === dwd_user（源 ${c.o("users")} $src 行）===")

    // age_band 的参考年固定在数据集结束年（2026），不是"当前年"：这批衍生列要能重放，
    // 用 now() 会让同一天跑两次得到不同分桶，历史报表就解释不清了。
    writeSnapshot(c, "dwd_user", ddlUser(c.dwdDb), USER_COLS, s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_user")}
      SELECT
        user_id, nickname, gender, birth_year,
        CASE
          WHEN birth_year IS NULL THEN '未知'
          WHEN 2026 - birth_year < 18 THEN '<18'
          WHEN 2026 - birth_year <= 24 THEN '18-24'
          WHEN 2026 - birth_year <= 34 THEN '25-34'
          WHEN 2026 - birth_year <= 44 THEN '35-44'
          WHEN 2026 - birth_year <= 54 THEN '45-54'
          ELSE '55+'
        END AS age_band,
        city, province, district,
        register_time, to_date(register_time) AS register_dt,
        register_channel, device_type, os_type,
        price_level, cuisine_pref_top, activity_tier,
        -- 数据集里的 is_anonymous 是"游客账号"（没绑手机）；事件里的匿名是
        -- user_id 为空。两个都叫 anonymous，含义不同，别混着用。
        COALESCE(is_anonymous, false) AS is_anonymous,
        last_active_time
      FROM ${c.o("users")}
    """)
    syncDim(c, url, user, pass, "dim_user", USER_MYSQL_COLS, "dwd_user")
  }

  private val RESTAURANT_COLS = Seq(
    "restaurant_id", "restaurant_name", "brand_name", "is_chain", "cuisine", "price_level",
    "price_band", "city", "province", "district", "address", "avg_rating", "rating_count",
    "monthly_sales", "delivery_fee", "min_order_amount", "avg_delivery_minutes",
    "open_date", "business_hours", "meal_tags", "scene_tags", "status")

  private def buildRestaurant(c: Ctx, url: String, user: String, pass: String): Unit = {
    val src = c.spark.table(c.o("restaurants")).count()
    c.inputRows += src
    println(s"[DwdBuildJob] === dwd_restaurant（源 ${c.o("restaurants")} $src 行）===")

    writeSnapshot(c, "dwd_restaurant", ddlRestaurant(c.dwdDb), RESTAURANT_COLS, s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_restaurant")}
      SELECT
        restaurant_id, restaurant_name, brand_name,
        COALESCE(is_chain, false) AS is_chain,
        cuisine, price_level,
        CASE price_level
          WHEN 1 THEN '人均30以下' WHEN 2 THEN '30-60' WHEN 3 THEN '60-100'
          WHEN 4 THEN '100-200'   WHEN 5 THEN '200以上' ELSE '未知'
        END AS price_band,
        city, province, district, address,
        avg_rating, rating_count, monthly_sales,
        delivery_fee, min_order_amount, avg_delivery_minutes,
        open_date, business_hours, meal_tags, scene_tags, status
      FROM ${c.o("restaurants")}
    """)
    syncDim(c, url, user, pass, "dim_restaurant", RESTAURANT_MYSQL_COLS, "dwd_restaurant")
  }

  private val MENU_ITEM_COLS = Seq(
    "item_id", "restaurant_id", "cuisine", "category", "item_name", "description",
    "price", "original_price", "taste_tags", "meal_time_tag", "scene_tag",
    "is_signature", "is_available", "sales_count", "discount_rate", "sort_order")

  private def buildMenuItem(c: Ctx, url: String, user: String, pass: String): Unit = {
    val src = c.spark.table(c.o("menu_items")).count()
    c.inputRows += src
    println(s"[DwdBuildJob] === dwd_menu_item（源 ${c.o("menu_items")} $src 行）===")

    writeSnapshot(c, "dwd_menu_item", ddlMenuItem(c.dwdDb), MENU_ITEM_COLS, s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_menu_item")}
      SELECT
        item_id, restaurant_id, cuisine, category, item_name, description,
        price, original_price, taste_tags, meal_time_tag, scene_tag,
        COALESCE(is_signature, false) AS is_signature,
        COALESCE(is_available, true)  AS is_available,
        sales_count,
        -- 折扣率：original_price 为空或 0 时给 0 而不是 NULL —— 前端要按它排序，
        -- NULL 会沉到最底下，看起来像"没有折扣的菜不存在"。
        CASE WHEN original_price IS NULL OR original_price = 0 THEN 0.0
             ELSE CAST((original_price - price) / original_price AS DOUBLE) END AS discount_rate,
        sort_order
      FROM ${c.o("menu_items")}
    """)
    syncDim(c, url, user, pass, "dim_menu_item", MENU_ITEM_MYSQL_COLS, "dwd_menu_item")
  }

  /**
   * 维表落 MySQL —— ADS 作业与分析前端要 join 维表，从 MySQL 拿比回 Hive 扫便宜。
   *
   * 用 TRUNCATE + append，**不用** `df.write.mode("overwrite")`：JDBC 的 overwrite 是
   * DROP TABLE + CREATE TABLE，会把 `files/schema/analytics.sql` 里那份带索引、带
   * 注释的 DDL 换成 Spark 按 DataFrame 推出来的版本（无索引、类型可能更宽）。
   * 表面上"跑通了"，实际索引没了，下一个查询慢十倍，而且没人会想到是同步作业干的。
   */
  // MySQL 里的 `dim_*` 是**服务层子集**，列比 Hive 的 dwd 表少（`nickname`、`address`、
  // `business_hours`、`description`、`discount_rate` 只在 Hive 侧有）。所以必须另给一份
  // 列清单，**不能复用上面的 `*_COLS`**：`MySQLSync.append` 按列名插入，多出一列就是
  // 运行期报错，而报错会被 catch 成一条 note —— 表面"跑完了"，实际 MySQL 维表是空的。
  //
  // 这三份清单必须与 `files/schema/analytics.sql` 里对应表的列**逐列一致**，改 DDL 时一起改。
  private val USER_MYSQL_COLS = Seq(
    "user_id", "register_time", "register_dt", "register_channel", "gender", "birth_year",
    "age_band", "city", "province", "district", "device_type", "os_type", "price_level",
    "cuisine_pref_top", "activity_tier", "is_anonymous", "last_active_time")

  private val RESTAURANT_MYSQL_COLS = Seq(
    "restaurant_id", "restaurant_name", "brand_name", "is_chain", "cuisine", "price_level",
    "price_band", "city", "province", "district", "avg_rating", "rating_count", "monthly_sales",
    "delivery_fee", "min_order_amount", "open_date", "meal_tags", "scene_tags", "status")

  private val MENU_ITEM_MYSQL_COLS = Seq(
    "item_id", "restaurant_id", "cuisine", "category", "item_name", "price", "original_price",
    "is_signature", "is_available", "sales_count", "taste_tags", "meal_time_tag", "scene_tag",
    "sort_order")

  private def syncDim(c: Ctx, url: String, user: String, pass: String,
                      mysqlTable: String, cols: Seq[String], hiveTable: String): Unit = {
    if (url.isEmpty) {
      println(s"[DwdBuildJob]   （未给 --mysql-url，跳过 $mysqlTable 同步）")
      return
    }
    try {
      MySQLSync.truncate(url, user, pass, mysqlTable)
      MySQLSync.append(c.spark.table(c.t(hiveTable)).select(cols.map(col): _*), url, user, pass, mysqlTable)
      println(s"[DwdBuildJob]   → MySQL $mysqlTable 同步完成")
    } catch {
      // MySQL 侧挂了不该让权威副本（Hive）的构建失败。
      case NonFatal(e) =>
        val msg = s"同步 $mysqlTable 失败（忽略，Hive 侧已就绪）: ${e.getMessage}"
        println(s"[DwdBuildJob]   $msg")
        c.notes += msg
    }
  }

  // ===========================================================================
  // 事件（两腿合一）
  // ===========================================================================
  private val EVENT_COLS = Seq(
    "event_id", "event_name", "event_time", "user_id", "device_id", "session_id",
    "page_name", "page_url", "element_id", "restaurant_id", "item_id", "duration_ms",
    "referrer", "utm_source", "utm_medium", "utm_campaign",
    "city", "province", "district", "device_type", "os_type", "app_version", "properties",
    "is_anonymous", "user_city", "user_gender", "user_price_level", "register_channel",
    "restaurant_cuisine", "event_source")

  private def buildEvent(c: Ctx): Unit = {
    val s = c.spark
    c.requireTable("dwd_user", "先跑 --tables user（或去掉 --skip-dims）")
    c.requireTable("dwd_restaurant", "先跑 --tables restaurant")
    // 设备 → 用户的映射表由 id-map stage 产出。没有它就"少补一批身份"，
    // 而且是**静默**的：匿名比例看起来只是没下降。所以这里宁可停。
    c.requireTable("dwd_id_map", "先跑 id-map stage（run-stage.sh id-map），它同时写 dwd.dwd_id_map 和 HBase dim:id_map")
    // 派生 order 事件读 dwd_order（见下面 __ev_derived）—— 所以 order 必须先建。
    // main 里的 dispatch 顺序已经保证了这一点（order 在 event 之前）。
    c.requireTable("dwd_order", "先跑 --tables order（派生 order 事件要读 dwd_order）")
    println(s"[DwdBuildJob] === dwd_event（${c.dtFrom} .. ${c.dtTo}）===")

    // ---- 批腿：权威副本，_prio=0。身份先归一，富化列在本作业 join 维表补 ----
    //
    // 身份归一：数据集里约 15% 的会话没有 user_id，但 device_id 一定有。
    // dwd_id_map 给出"这台设备是谁"（窗口内最近一次带 user_id 的会话，
    // 见 IdMapBuildJob），这里用 COALESCE 补回。
    //
    // **is_anonymous 仍按原始 e.user_id 计算**：这样"这条身份是补回来的"
    // 和"这条本来就是匿名会话"两件事都能在数据里看见 ——
    // 判断式是 `is_anonymous = true AND user_id <> ''`。
    //
    // user_* 富化列必须用**补回后的** user_id 去 join dim:user，否则补回来的行没有属性。
    s.sql(s"""
      SELECT
        e.event_id, e.event_name, e.event_time,
        COALESCE(NULLIF(e.user_id, ''), m.user_id) AS user_id,
        e.device_id, e.session_id,
        e.page_name, e.page_url, e.element_id, e.restaurant_id, e.item_id, e.duration_ms,
        e.referrer, e.utm_source, e.utm_medium, e.utm_campaign,
        e.city, e.province, e.district, e.device_type, e.os_type, e.app_version, e.properties,
        (e.user_id IS NULL OR e.user_id = '')  AS is_anonymous,
        u.city                                 AS user_city,
        u.gender                               AS user_gender,
        u.price_level                          AS user_price_level,
        u.register_channel                     AS register_channel,
        r.cuisine                              AS restaurant_cuisine,
        'batch'                                AS event_source,
        0                                      AS _prio,
        e.dt                                   AS dt
      FROM ${c.o("events")} e
      LEFT JOIN ${c.t("dwd_id_map")}     m ON e.device_id     = m.device_id
      LEFT JOIN ${c.t("dwd_user")}       u ON COALESCE(NULLIF(e.user_id, ''), m.user_id) = u.user_id
      LEFT JOIN ${c.t("dwd_restaurant")} r ON e.restaurant_id = r.restaurant_id
      WHERE ${c.dtRange("e")}
    """).createOrReplaceTempView("__ev_leg_0")

    // ---- 实时腿：列已经与批腿对齐（hive-ddl.sql 专门保证），富化列由 Flink 现查
    // HBase 盖好了 —— 这里只做类型对齐（event_time 在 Parquet 里是文本）。_prio=1。
    val legs = scala.collection.mutable.ArrayBuffer("__ev_leg_0")
    if (s.catalog.tableExists(c.o("track_stream"))) {
      // 身份归一在实时腿里已经由 Flink 做了：Flink 按 device_id 查 HBase dim:id_map，
      // 把结果盖在 user_id_mapped 上。这里 coalesce 得到有效身份，同样不改写 user_id、
      // 同样按原始 user_id 算 is_anonymous —— 与批腿口径逐字一致。
      //
      // order 事件在这一腿**丢掉**：orders 不是数据集的事件，实时腿里的 order 事件
      // 只是为了让 Kafka/Flink 的实时看板看见下单；DWD 的权威副本由本作业从 dwd_order
      // 派生（event_id 相同，都是 order:<order_id>）。两处都收会在 event_id 上撞车，
      // 而再为它跑一遍全量去重不值得 —— 丢掉实时腿这一条是"批腿优先"的直接推论。
      s.sql(s"""
        SELECT
          t.event_id, t.event_name,
          CAST(t.event_time AS TIMESTAMP)                              AS event_time,
          COALESCE(NULLIF(t.user_id, ''), t.user_id_mapped)            AS user_id,
          t.device_id, t.session_id,
          t.page_name, t.page_url, t.element_id, t.restaurant_id, t.item_id, t.duration_ms,
          t.referrer, t.utm_source, t.utm_medium, t.utm_campaign,
          t.city, t.province, t.district, t.device_type, t.os_type, t.app_version, t.properties,
          (t.user_id IS NULL OR t.user_id = '')                         AS is_anonymous,
          t.user_city, t.user_gender, t.user_price_level, t.register_channel,
          t.restaurant_cuisine,
          'realtime'                                                   AS event_source,
          1                                                            AS _prio,
          t.dt                                                         AS dt
        FROM ${c.o("track_stream")} t
        WHERE ${c.dtRange("t")}
          AND t.event_name <> 'order'
      """).createOrReplaceTempView("__ev_leg_1")
      legs += "__ev_leg_1"
    } else {
      println(s"[DwdBuildJob]   注意：${c.o("track_stream")} 不存在，本次只合并批腿")
      c.notes += "track_stream 表不存在，仅批腿"
    }

    // 去重：按 (event_id, device_id) 留 _prio 最小的一条；同一来源内再按 event_time 取最早，
    // 再用 session_id / user_id 定序 —— 排序键必须是**全序**，有它才谈得上幂等。这个视图是 lazy
    // 的，被 login 派生和 INSERT OVERWRITE 各读一次；只按 (_prio, event_time) 排的话，平局由
    // shuffle 决定，两次读会各自选出不同的赢家（实测 11-25 有 6 条事件就这样被劈成两半：赢的那次
    // 拿走了事件行，输的那次没看到会话证据 —— 于是 uv(login) 比 DAU 少 2 人，且同一天重跑两次
    // dt 分区会"抖动"，前后不能比）。
    //
    // 分区键里带 device_id：数据集的 event_id **不唯一**（约 0.3% 的事件重复上报），其中一小撮
    // （实测 362 起/天）是两台设备共用了同一个 event_id —— user_id / device_id 都不同，event_time
    // 还相同。只按 event_id 去重会把其中一个人的事件判给另一个人（那个人当天的事件整段消失）；
    // 带上 device_id 各留各的。而同一份事件的**两腿重复** device_id 必然相同（批腿读 CSV、实时腿
    // 原样透传），照样收敛到 _prio 更小的批腿。不用 user_id 当键，是因为它两腿各自 coalesce 出来
    // （批腿查 Hive id_map、实时腿查 HBase id_map），映射快照不一致时会漏收敛、把一条事件算两次。
    val unionAll = legs.map(l => s"SELECT * FROM $l").mkString(" UNION ALL ")
    s.sql(s"""
      SELECT ${EVENT_COLS.map(x => s"`$x`").mkString(", ")}, dt FROM (
        SELECT b.*, row_number() OVER (
          PARTITION BY event_id, device_id
          ORDER BY _prio, event_time, session_id NULLS LAST, user_id
        ) AS rn
        FROM ($unionAll) b
      ) x
      WHERE rn = 1
        AND event_id IS NOT NULL AND event_id <> ''
        AND event_name IS NOT NULL AND trim(event_name) <> ''
    """).createOrReplaceTempView("__ev_dedup")

    // 事件时间与分区日期的一致性检查：不一致说明回放器或 bucket assigner 的时区口径
    // 漂了 —— 这是"所有下游指标整体偏 8 小时"那一类错误的唯一入口，值得每次报一声。
    val mismatch = s.sql(s"SELECT COUNT(*) FROM __ev_dedup WHERE to_date(event_time) <> dt")
      .collect()(0).getLong(0)
    if (mismatch > 0) {
      val msg = s"$mismatch 条事件的 to_date(event_time) 与分区 dt 不一致（时区口径漂了？）"
      println(s"[DwdBuildJob]   !!! $msg")
      c.notes += msg
    }

    // ---- 派生事件：login 与 order ----
    //
    // 为什么放在 DWD 而不是更上游/更下游：
    //   - login 是**跨两腿**的：它由"当天有没有会话"定义，而会话证据分散在批腿和实时腿里，
    //     只有两腿都合到一起（__ev_dedup）之后才算得对；
    //   - order 的数据源是 dwd_order（不是事件表），DWD 是它和事件第一次见面的地方；
    //   - event_id 是确定性的（login:<user>:<dt> / order:<order_id>），时间也取自事实，
    //     所以 INSERT OVERWRITE 按 dt 重跑是幂等的，同一份输入永远得到同一份派生。
    //   - 反过来，如果在 ADS 层派生，每个用到"登录"的口径都要各自实现一遍，
    //     迟早出现两套"登录"定义 —— 这正是这次改造要消灭的东西。
    //
    // login 的口径 = 用户当天**有会话**（session_id 非空），与改造前 dwd_funnel_step
    // 第 2 步、ads_overview_daily.dau 的定义逐字相同 ⇒ uv(login) ≡ DAU，这是可断言的。
    s.sql(s"""
      SELECT user_id, dt, event_time, device_id, session_id FROM (
        SELECT user_id, dt, event_time, device_id, session_id,
               row_number() OVER (PARTITION BY user_id, dt
                                  ORDER BY event_time, device_id, session_id) AS rn
        FROM __ev_dedup
        WHERE user_id IS NOT NULL AND user_id <> ''
          AND session_id IS NOT NULL AND session_id <> ''
      ) t
      WHERE rn = 1
    """).createOrReplaceTempView("__login_agg")

    s.sql(s"""
      SELECT
        concat('login:', l.user_id, ':', date_format(l.dt, 'yyyy-MM-dd')) AS event_id,
        'login'                       AS event_name,
        l.event_time                  AS event_time,
        l.user_id                     AS user_id,
        l.device_id                   AS device_id,
        l.session_id                  AS session_id,
        CAST(NULL AS STRING) AS page_name, CAST(NULL AS STRING) AS page_url,
        CAST(NULL AS STRING) AS element_id,
        CAST(NULL AS STRING) AS restaurant_id, CAST(NULL AS STRING) AS item_id,
        CAST(NULL AS INT)    AS duration_ms,
        CAST(NULL AS STRING) AS referrer,
        CAST(NULL AS STRING) AS utm_source, CAST(NULL AS STRING) AS utm_medium,
        CAST(NULL AS STRING) AS utm_campaign,
        CAST(NULL AS STRING) AS city, CAST(NULL AS STRING) AS province,
        CAST(NULL AS STRING) AS district,
        CAST(NULL AS STRING) AS device_type, CAST(NULL AS STRING) AS os_type,
        CAST(NULL AS STRING) AS app_version, CAST(NULL AS STRING) AS properties,
        false                         AS is_anonymous,
        u.city                        AS user_city,
        u.gender                      AS user_gender,
        u.price_level                 AS user_price_level,
        u.register_channel            AS register_channel,
        CAST(NULL AS STRING)          AS restaurant_cuisine,
        'derived'                     AS event_source,
        l.dt                          AS dt
      FROM __login_agg l
      LEFT JOIN ${c.t("dwd_user")} u ON l.user_id = u.user_id
      UNION ALL
      SELECT
        concat('order:', o.order_id)  AS event_id,
        'order'                       AS event_name,
        o.create_time                 AS event_time,
        o.user_id                     AS user_id,
        o.device_id                   AS device_id,
        CAST(NULL AS STRING)          AS session_id,
        CAST(NULL AS STRING) AS page_name, CAST(NULL AS STRING) AS page_url,
        CAST(NULL AS STRING) AS element_id,
        CAST(NULL AS STRING) AS restaurant_id, CAST(NULL AS STRING) AS item_id,
        CAST(NULL AS INT)    AS duration_ms,
        CAST(NULL AS STRING) AS referrer,
        CAST(NULL AS STRING) AS utm_source, CAST(NULL AS STRING) AS utm_medium,
        CAST(NULL AS STRING) AS utm_campaign,
        o.city, CAST(NULL AS STRING) AS province, o.district,
        CAST(NULL AS STRING) AS device_type, CAST(NULL AS STRING) AS os_type,
        CAST(NULL AS STRING) AS app_version,
        -- 与回放器派生的 order 事件保持同形状（键名一致）：订单的金额一律以
        -- DECIMAL 原值写进 JSON，不在这里做性能/展示用的加工。
        to_json(named_struct(
          'order_id', o.order_id, 'status', o.status, 'item_count', o.item_count,
          'total_amount', o.total_amount, 'actual_amount', o.actual_amount,
          'payment_method', o.payment_method))  AS properties,
        (o.user_id IS NULL OR o.user_id = '')   AS is_anonymous,
        u.city                        AS user_city,
        u.gender                      AS user_gender,
        u.price_level                 AS user_price_level,
        u.register_channel            AS register_channel,
        r.cuisine                     AS restaurant_cuisine,
        'derived'                     AS event_source,
        o.dt                          AS dt
      FROM ${c.t("dwd_order")} o
      LEFT JOIN ${c.t("dwd_user")}       u ON o.user_id       = u.user_id
      LEFT JOIN ${c.t("dwd_restaurant")} r ON o.restaurant_id = r.restaurant_id
      WHERE ${c.dtRange("o")}
    """).createOrReplaceTempView("__ev_derived")

    // INSERT OVERWRITE 之前必须先有表壳
    SparkSupport.ensureTable(s, ddlEvent(c.dwdDb), c.t("dwd_event"), EVENT_COLS :+ "dt")
    // __ev_dedup ∪ __ev_derived：两者 event_id 空间不相交（派生事件都带 login:/order: 前缀，
    // 实时腿的 order 事件已在上面丢掉），所以这里**不需要**再做一次全量去重。
    // 写之前先按 dt 重分区（原因见 SparkSupport.insertOverwritePartitioned）：
    // 不重分区时，每个 task 会为它碰到的每个 dt 各开一个文件 —— 200 个 task × 30 天
    // 就是几千个小文件，下游每张表读它都要为调度付一次代价。
    s.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_event")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
        SELECT ${EVENT_COLS.map(x => s"`$x`").mkString(", ")}, dt FROM __ev_dedup
        UNION ALL
        SELECT ${EVENT_COLS.map(x => s"`$x`").mkString(", ")}, dt FROM __ev_derived
      ) __ev_all
    """)

    val batchN = s.sql(s"SELECT COUNT(*) FROM ${c.o("events")} WHERE ${c.dtRange("")}").collect()(0).getLong(0)
    c.inputRows += batchN
    val n = s.sql(s"SELECT COUNT(*) FROM ${c.t("dwd_event")} WHERE ${c.dtRange("")}").collect()(0).getLong(0)
    c.outputRows += n
    println(s"[DwdBuildJob]   批腿 $batchN 行 → dwd_event $n 行（去重 + 合并实时腿后）")
    println(s"[DwdBuildJob]   " + s.sql(s"""
      SELECT event_source, COUNT(*) AS cnt FROM ${c.t("dwd_event")} WHERE ${c.dtRange("")}
      GROUP BY event_source ORDER BY cnt DESC
    """).collect().map(r => s"${r.getString(0)}=${r.getLong(1)}").mkString("  "))
  }

  // ===========================================================================
  // 订单 / 订单行 / 评价 / 广告事件
  // ===========================================================================
  private val ORDER_COLS = Seq(
    "order_id", "user_id", "device_id", "restaurant_id", "city", "district", "status",
    "item_count", "total_amount", "discount_amount", "delivery_fee", "actual_amount",
    "payment_method", "coupon_code", "create_time", "pay_time", "complete_time",
    "cancel_time", "cancel_reason", "refund_time",
    "is_paid", "is_cancelled", "is_refunded", "pay_latency_sec", "dt")

  private def buildOrder(c: Ctx): Unit = {
    c.requireTable("dwd_id_map", "先跑 id-map stage（run-stage.sh id-map），订单的 user_id 也要按设备补回")
    println(s"[DwdBuildJob] === dwd_order ===")
    SparkSupport.ensureTable(c.spark, ddlOrder(c.dwdDb), c.t("dwd_order"), ORDER_COLS)
    c.spark.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_order")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
      SELECT
        -- order_id 是表的第一列，按位置写入，少写它整条 INSERT 就是 24 列对 25 列，
        -- Spark 会在**分析期**直接拒掉：INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS。
        o.order_id,
        -- 订单里也存在 user_id 为空的行（设备下单、账号未绑定）。规则与事件完全相同：
        -- 按 device_id 从 dwd_id_map 补回，补不回来保持 NULL。
        -- 补回之后，漏斗的第 4/5 步才能覆盖这部分下单。
        -- 要审计"原始 user_id 是否为空"，看 ods.orders —— DWD 存的是有效身份。
        COALESCE(NULLIF(o.user_id, ''), m.user_id)   AS user_id,
        o.device_id, o.restaurant_id, o.city, o.district, o.status,
        o.item_count, o.total_amount, o.discount_amount, o.delivery_fee, o.actual_amount,
        o.payment_method, o.coupon_code, o.create_time, o.pay_time, o.complete_time,
        o.cancel_time, o.cancel_reason, o.refund_time,
        -- 支付口径：以 pay_time 非空为准，**不认 status 字符串**。数据集里 status 有
        -- pending/paid/cooking/delivering/completed/cancelled/refunded 七种，而
        -- "付过款没有"和"这单现在走到哪一步了"是两件事：已完成、配送中、乃至已退款的
        -- 单，pay_time 都非空。用 status='paid' 当支付口径会漏掉绝大多数已完成订单 ——
        -- 最典型的"看着也像对"的口径错误。
        (o.pay_time IS NOT NULL)                     AS is_paid,
        (o.cancel_time IS NOT NULL)                  AS is_cancelled,
        (o.refund_time IS NOT NULL)                  AS is_refunded,
        -- 支付时延：下单到付款的秒数，用来回答"犹豫多久才付"。
        CASE WHEN o.pay_time IS NULL THEN NULL
             ELSE CAST(unix_timestamp(o.pay_time) - unix_timestamp(o.create_time) AS INT) END
                                                     AS pay_latency_sec,
        to_date(o.create_time)                       AS dt
      FROM ${c.o("orders")} o
      LEFT JOIN ${c.t("dwd_id_map")} m ON o.device_id = m.device_id
      WHERE ${c.dayRange("o.create_time")}
      ) __dt_write
    """)
    val src = c.spark.sql(s"SELECT COUNT(*) FROM ${c.o("orders")} o WHERE ${c.dayRange("o.create_time")}").collect()(0).getLong(0)
    c.inputRows += src
    report(c, "dwd_order", src)
  }

  private val ORDER_ITEM_COLS = Seq(
    "order_item_id", "order_id", "item_id", "item_name", "spec_name",
    "quantity", "unit_price", "subtotal", "user_id", "restaurant_id", "order_time", "dt")

  private def buildOrderItem(c: Ctx): Unit = {
    c.requireTable("dwd_order", "先跑 --tables order")
    println(s"[DwdBuildJob] === dwd_order_item ===")
    SparkSupport.ensureTable(c.spark, ddlOrderItem(c.dwdDb), c.t("dwd_order_item"), ORDER_ITEM_COLS)
    // order_items 自己没有时间列 —— dt 只能从父订单借。这也是它必须和 orders
    // 同一次构建的原因：单独跑它就得扫全量 1.48 亿行订单行做 join。
    c.spark.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_order_item")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
      SELECT
        i.order_item_id, i.order_id, i.item_id, i.item_name, i.spec_name,
        i.quantity, i.unit_price, i.subtotal,
        o.user_id, o.restaurant_id, o.create_time AS order_time, o.dt
      FROM ${c.o("order_items")} i
      JOIN ${c.t("dwd_order")} o ON i.order_id = o.order_id
      WHERE ${c.dtRange("o")}
      ) __dt_write
    """)
    report(c, "dwd_order_item", -1L)
  }

  private val REVIEW_COLS = Seq(
    "review_id", "order_id", "user_id", "restaurant_id", "rating", "review_text",
    "review_time", "reply_text", "reply_time", "is_anonymous", "image_count",
    "useful_count", "tags", "has_reply", "dt")

  private def buildReview(c: Ctx): Unit = {
    println(s"[DwdBuildJob] === dwd_review ===")
    SparkSupport.ensureTable(c.spark, ddlReview(c.dwdDb), c.t("dwd_review"), REVIEW_COLS)
    c.spark.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_review")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
      SELECT
        review_id, order_id, user_id, restaurant_id, rating, review_text,
        review_time, reply_text, reply_time,
        COALESCE(is_anonymous, false)   AS is_anonymous,
        image_count, useful_count, tags,
        (reply_time IS NOT NULL)        AS has_reply,
        to_date(review_time)            AS dt
      FROM ${c.o("reviews")}
      WHERE ${c.dayRange("review_time")}
      ) __dt_write
    """)
    val src = c.spark.sql(s"SELECT COUNT(*) FROM ${c.o("reviews")} WHERE ${c.dayRange("review_time")}").collect()(0).getLong(0)
    c.inputRows += src
    report(c, "dwd_review", src)
  }

  private val AD_EVENT_COLS = Seq(
    "event_id", "impression_id", "ad_id", "campaign_id", "advertiser_id",
    "user_id", "device_id", "session_id", "placement", "city", "district", "device_type",
    "event_time", "is_click", "click_x", "click_y", "viewport_width", "viewport_height",
    "cost", "is_anonymous", "dt")

  private def buildAdEvent(c: Ctx): Unit = {
    println(s"[DwdBuildJob] === dwd_ad_event（曝光 ∪ 点击）===")
    SparkSupport.ensureTable(c.spark, ddlAdEvent(c.dwdDb), c.t("dwd_ad_event"), AD_EVENT_COLS)
    // 曝光 11.6 亿 vs 点击 3,192 万，差三个数量级。合成一张带 is_click 的表之后，
    // CTR 就是 sum(is_click)/count(*) —— 分两张表算 CTR 每次要写两个 job，而且
    // 很容易把分母写错（拿点击数当分母是这份数据上最常见的错误）。
    c.spark.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_ad_event")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
      SELECT
        impression_id, impression_id, ad_id, campaign_id, advertiser_id,
        user_id, device_id, session_id, placement, city, district, device_type,
        impression_time, false AS is_click,
        CAST(NULL AS INT) AS click_x, CAST(NULL AS INT) AS click_y,
        CAST(NULL AS INT) AS viewport_width, CAST(NULL AS INT) AS viewport_height,
        CAST(NULL AS DECIMAL(10,2)) AS cost,
        (user_id IS NULL OR user_id = '') AS is_anonymous,
        to_date(impression_time) AS dt
      FROM ${c.o("ad_impressions")}
      WHERE ${c.dayRange("impression_time")}
      UNION ALL
      SELECT
        click_id, impression_id, ad_id, campaign_id, advertiser_id,
        user_id, device_id, session_id, placement, city, district, device_type,
        click_time, true AS is_click, click_x, click_y, viewport_width, viewport_height, cost,
        (user_id IS NULL OR user_id = '') AS is_anonymous,
        to_date(click_time) AS dt
      FROM ${c.o("ad_clicks")}
      WHERE ${c.dayRange("click_time")}
      ) __dt_write
    """)
    val src = c.spark.sql(s"""
      SELECT (SELECT COUNT(*) FROM ${c.o("ad_impressions")} WHERE ${c.dayRange("impression_time")})
           + (SELECT COUNT(*) FROM ${c.o("ad_clicks")}      WHERE ${c.dayRange("click_time")})""")
      .collect()(0).getLong(0)
    c.inputRows += src
    report(c, "dwd_ad_event", src)
  }

  private def report(c: Ctx, table: String, src: Long): Unit = {
    val n = c.spark.sql(s"SELECT COUNT(*) FROM ${c.t(table)} WHERE ${c.dtRange("")}").collect()(0).getLong(0)
    c.outputRows += n
    val srcTxt = if (src >= 0) s"源 $src 行 → " else ""
    println(s"[DwdBuildJob]   $srcTxt${c.t(table)} $n 行")
  }

  // ===========================================================================
  // 漏斗事实
  // ===========================================================================
  /**
   * 每用户每天"走到第几步、什么时候走到的"。
   *
   * 步骤与口径（数据集里**没有原生的 login 事件**，DWD 在上一步把它派生出来）：
   *   1 注册  users.register_time 落在当天
   *   2 登录  **event_name = 'login'** —— 由 buildEvent 从"当天有会话"派生，
   *           所以这里读的是真实事件，而不是一个散文定义；它与
   *           "当日活跃"（session_id 非空）的用户集合逐字等价，数字不变
   *   3 浏览  event_name = 'page_view'
   *   4 下单  orders.create_time 落在当天（user_id 已按 dwd_id_map 补回）
   *   5 支付  orders.pay_time 非空
   *
   * 存"最早完成时间"（first_ts）而不是布尔标记：窗口漏斗（7 日 / 30 日）靠它算，
   * 也才能回答"注册后多久下的第一单"。
   *
   * **单调性在这一层不保证**（第 5 步的用户不一定在第 4 步里）。链式取交集放在
   * ADS 层（见 AdsBuildJob）：DWD 只记事实，"漏斗"是分析口径，口径会变（要不要
   * 按顺序、窗口多长），事实不会。把口径焊死在明细层，下次换口径就得重跑明细。
   */
  private val FUNNEL_COLS = Seq("user_id", "step_no", "step_name", "first_ts", "dt")

  private def buildFunnel(c: Ctx): Unit = {
    c.requireTable("dwd_user", "先跑 --tables user")
    c.requireTable("dwd_event", "先跑 --tables event")
    c.requireTable("dwd_order", "先跑 --tables order")
    println(s"[DwdBuildJob] === dwd_funnel_step ===")
    val s = c.spark

    val steps = Seq(
      (1, "注册", s"SELECT user_id, register_time AS ts, to_date(register_time) AS dt " +
                   s"FROM ${c.t("dwd_user")} WHERE ${c.dayRange("register_time")}"),
      (2, "登录", s"SELECT user_id, event_time AS ts, dt FROM ${c.t("dwd_event")} " +
                   s"WHERE ${c.dtRange("")} AND event_name = 'login'"),
      (3, "浏览", s"SELECT user_id, event_time AS ts, dt FROM ${c.t("dwd_event")} " +
                   s"WHERE ${c.dtRange("")} AND event_name = 'page_view'"),
      (4, "下单", s"SELECT user_id, create_time AS ts, dt FROM ${c.t("dwd_order")} WHERE ${c.dtRange("")}"),
      (5, "支付", s"SELECT user_id, pay_time AS ts, dt FROM ${c.t("dwd_order")} " +
                   s"WHERE ${c.dtRange("")} AND pay_time IS NOT NULL"))

    val unioned = steps.map { case (no, name, sql) =>
      s"SELECT user_id, CAST($no AS TINYINT) AS step_no, '$name' AS step_name, " +
        s"MIN(ts) AS first_ts, dt FROM ($sql) z " +
        s"WHERE user_id IS NOT NULL AND user_id <> '' GROUP BY user_id, dt"
    }.mkString(" UNION ALL ")

    s.sql(unioned).createOrReplaceTempView("__funnel")
    SparkSupport.ensureTable(s, ddlFunnel(c.dwdDb), c.t("dwd_funnel_step"), FUNNEL_COLS)
    s.sql(s"""
      INSERT OVERWRITE TABLE ${c.t("dwd_funnel_step")} PARTITION (dt)
      SELECT /*+ REPARTITION(${SparkSupport.WRITE_PARTITIONS}, dt) */ * FROM (
        SELECT ${FUNNEL_COLS.map(x => s"`$x`").mkString(", ")} FROM __funnel
      ) __dt_write
    """)

    val n = s.sql(s"SELECT COUNT(*) FROM ${c.t("dwd_funnel_step")} WHERE ${c.dtRange("")}").collect()(0).getLong(0)
    c.outputRows += n
    println(s"[DwdBuildJob]   dwd_funnel_step $n 行；各步去重用户数：" +
      s.sql(s"""SELECT step_no, step_name, COUNT(DISTINCT user_id) AS users
                FROM ${c.t("dwd_funnel_step")} WHERE ${c.dtRange("")}
                GROUP BY step_no, step_name ORDER BY step_no""")
        .collect().map(r => s"${r.getByte(0)}${r.getString(1)}=${r.getLong(2)}").mkString("  "))
  }

  // ===========================================================================
  // 表壳
  // ===========================================================================
  // 列顺序 = 上面各 *_COLS 的顺序，两边必须一起改；SparkSupport.ensureTable 会拦住漂移。
  private def ddlUser(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_user (
      user_id STRING, nickname STRING, gender STRING, birth_year INT, age_band STRING,
      city STRING, province STRING, district STRING,
      register_time TIMESTAMP, register_dt DATE, register_channel STRING,
      device_type STRING, os_type STRING, price_level INT, cuisine_pref_top STRING,
      activity_tier STRING, is_anonymous BOOLEAN, last_active_time TIMESTAMP
    ) USING ORC"""

  private def ddlRestaurant(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_restaurant (
      restaurant_id STRING, restaurant_name STRING, brand_name STRING, is_chain BOOLEAN,
      cuisine STRING, price_level INT, price_band STRING,
      city STRING, province STRING, district STRING, address STRING,
      avg_rating DOUBLE, rating_count INT, monthly_sales INT,
      delivery_fee DECIMAL(10,2), min_order_amount DECIMAL(10,2), avg_delivery_minutes INT,
      open_date DATE, business_hours STRING, meal_tags STRING, scene_tags STRING, status STRING
    ) USING ORC"""

  private def ddlMenuItem(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_menu_item (
      item_id STRING, restaurant_id STRING, cuisine STRING, category STRING,
      item_name STRING, description STRING, price DECIMAL(10,2), original_price DECIMAL(10,2),
      taste_tags STRING, meal_time_tag STRING, scene_tag STRING,
      is_signature BOOLEAN, is_available BOOLEAN, sales_count INT,
      discount_rate DOUBLE, sort_order INT
    ) USING ORC"""

  private def ddlEvent(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_event (
      event_id STRING, event_name STRING, event_time TIMESTAMP,
      user_id STRING, device_id STRING, session_id STRING,
      page_name STRING, page_url STRING, element_id STRING,
      restaurant_id STRING, item_id STRING, duration_ms INT,
      referrer STRING, utm_source STRING, utm_medium STRING, utm_campaign STRING,
      city STRING, province STRING, district STRING, device_type STRING,
      os_type STRING, app_version STRING, properties STRING,
      is_anonymous BOOLEAN,
      user_city STRING, user_gender STRING, user_price_level INT,
      register_channel STRING, restaurant_cuisine STRING,
      event_source STRING
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlOrder(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_order (
      order_id STRING, user_id STRING, device_id STRING, restaurant_id STRING,
      city STRING, district STRING, status STRING, item_count INT,
      total_amount DECIMAL(10,2), discount_amount DECIMAL(10,2), delivery_fee DECIMAL(10,2),
      actual_amount DECIMAL(10,2), payment_method STRING, coupon_code STRING,
      create_time TIMESTAMP, pay_time TIMESTAMP, complete_time TIMESTAMP,
      cancel_time TIMESTAMP, cancel_reason STRING, refund_time TIMESTAMP,
      is_paid BOOLEAN, is_cancelled BOOLEAN, is_refunded BOOLEAN, pay_latency_sec INT
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlOrderItem(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_order_item (
      order_item_id STRING, order_id STRING, item_id STRING, item_name STRING,
      spec_name STRING, quantity INT, unit_price DECIMAL(10,2), subtotal DECIMAL(10,2),
      user_id STRING, restaurant_id STRING, order_time TIMESTAMP
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlReview(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_review (
      review_id STRING, order_id STRING, user_id STRING, restaurant_id STRING,
      rating INT, review_text STRING, review_time TIMESTAMP,
      reply_text STRING, reply_time TIMESTAMP, is_anonymous BOOLEAN,
      image_count INT, useful_count INT, tags STRING, has_reply BOOLEAN
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlAdEvent(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_ad_event (
      event_id STRING, impression_id STRING, ad_id STRING, campaign_id STRING,
      advertiser_id STRING, user_id STRING, device_id STRING, session_id STRING,
      placement STRING, city STRING, district STRING, device_type STRING,
      event_time TIMESTAMP, is_click BOOLEAN, click_x INT, click_y INT,
      viewport_width INT, viewport_height INT, cost DECIMAL(10,2), is_anonymous BOOLEAN
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlFunnel(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_funnel_step (
      user_id STRING, step_no TINYINT, step_name STRING, first_ts TIMESTAMP
    ) USING ORC PARTITIONED BY (dt DATE)"""
}
