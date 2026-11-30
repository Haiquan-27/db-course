package com.db.course.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

/**
 * DWS 汇总层：把 DWD 明细按"用户 × 天""餐厅 × 天"卷成日粒度宽表，再补两张
 * 用户级画像（全量 + 留存）。ADS 与看板不回到事件级明细也能答绝大多数问题。
 *
 * 输入（DwdBuildJob 已建好，本作业只读不写）
 *   dwd.dwd_event / dwd_order / dwd_order_item / dwd_review   按 dt 分区的事实
 *   dwd.dwd_user / dwd_restaurant                             维表快照
 * 输出
 *   dws.dws_user_daily        按 dt 分区，一 (user, day) 一行
 *   dws.dws_user_profile      全量快照，一 user 一行
 *   dws.dws_user_retention    全量快照，一 user 一行
 *   dws.dws_restaurant_daily  按 dt 分区，一 (restaurant, day) 一行
 *
 * ---------------------------------------------------------------------------
 * 口径
 * ---------------------------------------------------------------------------
 * 全程 UTC：数据集所有时间戳与 dt 分区都是 UTC，SparkSession 钉死
 * `spark.sql.session.timeZone=UTC`，`--dt-from/--dt-to` 亦按 UTC 解释。
 *
 * 支付一律以 `is_paid`（= pay_time 非空）为准，不认 status 字符串 —— 这是本数仓
 * 唯一允许的"付过款没有"的定义（见 DwdBuildJob.buildOrder 的注释）。
 *
 * 窗口内的聚合（画像/留存）只统计 `--dt-from .. --dt-to`；`--as-of` 是画像里
 * recency / RFM 的"参考日"，默认 = `--dt-to`。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.DwsBuildJob db-course-spark.jar \
 *     --dt-from 2026-11-01 --dt-to 2026-11-30
 *   只建几张表： … --tables user_daily,restaurant_daily
 *   画像参考日与窗口末端不同（补历史）： … --dt-to 2026-11-30 --as-of 2026-11-30
 */
object DwsBuildJob {

  private val ALL_TABLES = Seq("user_daily", "user_profile", "user_retention", "restaurant_daily")

  def main(args: Array[String]): Unit = {
    val a = SparkSupport.parseArgs(args)
    val dwdDb   = a.getOrElse("--dwd-db", "dwd")
    val dwsDb   = a.getOrElse("--dws-db", "dws")
    val dtTo    = SparkSupport.parseDt(SparkSupport.required(a, "--dt-to"))
    val dtFrom  = a.get("--dt-from").filter(_.trim.nonEmpty).map(SparkSupport.parseDt).getOrElse(dtTo)
    // recency_days / RFM 需要一个"参考日"。默认取 --dt-to，**绝不取 current_date()**：
    // 画像明早重跑一次参考日就变成明天，所有人的 recency_days 集体 +1、RFM 的分位点
    // 整体平移，同一份输入两次跑出两份画像 —— 上个月的报告再也复现不出来。参考日必须
    // 来自参数，跑哪一天就是哪一天。
    val asOf = a.get("--as-of").filter(_.trim.nonEmpty).map(SparkSupport.parseDt).getOrElse(dtTo)
    val mysqlUrl  = a.getOrElse("--mysql-url", "")
    val mysqlUser = a.getOrElse("--mysql-user", "root")
    val mysqlPass = a.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    require(!dtFrom.isAfter(dtTo), s"--dt-from $dtFrom 晚于 --dt-to $dtTo")
    // 参考日早于窗口末端时，窗口后段活跃的用户的 recency_days 会是负数 —— 那不是
    // "很活跃"，是口径自相矛盾。宁可报错让人把参数改对。
    require(!asOf.isBefore(dtTo), s"--as-of $asOf 早于 --dt-to $dtTo（参考日不能在统计窗口结束之前）")

    val want: Seq[String] = a.get("--tables") match {
      case Some(csv) =>
        val w = csv.split(",").map(_.trim).filter(_.nonEmpty).toSeq
        val unknown = w.filterNot(ALL_TABLES.contains)
        require(unknown.isEmpty, s"未知表名 ${unknown.mkString(",")}；可选 ${ALL_TABLES.mkString(",")}")
        w
      case None => ALL_TABLES
    }

    val spark = SparkSupport.session("DwsBuildJob")
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $dwsDb")

      val ctx = Ctx(spark, dwdDb, dwsDb, dtFrom.toString, dtTo.toString, asOf.toString)

      // 顺序 = 依赖顺序：用户画像与留存共用事件侧的聚合，餐厅日表独立。
      if (want.contains("user_daily"))      buildUserDaily(ctx)
      if (want.contains("user_profile"))    buildUserProfile(ctx)
      if (want.contains("user_retention"))  buildUserRetention(ctx)
      if (want.contains("restaurant_daily")) buildRestaurantDaily(ctx)

      SparkSupport.recordStats(mysqlUrl, mysqlUser, mysqlPass,
        jobName = "DwsBuildJob", dt = ctx.dtTo,
        inputRows = ctx.inputRows, outputRows = ctx.outputRows,
        targetStore = "hive", durationMs = System.currentTimeMillis() - jobStartMs,
        summary = JobRunStatsWriter.summaryJson(
          "window" -> s"${ctx.dtFrom}..${ctx.dtTo}",
          "as_of"  -> ctx.asOf,
          "tables" -> want.mkString(","),
          "notes"  -> ctx.notes.mkString(" | ")))
    } finally {
      spark.stop()
    }
  }

  // ---------------------------------------------------------------------------
  private case class Ctx(spark: SparkSession, dwdDb: String, dwsDb: String,
                         dtFrom: String, dtTo: String, asOf: String) {
    var inputRows: Long = 0L
    var outputRows: Long = 0L
    val notes = scala.collection.mutable.ArrayBuffer.empty[String]
    def in(name: String): String = s"$dwdDb.$name"
    def out(name: String): String = s"$dwsDb.$name"
    /** 分区裁剪谓词，带表别名：`e.dt BETWEEN DATE'..' AND DATE'..'`。 */
    def dtRange(alias: String): String = {
      val p = if (alias.isEmpty) "dt" else s"$alias.dt"
      s"$p BETWEEN DATE'$dtFrom' AND DATE'$dtTo'"
    }
    def requireTable(name: String, hint: String): Unit =
      if (!spark.catalog.tableExists(in(name)))
        throw new IllegalStateException(s"${in(name)} 不存在 —— $hint")
  }

  private def countOf(c: Ctx, sql: String): Long = c.spark.sql(sql).collect()(0).getLong(0)

  /**
   * 建一个会被**多次引用**的临时视图，并把它缓存住。
   *
   * 临时视图只是一个名字，不是物化结果：下面每个 `spark.sql("… FROM __ud_ev …")` 都会
   * 独立地重新规划、重新扫一遍 dwd_event。user_daily 一个用户日表要引用事件视图 6 次
   * （8 个事件计数、活跃小时、设备/城市/省份三个众数视图、以及主键并集），也就是把
   * 一个月的事件分区**从头读 6 遍** —— 这是最容易被忽略的浪费，因为每个子查询单独看
   * 都"只读一次"，没有任何一处写错了。
   *
   * MEMORY_AND_DISK 而不是纯 MEMORY：窗口是一个月时缓存装不下，纯 MEMORY 会按 LRU
   * 把块丢掉，丢掉的块下次用到时**静默地重算**（Spark 会重新 scan 源表），等于没缓存
   * 还多付了缓存管理的钱。落盘溢写至少保证只读一遍。
   */
  private def cachedView(c: Ctx, sqlText: String, view: String) = {
    val df = c.spark.sql(sqlText).persist(StorageLevel.MEMORY_AND_DISK)
    df.createOrReplaceTempView(view)
    df
  }

  /** 全量快照表：建壳 → INSERT OVERWRITE → 数一遍。 */
  private def writeSnapshot(c: Ctx, table: String, ddl: String, cols: Seq[String],
                            selectSql: String): Unit = {
    SparkSupport.ensureTable(c.spark, ddl, c.out(table), cols)
    c.spark.sql(s"INSERT OVERWRITE TABLE ${c.out(table)} $selectSql")
    val n = c.spark.table(c.out(table)).count()
    c.outputRows += n
    println(s"[DwsBuildJob]   ${c.out(table)} 快照 $n 行（列 ${cols.length}）")
  }

  /** 按 dt 分区表：建壳（含分区列）→ INSERT OVERWRITE … PARTITION (dt) → 数窗口内的行。 */
  private def writePartitioned(c: Ctx, table: String, ddl: String, cols: Seq[String],
                               selectSql: String): Unit = {
    SparkSupport.ensureTable(c.spark, ddl, c.out(table), cols :+ "dt")
    // 按 dt 重分区再写（不重分区时每个 task 为每个 dt 各开一个文件，commit 逐个
    // copy/delete；见 SparkSupport.insertOverwritePartitioned）。
    SparkSupport.insertOverwritePartitioned(c.spark, c.out(table), selectSql)
    val n = countOf(c, s"SELECT COUNT(*) FROM ${c.out(table)} WHERE ${c.dtRange("")}")
    c.outputRows += n
    println(s"[DwsBuildJob]   ${c.out(table)} $n 行（${c.dtFrom} .. ${c.dtTo}，列 ${cols.length}）")
  }

  /**
   * 在 (user_id, dt) 上取某列的"众数"：出现次数最多的取值。
   *
   * 并列时取**字典序最小**的取值，而不是"随便一个"：同一用户同一天完全可能出现在
   * 两个城市 / 两种设备（跨城下单、换机登录）。不加这个 tie-break，Spark 每次运行
   * 给出的胜者可能不同，同一份输入跑两次得到两份不一样的 dt 分区 —— "补数前后对不
   * 上"就是这么来的。众数而不是"最后一次出现的值"，是因为这里要的是当天的**主导**
   * 属性，偶发的一两条事件不该翻盘。
   */
  private def buildModeView(c: Ctx, srcView: String, colName: String, view: String): Unit = {
    c.spark.sql(s"""
      SELECT user_id, dt, `$colName` FROM (
        SELECT user_id, dt, `$colName`,
               row_number() OVER (PARTITION BY user_id, dt
                                  ORDER BY cnt DESC, `$colName` ASC) AS rn
        FROM (
          SELECT user_id, dt, `$colName`, COUNT(*) AS cnt
          FROM $srcView
          WHERE `$colName` IS NOT NULL AND `$colName` <> ''
          GROUP BY user_id, dt, `$colName`
        ) g
      ) m
      WHERE rn = 1
    """).createOrReplaceTempView(view)
  }

  // ===========================================================================
  // dws_user_daily：一 (user, day) 一行
  // ===========================================================================
  // 列顺序 = 下面 ddlUserDaily 的顺序，两边必须一起改；SparkSupport.ensureTable 会拦住漂移。
  private val USER_DAILY_COLS = Seq(
    "user_id",
    "pv", "click_cnt", "scroll_cnt", "search_cnt", "filter_change_cnt",
    "add_cart_cnt", "form_submit_cnt", "pay_event_cnt", "refund_event_cnt", "js_error_cnt",
    "login_cnt", "order_event_cnt",
    "order_cnt", "pay_cnt", "refund_cnt", "total_amount",
    "session_cnt", "total_duration_ms",
    "first_event_time", "last_event_time",
    "active_hour", "active_meal",
    "device_type", "city", "province")

  private def ddlUserDaily(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dws_user_daily (
      user_id STRING,
      pv BIGINT, click_cnt BIGINT, scroll_cnt BIGINT, search_cnt BIGINT, filter_change_cnt BIGINT,
      add_cart_cnt BIGINT, form_submit_cnt BIGINT, pay_event_cnt BIGINT, refund_event_cnt BIGINT,
      js_error_cnt BIGINT,
      login_cnt BIGINT, order_event_cnt BIGINT,
      order_cnt BIGINT, pay_cnt BIGINT, refund_cnt BIGINT, total_amount DECIMAL(18,2),
      session_cnt BIGINT, total_duration_ms BIGINT,
      first_event_time TIMESTAMP, last_event_time TIMESTAMP,
      active_hour INT, active_meal STRING,
      device_type STRING, city STRING, province STRING
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def buildUserDaily(c: Ctx): Unit = {
    c.requireTable("dwd_event", "先跑 DwdBuildJob --tables event")
    c.requireTable("dwd_order", "先跑 DwdBuildJob --tables order")
    println(s"[DwsBuildJob] === dws_user_daily（${c.dtFrom} .. ${c.dtTo}）===")
    val s = c.spark

    // 只保留有身份的记录：DWD 已经按 dwd_id_map 把能补的匿名事件补回 user_id 了，
    // 这里过滤掉的是**补不回来**的那部分（批窗口里从没带 user_id 出现过的设备）。
    // 它们不是脏数据，只是属于另一个口径（匿名流量），在这里过滤，
    // 而不是 union 出一个 user_id='' 的假用户。
    val ev = cachedView(c, s"""
      SELECT user_id, dt, event_name, session_id, duration_ms, event_time,
             device_type, city, province
      FROM ${c.in("dwd_event")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
    """, "__ud_ev")

    // dwd_event 的 event_name 全集是 12 个：
    //   10 个数据集原生（见 docs/dataset/DATA_DICTIONARY.md）
    //     page_view | click | scroll | search | filter_change | add_to_cart | form_submit | pay | refund | js_error
    //   + 2 个 DWD 派生
    //     login（当天有会话）| order（由 dwd_order 派生）
    // 12 列相加 = 当天事件总数。**12 个都要数**：ADS 的"事件次数"分布桶直接取这 12 列之和，
    // 少一个 event_name 那个桶就系统性偏低，而它的标签写的是"窗口内事件总数"。
    s.sql("""
      SELECT user_id, dt,
        SUM(CASE WHEN event_name = 'page_view'     THEN 1 ELSE 0 END) AS pv,
        SUM(CASE WHEN event_name = 'click'         THEN 1 ELSE 0 END) AS click_cnt,
        SUM(CASE WHEN event_name = 'scroll'        THEN 1 ELSE 0 END) AS scroll_cnt,
        SUM(CASE WHEN event_name = 'search'        THEN 1 ELSE 0 END) AS search_cnt,
        SUM(CASE WHEN event_name = 'filter_change' THEN 1 ELSE 0 END) AS filter_change_cnt,
        SUM(CASE WHEN event_name = 'add_to_cart'   THEN 1 ELSE 0 END) AS add_cart_cnt,
        SUM(CASE WHEN event_name = 'form_submit'   THEN 1 ELSE 0 END) AS form_submit_cnt,
        SUM(CASE WHEN event_name = 'pay'           THEN 1 ELSE 0 END) AS pay_event_cnt,
        SUM(CASE WHEN event_name = 'refund'        THEN 1 ELSE 0 END) AS refund_event_cnt,
        SUM(CASE WHEN event_name = 'js_error'      THEN 1 ELSE 0 END) AS js_error_cnt,
        SUM(CASE WHEN event_name = 'login'         THEN 1 ELSE 0 END) AS login_cnt,
        SUM(CASE WHEN event_name = 'order'         THEN 1 ELSE 0 END) AS order_event_cnt,
        -- 空串 session_id 当作"没有会话"：COUNT(DISTINCT) 会跳过 NULL 却会把 '' 算成
        -- 一个真实会话，于是所有缺 session_id 的埋点被并成同一个"超级会话"，会话数虚低。
        COUNT(DISTINCT CASE WHEN session_id IS NULL OR session_id = ''
                            THEN NULL ELSE session_id END) AS session_cnt,
        SUM(COALESCE(duration_ms, 0)) AS total_duration_ms,
        MIN(event_time) AS first_event_time,
        MAX(event_time) AS last_event_time
      FROM __ud_ev GROUP BY user_id, dt
    """).createOrReplaceTempView("__ud_ev_agg")

    // 活跃时段：事件最多的那个 UTC 小时。并列取最小小时（确定性 tie-break，同 buildModeView）。
    s.sql("""
      SELECT user_id, dt, hr AS active_hour FROM (
        SELECT user_id, dt, hr,
               row_number() OVER (PARTITION BY user_id, dt ORDER BY cnt DESC, hr ASC) AS rn
        FROM (
          SELECT user_id, dt, hour(event_time) AS hr, COUNT(*) AS cnt
          FROM __ud_ev GROUP BY user_id, dt, hour(event_time)
        ) h
      ) x WHERE rn = 1
    """).createOrReplaceTempView("__ud_hour")

    val ord = cachedView(c, s"""
      SELECT user_id, dt,
        COUNT(*) AS order_cnt,
        SUM(CASE WHEN is_paid     THEN 1 ELSE 0 END) AS pay_cnt,
        SUM(CASE WHEN is_refunded THEN 1 ELSE 0 END) AS refund_cnt,
        CAST(SUM(CASE WHEN is_paid THEN actual_amount ELSE 0 END) AS DECIMAL(18,2)) AS amount
      FROM ${c.in("dwd_order")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
      GROUP BY user_id, dt
    """, "__ud_ord")

    // 用户日的主键取"有事件"与"有订单"的并集：只有下单没有埋点（埋点丢包）的用户也
    // 必须出现在日表里，否则订单指标会凭空少一批人。
    s.sql("""
      SELECT user_id, dt FROM __ud_ev
      UNION
      SELECT user_id, dt FROM __ud_ord
    """).createOrReplaceTempView("__ud_key")

    // 注意取的是**事件发生地**（event 的 city/province），不是用户注册地（user_city）。
    // 日表回答"这天在哪儿活跃"，跨城出差当天就应记在出差地；注册地在画像表里另有其列。
    buildModeView(c, "__ud_ev", "device_type", "__ud_dev")
    buildModeView(c, "__ud_ev", "city", "__ud_city")
    buildModeView(c, "__ud_ev", "province", "__ud_prov")

    writePartitioned(c, "dws_user_daily", ddlUserDaily(c.dwsDb), USER_DAILY_COLS, s"""
      SELECT
        k.user_id,
        COALESCE(e.pv, 0)               AS pv,
        COALESCE(e.click_cnt, 0)        AS click_cnt,
        COALESCE(e.scroll_cnt, 0)       AS scroll_cnt,
        COALESCE(e.search_cnt, 0)       AS search_cnt,
        COALESCE(e.filter_change_cnt, 0) AS filter_change_cnt,
        COALESCE(e.add_cart_cnt, 0)     AS add_cart_cnt,
        COALESCE(e.form_submit_cnt, 0)  AS form_submit_cnt,
        COALESCE(e.pay_event_cnt, 0)    AS pay_event_cnt,
        COALESCE(e.refund_event_cnt, 0) AS refund_event_cnt,
        COALESCE(e.js_error_cnt, 0)     AS js_error_cnt,
        COALESCE(e.login_cnt, 0)        AS login_cnt,
        COALESCE(e.order_event_cnt, 0)  AS order_event_cnt,
        COALESCE(o.order_cnt, 0)        AS order_cnt,
        COALESCE(o.pay_cnt, 0)          AS pay_cnt,
        COALESCE(o.refund_cnt, 0)       AS refund_cnt,
        COALESCE(o.amount, CAST(0 AS DECIMAL(18,2))) AS total_amount,
        COALESCE(e.session_cnt, 0)      AS session_cnt,
        COALESCE(e.total_duration_ms, 0) AS total_duration_ms,
        e.first_event_time,
        e.last_event_time,
        h.active_hour,
        -- 只有下单没有埋点的用户没有活跃小时，给'未知'而不是落到 ELSE 的'夜宵' ——
        -- 否则 0 事件的用户会被标成半夜下单，看板上会出现一片假的夜宵高峰。
        CASE
          WHEN h.active_hour IS NULL THEN '未知'
          WHEN h.active_hour BETWEEN 5  AND 10 THEN '早餐'
          WHEN h.active_hour BETWEEN 11 AND 14 THEN '午餐'
          WHEN h.active_hour BETWEEN 17 AND 21 THEN '晚餐'
          ELSE '夜宵'
        END AS active_meal,
        d.device_type,
        ct.city,
        pr.province,
        k.dt
      FROM __ud_key k
      LEFT JOIN __ud_ev_agg e  ON k.user_id = e.user_id  AND k.dt = e.dt
      LEFT JOIN __ud_ord    o  ON k.user_id = o.user_id  AND k.dt = o.dt
      LEFT JOIN __ud_hour   h  ON k.user_id = h.user_id  AND k.dt = h.dt
      LEFT JOIN __ud_dev    d  ON k.user_id = d.user_id  AND k.dt = d.dt
      LEFT JOIN __ud_city   ct ON k.user_id = ct.user_id AND k.dt = ct.dt
      LEFT JOIN __ud_prov   pr ON k.user_id = pr.user_id AND k.dt = pr.dt
    """)

    c.inputRows += countOf(c, "SELECT COUNT(*) FROM __ud_ev") + countOf(c, "SELECT COUNT(*) FROM __ud_ord")
    // 及时释放：三个视图加起来可能占住几 GB 的 executor 存储，下一个表（画像）还要用内存。
    // 不释放也能跑，但会让后面那张表的 shuffle 去抢已缓存块的位置，表现是"莫名其妙变慢"。
    ev.unpersist(); ord.unpersist()
  }

  // ===========================================================================
  // dws_user_profile：一 user 一行（全量快照）
  // ===========================================================================
  // 列顺序 = 下面 ddlUserProfile 的顺序，两边必须一起改；SparkSupport.ensureTable 会拦住漂移。
  private val USER_PROFILE_COLS = Seq(
    "user_id", "register_time", "register_dt", "register_channel",
    "gender", "age_band", "city", "province", "district",
    "device_type", "os_type", "price_level", "cuisine_pref_top",
    "activity_tier", "is_anonymous",
    "order_cnt", "paid_order_cnt", "total_amount", "avg_order_amount",
    "refund_cnt", "review_cnt", "avg_rating",
    "active_days", "first_active_date", "last_active_date",
    "event_cnt", "session_cnt", "recency_days",
    "freq_orders", "monetary", "rfm_segment", "life_stage")

  private def ddlUserProfile(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dws_user_profile (
      user_id STRING, register_time TIMESTAMP, register_dt DATE, register_channel STRING,
      gender STRING, age_band STRING, city STRING, province STRING, district STRING,
      device_type STRING, os_type STRING, price_level INT, cuisine_pref_top STRING,
      activity_tier STRING, is_anonymous BOOLEAN,
      order_cnt BIGINT, paid_order_cnt BIGINT, total_amount DECIMAL(18,2),
      avg_order_amount DECIMAL(18,2), refund_cnt BIGINT, review_cnt BIGINT, avg_rating DOUBLE,
      active_days BIGINT, first_active_date DATE, last_active_date DATE,
      event_cnt BIGINT, session_cnt BIGINT, recency_days INT,
      freq_orders BIGINT, monetary DECIMAL(18,2), rfm_segment STRING, life_stage STRING
    ) USING ORC"""

  /**
   * RFM 分段映射。
   *
   * 三项各按分位数打 1..5 分（ntile(5)，只在**有已支付订单**的用户里算，见下）。
   * "高" = 4..5 分，"低" = 1..3 分，于是 8 种组合：
   *   R高F高M高 重要价值客户   R低F高M高 重要保持客户
   *   R高F低M高 重要发展客户   R低F低M高 重要挽留客户
   *   R高F高M低 一般价值客户   R低F高M低 一般保持客户
   *   R高F低M低 一般发展客户   R低F低M低 一般挽留客户
   * 没有任何已支付订单的用户一律 R=F=M=1、segment='未消费' —— 不参与分位计算，
   * 否则这批占大头的零消费用户会把分位点整体压低，"高消费"退化成"有没有消费"。
   */
  private def buildUserProfile(c: Ctx): Unit = {
    c.requireTable("dwd_user", "先跑 DwdBuildJob --tables user")
    c.requireTable("dwd_event", "先跑 DwdBuildJob --tables event")
    c.requireTable("dwd_order", "先跑 DwdBuildJob --tables order")
    c.requireTable("dwd_review", "先跑 DwdBuildJob --tables review")
    println(s"[DwsBuildJob] === dws_user_profile（窗口 ${c.dtFrom} .. ${c.dtTo}，参考日 ${c.asOf}）===")
    val s = c.spark

    cachedView(c, s"""
      SELECT user_id,
        COUNT(*) AS event_cnt,
        COUNT(DISTINCT CASE WHEN session_id IS NULL OR session_id = ''
                            THEN NULL ELSE session_id END) AS session_cnt,
        COUNT(DISTINCT dt) AS active_days,
        MIN(dt) AS first_active_date,
        MAX(dt) AS last_active_date
      FROM ${c.in("dwd_event")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
      GROUP BY user_id
    """, "__up_ev")

    s.sql(s"""
      SELECT user_id,
        COUNT(*) AS order_cnt,
        SUM(CASE WHEN is_paid     THEN 1 ELSE 0 END) AS paid_order_cnt,
        CAST(SUM(CASE WHEN is_paid THEN actual_amount ELSE 0 END) AS DECIMAL(18,2)) AS total_amount,
        SUM(CASE WHEN is_refunded THEN 1 ELSE 0 END) AS refund_cnt
      FROM ${c.in("dwd_order")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
      GROUP BY user_id
    """).createOrReplaceTempView("__up_ord")

    s.sql(s"""
      SELECT user_id, COUNT(*) AS review_cnt, AVG(rating) AS avg_rating
      FROM ${c.in("dwd_review")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
      GROUP BY user_id
    """).createOrReplaceTempView("__up_rev")

    // 基准取用户快照 LEFT JOIN：窗口内一条行为都没有的老用户也要留在画像里（订单数 0、
    // active_days 0），而不是被 INNER JOIN 悄悄删掉 —— 那会让"沉默用户有多少"无法回答。
    //
    // 这张表要缓存：下面 ntile 分位和最终 INSERT 各引用它一次，而它每次都牵动
    // "扫一遍窗口内的事件 + 三表 join 100 万行用户快照"。它本身只有 100 万行，
    // 缓存极便宜，省下的却是整条事件链重算两遍。
    val base = cachedView(c, s"""
      SELECT
        u.user_id, u.register_time, u.register_dt, u.register_channel,
        u.gender, u.age_band, u.city, u.province, u.district,
        u.device_type, u.os_type, u.price_level, u.cuisine_pref_top,
        u.activity_tier, u.is_anonymous,
        COALESCE(o.order_cnt, 0)      AS order_cnt,
        COALESCE(o.paid_order_cnt, 0) AS paid_order_cnt,
        COALESCE(o.total_amount, CAST(0 AS DECIMAL(18,2))) AS total_amount,
        COALESCE(o.refund_cnt, 0)     AS refund_cnt,
        COALESCE(r.review_cnt, 0)     AS review_cnt,
        r.avg_rating,
        COALESCE(e.active_days, 0)    AS active_days,
        e.first_active_date, e.last_active_date,
        COALESCE(e.event_cnt, 0)      AS event_cnt,
        COALESCE(e.session_cnt, 0)    AS session_cnt,
        CASE WHEN e.last_active_date IS NULL THEN NULL
             ELSE datediff(DATE'${c.asOf}', e.last_active_date) END AS recency_days
      FROM ${c.in("dwd_user")} u
      LEFT JOIN __up_ev  e ON u.user_id = e.user_id
      LEFT JOIN __up_ord o ON u.user_id = o.user_id
      LEFT JOIN __up_rev r ON u.user_id = r.user_id
    """, "__up_base")

    // ntile 的 ORDER BY 都带 user_id 兜底：分值并列时 ntile 按输入行序切桶，没有全序
    // tie-break 的话两次运行可能给出不同分桶，RFM 分段就会"抖动"。
    // 新近度是"越小越好"，所以 R 按 recency_days 倒序；NULL 置底（没有任何事件 = 最差）。
    s.sql("""
      SELECT user_id,
        CAST(ntile(5) OVER (ORDER BY recency_days DESC NULLS LAST, user_id ASC) AS INT) AS r_score,
        CAST(ntile(5) OVER (ORDER BY freq_orders  ASC, user_id ASC) AS INT) AS f_score,
        CAST(ntile(5) OVER (ORDER BY monetary     ASC, user_id ASC) AS INT) AS m_score
      FROM (
        SELECT user_id, recency_days, paid_order_cnt AS freq_orders, total_amount AS monetary
        FROM __up_base
        WHERE paid_order_cnt > 0
      ) p
    """).createOrReplaceTempView("__up_rfm")

    writeSnapshot(c, "dws_user_profile", ddlUserProfile(c.dwsDb), USER_PROFILE_COLS, s"""
      SELECT
        b.user_id, b.register_time, b.register_dt, b.register_channel,
        b.gender, b.age_band, b.city, b.province, b.district,
        b.device_type, b.os_type, b.price_level, b.cuisine_pref_top,
        b.activity_tier, b.is_anonymous,
        b.order_cnt, b.paid_order_cnt, b.total_amount,
        -- 没有已支付订单时给 NULL 而不是 0：0 会被前端画成"客单价 0 元"，而事实是
        -- "没有样本"。两者在排序与均值里表现完全不同。
        CASE WHEN b.paid_order_cnt > 0
             THEN CAST(b.total_amount / b.paid_order_cnt AS DECIMAL(18,2)) END AS avg_order_amount,
        b.refund_cnt, b.review_cnt, b.avg_rating,
        b.active_days, b.first_active_date, b.last_active_date,
        b.event_cnt, b.session_cnt, b.recency_days,
        b.paid_order_cnt AS freq_orders,
        b.total_amount   AS monetary,
        CASE
          WHEN b.paid_order_cnt = 0 THEN '未消费'
          ELSE concat(
            CAST(COALESCE(f.r_score, 1) AS STRING),
            CAST(COALESCE(f.f_score, 1) AS STRING),
            CAST(COALESCE(f.m_score, 1) AS STRING),
            '-',
            CASE
              WHEN COALESCE(f.r_score,1) >= 4 AND COALESCE(f.f_score,1) >= 4 AND COALESCE(f.m_score,1) >= 4 THEN '重要价值客户'
              WHEN COALESCE(f.r_score,1) <  4 AND COALESCE(f.f_score,1) >= 4 AND COALESCE(f.m_score,1) >= 4 THEN '重要保持客户'
              WHEN COALESCE(f.r_score,1) >= 4 AND COALESCE(f.f_score,1) <  4 AND COALESCE(f.m_score,1) >= 4 THEN '重要发展客户'
              WHEN COALESCE(f.r_score,1) <  4 AND COALESCE(f.f_score,1) <  4 AND COALESCE(f.m_score,1) >= 4 THEN '重要挽留客户'
              WHEN COALESCE(f.r_score,1) >= 4 AND COALESCE(f.f_score,1) >= 4 AND COALESCE(f.m_score,1) <  4 THEN '一般价值客户'
              WHEN COALESCE(f.r_score,1) <  4 AND COALESCE(f.f_score,1) >= 4 AND COALESCE(f.m_score,1) <  4 THEN '一般保持客户'
              WHEN COALESCE(f.r_score,1) >= 4 AND COALESCE(f.f_score,1) <  4 AND COALESCE(f.m_score,1) <  4 THEN '一般发展客户'
              ELSE '一般挽留客户'
            END
          ) END AS rfm_segment,
        -- 生命阶段：新客看注册日、活跃看活跃天数、沉默看多久没来，其余为留存。
        -- recency_days 为 NULL（窗口内零事件）判为沉默：把"窗口内完全没出现"的人算成
        -- "留存"是自欺 —— 留存的定义里至少得有一次回来。
        CASE
          WHEN b.register_dt IS NOT NULL
               AND b.register_dt BETWEEN DATE'${c.dtFrom}' AND DATE'${c.dtTo}' THEN '新客'
          WHEN b.active_days >= 10 THEN '活跃'
          WHEN b.recency_days IS NULL OR b.recency_days > 30 THEN '沉默'
          ELSE '留存'
        END AS life_stage
      FROM __up_base b
      LEFT JOIN __up_rfm f ON b.user_id = f.user_id
    """)

    c.inputRows += countOf(c, s"SELECT COUNT(*) FROM ${c.in("dwd_user")}")
    base.unpersist()
  }

  // ===========================================================================
  // dws_user_retention：一 user 一行（全量快照）
  // ===========================================================================
  // 列顺序 = 下面 ddlUserRetention 的顺序，两边必须一起改；SparkSupport.ensureTable 会拦住漂移。
  private val USER_RETENTION_COLS =
    Seq("user_id", "first_active_date", "active_days", "d1", "d3", "d7", "d14", "d30")

  private def ddlUserRetention(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dws_user_retention (
      user_id STRING, first_active_date DATE, active_days BIGINT,
      d1 TINYINT, d3 TINYINT, d7 TINYINT, d14 TINYINT, d30 TINYINT
    ) USING ORC"""

  /**
   * 次日/3日/7日/14日/30日留存。
   *
   * 队列第 0 天 = **首次活跃日**（窗口内有事件的第一天），不是 register_dt。这份数据集
   * 里注册与首次活跃可以差好几天（注册完不用、隔周才回来），用 register_dt 当第 0 天
   * 会让 day_0 本身都不是 100% —— 一个连自己都不满足的留存矩阵，读起来毫无意义。
   */
  private def buildUserRetention(c: Ctx): Unit = {
    c.requireTable("dwd_event", "先跑 DwdBuildJob --tables event")
    println(s"[DwsBuildJob] === dws_user_retention（窗口 ${c.dtFrom} .. ${c.dtTo}）===")
    val s = c.spark

    // 后面 __ur_first / __ur_pair 各引用它一次，缓存省下一遍事件表全扫。
    val active = cachedView(c, s"""
      SELECT user_id, dt
      FROM ${c.in("dwd_event")}
      WHERE ${c.dtRange("")} AND user_id IS NOT NULL AND user_id <> ''
      GROUP BY user_id, dt
    """, "__ur_active")

    s.sql("""
      SELECT user_id, MIN(dt) AS first_active_date, COUNT(DISTINCT dt) AS active_days
      FROM __ur_active GROUP BY user_id
    """).createOrReplaceTempView("__ur_first")

    s.sql("""
      SELECT a.user_id, f.first_active_date, f.active_days,
             datediff(a.dt, f.first_active_date) AS diff_days
      FROM __ur_active a
      JOIN __ur_first f ON a.user_id = f.user_id
    """).createOrReplaceTempView("__ur_pair")

    s.sql("""
      SELECT user_id, first_active_date, active_days,
        MAX(CASE WHEN diff_days =  1 THEN 1 ELSE 0 END) AS d1,
        MAX(CASE WHEN diff_days =  3 THEN 1 ELSE 0 END) AS d3,
        MAX(CASE WHEN diff_days =  7 THEN 1 ELSE 0 END) AS d7,
        MAX(CASE WHEN diff_days = 14 THEN 1 ELSE 0 END) AS d14,
        MAX(CASE WHEN diff_days = 30 THEN 1 ELSE 0 END) AS d30
      FROM __ur_pair
      GROUP BY user_id, first_active_date, active_days
    """).createOrReplaceTempView("__ur_raw")

    // 截断保护：只有窗口真的延伸到头（首活日 + N <= dtTo）才允许记 dN=1；否则该队列的
    // 第 N 天根本还没到，0 的含义是"未观测"而不是"流失"。这里显式写成 0 是为了让
    // 消费方一眼看出该格不可用（配合下面的 notes 提示队列被截断）。
    writeSnapshot(c, "dws_user_retention", ddlUserRetention(c.dwsDb), USER_RETENTION_COLS, s"""
      SELECT user_id, first_active_date, active_days,
        CAST(CASE WHEN datediff(DATE'${c.dtTo}', first_active_date) >=  1 THEN d1  ELSE 0 END AS TINYINT) AS d1,
        CAST(CASE WHEN datediff(DATE'${c.dtTo}', first_active_date) >=  3 THEN d3  ELSE 0 END AS TINYINT) AS d3,
        CAST(CASE WHEN datediff(DATE'${c.dtTo}', first_active_date) >=  7 THEN d7  ELSE 0 END AS TINYINT) AS d7,
        CAST(CASE WHEN datediff(DATE'${c.dtTo}', first_active_date) >= 14 THEN d14 ELSE 0 END AS TINYINT) AS d14,
        CAST(CASE WHEN datediff(DATE'${c.dtTo}', first_active_date) >= 30 THEN d30 ELSE 0 END AS TINYINT) AS d30
      FROM __ur_raw
    """)

    val truncated = countOf(c, s"""
      SELECT COUNT(*) FROM __ur_raw
      WHERE datediff(DATE'${c.dtTo}', first_active_date) < 30
    """)
    if (truncated > 0) {
      val msg = s"$truncated 个用户的 d30 观测窗口不足（首活日 + 30 天 > ${c.dtTo}），其 d30 记 0 但应视为未观测"
      println(s"[DwsBuildJob]   注意：$msg")
      c.notes += msg
    }

    c.inputRows += countOf(c, s"SELECT COUNT(*) FROM ${c.in("dwd_event")} WHERE ${c.dtRange("")}")
    active.unpersist()
  }

  // ===========================================================================
  // dws_restaurant_daily：一 (restaurant, day) 一行
  // ===========================================================================
  // 列顺序 = 下面 ddlRestaurantDaily 的顺序，两边必须一起改；SparkSupport.ensureTable 会拦住漂移。
  private val RESTAURANT_DAILY_COLS = Seq(
    "restaurant_id", "restaurant_name", "cuisine", "city",
    "order_cnt", "pay_cnt", "refund_cnt", "gmv", "user_cnt",
    "avg_order_amount", "item_qty", "review_cnt", "avg_rating")

  private def ddlRestaurantDaily(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dws_restaurant_daily (
      restaurant_id STRING, restaurant_name STRING, cuisine STRING, city STRING,
      order_cnt BIGINT, pay_cnt BIGINT, refund_cnt BIGINT, gmv DECIMAL(18,2),
      user_cnt BIGINT, avg_order_amount DECIMAL(18,2), item_qty BIGINT,
      review_cnt BIGINT, avg_rating DOUBLE
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def buildRestaurantDaily(c: Ctx): Unit = {
    c.requireTable("dwd_order", "先跑 DwdBuildJob --tables order")
    c.requireTable("dwd_order_item", "先跑 DwdBuildJob --tables order_item")
    c.requireTable("dwd_review", "先跑 DwdBuildJob --tables review")
    c.requireTable("dwd_restaurant", "先跑 DwdBuildJob --tables restaurant")
    println(s"[DwsBuildJob] === dws_restaurant_daily（${c.dtFrom} .. ${c.dtTo}）===")
    val s = c.spark

    // 主键来自订单：订单行的 dt 借自父订单、评价的 dt 来自 review_time，三者同分区，
    // 有订单行/评价就一定有订单，所以订单键集是完整的主键集。
    s.sql(s"""
      SELECT restaurant_id, dt,
        COUNT(*) AS order_cnt,
        SUM(CASE WHEN is_paid     THEN 1 ELSE 0 END) AS pay_cnt,
        SUM(CASE WHEN is_refunded THEN 1 ELSE 0 END) AS refund_cnt,
        CAST(SUM(CASE WHEN is_paid THEN actual_amount ELSE 0 END) AS DECIMAL(18,2)) AS gmv,
        COUNT(DISTINCT user_id) AS user_cnt
      FROM ${c.in("dwd_order")}
      WHERE ${c.dtRange("")} AND restaurant_id IS NOT NULL AND restaurant_id <> ''
      GROUP BY restaurant_id, dt
    """).createOrReplaceTempView("__rd_ord")

    s.sql(s"""
      SELECT restaurant_id, dt, SUM(quantity) AS item_qty
      FROM ${c.in("dwd_order_item")}
      WHERE ${c.dtRange("")} AND restaurant_id IS NOT NULL AND restaurant_id <> ''
      GROUP BY restaurant_id, dt
    """).createOrReplaceTempView("__rd_item")

    s.sql(s"""
      SELECT restaurant_id, dt, COUNT(*) AS review_cnt, AVG(rating) AS avg_rating
      FROM ${c.in("dwd_review")}
      WHERE ${c.dtRange("")} AND restaurant_id IS NOT NULL AND restaurant_id <> ''
      GROUP BY restaurant_id, dt
    """).createOrReplaceTempView("__rd_rev")

    // 店铺名/菜系/城市取维表快照（订单表里没有菜系），口径是"店铺自身属性"而非下单发生地。
    // gmv 只算已支付订单；avg_order_amount = gmv / 已支付订单数（客单价的分母是**成交**单数，
    // 用全部订单当分母会把取消单也算进去，把客单价系统性拉低）。
    writePartitioned(c, "dws_restaurant_daily", ddlRestaurantDaily(c.dwsDb), RESTAURANT_DAILY_COLS, s"""
      SELECT
        o.restaurant_id,
        r.restaurant_name,
        r.cuisine,
        r.city,
        o.order_cnt,
        o.pay_cnt,
        o.refund_cnt,
        o.gmv,
        o.user_cnt,
        CASE WHEN o.pay_cnt > 0
             THEN CAST(o.gmv / o.pay_cnt AS DECIMAL(18,2)) END AS avg_order_amount,
        COALESCE(i.item_qty, 0)   AS item_qty,
        COALESCE(v.review_cnt, 0) AS review_cnt,
        v.avg_rating,
        o.dt
      FROM __rd_ord o
      LEFT JOIN ${c.in("dwd_restaurant")} r ON o.restaurant_id = r.restaurant_id
      LEFT JOIN __rd_item i ON o.restaurant_id = i.restaurant_id AND o.dt = i.dt
      LEFT JOIN __rd_rev  v ON o.restaurant_id = v.restaurant_id AND o.dt = v.dt
    """)

    c.inputRows += countOf(c, s"SELECT COUNT(*) FROM ${c.in("dwd_order")} WHERE ${c.dtRange("")}")
  }
}
