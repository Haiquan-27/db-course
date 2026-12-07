package com.db.course.spark

import scala.collection.mutable

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * ADS 汇总层：把 DWD/DWS 的明细收敛成"前端一条 SQL 就能画图"的宽表。
 *
 * 输入
 *   dwd.dwd_event / dwd_order / dwd_order_item / dwd_user / dwd_restaurant /
 *   dwd_menu_item / dwd_ad_event / dwd_funnel_step   （由 DwdBuildJob 建）
 *   dws.dws_user_daily / dws.dws_user_retention       （由 DwsBuildJob 建）
 * 输出（Hive 库 ads，口径全程 UTC）
 *   ads_overview_daily / ads_event_daily / ads_funnel_daily / ads_distribution /
 *   ads_leaderboard / ads_retention_cohort / ads_click_grid /
 *   ads_dimension_meta / ads_board_meta
 *
 * ---------------------------------------------------------------------------
 * 与 MySQL DDL 的契约
 * ---------------------------------------------------------------------------
 * 每张 ads_* 表的**数据列名字与顺序**必须与 `deploy/helm/db-course/files/schema/
 * analytics.sql` 里的同名 MySQL 表一致 —— 有个通用的 Hive→MySQL 同步作业**按列名**
 * 逐列搬运。差一列就是搬不动或搬错，而且不报错。
 * 唯一例外：**不输出 updated_at**（MySQL 用 ON UPDATE CURRENT_TIMESTAMP 自己管）。
 * 其余列（含 DDL 里写死的 dimension_cn / board_cn 标签）照 DDL 原样输出。
 *
 *   ⚠ ads_click_grid 的第 2 列在本作业里叫 `placement`，而 analytics.sql 现在写的是
 *     `page_name`。广告数据（dwd_ad_event）里根本没有 page_name，只有 placement，
 *     继续叫 page_name 会让同步按列名对不上。**需要把 analytics.sql 里的
 *     page_name 改成 placement**（本作业不改那份 DDL）。
 *
 * 所有比率都 CAST(... AS DECIMAL(9,6))、金额 CAST(... AS DECIMAL(18,2))、
 * 排行指标 CAST(... AS DECIMAL(20,4))，让 JDBC 同步落进 MySQL 精确的列类型。
 *
 * ---------------------------------------------------------------------------
 * 周期表（ads_leaderboard）的分区覆盖
 * ---------------------------------------------------------------------------
 * day/week/month 三种 period 共用同一个 `PARTITION (dt)`。如果按 (表,period) 分多次
 * INSERT OVERWRITE，后一次会把前一次写进同 dt 的分区清掉（week 的 dt=周一，也可能
 * 就是 day 的某天）。所以这里**把三种 period 合成一个 DataFrame 一次写出**，一次
 * INSERT 覆盖到的 dt 就是全部要覆盖的 dt，不会互相 clobber。SparkSupport 已把
 * partitionOverwriteMode 设成 dynamic（只覆盖本次写到的分区），正好配合这种写法。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.AdsBuildJob db-course-spark.jar \
 *     --dt-from 2026-11-01 --dt-to 2026-11-30
 *   单日： … --dt 2026-11-15
 *   只建几张： … --tables overview,funnel
 *   分批判分布： … --tables distribution --dt-from 2026-01-01 --dt-to 2026-01-07 \
 *                   --lookback-from 2025-12-02   # 窗口可回溯到本批之前
 */
object AdsBuildJob {

  /** 会建的对象。`meta` 一次建 ads_dimension_meta + ads_board_meta 两张。 */
  private val ALL_TABLES = Seq(
    "overview", "event", "funnel", "distribution", "leaderboard", "retention", "click_grid", "meta")

  private val STEP_NAMES = Seq("注册", "登录", "浏览", "下单", "支付")

  def main(args: Array[String]): Unit = {
    val a = SparkSupport.parseArgs(args)
    val dwdDb     = a.getOrElse("--dwd-db", "dwd")
    val dwsDb     = a.getOrElse("--dws-db", "dws")
    val adsDb     = a.getOrElse("--ads-db", "ads")
    val mysqlUrl  = a.getOrElse("--mysql-url", "")
    val mysqlUser = a.getOrElse("--mysql-user", "root")
    val mysqlPass = a.getOrElse("--mysql-password", "root")
    val jobStartMs = System.currentTimeMillis()

    // --dt 是"单日"的别名：给了它就从=到=同一天。
    val dtSingle = a.get("--dt").map(_.trim).filter(_.nonEmpty)
    val dtTo = dtSingle.map(SparkSupport.parseDt)
      .orElse(a.get("--dt-to").map(_.trim).filter(_.nonEmpty).map(SparkSupport.parseDt))
      .getOrElse(throw new IllegalArgumentException("缺少必填参数 --dt-to（或单日用 --dt）"))
    val dtFrom = dtSingle.map(SparkSupport.parseDt)
      .orElse(a.get("--dt-from").map(_.trim).filter(_.nonEmpty).map(SparkSupport.parseDt))
      .getOrElse(dtTo)
    require(!dtFrom.isAfter(dtTo), s"--dt-from $dtFrom 晚于 --dt-to $dtTo")

    // 分布表要按 30 天回溯打分桶。分批判量时 --dt-from 只是“本批输出起点”，
    // 若回溯也被截到本批起点，批内第一天就只看得到自己，4-7/8-14/15-30 桶会系统性偏小。
    // 所以给分布单独一个回溯下界；overview/event/funnel 仍用原来的 __combos。
    val lookbackFrom = a.get("--lookback-from").map(_.trim).filter(_.nonEmpty)
      .map(SparkSupport.parseDt).getOrElse(dtFrom)
    require(!lookbackFrom.isAfter(dtFrom), s"--lookback-from $lookbackFrom 不能晚于 --dt-from $dtFrom")

    // 窗口列表同时服务于漏斗与分布（分布表的 window_days 也走它）—— 只有一个窗口参数，
    // 免得前端下拉里出现漏斗没有、分布有的窗口。
    val windows = a.getOrElse("--funnel-windows", "1,7,30")
      .split(",").map(_.trim).filter(_.nonEmpty).map(_.toInt).toSeq
    require(windows.nonEmpty && windows.forall(_ > 0), s"--funnel-windows 必须是正整数列表，收到 '${a.getOrElse("--funnel-windows", "")}'")

    val periods = a.getOrElse("--periods", "day,week,month")
      .split(",").map(_.trim).filter(_.nonEmpty).toSeq
    val badPeriods = periods.filterNot(Set("day", "week", "month"))
    require(badPeriods.isEmpty, s"未知 period ${badPeriods.mkString(",")}；可选 day,week,month")

    val topN       = a.getOrElse("--top-n", "100").trim.toInt
    val gridSize   = a.getOrElse("--grid-size", "20").trim.toInt
    val minCohort  = a.getOrElse("--min-cohort-size", "100").trim.toInt
    require(topN > 0 && gridSize > 0, "--top-n / --grid-size 必须为正")

    val want: Seq[String] = a.get("--tables") match {
      case Some(csv) =>
        val w = csv.split(",").map(_.trim).filter(_.nonEmpty).toSeq
        val unknown = w.filterNot(ALL_TABLES.contains)
        require(unknown.isEmpty, s"未知表名 ${unknown.mkString(",")}；可选 ${ALL_TABLES.mkString(",")}")
        w
      case None => ALL_TABLES
    }

    val spark = SparkSupport.session("AdsBuildJob")
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $adsDb")
      val c = Ctx(spark, dwdDb, dwsDb, adsDb, dtFrom.toString, dtTo.toString)

      // 全作业共用的日期骨架与"日 -> 窗口起点"组合。__days 保证区间内每一天都出现
      // （哪怕该天没有任何事件），否则总览会缺行、前端折线会断。
      spark.sql(s"SELECT explode(sequence(DATE'${c.dtFrom}', DATE'${c.dtTo}', INTERVAL 1 DAY)) AS dt")
        .createOrReplaceTempView("__days")
      val winList = windows.mkString(",")
      spark.sql(s"""
        SELECT d.dt AS dt, w AS window_days,
               greatest(DATE'${c.dtFrom}', date_sub(d.dt, w - 1)) AS start_dt
        FROM (SELECT explode(sequence(DATE'${c.dtFrom}', DATE'${c.dtTo}', INTERVAL 1 DAY)) AS dt) d
        LATERAL VIEW explode(array($winList)) x AS w
      """).createOrReplaceTempView("__combos")

      // 分布专用：输出区间仍是 [dtFrom, dtTo]，但窗口起点可以回溯到 lookbackFrom。
      spark.sql(s"""
        SELECT d.dt AS dt, w AS window_days,
               greatest(DATE'${lookbackFrom}', date_sub(d.dt, w - 1)) AS start_dt
        FROM (SELECT explode(sequence(DATE'${c.dtFrom}', DATE'${c.dtTo}', INTERVAL 1 DAY)) AS dt) d
        LATERAL VIEW explode(array($winList)) x AS w
      """).createOrReplaceTempView("__combos_dist")

      if (want.contains("overview"))     buildOverview(c)
      if (want.contains("event"))        buildEvent(c)
      if (want.contains("funnel"))       buildFunnel(c)
      if (want.contains("distribution")) buildDistribution(c)
      if (want.contains("leaderboard"))  buildLeaderboard(c, periods, topN)
      if (want.contains("retention"))    buildRetention(c, minCohort)
      if (want.contains("click_grid"))   buildClickGrid(c, gridSize)
      if (want.contains("meta"))         buildMeta(c)

      SparkSupport.recordStats(mysqlUrl, mysqlUser, mysqlPass,
        jobName = "AdsBuildJob", dt = c.dtTo,
        inputRows = 0L, outputRows = c.outputRows,
        targetStore = "hive", durationMs = System.currentTimeMillis() - jobStartMs,
        summary = JobRunStatsWriter.summaryJson(
          "window"   -> s"${c.dtFrom}..${c.dtTo}",
          "tables"   -> want.mkString(","),
          "funnel_windows" -> winList,
          "periods"  -> periods.mkString(","),
          "notes"    -> c.notes.mkString(" | ")))
    } finally {
      spark.stop()
    }
  }

  // ---------------------------------------------------------------------------
  private case class Ctx(spark: SparkSession, dwd: String, dws: String, ads: String,
                         dtFrom: String, dtTo: String) {
    var inputRows: Long = 0L
    var outputRows: Long = 0L
    val notes = mutable.ArrayBuffer.empty[String]
    def adsT(n: String): String = s"$ads.$n"
    def dwdT(n: String): String = s"$dwd.$n"
    def dwsT(n: String): String = s"$dws.$n"

    /** 分区裁剪谓词，带表别名：`e.dt BETWEEN DATE'..' AND DATE'..'`。 */
    def dtRange(alias: String): String = {
      val p = if (alias.isEmpty) "dt" else s"$alias.dt"
      s"$p BETWEEN DATE'$dtFrom' AND DATE'$dtTo'"
    }

    def requireTable(name: String, hint: String): Unit =
      if (!spark.catalog.tableExists(name))
        throw new IllegalStateException(s"$name 不存在 —— $hint")
  }

  /** 分区表落库：建壳（含列名核对）→ INSERT OVERWRITE ... PARTITION(dt) → 数一遍。 */
  private def writePart(c: Ctx, table: String, ddl: String, cols: Seq[String], view: String): Unit = {
    val full = c.adsT(table)
    SparkSupport.ensureTable(c.spark, ddl, full, cols :+ "dt")
    val sel = (cols :+ "dt").map(x => s"`$x`").mkString(", ")
    // 按 dt 重分区再写（不重分区时每个 task 为每个 dt 各开一个文件，commit 逐个
    // copy/delete；见 SparkSupport.insertOverwritePartitioned）。
    SparkSupport.insertOverwritePartitioned(c.spark, full, s"SELECT $sel FROM $view")
    val n = c.spark.sql(s"SELECT COUNT(*) FROM $full WHERE ${c.dtRange("")}").collect()(0).getLong(0)
    c.outputRows += n
    println(s"[AdsBuildJob]   $full $n 行（列 ${cols.length + 1}）")
  }

  /** 快照表落库：建壳 → INSERT OVERWRITE → 数一遍。 */
  private def writeSnap(c: Ctx, table: String, ddl: String, cols: Seq[String], view: String): Unit = {
    val full = c.adsT(table)
    SparkSupport.ensureTable(c.spark, ddl, full, cols)
    val sel = cols.map(x => s"`$x`").mkString(", ")
    c.spark.sql(s"INSERT OVERWRITE TABLE $full SELECT $sel FROM $view")
    val n = c.spark.table(full).count()
    c.outputRows += n
    println(s"[AdsBuildJob]   $full $n 行（列 ${cols.length}）")
  }

  // ===========================================================================
  // 1. 总览
  // ===========================================================================
  private val OVERVIEW_COLS = Seq(
    "pv", "sessions", "dau", "new_users", "order_users", "order_cnt",
    "pay_users", "pay_cnt", "gmv", "arpu", "aov", "refund_cnt")

  private def buildOverview(c: Ctx): Unit = {
    c.requireTable(c.dwdT("dwd_event"), "先跑 DwdBuildJob --tables event")
    c.requireTable(c.dwdT("dwd_order"), "先跑 DwdBuildJob --tables order")
    c.requireTable(c.dwdT("dwd_user"),  "先跑 DwdBuildJob --tables user")
    println(s"[AdsBuildJob] === ads_overview_daily（${c.dtFrom}..${c.dtTo}）===")

    // dau 口径 = 当天**有会话**的去重用户。"今天登录的用户有多少"由此定义；
    // DWD 已经把它物化成 login 事件，所以也可以直接 COUNT(DISTINCT user_id)
    // WHERE event_name='login' —— 两者逐字等价（这次改造最强的一致性断言之一）。
    // 用 not-exists 之类会写成"当天有任何事件的用户"，那是 UV 不是 DAU —— 两者
    // 在本数据集里差得不多，所以错了也很难被发现，只能靠这里钉死口径。
    c.spark.sql(s"""
      SELECT
        d.dt AS dt,
        COALESCE(ev.pv, 0)          AS pv,
        COALESCE(ev.sessions, 0)    AS sessions,
        COALESCE(ev.dau, 0)         AS dau,
        COALESCE(nu.new_users, 0)   AS new_users,
        COALESCE(od.order_users, 0) AS order_users,
        COALESCE(od.order_cnt, 0)   AS order_cnt,
        COALESCE(od.pay_users, 0)   AS pay_users,
        COALESCE(od.pay_cnt, 0)     AS pay_cnt,
        CAST(COALESCE(od.gmv, 0) AS DECIMAL(18,2)) AS gmv,
        -- arpu/aov 在 MySQL 里是 DECIMAL(12,2)，不是 18,2 —— 按列宽落库才不截断/不溢出。
        CAST(CASE WHEN COALESCE(ev.dau, 0)    > 0 THEN COALESCE(od.gmv, 0) / ev.dau    ELSE 0 END AS DECIMAL(12,2)) AS arpu,
        CAST(CASE WHEN COALESCE(od.pay_cnt,0) > 0 THEN COALESCE(od.gmv, 0) / od.pay_cnt ELSE 0 END AS DECIMAL(12,2)) AS aov,
        COALESCE(ev.refund_cnt, 0)  AS refund_cnt
      FROM __days d
      LEFT JOIN (
        SELECT dt,
          SUM(CASE WHEN event_name = 'page_view' THEN 1 ELSE 0 END) AS pv,
          COUNT(DISTINCT CASE WHEN session_id IS NOT NULL AND session_id <> '' THEN session_id END) AS sessions,
          COUNT(DISTINCT CASE WHEN session_id IS NOT NULL AND session_id <> '' THEN user_id END)    AS dau,
          SUM(CASE WHEN event_name = 'refund' THEN 1 ELSE 0 END)    AS refund_cnt
        FROM ${c.dwdT("dwd_event")} WHERE ${c.dtRange("")} GROUP BY dt
      ) ev ON d.dt = ev.dt
      LEFT JOIN (
        SELECT register_dt AS dt, COUNT(*) AS new_users
        FROM ${c.dwdT("dwd_user")}
        WHERE register_dt BETWEEN DATE'${c.dtFrom}' AND DATE'${c.dtTo}'
        GROUP BY register_dt
      ) nu ON d.dt = nu.dt
      LEFT JOIN (
        SELECT dt,
          COUNT(DISTINCT user_id) AS order_users,
          COUNT(*)                AS order_cnt,
          COUNT(DISTINCT CASE WHEN is_paid THEN user_id END) AS pay_users,
          SUM(CASE WHEN is_paid THEN 1 ELSE 0 END)           AS pay_cnt,
          -- gmv 只算已支付订单（is_paid = pay_time 非空），不认 status 字符串。
          SUM(CASE WHEN is_paid THEN actual_amount ELSE CAST(0 AS DECIMAL(18,2)) END) AS gmv
        FROM ${c.dwdT("dwd_order")} WHERE ${c.dtRange("")} GROUP BY dt
      ) od ON d.dt = od.dt
    """).createOrReplaceTempView("__overview")

    writePart(c, "ads_overview_daily", ddlOverview(c.ads), OVERVIEW_COLS, "__overview")
  }

  // ===========================================================================
  // 2. 事件分析
  // ===========================================================================
  private val EVENT_COLS = Seq("event_name", "pv", "uv", "device_uv", "sessions", "events_per_user")

  private def buildEvent(c: Ctx): Unit = {
    c.requireTable(c.dwdT("dwd_event"), "先跑 DwdBuildJob --tables event")
    println(s"[AdsBuildJob] === ads_event_daily ===")
    // uv/device_uv 去重的是 user_id / device_id，匿名事件的 user_id 为空 ——
    // COUNT(DISTINCT) 会自动把 NULL 排除，于是"事件分析的 uv"天然只含登录用户，
    // 和总览的 dau 同口径。events_per_user 是触发强度（pv / uv），uv=0 时给 0。
    c.spark.sql(s"""
      SELECT event_name, pv, uv, device_uv, sessions,
        CAST(CASE WHEN uv > 0 THEN pv / uv ELSE 0 END AS DECIMAL(12,4)) AS events_per_user,
        dt
      FROM (
        SELECT dt, event_name,
          COUNT(*)                  AS pv,
          COUNT(DISTINCT user_id)   AS uv,
          COUNT(DISTINCT device_id) AS device_uv,
          COUNT(DISTINCT session_id) AS sessions
        FROM ${c.dwdT("dwd_event")} WHERE ${c.dtRange("")}
        GROUP BY dt, event_name
      ) t
    """).createOrReplaceTempView("__event")

    writePart(c, "ads_event_daily", ddlEvent(c.ads), EVENT_COLS, "__event")
  }

  // ===========================================================================
  // 3. 漏斗
  // ===========================================================================
  private val FUNNEL_COLS = Seq("window_days", "step_no", "step_name", "users", "step_rate", "overall_rate")

  private def buildFunnel(c: Ctx): Unit = {
    c.requireTable(c.dwdT("dwd_funnel_step"), "先跑 DwdBuildJob --tables funnel")
    c.requireTable(c.dwdT("dwd_user"),        "先跑 DwdBuildJob --tables user")
    println(s"[AdsBuildJob] === ads_funnel_daily ===")

    // 第 2..5 步直接来自 dwd_funnel_step；第 1 步（注册）改用 dwd_user.register_dt。
    //
    // ⚠️ 第 1 步的 cohort 是**截至窗口末日已注册的全部用户**（register_dt <= dt），
    // 不是"窗口内新注册"。这不是口径漂移，是被数据集逼出来的一条：这份 Kaggle 数据集的
    // users 表 register_time 只到 2026-09-13（实测 1,000,000 行的 min/max），而事件覆盖到
    // 2026-11-25 —— 最近两个多月**一个注册都没有**。若按"窗口内注册"取 cohort，任何以
    // 2026-10~11 结束的窗口漏斗都会是 0/0/0/0/0（链式交集的首项为 0，后面全被乘成 0），
    // 看起来像链路坏了，其实是把"新客漏斗"套在了一段没有新客的数据上。
    // 改成累计注册用户作为 cohort 后，漏斗回答的是"注册用户里多少人登录/浏览/下单/支付"，
    // 五步单调、且第 2 步仍精确等于 uv(login)（登录者必然有 user_id，已含于注册 cohort）。
    // "窗口内新注册人数"仍然单独体现在 ads_overview_daily.new_users（那里 0 是对的）。
    //
    // 关键：向量是**逐级取交集**，不是各步各自 distinct。
    //   S_1 = T_1,  S_k = S_{k-1} ∩ T_k
    // 各步独立去重会得到"当天支付的人不一定当天浏览过"的非单调序列，画出来是个
    // 狐狸头形状的怪漏斗，而且 users 不递减 —— 那是 bug 不是数据特征。
    c.spark.sql(s"""
      SELECT dt, window_days, user_id,
        MAX(CASE WHEN step_no = 1 THEN 1 ELSE 0 END) AS s1,
        MAX(CASE WHEN step_no = 2 THEN 1 ELSE 0 END) AS s2,
        MAX(CASE WHEN step_no = 3 THEN 1 ELSE 0 END) AS s3,
        MAX(CASE WHEN step_no = 4 THEN 1 ELSE 0 END) AS s4,
        MAX(CASE WHEN step_no = 5 THEN 1 ELSE 0 END) AS s5
      FROM (
        SELECT c.dt AS dt, c.window_days AS window_days, f.user_id AS user_id, f.step_no AS step_no
        FROM __combos c
        JOIN ${c.dwdT("dwd_funnel_step")} f ON f.dt BETWEEN c.start_dt AND c.dt
        WHERE f.step_no BETWEEN 2 AND 5
        UNION ALL
        SELECT c.dt, c.window_days, u.user_id, CAST(1 AS TINYINT)
        FROM __combos c
        JOIN ${c.dwdT("dwd_user")} u ON u.register_dt <= c.dt
      ) z
      GROUP BY dt, window_days, user_id
    """).createOrReplaceTempView("__fmem")

    // s1..s5 是 0/1 标志，乘起来就是"同时命中这些步"；逐级累乘得到链式交集的人数。
    // 用 __combos 左连接把"窗口内一个用户都没有"的 (dt,window) 补成全 0，漏斗不会缺步。
    c.spark.sql(s"""
      SELECT cb.dt AS dt, cb.window_days AS window_days,
        COALESCE(fc.c1, 0) AS c1, COALESCE(fc.c2, 0) AS c2, COALESCE(fc.c3, 0) AS c3,
        COALESCE(fc.c4, 0) AS c4, COALESCE(fc.c5, 0) AS c5
      FROM (SELECT DISTINCT dt, window_days FROM __combos) cb
      LEFT JOIN (
        SELECT dt, window_days,
          SUM(s1)               AS c1,
          SUM(s1 * s2)          AS c2,
          SUM(s1 * s2 * s3)     AS c3,
          SUM(s1 * s2 * s3 * s4)            AS c4,
          SUM(s1 * s2 * s3 * s4 * s5)       AS c5
        FROM __fmem GROUP BY dt, window_days
      ) fc ON cb.dt = fc.dt AND cb.window_days = fc.window_days
    """).createOrReplaceTempView("__fcount")

    c.spark.sql(s"""
      SELECT dt, window_days, CAST(1 AS TINYINT) AS step_no, '${STEP_NAMES(0)}' AS step_name, c1 AS users, c1 AS base FROM __fcount
      UNION ALL SELECT dt, window_days, CAST(2 AS TINYINT), '${STEP_NAMES(1)}', c2, c1 FROM __fcount
      UNION ALL SELECT dt, window_days, CAST(3 AS TINYINT), '${STEP_NAMES(2)}', c3, c1 FROM __fcount
      UNION ALL SELECT dt, window_days, CAST(4 AS TINYINT), '${STEP_NAMES(3)}', c4, c1 FROM __fcount
      UNION ALL SELECT dt, window_days, CAST(5 AS TINYINT), '${STEP_NAMES(4)}', c5, c1 FROM __fcount
    """).createOrReplaceTempView("__fsteps")

    // step_rate 分母是上一步；第 1 步没有上一步，用 base（=自身）兜底得到 1.0。
    // overall_rate 分母恒为第 1 步。
    c.spark.sql(s"""
      SELECT window_days, step_no, step_name, users, step_rate, overall_rate, dt
      FROM (
        SELECT dt, window_days, step_no, step_name, users,
          CAST(CASE WHEN COALESCE(prev_users, base) > 0 THEN users / COALESCE(prev_users, base) ELSE 0 END AS DECIMAL(9,6)) AS step_rate,
          CAST(CASE WHEN base > 0 THEN users / base ELSE 0 END AS DECIMAL(9,6)) AS overall_rate
        FROM (
          SELECT *, LAG(users) OVER (PARTITION BY dt, window_days ORDER BY step_no) AS prev_users
          FROM __fsteps
        ) a
      ) b
    """).createOrReplaceTempView("__funnel")

    writePart(c, "ads_funnel_daily", ddlFunnel(c.ads), FUNNEL_COLS, "__funnel")
  }

  // ===========================================================================
  // 4. 分布
  // ===========================================================================
  private val DIST_COLS = Seq(
    "window_days", "subject", "dimension", "dimension_cn", "bucket", "bucket_order", "users", "ratio")

  private def buildDistribution(c: Ctx): Unit = {
    c.requireTable(c.dwsT("dws_user_daily"), "先跑 DwsBuildJob（dws_user_daily）")
    c.requireTable(c.dwdT("dwd_order"),      "先跑 DwdBuildJob --tables order")
    c.requireTable(c.dwdT("dwd_user"),       "先跑 DwdBuildJob --tables user")
    println(s"[AdsBuildJob] === ads_distribution ===")

    // 分母口径统一为"窗口内活跃过的用户"（dws_user_daily 里有行的人），各维度共用，
    // 于是同一 (dt,window,subject) 下不同 dimension 的 ratio 分母一致、可横向比较。
    // 分类维度（city 等）的值取自 dwd_user 快照，但**人群仍限定在窗口活跃用户**，
    // 否则分母会变成全量 100 万、窗口就没意义了。
    c.spark.sql(s"""
      SELECT c.dt AS dt, c.window_days AS window_days, d.user_id AS user_id,
             d.dt AS act_dt, d.active_hour AS active_hour,
             -- 12 类事件之和（10 个数据集原生 + login + order）。少一列，
             -- "事件次数"这个分布桶就系统性偏低，而标签写的是"窗口内事件总数"。
             (COALESCE(d.pv, 0) + COALESCE(d.click_cnt, 0) + COALESCE(d.scroll_cnt, 0) + COALESCE(d.search_cnt, 0)
              + COALESCE(d.filter_change_cnt, 0)
              + COALESCE(d.add_cart_cnt, 0) + COALESCE(d.form_submit_cnt, 0)
              + COALESCE(d.pay_event_cnt, 0) + COALESCE(d.refund_event_cnt, 0)
              + COALESCE(d.js_error_cnt, 0)
              + COALESCE(d.login_cnt, 0) + COALESCE(d.order_event_cnt, 0)) AS ev_row
      FROM __combos_dist c
      JOIN ${c.dwsT("dws_user_daily")} d ON d.dt BETWEEN c.start_dt AND c.dt
    """).createOrReplaceTempView("__pu")

    c.spark.sql("SELECT DISTINCT dt, window_days, user_id FROM __pu").createOrReplaceTempView("__pop")
    c.spark.sql("SELECT dt, window_days, COUNT(*) AS total FROM __pop GROUP BY dt, window_days")
      .createOrReplaceTempView("__tot")

    c.spark.sql("SELECT dt, window_days, user_id, COUNT(DISTINCT act_dt) AS active_days FROM __pu GROUP BY dt, window_days, user_id")
      .createOrReplaceTempView("__ad")
    c.spark.sql("SELECT dt, window_days, user_id, SUM(ev_row) AS event_cnt FROM __pu GROUP BY dt, window_days, user_id")
      .createOrReplaceTempView("__ec")

    // 活跃时段：一个用户在一个窗口里可能跨多个小时活跃。为了让"每人恰好落一个桶"
    // （ratio 之和 ≈ 1），给每人取**活跃天数最多的那个小时**（并列取小时小者，保证可重放）。
    // 不这么做的话，跨时段用户会被计进多个桶，占比之和 > 1。
    c.spark.sql(s"""
      SELECT dt, window_days, user_id, active_hour FROM (
        SELECT dt, window_days, user_id, active_hour,
          ROW_NUMBER() OVER (PARTITION BY dt, window_days, user_id ORDER BY cnt DESC, active_hour ASC) AS rn
        FROM (
          SELECT dt, window_days, user_id, active_hour, COUNT(*) AS cnt
          FROM __pu GROUP BY dt, window_days, user_id, active_hour
        ) a
      ) z WHERE rn = 1
    """).createOrReplaceTempView("__ah")

    // 消费金额：左连接到窗口活跃人群，没有支付订单的人补 0 —— 落进"0元(未消费)"桶，
    // 而不是从分布里消失（消失会让各桶之和小于总人数，前端百分比加起来不到 100%）。
    c.spark.sql(s"""
      SELECT p.dt AS dt, p.window_days AS window_days, p.user_id AS user_id,
             COALESCE(o.amount, CAST(0 AS DECIMAL(18,2))) AS amount
      FROM __pop p
      LEFT JOIN (
        SELECT c.dt AS dt, c.window_days AS window_days, od.user_id AS user_id, SUM(od.actual_amount) AS amount
        FROM __combos_dist c
        JOIN ${c.dwdT("dwd_order")} od ON od.dt BETWEEN c.start_dt AND c.dt
        WHERE od.is_paid
        GROUP BY c.dt, c.window_days, od.user_id
      ) o ON p.dt = o.dt AND p.window_days = o.window_days AND p.user_id = o.user_id
    """).createOrReplaceTempView("__amt")

    c.spark.sql(s"""
      SELECT p.dt AS dt, p.window_days AS window_days, p.user_id AS user_id,
             COALESCE(NULLIF(u.device_type, ''), '未知')      AS device_type,
             COALESCE(NULLIF(u.city, ''), '未知')             AS city,
             COALESCE(NULLIF(u.register_channel, ''), '未知') AS register_channel,
             COALESCE(NULLIF(u.age_band, ''), '未知')         AS age_band
      FROM __pop p
      LEFT JOIN ${c.dwdT("dwd_user")} u ON p.user_id = u.user_id
    """).createOrReplaceTempView("__cat")

    c.spark.sql("""
      SELECT '1天' AS bucket, 1 AS bucket_order
      UNION ALL SELECT '2-3天', 2 UNION ALL SELECT '4-7天', 3 UNION ALL SELECT '8-14天', 4
      UNION ALL SELECT '15-30天', 5 UNION ALL SELECT '30天以上', 6
    """).createOrReplaceTempView("__b_days")
    c.spark.sql("""
      SELECT '1-10' AS bucket, 1 AS bucket_order
      UNION ALL SELECT '11-50', 2 UNION ALL SELECT '51-200', 3
      UNION ALL SELECT '201-1000', 4 UNION ALL SELECT '1000以上', 5
    """).createOrReplaceTempView("__b_ev")
    c.spark.sql("""
      SELECT '0元(未消费)' AS bucket, 1 AS bucket_order
      UNION ALL SELECT '1-50元', 2 UNION ALL SELECT '50-200元', 3
      UNION ALL SELECT '200-500元', 4 UNION ALL SELECT '500-1000元', 5 UNION ALL SELECT '1000元以上', 6
    """).createOrReplaceTempView("__b_amt")
    // 活跃时段是 UTC 小时（数据集全程 UTC，不转本地时区）。
    c.spark.sql("SELECT h FROM (SELECT explode(sequence(0, 23)) AS h) z").createOrReplaceTempView("__b_hour")

    // 固定分桶维度：先把桶清单 CROSS JOIN 到"出现过的 (dt,window)"上，再左连接计数，
    // 这样空桶也会输出一行（计数 0），前端画柱状图的坐标轴才稳定。
    // 分类维度：桶 = 取值本身，bucket_order = 按人数降序的稠密序号 —— 前端直接按它排，
    // 不必去给中文/城市名做字符串排序（那是错的）。
    val dimBranches = Seq(
      s"""
        SELECT t.dt AS dt, t.window_days AS window_days, 'user' AS subject, 'active_days' AS dimension,
               '活跃天数' AS dimension_cn, b.bucket AS bucket, b.bucket_order AS bucket_order, COALESCE(x.users, 0) AS users
        FROM (SELECT DISTINCT dt, window_days FROM __pop) t
        CROSS JOIN __b_days b
        LEFT JOIN (
          SELECT dt, window_days, bucket, COUNT(*) AS users FROM (
            SELECT dt, window_days,
              CASE WHEN active_days = 1 THEN '1天' WHEN active_days <= 3 THEN '2-3天' WHEN active_days <= 7 THEN '4-7天'
                   WHEN active_days <= 14 THEN '8-14天' WHEN active_days <= 30 THEN '15-30天' ELSE '30天以上' END AS bucket
            FROM __ad
          ) a GROUP BY dt, window_days, bucket
        ) x ON t.dt = x.dt AND t.window_days = x.window_days AND b.bucket = x.bucket
      """,
      s"""
        SELECT t.dt AS dt, t.window_days AS window_days, 'user' AS subject, 'event_cnt' AS dimension,
               '事件次数' AS dimension_cn, b.bucket AS bucket, b.bucket_order AS bucket_order, COALESCE(x.users, 0) AS users
        FROM (SELECT DISTINCT dt, window_days FROM __pop) t
        CROSS JOIN __b_ev b
        LEFT JOIN (
          SELECT dt, window_days, bucket, COUNT(*) AS users FROM (
            SELECT dt, window_days,
              CASE WHEN event_cnt <= 10 THEN '1-10' WHEN event_cnt <= 50 THEN '11-50' WHEN event_cnt <= 200 THEN '51-200'
                   WHEN event_cnt <= 1000 THEN '201-1000' ELSE '1000以上' END AS bucket
            FROM __ec
          ) a GROUP BY dt, window_days, bucket
        ) x ON t.dt = x.dt AND t.window_days = x.window_days AND b.bucket = x.bucket
      """,
      s"""
        SELECT t.dt AS dt, t.window_days AS window_days, 'user' AS subject, 'amount' AS dimension,
               '消费金额' AS dimension_cn, b.bucket AS bucket, b.bucket_order AS bucket_order, COALESCE(x.users, 0) AS users
        FROM (SELECT DISTINCT dt, window_days FROM __pop) t
        CROSS JOIN __b_amt b
        LEFT JOIN (
          SELECT dt, window_days, bucket, COUNT(*) AS users FROM (
            SELECT dt, window_days,
              CASE WHEN amount = 0 THEN '0元(未消费)' WHEN amount < 50 THEN '1-50元' WHEN amount < 200 THEN '50-200元'
                   WHEN amount < 500 THEN '200-500元' WHEN amount < 1000 THEN '500-1000元' ELSE '1000元以上' END AS bucket
            FROM __amt
          ) a GROUP BY dt, window_days, bucket
        ) x ON t.dt = x.dt AND t.window_days = x.window_days AND b.bucket = x.bucket
      """,
      s"""
        SELECT t.dt AS dt, t.window_days AS window_days, 'user' AS subject, 'active_hour' AS dimension,
               '活跃时段' AS dimension_cn,
               concat(lpad(CAST(b.h AS STRING), 2, '0'), '时') AS bucket, b.h AS bucket_order, COALESCE(x.users, 0) AS users
        FROM (SELECT DISTINCT dt, window_days FROM __pop) t
        CROSS JOIN __b_hour b
        LEFT JOIN (
          SELECT dt, window_days, active_hour, COUNT(*) AS users FROM __ah GROUP BY dt, window_days, active_hour
        ) x ON t.dt = x.dt AND t.window_days = x.window_days AND b.h = x.active_hour
      """,
      catBranch("device_type", "设备类型", "device_type"),
      catBranch("city", "城市", "city"),
      catBranch("register_channel", "注册渠道", "register_channel"),
      catBranch("age_band", "年龄区间", "age_band"))

    c.spark.sql(dimBranches.mkString(" UNION ALL ")).createOrReplaceTempView("__dist_raw")

    c.spark.sql(s"""
      SELECT r.dt AS dt, r.window_days AS window_days, r.subject AS subject, r.dimension AS dimension,
             r.dimension_cn AS dimension_cn, r.bucket AS bucket, r.bucket_order AS bucket_order, r.users AS users,
             CAST(CASE WHEN t.total > 0 THEN r.users / t.total ELSE 0 END AS DECIMAL(9,6)) AS ratio
      FROM __dist_raw r
      JOIN __tot t ON r.dt = t.dt AND r.window_days = t.window_days
    """).createOrReplaceTempView("__distribution")

    writePart(c, "ads_distribution", ddlDistribution(c.ads), DIST_COLS, "__distribution")
  }

  /** 分类维度的一个分支：桶=取值，bucket_order=人数降序稠密序号。 */
  private def catBranch(dimension: String, dimensionCn: String, col: String): String = s"""
      SELECT dt, window_days, 'user' AS subject, '$dimension' AS dimension, '$dimensionCn' AS dimension_cn,
             $col AS bucket,
             ROW_NUMBER() OVER (PARTITION BY dt, window_days ORDER BY users DESC, $col ASC) AS bucket_order,
             users AS users
      FROM (SELECT dt, window_days, $col, COUNT(*) AS users FROM __cat GROUP BY dt, window_days, $col) z
    """

  // ===========================================================================
  // 5. 排行榜
  // ===========================================================================
  private val LB_COLS = Seq(
    "period", "board", "board_cn", "dim_key", "dim_name",
    "metric_value", "metric_unit", "rank", "prev_rank", "rank_delta")

  private def buildLeaderboard(c: Ctx, periods: Seq[String], topN: Int): Unit = {
    c.requireTable(c.dwdT("dwd_order"),      "先跑 DwdBuildJob --tables order")
    c.requireTable(c.dwdT("dwd_order_item"), "先跑 DwdBuildJob --tables order_item")
    c.requireTable(c.dwdT("dwd_user"),       "先跑 DwdBuildJob --tables user")
    c.requireTable(c.dwdT("dwd_restaurant"), "先跑 DwdBuildJob --tables restaurant")
    c.requireTable(c.dwdT("dwd_menu_item"),  "先跑 DwdBuildJob --tables menu_item")
    println(s"[AdsBuildJob] === ads_leaderboard（periods=${periods.mkString(",")}）===")

    // "日 -> 周期起始"映射。week 用 date_trunc('week', d)：Spark 的 WEEK 截断以
    // **周一**为首日（不是周日），所以 dt 就是"该周周一"，与 DDL 注释一致。
    // 周期起始可能早于 --dt-from（当 dtFrom 落在周中），但下面 join __days 时只会
    // 聚合到区间内的天，最多让首个周期是"半截周期"，这是可接受的。
    val pms: Seq[(String, String)] = periods.map { p =>
      val pstart = p match {
        case "day"   => "dt"
        case "week"  => "CAST(date_trunc('week', dt) AS DATE)"
        case "month" => "CAST(date_trunc('month', dt) AS DATE)"
      }
      val v = s"__pm_$p"
      c.spark.sql(s"SELECT dt AS day_dt, $pstart AS pstart FROM __days").createOrReplaceTempView(v)
      (p, v)
    }

    // 每个 branch 都必须保证 dim_key 非 NULL —— MySQL 侧 ads_leaderboard.dim_key 是
    // NOT NULL 且在主键里，一行 NULL 会让**整张表**的 JDBC 批插入失败：
    //   java.sql.BatchUpdateException: Column 'dim_key' cannot be null
    // （2026-11-30 实测：ads-to-mysql 的 9 张表里这一张整表同步失败，其余正常。）
    //
    // 来源是身份缺失，不是 SQL 写错：dwd_order.user_id 在设备下单、id-map 又没补回时
    // 保持 NULL（见 DwdBuildJob.buildOrder）。这类订单**无法归到人**，把它们汇总成一个
    // "匿名" 条目会把几百万互不相关的用户凑成一个假的"大R"，所以正确做法是从按人的
    // 榜单里**排除**，而不是 coalesce 成占位符 —— 这和 city_gmv 用 '未知' 不同：
    // 城市缺失仍是一笔真实交易的地理归属，用户缺失则根本不知道是谁。
    // 同理，restaurant_id / item_id 为空的订单行也进不了各自的实体榜。
    val branch = (sql: String) => sql
    val boardSqls = pms.flatMap { case (p, pm) => Seq(
      branch(s"""
        SELECT '$p' AS period, m.pstart AS pstart, 'user_amount' AS board, '大R消费榜' AS board_cn,
               o.user_id AS dim_key, COALESCE(u.nickname, o.user_id) AS dim_name,
               CAST(SUM(o.actual_amount) AS DECIMAL(20,4)) AS metric_value, '元' AS metric_unit
        FROM ${c.dwdT("dwd_order")} o
        JOIN $pm m ON o.dt = m.day_dt
        LEFT JOIN ${c.dwdT("dwd_user")} u ON o.user_id = u.user_id
        WHERE o.is_paid AND NULLIF(o.user_id, '') IS NOT NULL
        GROUP BY m.pstart, o.user_id, u.nickname
      """),
      branch(s"""
        SELECT '$p', m.pstart, 'user_order_cnt', '下单次数榜',
               o.user_id, COALESCE(u.nickname, o.user_id),
               CAST(COUNT(*) AS DECIMAL(20,4)), '单'
        FROM ${c.dwdT("dwd_order")} o
        JOIN $pm m ON o.dt = m.day_dt
        LEFT JOIN ${c.dwdT("dwd_user")} u ON o.user_id = u.user_id
        WHERE NULLIF(o.user_id, '') IS NOT NULL
        GROUP BY m.pstart, o.user_id, u.nickname
      """),
      branch(s"""
        SELECT '$p', m.pstart, 'restaurant_gmv', '餐厅 GMV 榜',
               o.restaurant_id, COALESCE(r.restaurant_name, o.restaurant_id),
               CAST(SUM(o.actual_amount) AS DECIMAL(20,4)), '元'
        FROM ${c.dwdT("dwd_order")} o
        JOIN $pm m ON o.dt = m.day_dt
        LEFT JOIN ${c.dwdT("dwd_restaurant")} r ON o.restaurant_id = r.restaurant_id
        WHERE o.is_paid AND NULLIF(o.restaurant_id, '') IS NOT NULL
        GROUP BY m.pstart, o.restaurant_id, r.restaurant_name
      """),
      branch(s"""
        SELECT '$p', m.pstart, 'city_gmv', '城市 GMV 榜',
               COALESCE(NULLIF(o.city, ''), '未知'), COALESCE(NULLIF(o.city, ''), '未知'),
               CAST(SUM(o.actual_amount) AS DECIMAL(20,4)), '元'
        FROM ${c.dwdT("dwd_order")} o
        JOIN $pm m ON o.dt = m.day_dt
        WHERE o.is_paid
        GROUP BY m.pstart, COALESCE(NULLIF(o.city, ''), '未知')
      """),
      // 菜品销量榜口径 = 下单份数（含未支付/已取消的订单行）—— 数据集里 order_item 只跟
      // 订单走，没有支付标记；要"净销量"得再 join dwd_order，本作业不做这层。
      branch(s"""
        SELECT '$p', m.pstart, 'item_sales', '菜品销量榜',
               i.item_id, COALESCE(mi.item_name, i.item_id),
               CAST(SUM(i.quantity) AS DECIMAL(20,4)), '份'
        FROM ${c.dwdT("dwd_order_item")} i
        JOIN $pm m ON i.dt = m.day_dt
        LEFT JOIN ${c.dwdT("dwd_menu_item")} mi ON i.item_id = mi.item_id
        WHERE NULLIF(i.item_id, '') IS NOT NULL
        GROUP BY m.pstart, i.item_id, mi.item_name
      """))
    }

    c.spark.sql(boardSqls.mkString(" UNION ALL ")).createOrReplaceTempView("__lb_raw")

    // 名次：按指标降序。并列时用 dim_key 升序兜底，保证同一份输入两次跑名次一致
    // （否则 prev_rank / rank_delta 会随机抖动，看起来像榜单在乱跳）。
    val ranked = c.spark.table("__lb_raw")
      .withColumn("rank", row_number().over(
        Window.partitionBy("period", "pstart", "board")
          .orderBy(col("metric_value").desc, col("dim_key").asc)))
      .filter(col("rank") <= topN)

    // 上一期：把当前期整体平移一个周期长度去自连接，而不是去读上一次跑的输出。
    // day 平一天、week 平七天、month 平一个月；平移后的 pstart 若不在本次区间里
    // （第一个周期）就连接不上，prev_rank 自然是 NULL = 新上榜。
    val shifted = ranked.withColumn("prev_pstart",
      when(col("period") === "day", date_sub(col("pstart"), 1))
        .when(col("period") === "week", date_sub(col("pstart"), 7))
        .otherwise(add_months(col("pstart"), -1)))

    val prev = ranked.select(
      col("period").as("pv_period"), col("board").as("pv_board"), col("dim_key").as("pv_dim_key"),
      col("pstart").as("pv_join_dt"), col("rank").as("pv_rank"))

    val joined = shifted.join(prev,
      shifted("period") === prev("pv_period") &&
        shifted("board") === prev("pv_board") &&
        shifted("dim_key") === prev("pv_dim_key") &&
        shifted("prev_pstart") === prev("pv_join_dt"), "left")

    joined.select(
      col("pstart").as("dt"), col("period").as("period"), col("board").as("board"),
      col("board_cn").as("board_cn"), col("dim_key").as("dim_key"), col("dim_name").as("dim_name"),
      col("metric_value").as("metric_value"), col("metric_unit").as("metric_unit"),
      col("rank").as("rank"), col("pv_rank").as("prev_rank"),
      // prev_rank 为 NULL 时（新上榜）减法自动得到 NULL，前端显示 "new"。
      (col("pv_rank") - col("rank")).as("rank_delta")
    ).createOrReplaceTempView("__leaderboard")

    // 三种 period 已在上面合成一个 DataFrame，这里只 INSERT 一次 —— 一次覆盖所有
    // 要覆盖的 dt，不会出现 week 把 day 的同 dt 分区清掉的问题（见对象头注释）。
    writePart(c, "ads_leaderboard", ddlLeaderboard(c.ads), LB_COLS, "__leaderboard")
  }

  // ===========================================================================
  // 6. 留存队列（快照，无分区）
  // ===========================================================================
  private val RETENTION_COLS = Seq("cohort_date", "day_n", "cohort_size", "retained_users", "retention_rate")

  private def buildRetention(c: Ctx, minCohort: Int): Unit = {
    c.requireTable(c.dwsT("dws_user_retention"), "先跑 DwsBuildJob（dws_user_retention）")
    println(s"[AdsBuildJob] === ads_retention_cohort ===")

    // 队列日期 = 首次活跃日（dws_user_retention.first_active_date），第 0 日在定义上
    // 等于整个队列，所以 day_0 的 retained_users = cohort_size。d1/d3/... 是各队列
    // 在第 N 日仍活跃的用户数之和 —— 每人都必须先是该队列成员，于是 retained <= size
    // 在构造上成立；下面仍会断言一次（见下）。
    c.spark.sql(s"""
      SELECT cohort_date, day_n, cohort_size, retained_users,
        CAST(CASE WHEN cohort_size > 0 THEN retained_users / cohort_size ELSE 0 END AS DECIMAL(9,6)) AS retention_rate
      FROM (
        SELECT co.first_active_date AS cohort_date, x.day_n AS day_n, co.cohort_size AS cohort_size,
          CASE x.day_n WHEN 0 THEN co.cohort_size WHEN 1 THEN co.d1 WHEN 3 THEN co.d3
                       WHEN 7 THEN co.d7 WHEN 14 THEN co.d14 ELSE co.d30 END AS retained_users
        FROM (
          SELECT first_active_date, COUNT(*) AS cohort_size,
            SUM(COALESCE(d1, 0))  AS d1,  SUM(COALESCE(d3, 0))  AS d3,  SUM(COALESCE(d7, 0))  AS d7,
            SUM(COALESCE(d14, 0)) AS d14, SUM(COALESCE(d30, 0)) AS d30
          FROM ${c.dwsT("dws_user_retention")}
          GROUP BY first_active_date
        ) co
        LATERAL VIEW explode(array(0, 1, 3, 7, 14, 30)) x AS day_n
      ) z
    """).createOrReplaceTempView("__retention")

    writeSnap(c, "ads_retention_cohort", ddlRetention(c.ads), RETENTION_COLS, "__retention")

    // 硬断言：留存人数不可能超过队列规模。超了说明 day_n 的口径把队列外的人也算了进来
    // （比如按活跃日而非首活日分队列），会画出一条 >100% 的留存曲线。宁可作业红。
    val bad = c.spark.sql(s"SELECT COUNT(*) FROM ${c.adsT("ads_retention_cohort")} WHERE retained_users > cohort_size")
      .collect()(0).getLong(0)
    if (bad > 0)
      throw new IllegalStateException(
        s"ads_retention_cohort 有 $bad 行 retained_users > cohort_size —— 队列口径错了（retained 必须是 cohort 的子集）")

    // 小队列照样输出，但报一声：几十个人的队列留存率波动极大，前端别当趋势看。
    val small = c.spark.sql(s"SELECT COUNT(DISTINCT cohort_date) FROM ${c.adsT("ads_retention_cohort")} WHERE cohort_size < $minCohort")
      .collect()(0).getLong(0)
    println(s"[AdsBuildJob]   注意：$small 个队列规模 < $minCohort，留存率噪声大（仍保留输出）")
    c.notes += s"$small 个队列 < $minCohort（噪声大，未过滤）"
  }

  // ===========================================================================
  // 7. 点击热力网格
  // ===========================================================================
  private val CLICK_COLS = Seq("placement", "grid_x", "grid_y", "grid_size", "clicks", "users")

  private def buildClickGrid(c: Ctx, gridSize: Int): Unit = {
    c.requireTable(c.dwdT("dwd_ad_event"), "先跑 DwdBuildJob --tables ad_event")
    println(s"[AdsBuildJob] === ads_click_grid（grid_size=$gridSize）===")

    // 原始点击坐标是 CSS 像素，视口宽高各不相同 —— 手机上的 x=375 和桌面上的 x=375
    // 完全不是同一个位置，直接按像素分桶会得到一个没有意义的偏态热力图。所以先除以
    // 视口宽高归一化到 0..1，再乘以网格数分桶。这正是本表存"归一化网格"而不是原始
    // 坐标的全部理由。
    // viewport_width>0 是硬条件（除零）；click_x/y 为空、viewport_height<=0 的行也排掉，
    // 否则 grid_y 会是 NULL，落库时那行毫无用处。
    c.spark.sql(s"""
      SELECT placement, grid_x, grid_y, grid_size, clicks, users, dt
      FROM (
        SELECT dt, placement,
          least($gridSize - 1, CAST(CAST(click_x AS DOUBLE) / viewport_width  * $gridSize AS INT)) AS grid_x,
          least($gridSize - 1, CAST(CAST(click_y AS DOUBLE) / viewport_height * $gridSize AS INT)) AS grid_y,
          $gridSize AS grid_size,
          COUNT(*)                  AS clicks,
          COUNT(DISTINCT user_id)   AS users
        FROM ${c.dwdT("dwd_ad_event")}
        WHERE ${c.dtRange("")}
          AND is_click
          AND click_x IS NOT NULL AND click_y IS NOT NULL
          AND viewport_width > 0 AND viewport_height > 0
        GROUP BY dt, placement,
          least($gridSize - 1, CAST(CAST(click_x AS DOUBLE) / viewport_width  * $gridSize AS INT)),
          least($gridSize - 1, CAST(CAST(click_y AS DOUBLE) / viewport_height * $gridSize AS INT))
      ) t
    """).createOrReplaceTempView("__click_grid")

    // 注意：MySQL DDL 里这一表的第 2 列当前写作 page_name，需要改成 placement 才能对上。
    writePart(c, "ads_click_grid", ddlClickGrid(c.ads), CLICK_COLS, "__click_grid")
  }

  // ===========================================================================
  // 8. 元数据（前端下拉）
  // ===========================================================================
  private def buildMeta(c: Ctx): Unit = {
    println(s"[AdsBuildJob] === ads_dimension_meta / ads_board_meta ===")

    // 行集合必须与上面真正实现的维度 / 榜单**逐条对应**：前端拿它渲染下拉，
    // 多一行就是点进去空图，少一行就是新维度藏起来了。加维度时两处一起改。
    c.spark.sql("""
      SELECT 'user' AS subject, 'active_days' AS dimension, '活跃天数' AS dimension_cn,
             '天' AS bucket_unit, '窗口内活跃天数：1 / 2-3 / 4-7 / 8-14 / 15-30 / 30+' AS remark
      UNION ALL SELECT 'user', 'event_cnt', '事件次数', '次', '窗口内事件总数：1-10 / 11-50 / 51-200 / 201-1000 / 1000+'
      UNION ALL SELECT 'user', 'amount', '消费金额', '元', '窗口内支付金额：0 / 1-50 / 50-200 / 200-500 / 500-1000 / 1000+'
      UNION ALL SELECT 'user', 'active_hour', '活跃时段', '时', '出现次数最多的那个小时（0-23 时）'
      UNION ALL SELECT 'user', 'device_type', '设备类型', '', '手机 / 电脑 / 平板'
      UNION ALL SELECT 'user', 'city', '城市', '', '用户所在城市'
      UNION ALL SELECT 'user', 'register_channel', '注册渠道', '', '注册来源渠道'
      UNION ALL SELECT 'user', 'age_band', '年龄区间', '', '按出生年份推算的年龄段'
    """).createOrReplaceTempView("__dim_meta")

    c.spark.sql("""
      SELECT 'user_amount' AS board, '大R消费榜' AS board_cn, '元' AS metric_unit, CAST(1 AS TINYINT) AS sort_desc
      UNION ALL SELECT 'user_order_cnt', '下单次数榜', '单', CAST(1 AS TINYINT)
      UNION ALL SELECT 'restaurant_gmv', '餐厅 GMV 榜', '元', CAST(1 AS TINYINT)
      UNION ALL SELECT 'city_gmv', '城市 GMV 榜', '元', CAST(1 AS TINYINT)
      UNION ALL SELECT 'item_sales', '菜品销量榜', '份', CAST(1 AS TINYINT)
    """).createOrReplaceTempView("__board_meta")

    writeSnap(c, "ads_dimension_meta", ddlDimensionMeta(c.ads), Seq("subject", "dimension", "dimension_cn", "bucket_unit", "remark"), "__dim_meta")
    writeSnap(c, "ads_board_meta", ddlBoardMeta(c.ads), Seq("board", "board_cn", "metric_unit", "sort_desc"), "__board_meta")
  }

  // ===========================================================================
  // 表壳（列顺序 = 同一文件里 *_COLS 的顺序；两边必须一起改，ensureTable 会拦漂移）
  // ===========================================================================
  private def ddlOverview(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_overview_daily (
      pv BIGINT, sessions BIGINT, dau BIGINT, new_users BIGINT, order_users BIGINT,
      order_cnt BIGINT, pay_users BIGINT, pay_cnt BIGINT, gmv DECIMAL(18,2),
      arpu DECIMAL(12,2), aov DECIMAL(12,2), refund_cnt BIGINT
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlEvent(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_event_daily (
      event_name STRING, pv BIGINT, uv BIGINT, device_uv BIGINT, sessions BIGINT,
      events_per_user DECIMAL(12,4)
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlFunnel(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_funnel_daily (
      window_days INT, step_no TINYINT, step_name STRING, users BIGINT,
      step_rate DECIMAL(9,6), overall_rate DECIMAL(9,6)
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlDistribution(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_distribution (
      window_days INT, subject STRING, dimension STRING, dimension_cn STRING,
      bucket STRING, bucket_order INT, users BIGINT, ratio DECIMAL(9,6)
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlLeaderboard(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_leaderboard (
      period STRING, board STRING, board_cn STRING, dim_key STRING, dim_name STRING,
      metric_value DECIMAL(20,4), metric_unit STRING, `rank` INT, prev_rank INT, rank_delta INT
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlRetention(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_retention_cohort (
      cohort_date DATE, day_n INT, cohort_size BIGINT, retained_users BIGINT,
      retention_rate DECIMAL(9,6)
    ) USING ORC"""

  private def ddlClickGrid(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_click_grid (
      placement STRING, grid_x INT, grid_y INT, grid_size INT, clicks BIGINT, users BIGINT
    ) USING ORC PARTITIONED BY (dt DATE)"""

  private def ddlDimensionMeta(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_dimension_meta (
      subject STRING, dimension STRING, dimension_cn STRING, bucket_unit STRING, remark STRING
    ) USING ORC"""

  private def ddlBoardMeta(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.ads_board_meta (
      board STRING, board_cn STRING, metric_unit STRING, sort_desc TINYINT
    ) USING ORC"""
}
