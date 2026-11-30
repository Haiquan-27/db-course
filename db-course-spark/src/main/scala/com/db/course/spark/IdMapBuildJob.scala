package com.db.course.spark

import org.apache.spark.sql.SparkSession

/**
 * 设备 → 用户映射表：`dwd.dwd_id_map`（Hive 快照）+ `dim:id_map`（HBase）。
 *
 * 要解决的数据问题：数据集里约 15% 的会话 **没有 user_id**（`device_id` 一定有）。
 * 这些行为在"按用户"的所有口径里直接消失。但同一台设备只要在窗口内**曾经**带着
 * user_id 出现过，那次会话就把"这台设备是谁"告诉了系统 —— 这个信息可以算出来，
 * 而且应该算出来，而不是在 ETL 里把它们当脏数据丢掉。
 *
 * 一份规则，两处物化：
 *   - 批腿：`DwdBuildJob` 用 Hive 的 `dwd.dwd_id_map` 做 LEFT JOIN 补 user_id；
 *   - 实时腿：`DimEnrichmentFunction` 按 device_id 点查 HBase `dim:id_map` 盖章。
 *   规则只在这里写一遍，两个消费者读同一份结果。
 *
 * 规则（窗口内 `user_id` 非空的 events ∪ orders）：
 *
 *   SELECT device_id, user_id,
 *          MAX(event_time) AS last_seen, MIN(event_time) AS first_seen,
 *          COUNT(*)        AS evidence_cnt
 *   FROM (events ∪ orders) GROUP BY device_id, user_id
 *   -- 每台设备只留**最近一次**：row_number() OVER (PARTITION BY device_id
 *   --   ORDER BY last_seen DESC, evidence_cnt DESC, user_id) = 1
 *
 * 时间语义 = **全局最近一次**（用户确认的口径）：补回率最高。代价是给更早的事件
 * 用了"事件发生之后才知道的"登录信息，这是批维表的简化；同一台设备换人使用时，
 * 早先那个人的行为会被归到最近那个人。两者都写在文档里，不假装它没有。
 *
 * 覆盖率 = 上一次 `id-map` 跑过的窗口。实时腿只能补回"批腿已经见过"的设备 ——
 * 这是刻意的，不假装它是纯流式的 mapping。
 *
 * 前置：`DatasetToOdsJob` 跑完（本作业从 `ods.*` 读，不直接碰数据集）。
 *
 * 用法：
 *   spark-submit --class com.db.course.spark.IdMapBuildJob db-course-spark.jar \
 *     --dt-from 2025-11-26 --dt-to 2026-11-25 --ods-db ods --dwd-db dwd \
 *     --hbase-zk-quorum hbase-master-svc:2181
 */
object IdMapBuildJob {

  private val ID_MAP_COLS = Seq("device_id", "user_id", "last_seen", "first_seen", "evidence_cnt")

  /**
   * Hive 快照壳。不分区：它是"一张映射表"，不是事件流水 —— 分区的意义在于按天裁剪，
   * 而这里每个查询都是按 device_id 点查（具体是 join 时按 device_id 做 shuffle）。
   * `INSERT OVERWRITE` 整张重写，所以重跑同一个窗口幂等。
   */
  private def ddlIdMap(db: String) = s"""
    CREATE TABLE IF NOT EXISTS $db.dwd_id_map (
      device_id    STRING    COMMENT '设备 ID（映射的键；事件里一定存在）',
      user_id      STRING    COMMENT '该设备补出来的用户 ID',
      last_seen    TIMESTAMP COMMENT '窗口内该设备最近一次带 user_id 的行为时间',
      first_seen   TIMESTAMP COMMENT '窗口内该设备最早一次带 user_id 的行为时间',
      evidence_cnt BIGINT    COMMENT '窗口内该设备 → 该用户的证据条数'
    ) USING ORC"""

  def main(args: Array[String]): Unit = {
    val a = SparkSupport.parseArgs(args)
    val odsDb       = a.getOrElse("--ods-db", "ods")
    val dwdDb       = a.getOrElse("--dwd-db", "dwd")
    val zkQuorum    = a.getOrElse("--hbase-zk-quorum", "hbase-master-svc:2181")
    val znodeParent = a.getOrElse("--zookeeper-znode-parent", "/hbase")
    val sampleN     = a.getOrElse("--verify-sample", "5").toInt
    val mysqlUrl    = a.getOrElse("--mysql-url", "")
    val mysqlUser   = a.getOrElse("--mysql-user", "root")
    val mysqlPass   = a.getOrElse("--mysql-password", "root")
    val jobStartMs  = System.currentTimeMillis()

    val dtTo   = SparkSupport.parseDt(SparkSupport.required(a, "--dt-to"))
    val dtFrom = a.get("--dt-from").filter(_.trim.nonEmpty).map(SparkSupport.parseDt).getOrElse(dtTo)
    require(!dtFrom.isAfter(dtTo), s"--dt-from $dtFrom 晚于 --dt-to $dtTo")

    val spark = SparkSupport.session("IdMapBuildJob")
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $dwdDb")
      println(s"[IdMapBuildJob] === id-map（${dtFrom} .. ${dtTo}）===")
      require(spark.catalog.tableExists(s"$odsDb.events"),
        s"$odsDb.events 不存在 —— 先跑 dataset-to-ods")

      val inputRows = buildEvidence(spark, odsDb, dtFrom.toString, dtTo.toString)

      // ---- 聚合成一张映射表（Hive 侧的快照）----
      writeHiveSnapshot(spark, dwdDb)

      // ---- HBase 侧：rowkey = device_id，cf: user_id / last_seen / event_cnt ----
      // 值一律转字符串（HBaseBulkWriter 的约定）。时间用可读格式而不是毫秒数：
      // 点查排障时 `get 'dim:id_map', 'd_xxx'` 直接能看懂，不用再换算。
      val hbaseDf = spark.sql(s"""
        SELECT device_id, user_id,
               date_format(last_seen, 'yyyy-MM-dd HH:mm:ss') AS last_seen,
               CAST(evidence_cnt AS STRING)                  AS event_cnt
        FROM $dwdDb.dwd_id_map
      """)
      val written = HBaseBulkWriter.write(spark, hbaseDf, "dim:id_map", zkQuorum, znodeParent, "IdMapBuildJob")
      HBaseBulkWriter.verify(hbaseDf, "dim:id_map", Seq("user_id", "last_seen", "event_cnt"),
        zkQuorum, znodeParent, sampleN, "IdMapBuildJob")

      SparkSupport.recordStats(mysqlUrl, mysqlUser, mysqlPass,
        jobName = "IdMapBuildJob", dt = dtTo.toString,
        inputRows = inputRows, outputRows = written,
        targetStore = "hbase", durationMs = System.currentTimeMillis() - jobStartMs,
        summary = JobRunStatsWriter.summaryJson(
          "window" -> s"${dtFrom}..${dtTo}",
          "hive_table" -> s"$dwdDb.dwd_id_map",
          "hbase_table" -> "dim:id_map"))
    } finally {
      spark.stop()
    }
  }

  /**
   * 证据流：窗口内所有"设备 + 用户"出现过的地方。
   *
   * 为什么把 **orders 也算进来**：下单/支付是 user_id 最可靠的证据 —— 匿名浏览之后
   * 注册下单是很常见的一条路径。只用 events 会漏掉"第一次就是下单"的设备。
   *
   * 成本：events 按 dt 分区，谓词能裁剪；**orders 不按日期分区**，`to_date(create_time)`
   * 的过滤要整表扫一遍（5,940 万行 / 64 个分片）。整年窗口只跑一次，日常按 d7 增量。
   */
  private def buildEvidence(spark: SparkSession, odsDb: String, dtFrom: String, dtTo: String): Long = {
    spark.sql(s"""
      SELECT device_id, user_id, event_time
      FROM $odsDb.events
      WHERE dt BETWEEN DATE'$dtFrom' AND DATE'$dtTo'
        AND user_id    IS NOT NULL AND trim(user_id)    <> ''
        AND device_id  IS NOT NULL AND trim(device_id)  <> ''
      UNION ALL
      SELECT device_id, user_id, create_time AS event_time
      FROM $odsDb.orders
      WHERE to_date(create_time) BETWEEN DATE'$dtFrom' AND DATE'$dtTo'
        AND user_id    IS NOT NULL AND trim(user_id)    <> ''
        AND device_id  IS NOT NULL AND trim(device_id)  <> ''
    """).createOrReplaceTempView("__idmap_evidence")

    val rows = spark.sql("SELECT COUNT(*) FROM __idmap_evidence").collect()(0).getLong(0)
    println(s"[IdMapBuildJob]   证据 ${rows} 条（窗口内带 user_id 的 events + orders）")
    require(rows > 0, s"${dtFrom} .. ${dtTo} 的窗口里没有一条带 user_id 的行为 —— " +
      "窗口填错了？没有证据就只能得到空映射")
    rows
  }

  private def writeHiveSnapshot(spark: SparkSession, dwdDb: String): Unit = {
    // 两段：先按 (device, user) 聚合，再按设备取最近一次。
    // 不写成一条"GROUP BY 里套窗口函数"：聚合和窗口是 SQL 的两个阶段，
    // 挤在一起时 Spark 要么报错、要么靠隐式改写，读的人很难判断它到底算了什么。
    spark.sql("""
      SELECT device_id, user_id,
             MAX(event_time) AS last_seen,
             MIN(event_time) AS first_seen,
             COUNT(*)        AS evidence_cnt
      FROM __idmap_evidence
      GROUP BY device_id, user_id
    """).createOrReplaceTempView("__idmap_agg")

    // tie-break 三条依次是确定性的（最近时间 → 证据条数 → 字典序）：
    // 同一台设备同一天两个人各出现一次时，"最近"会打平；没有后面的平手规则，
    // Spark 每次运行给出的胜者可能不同，同一份输入跑两次得到两份映射 ——
    // "补数前后对不上"就是这么来的。
    spark.sql("""
      SELECT device_id, user_id, last_seen, first_seen, evidence_cnt
      FROM (
        SELECT device_id, user_id, last_seen, first_seen, evidence_cnt,
               row_number() OVER (PARTITION BY device_id
                                  ORDER BY last_seen DESC, evidence_cnt DESC, user_id ASC) AS rn
        FROM __idmap_agg
      ) t
      WHERE rn = 1
    """).createOrReplaceTempView("__idmap_latest")

    SparkSupport.ensureTable(spark, ddlIdMap(dwdDb), s"$dwdDb.dwd_id_map", ID_MAP_COLS)
    spark.sql(s"""
      INSERT OVERWRITE TABLE $dwdDb.dwd_id_map
      SELECT device_id, user_id, last_seen, first_seen, evidence_cnt
      FROM __idmap_latest
    """)

    val total = spark.table(s"$dwdDb.dwd_id_map").count()
    val users = spark.table(s"$dwdDb.dwd_id_map").select("user_id").distinct().count()
    println(s"[IdMapBuildJob]   $dwdDb.dwd_id_map 快照 $total 台设备 → $users 个用户")
  }
}
