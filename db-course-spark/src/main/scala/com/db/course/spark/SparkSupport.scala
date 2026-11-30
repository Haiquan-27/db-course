package com.db.course.spark

import java.sql.{Connection => JdbcConnection}
import java.time.{LocalDate, ZoneOffset}

import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession

/**
 * 各 Spark 作业共用的脚手架：参数解析、SparkSession 构造、运行统计。
 *
 * 这些代码原来在每个作业里各抄一份（8 个作业 × 40 行 --conf），抄错一行的后果是
 * 静默的：少一个 `spark.sql.sources.partitionOverwriteMode=dynamic`，单日补数就会把
 * 另外 364 天抹掉；少 `spark.sql.session.timeZone=UTC`，所有 dt 偏 8 小时。
 * 收敛到一处之后，"这套集群上的 Spark 该怎么起"只有一个答案。
 *
 * 不放进 `db-course-common`：那个模块是两个 Spring Boot 应用共享的（Lombok/Jackson
 * 那套），而这里是 Spark 专属 —— 放过去会让 API 应用平白拖进 Spark 依赖。
 */
object SparkSupport {

  /**
   * `--key value` 成对解析，`--flag`（后面不是另一个 --opt）解析成空串开关。
   *
   * 不能写成 `args.sliding(2, 2)`：那样 `--dry-run --tables users` 会把 `--tables`
   * 当成 `--dry-run` 的值，于是开关"打开了"却什么都没发生，同时 `--tables` 消失。
   */
  def parseArgs(args: Array[String]): Map[String, String] = {
    val out = scala.collection.mutable.LinkedHashMap.empty[String, String]
    var i = 0
    while (i < args.length) {
      if (args(i).startsWith("--")) {
        if (i + 1 < args.length && !args(i + 1).startsWith("--")) {
          out(args(i)) = args(i + 1); i += 2
        } else {
          out(args(i)) = ""; i += 1
        }
      } else i += 1
    }
    out.toMap
  }

  /** 开关：`--flag` 出现即 true（值必须是空串，避免 `--flag value` 被误当开关）。 */
  def flag(a: Map[String, String], key: String): Boolean = a.get(key).contains("")

  /** 必填参数，缺了就抛 —— 缺 `--dt` 时默认成"今天"会让作业安静地跑错分区。 */
  def required(a: Map[String, String], key: String): String =
    a.get(key).map(_.trim).filter(_.nonEmpty)
      .getOrElse(throw new IllegalArgumentException(s"缺少必填参数 $key"))

  /**
   * 标准 SparkSession。
   *
   * 每一行 --conf 都在防一个踩过的坑，改之前先读注释：
   *  - session.timeZone=UTC：数据集全程 UTC。不钉死的话 driver/executor 按容器时区
   *    （UTC 或上海，看基础镜像）解释 timestamp，dt 分区整体偏 8 小时。
   *  - 动态分区 + nonstrict：events 一次 INSERT 落到各自 dt=，无需静态分区列。
   *  - partitionOverwriteMode=dynamic：INSERT OVERWRITE **只覆盖本次写到的分区**。
   *    默认的 static 语义是"覆盖整张表" —— 跑单日补数会把 364 天全删掉。
   *  - convertMetastoreOrc=true：让 ORC 外表走 Spark 自己的 datasource 写入路径。
   *    它为 false 时退回 Hive 的 committer，S3A 那套配置全部失效。
   *  - **不配 S3A magic committer（和 dataset-to-ods 相反）**：DWD/DWS/ADS 写的
   *    全是按 dt 分区的表，而 magic 属于 PathOutputCommitter 系 —— Spark 的
   *    partitionOverwriteMode=dynamic 与它互斥，执行 INSERT 前就抛
   *      IOException: PathOutputCommitter does not support dynamicPartitionOverwrite
   *    2026-11-30 实测：dwd-build 在 dwd_event 上必炸。这里用 Spark 默认的
   *    SQLHadoopMapReduceCommitProtocol + FileOutputCommitter（它支持动态覆盖）。
   *    代价是提交阶段的逐文件 rename 在 rustfs 上是服务端 copy+delete，比 magic
   *    的 245s→45s 慢；但这一层输出是聚合后的小数据集，而"补一天不抹掉其余 364 天"
   *    的语义更重要。ODS 那层（dataset-to-ods）是非分区大表，用自己的 session
   *    继续走 magic；它唯一的分区表 events 在那一层单独退回经典 committer
   *    （见 DatasetToOdsJob.writeTable）。
   *  - multiobjectdelete.enable=false：该网关的批量删除接口会回 503 SlowDown
   *    （记忆 rustfs-s3-slowdown-bulk-delete），overwrite 的大目录会挂住。
   */
  def session(appName: String): SparkSession =
    SparkSession.builder()
      .appName(appName)
      .enableHiveSupport()
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("hive.exec.dynamic.partition", "true")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      .config("spark.hadoop.fs.s3a.multiobjectdelete.enable", "false")
      .getOrCreate()

  /**
   * 分区表写入时的 shuffle 分区数。
   *
   * 不是性能参数，是**提交成本**参数：按 dt 重分区之后，每个 dt 值落在一个 shuffle
   * 分区里，每个 task 最多为每个 dt 写一个文件，于是整张表只有 ≈(dt 个数) 个文件。
   * 不重分区时每个 task 会为它碰到的每个 dt 各写一个文件 —— 200 个 task × 30 天 =
   * 几千个小文件，而 commit（经典 FileOutputCommitter 在 S3A 上的 rename）要逐个
   * copy/delete：rustfs 网关单对象操作 ~1s，实测把 dwd_order_item 的 commit 卡了
   * 一个多小时还没做完（driver 栈停在 S3AFileSystem.deleteUnnecessaryFakeDirectories）。
   *
   * 取 64：dt 的基数（30 天窗口 / 周五 / 月）远小于它，再大只是空分区。
   */
  val WRITE_PARTITIONS = 64

  /**
   * 写按 dt 分区的表：`INSERT OVERWRITE … PARTITION (dt)`，但先 `REPARTITION(dt)`。
   *
   * 外层再包一层 `SELECT * FROM ( … )` 是为了让 hint 作用在整条查询上（含 UNION ALL）。
   * 语义不变 —— 仍是动态分区覆盖：只覆盖本次写到的 dt，其余分区原样保留。
   */
  def insertOverwritePartitioned(spark: SparkSession, target: String, selectSql: String): Unit = {
    spark.sql(
      s"INSERT OVERWRITE TABLE $target PARTITION (dt) " +
        s"SELECT /*+ REPARTITION($WRITE_PARTITIONS, dt) */ * FROM ($selectSql) __dt_write")
  }

  /** 今天的 UTC 日期。用 UTC 而不是本地日期：整个数仓的分区键都是 UTC 日。 */
  def todayUtc: String = LocalDate.now(ZoneOffset.UTC).toString

  /** yyyyMMdd 或 yyyy-MM-dd → Date。两种写法都收，免得调用方先做字符串手术。 */
  def parseDt(s: String): LocalDate = {
    val t = s.trim.replace("-", "")
    require(t.length == 8 && t.forall(_.isDigit), s"日期格式应为 yyyyMMdd 或 yyyy-MM-dd，收到 '$s'")
    LocalDate.of(t.substring(0, 4).toInt, t.substring(4, 6).toInt, t.substring(6, 8).toInt)
  }

  /** 作业退出前记一行运行统计。写失败只告警 —— 统计表不该有能力搞挂一个跑完的作业。 */
  def recordStats(url: String, user: String, pass: String,
                  jobName: String, dt: String,
                  inputRows: Long, outputRows: Long,
                  targetStore: String, durationMs: Long,
                  summary: String): Unit = {
    if (url == null || url.isEmpty) return
    var conn: JdbcConnection = null
    try {
      conn = JobRunStatsWriter.openConnection(url, user, pass)
      JobRunStatsWriter.insertJobRunStats(conn, jobName, dt, inputRows, outputRows,
        targetStore, durationMs, summary)
    } catch {
      case NonFatal(e) =>
        System.err.println(s"[$jobName] 写 t_job_run_stats 失败（忽略）: ${e.getMessage}")
    } finally {
      if (conn != null) try conn.close() catch { case NonFatal(_) => }
    }
  }

  // ---------------------------------------------------------------------------
  // Hive 表壳
  // ---------------------------------------------------------------------------
  /**
   * 建表（幂等）并确保列集合与预期一致。
   *
   * 为什么 DWD/DWS/ADS 的表不写进 `config/hive-ddl.sql`：
   *   这些表的列就是作业 SELECT 列表的镜像。写进 DDL 等于同一份 schema 维护两处，
   *   而 Spark 的 `INSERT ... SELECT` 是**按位置**匹配的 —— 两处一漂移，插进去的
   *   就是错位的列，而且**不报错**，只是数字全错。放在作业里，改列只能改一个地方。
   *
   * 但"只改一个地方"有个前提：表已经存在时 `CREATE TABLE IF NOT EXISTS` 是空操作，
   * 于是上一次跑留下的旧表壳会安静地接住这一次的新列。所以建完还要**核对列名**，
   * 不一致就直接报错让人去 DROP —— 宁可作业红，不要数仓里悄悄错位。
   */
  def ensureTable(spark: SparkSession, ddl: String, table: String, expectedCols: Seq[String]): Unit = {
    spark.sql(ddl)
    val actual = spark.table(table).columns.toSeq
    if (actual != expectedCols) {
      val missing = expectedCols.filterNot(actual.contains)
      val extra = actual.filterNot(expectedCols.contains)
      val detail =
        if (missing.nonEmpty || extra.nonEmpty)
          s"缺少 ${missing.mkString("[", ",", "]")}；多出 ${extra.mkString("[", ",", "]")}"
        else "列名相同但**顺序不同** —— Spark 的 INSERT 是位置匹配，顺序不同就是错位"
      throw new IllegalStateException(
        s"$table 的表壳与作业预期不一致（$detail）。" +
          s"实际列: ${actual.mkString(", ")}。" +
          s"改完作业请先 DROP TABLE $table 再重跑（外表则只 drop 元数据）。")
    }
  }
}
