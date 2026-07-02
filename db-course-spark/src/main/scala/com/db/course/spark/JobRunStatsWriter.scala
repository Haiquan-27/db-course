package com.db.course.spark

import java.sql.{Connection => JdbcConnection, DriverManager, PreparedStatement}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * Helper for writing one row into `t_job_run_stats` at the end of each Spark
 * job run. The table lives in the student's own crowd database
 * (`db_course_crowd_<id>`), reached via the `--mysql-url` argument passed to
 * each job.
 *
 * <p>The INSERT is wrapped in try/catch and logs only a warning on failure — a
 * missing or out-of-date `t_job_run_stats` table (e.g. on older student
 * databases that predate this feature) must NEVER cause the Spark job itself
 * to fail.
 *
 * <p>Column layout (see `db-course-crowd/src/test/resources/schema.sql`):
 * {{{
 * INSERT INTO t_job_run_stats
 *   (job_name, dt, input_rows, output_rows, target_store, duration_ms, summary_json)
 *   VALUES (?,?,?,?,?,?,?)
 * }}}
 * `run_time` defaults to `CURRENT_TIMESTAMP`.
 */
object JobRunStatsWriter {

  private val TS_PATTERN = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  /**
   * Open a JDBC connection using the job's `--mysql-url/--mysql-user/--mysql-password`.
   * Returns null if the URL is empty (so the caller can short-circuit safely).
   */
  def openConnection(mysqlUrl: String, mysqlUser: String, mysqlPass: String): JdbcConnection = {
    if (mysqlUrl == null || mysqlUrl.isEmpty) return null
    DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPass)
  }

  /**
   * Insert one stats row. Always closes the supplied connection.
   *
   * @param conn        JDBC connection to `db_course_crowd_<id>` (may be null → no-op)
   * @param jobName     short job identifier, e.g. "CrowdComputeJob"
   * @param dt          partition date yyyyMMdd (may be null)
   * @param inputRows   rows read by the job (0 if N/A)
   * @param outputRows  rows written by the job (0 if N/A)
   * @param targetStore where the output landed: "hive" / "hbase" / "mysql" / ...
   * @param durationMs  wall-clock duration in ms (0 if unknown)
   * @param summary     free-form JSON summary string (may be null)
   */
  def insertJobRunStats(
      conn: JdbcConnection,
      jobName: String,
      dt: String,
      inputRows: Long,
      outputRows: Long,
      targetStore: String,
      durationMs: Long,
      summary: String): Unit = {
    if (conn == null) return
    var pstmt: PreparedStatement = null
    try {
      val sql =
        """INSERT INTO t_job_run_stats
          |  (job_name, dt, input_rows, output_rows, target_store, duration_ms, summary_json)
          |VALUES (?,?,?,?,?,?,?)
          |""".stripMargin
      pstmt = conn.prepareStatement(sql)
      pstmt.setString(1, jobName)
      pstmt.setString(2, dt)
      pstmt.setLong(3, inputRows)
      pstmt.setLong(4, outputRows)
      pstmt.setString(5, targetStore)
      pstmt.setLong(6, durationMs)
      pstmt.setString(7, summary)
      pstmt.executeUpdate()
      println(s"[JobRunStatsWriter] Recorded run: job=$jobName dt=$dt " +
        s"in=$inputRows out=$outputRows store=$targetStore dur=${durationMs}ms")
    } catch {
      case e: Exception =>
        // Tolerant: a missing/outdated t_job_run_stats table must NOT fail the job.
        println(s"[JobRunStatsWriter] WARN: failed to write t_job_run_stats " +
          s"(non-fatal, table may not exist yet): ${e.getMessage}")
    } finally {
      if (pstmt != null) try { pstmt.close() } catch { case _: Exception => }
      try { conn.close() } catch { case _: Exception => }
    }
  }

  /** Convenience JSON builder for the summary_json column. */
  def summaryJson(pairs: (String, Any)*): String = {
    val parts = pairs.map { case (k, v) =>
      val valueStr = v match {
        case null => "null"
        case s: String => "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
        case other => other.toString
      }
      "\"" + k + "\":" + valueStr
    }
    "{" + parts.mkString(",") + "}"
  }

  /** Current timestamp formatted for inclusion in summary JSON. */
  def nowTs: String = LocalDateTime.now().format(TS_PATTERN)
}
