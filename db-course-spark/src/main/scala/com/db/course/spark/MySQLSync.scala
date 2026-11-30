package com.db.course.spark

import java.sql.{Connection => JdbcConnection, DriverManager}
import java.util.Properties

import org.apache.spark.sql.DataFrame

/**
 * Spark → MySQL 的写入工具。
 *
 * 只做两件事：清表、追加。**不用** Spark JDBC 的 `mode("overwrite")` ——
 * 那个模式是 DROP TABLE + CREATE TABLE，会把 `files/schema/analytics.sql` 里
 * 手写的那份 DDL（带主键、索引、中文 COMMENT、精确的 DECIMAL/INT 宽度）整个
 * 换成 Spark 从 DataFrame 反推出来的版本：索引全丢、列宽按默认值给。
 *
 * 后果是**静默的性能塌方** —— 表还在、数据也对，就是前端从毫秒变秒级，而且
 * 没人会想到是"同步作业顺手把索引删了"。表结构由 DDL 管，作业只管往里放数。
 */
object MySQLSync {

  /**
   * JDBC 连接属性。
   *
   * `rewriteBatchedStatements=true` 是必须的：默认情况下 MySQL 驱动把
   * `addBatch` 的每条 INSERT 单独发一趟 —— 维表 100 万行就是 100 万次往返，
   * 实测从十分钟级降到十几秒级。这不是优化，是"能不能同步完"的区别。
   *
   * `serverTimezone=UTC`：数据集全程 UTC，连接串不钉死的话驱动按 JVM 默认时区
   * 解释 DATETIME，整库时间偏 8 小时。
   */
  private def props(user: String, pass: String): Properties = {
    val p = new Properties()
    p.setProperty("user", user)
    p.setProperty("password", pass)
    p.setProperty("driver", "com.mysql.cj.jdbc.Driver")
    p.setProperty("rewriteBatchedStatements", "true")
    p.setProperty("serverTimezone", "UTC")
    p.setProperty("useSSL", "false")
    p.setProperty("allowPublicKeyRetrieval", "true")
    p
  }

  def connect(url: String, user: String, pass: String): JdbcConnection = {
    // 调用方给的 url 常常是 application-*.yml 里那条：jdbc:mysql://mysql-svc:3306/db_course_analytics?useSSL=false&…
    // 这里不再拼参数（拼错会得到一个 URL 里带两个 ? 的坏串），连接属性统一走 Properties。
    DriverManager.getConnection(url, props(user, pass))
  }

  /** 清空一张表。表不存在 = 报错（而不是安静地跳过）—— DDL 没跑是必须被看见的。 */
  def truncate(url: String, user: String, pass: String, table: String): Unit = {
    val conn = connect(url, user, pass)
    try {
      val st = conn.createStatement()
      try {
        st.executeUpdate(s"TRUNCATE TABLE `$table`")
      } finally st.close()
    } finally conn.close()
  }

  /** 按 DataFrame 的列顺序追加写入。列必须都能在目标表里找到（否则 MySQL 直接报错）。 */
  def append(df: DataFrame, url: String, user: String, pass: String, table: String): Long = {
    val n = df.count()
    if (n == 0) {
      println(s"[MySQLSync] $table：0 行，跳过写入")
      return 0L
    }
    df.write.mode("append").jdbc(url, table, props(user, pass))
    n
  }
}
