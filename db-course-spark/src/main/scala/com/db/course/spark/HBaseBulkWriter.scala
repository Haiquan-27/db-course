package com.db.course.spark

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{BufferedMutator, Connection, ConnectionFactory, Get, Put}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

/**
 * 往 HBase 里写"以业务 id 为 rowkey"的映射表 —— `dim:user` / `dim:restaurant` /
 * `dim:item` / `dim:id_map` 共用这一套写法。
 *
 * 为什么不用 BulkLoad：
 *   BulkLoad 要先把 HFile 落到 region server 能读到的地方（通常要求同集群 HDFS），
 *   这套集群的 HBase 是单实例 + 本地 PVC，没有那个共享位置。改用 Put API 从
 *   executor 上并行写：每个分区一个 BufferedMutator（8 MB 缓冲），百万级行分钟级
 *   完成 —— 足够，而且 rowkey 已按 id 预分区，写入天然打散。
 *
 * 输入约定（调用方负责）：
 *   - **第一列是 rowkey**，其余列都是要写的属性（写入同一个列族 `cf`）；
 *   - 所有列都是 STRING。HBase 存的本来就是 byte[]，"类型"是读的人约定的：写的时候
 *     按各自物理类型序列化，读的时候只要有一处理解不同（int 的字节序、boolean 写成
 *     "1" 还是 "true"），就会出现"查得到但值是乱码"这类最难查的问题。统一成字符串，
 *     只在读取端 parse 一次，口径只有一种；
 *   - null 保持 null（写的时候跳过），不写空串 —— 否则"字段缺失"和"字段是空"
 *     在 HBase 里分不出来。
 *
 * 幂等：同一条 id 重复写是覆盖同一个 rowkey，不会产生重复行（VERSIONS=1 的表里
 *   每次 Put 就是一次覆盖）。
 */
object HBaseBulkWriter {

  /** 列族。与 config/hbase-create.txt 里每一张表声明的 `{NAME => 'cf'}` 一致。 */
  val CF: Array[Byte] = Bytes.toBytes("cf")

  /**
   * 并行写入，返回实际写成功的行数。
   *
   * @param label 作业名，只用于日志 —— 出错时能一眼看出是哪个作业的哪张表。
   */
  def write(spark: SparkSession, df: DataFrame, hbaseTable: String,
            zkQuorum: String, znodeParent: String, label: String): Long = {
    val schema = df.schema.fieldNames
    val rowKeyCol = schema.head
    val qualifiers = schema.drop(1)

    // 至少 24 个分区，让所有 executor 一起写：数据量小的表（2 万行餐厅）
    // 也不能只用一两个分区，那会把一次集群写退化成单线程。
    val partitions = math.max(24, spark.sparkContext.defaultParallelism)
    val rowsWritten = spark.sparkContext.longAccumulator(s"hbase_rows_${hbaseTable.replace(':', '_')}")
    val failedParts = spark.sparkContext.longAccumulator(s"hbase_parts_${hbaseTable.replace(':', '_')}")
    val bc = spark.sparkContext.broadcast((zkQuorum, znodeParent, hbaseTable))

    // 显式标注 rows 的类型：Dataset.foreachPartition 有 SAM 和函数两个重载，
    // 配合 spark.implicits._ 时 Scala 推不出来（CI 上真炸过一次）。
    df.repartition(partitions).foreachPartition { (rows: Iterator[Row]) =>
      val (zk, zn, table) = bc.value
      val conf = HBaseConfiguration.create()
      conf.set("hbase.zookeeper.quorum", zk)
      conf.set("zookeeper.znode.parent", zn)
      conf.setLong("hbase.client.write.buffer", 8L * 1024 * 1024)
      conf.setInt("hbase.client.retries.number", 5)

      var conn: Connection = null
      var mutator: BufferedMutator = null
      var n = 0L
      var pending = 0
      try {
        conn = ConnectionFactory.createConnection(conf)
        mutator = conn.getBufferedMutator(TableName.valueOf(table))
        rows.foreach { row =>
          val key = row.getString(0)
          // 没有 rowkey 的行直接跳过：写进去也只是一个永远查不到的垃圾行，
          // 而且 null rowkey 会在 Put 构造时 NPE。
          if (key != null && key.nonEmpty) {
            val ts = System.currentTimeMillis()
            val put = new Put(Bytes.toBytes(key))
            qualifiers.foreach { q =>
              val v = row.getAs[String](q)
              if (v != null) put.addColumn(CF, Bytes.toBytes(q), ts, Bytes.toBytes(v))
            }
            mutator.mutate(put)
            pending += 1
            n += 1
            // 攒到 2000 条主动 flush：mutate() 只进缓冲，flush() 才发 RPC。
            // 不主动 flush 的话，一个分区几万行会一直堆到 close() 才一次性发出去。
            if (pending >= 2000) { mutator.flush(); pending = 0 }
          }
        }
        mutator.flush()
        rowsWritten.add(n)
      } catch {
        // 单个分区失败不拖垮整张表，但必须计数 —— 静默吞掉就变成
        // "作业成功、表里却是空的"，这种最难发现。
        case NonFatal(e) =>
          failedParts.add(1)
          System.err.println(s"[$label] $table 分区写入失败: ${e.getMessage}")
      } finally {
        if (mutator != null) try mutator.close() catch { case NonFatal(_) => }
        if (conn != null) try conn.close() catch { case NonFatal(_) => }
      }
    }

    val failed = failedParts.value
    if (failed > 0) {
      System.err.println(s"[$label] !!! $hbaseTable 部分写入：${rowsWritten.value} 行，" +
        s"$failed/$partitions 个分区失败")
    }
    println(s"[$label]   $hbaseTable 写入 ${rowsWritten.value} 行")
    rowsWritten.value
  }

  /**
   * 抽查：写完 Get 回来几条，确认"写进去的"和"读出来的"逐列一致。
   *
   * 不做全表 count（百万行的 Scan 是纯浪费），改成抽样回读。这是 HBase 这种
   * schema-less 存储上唯一能在自动流程里做的正确性检查：任何一列对不上都说明
   * 写/读的类型约定不一致。
   *
   * @param checkedCols 要比对的列（调用方自己排除"每次都不一样"的列，如 updated_at）；
   *                    这些列必须在 df 里是 STRING。
   */
  def verify(df: DataFrame, hbaseTable: String, checkedCols: Seq[String],
             zkQuorum: String, znodeParent: String, n: Int, label: String): Unit = {
    if (n <= 0) return
    val rowKeyCol = df.schema.fieldNames.head
    val samples = df.select(org.apache.spark.sql.functions.col(s"`$rowKeyCol`")).limit(n).collect()
      .map(_.getString(0)).filter(_ != null)
    if (samples.isEmpty) return

    val expected = df.filter(org.apache.spark.sql.functions.col(s"`$rowKeyCol`").isin(samples: _*))
      .collect().map(r => r.getString(0) -> r).toMap

    val conf: Configuration = HBaseConfiguration.create()
    conf.set("hbase.zookeeper.quorum", zkQuorum)
    conf.set("zookeeper.znode.parent", znodeParent)
    var conn: Connection = null
    try {
      conn = ConnectionFactory.createConnection(conf)
      val table = conn.getTable(TableName.valueOf(hbaseTable))
      var ok = 0
      var bad = 0
      samples.foreach { id =>
        val res = table.get(new Get(Bytes.toBytes(id)))
        expected.get(id).foreach { row =>
          val mismatches = checkedCols.flatMap { q =>
            val want = Option(row.getAs[String](q))
            val got = Option(res.getValue(CF, Bytes.toBytes(q))).map(Bytes.toString)
            if (want == got) None
            else Some(s"$q: 期望=${want.getOrElse("(null)")} 实得=${got.getOrElse("(null)")}")
          }
          if (mismatches.isEmpty) ok += 1
          else {
            bad += 1
            System.err.println(s"[$label]   抽查不一致 $id → ${mismatches.mkString("; ")}")
          }
        }
      }
      println(s"[$label]   抽查 ${samples.length} 条: $ok 条一致" +
        (if (bad > 0) s"，$bad 条不一致 ✗" else " ✓"))
      table.close()
    } catch {
      // 抽查失败不该让已经写完的数据作废，但要把话说清楚。
      case NonFatal(e) => System.err.println(s"[$label]   抽查失败（忽略）: ${e.getMessage}")
    } finally {
      if (conn != null) try conn.close() catch { case NonFatal(_) => }
    }
  }
}
