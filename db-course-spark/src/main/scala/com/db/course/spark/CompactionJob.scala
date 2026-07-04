package com.db.course.spark

import org.apache.spark.sql.SparkSession
import org.apache.hadoop.fs.{FileSystem, Path}

/**
 * Compact small files in an HDFS directory into fewer, bigger files.
 *
 * Flink's StreamingFileSink (1.12) has no built-in compaction and writes one
 * part file per (bucket × subtask × roll). With a 1-hour roll + parallelism 4,
 * that's still ~96 files/day/bucket. This job merges them back into a small
 * number of big files (Spark = backfill/maintenance, per the pipeline design).
 *
 * Usage:
 *   spark-submit --class com.db.course.spark.CompactionJob db-course-spark.jar \
 *     --input hdfs:///warehouse/ods/track_event/20260704/13 \
 *     --partitions 1 --format text
 *
 * Only run on CLOSED buckets (past dt/hour) — never on a bucket Flink is
 * currently writing to (the rename swap would race the writer).
 *
 * Args:
 *   --input <hdfsPath>   directory of small files to compact (a closed bucket)
 *   --partitions <N>     target number of output files (default 1)
 *   --format <text|parquet>  input/output format (default text)
 *   --dry-run            list the input files + target partitions, write nothing
 */
object CompactionJob {
  def main(args: Array[String]): Unit = {
    val p = parseArgs(args)
    val input = p("--input")
    val nPart = p.getOrElse("--partitions", "1").toInt
    val fmt = p.getOrElse("--format", "text")
    val dryRun = p.contains("--dry-run")

    val spark = SparkSession.builder()
      .appName(s"CompactionJob $input")
      .enableHiveSupport()
      .getOrCreate()
    val conf = spark.sparkContext.hadoopConfiguration
    val fs = FileSystem.get(conf)
    val inPath = new Path(input)

    if (!fs.exists(inPath)) {
      println(s"[CompactionJob] input not found: $input"); sys.exit(1)
    }

    // List input files + total size (for logging / target-partition sanity check)
    val files = fs.listFiles(inPath, true)
    var count = 0L; var bytes = 0L
    while (files.hasNext) {
      val f = files.next()
      if (f.isFile && !f.getPath.getName.startsWith("_") && !f.getPath.getName.startsWith(".")) {
        count += 1; bytes += f.getLen
      }
    }
    println(s"[CompactionJob] $input : $count files, ${bytes / 1024 / 1024} MB total → $nPart output files")

    if (dryRun) {
      println("[CompactionJob] dry-run, not writing"); spark.stop(); sys.exit(0)
    }
    if (count <= nPart) {
      println(s"[CompactionJob] already compacted ($count files ≤ $nPart), skipping"); spark.stop(); sys.exit(0)
    }

    val df = if (fmt == "parquet") spark.read.parquet(input) else spark.read.text(input)
    val out = df.coalesce(nPart)

    // Write to a sibling _compact_tmp dir, then atomically swap (input→_old, tmp→input, delete _old).
    val tmpPath = new Path(input + "_compact_tmp")
    val oldPath = new Path(input + "_old")
    fs.delete(tmpPath, true); fs.delete(oldPath, true)
    if (fmt == "parquet") out.write.mode("overwrite").parquet(tmpPath.toString)
    else out.write.mode("overwrite").text(tmpPath.toString)

    fs.rename(inPath, oldPath)
    fs.rename(tmpPath, inPath)
    fs.delete(oldPath, true)
    println(s"[CompactionJob] done: $input compacted to $nPart file(s)")
    spark.stop()
  }

  def parseArgs(args: Array[String]): Map[String, String] = {
    // flags (--dry-run) map to "" presence; key=value for the rest
    var m = Map.empty[String, String]
    var i = 0
    while (i < args.length) {
      val a = args(i)
      if (a == "--dry-run") m = m + (a -> "")
      else if (a.startsWith("--") && i + 1 < args.length) { m = m + (a -> args(i + 1)); i += 1 }
      i += 1
    }
    m
  }
}
