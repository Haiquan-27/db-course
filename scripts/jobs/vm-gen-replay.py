#!/usr/bin/env python3
"""Generate NDJSON replay files from the parquet dataset for the Flink real-time leg.

Why this exists
---------------
The original Node replayer (`scripts/dataset-replayer`) expects CSV.gz partitions
named `/data/events/dt=.../part-*.csv.gz`.  The VM dataset is parquet, partitioned
as `events/event_date=YYYY-MM-DD/*.parquet`.  Instead of teaching Node to read
parquet, this small Spark job emits the same TrackEvent JSON schema that the Node
replayer emits:

  * `event_name` -> `event_type`
  * `properties` -> `extra_data`
  * `event_time` -> ISO `yyyy-MM-dd'T'HH:mm:ss.SSS` (UTC)
  * drop `event_date` (it is encoded in event_time)

Flume's TAILDIR source on N1 watches `/var/log/db-course/track/replay-*.log`, so
the output file is directly consumable by the existing `deploy/vm/flume-track.conf`.

Usage (on N1, from the repo root)
---------------------------------
  export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
  export SPARK_HOME=/home/admin1/spark-3.5.9
  $SPARK_HOME/bin/spark-submit --master 'local[2]' scripts/jobs/vm-gen-replay.py \
      --day 2026-11-25 --from 12:00:00 --to 13:00:00 --limit 50000

Without `--limit`, the whole day is emitted (roughly 4.6M events / 2.2 GB JSON
for the demo dataset).  Use `--limit` for smoke tests.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


STRING_FIELDS = [
    "event_id",
    "user_id",
    "device_id",
    "session_id",
    "page_name",
    "page_url",
    "element_id",
    "restaurant_id",
    "item_id",
    "referrer",
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "city",
    "province",
    "district",
    "device_type",
    "os_type",
    "app_version",
]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Emit TrackEvent NDJSON from parquet events.")
    p.add_argument("--data-root", default="/data/dining-user-behavior",
                   help="dataset root containing parquet/events/event_date=...")
    p.add_argument("--day", required=True,
                   help="event_date partition, e.g. 2026-11-25")
    p.add_argument("--from", dest="time_from", default="00:00:00",
                   help="inclusive UTC time-of-day, HH:MM:SS (default 00:00:00)")
    p.add_argument("--to", dest="time_to", default="23:59:59.999",
                   help="exclusive UTC time-of-day, HH:MM:SS (default end of day)")
    p.add_argument("--limit", type=int, default=0,
                   help="optional row limit after the time filter; 0 = no limit")
    p.add_argument("--out-dir", default="/var/log/db-course/track",
                   help="Flume TAILDIR directory (default /var/log/db-course/track)")
    p.add_argument("--master", default="local[2]",
                   help="Spark master (default local[2])")
    return p


def main(argv: list[str]) -> int:
    args = build_parser().parse_args(argv)

    spark = (
        SparkSession.builder.master(args.master)
        .appName("parquet-replay")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.binaryAsString", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    path = f"file://{args.data_root.rstrip('/')}/parquet/events/event_date={args.day}"
    df = spark.read.parquet(path)

    lo = F.lit(f"{args.day} {args.time_from}").cast("timestamp")
    hi = F.lit(f"{args.day} {args.time_to}").cast("timestamp")
    df = df.filter((F.col("event_time") >= lo) & (F.col("event_time") < hi))
    if args.limit and args.limit > 0:
        df = df.limit(args.limit)

    struct_fields = [F.col(c) for c in STRING_FIELDS]
    struct_fields.extend([
        F.col("event_name").alias("event_type"),
        F.date_format(F.col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSS").alias("event_time"),
        F.col("duration_ms").cast("int").alias("duration_ms"),
        F.col("properties").alias("extra_data"),
    ])
    payload = df.select(F.to_json(F.struct(*struct_fields)).alias("value"))

    count = payload.count()
    tmp_dir = tempfile.mkdtemp(prefix="replay-", dir="/tmp")
    try:
        payload.coalesce(1).write.mode("overwrite").text(tmp_dir)
        part = next(
            (name for name in os.listdir(tmp_dir) if name.startswith("part-")),
            None,
        )
        if part is None:
            raise RuntimeError(f"Spark wrote no part file under {tmp_dir}")

        os.makedirs(args.out_dir, exist_ok=True)
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        dst = os.path.join(args.out_dir, f"replay-{stamp}.log")
        shutil.copyfile(os.path.join(tmp_dir, part), dst)
        print(f"WROTE {dst} rows={count}")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
