#!/bin/bash
# Run the full DB course pipeline on the native VM cluster.
# All scripts assume: HDFS/YARN/Hive/Kafka/HBase/Neo4j/Mongo/Redis/Flink are up.
set -euo pipefail

JOBS_DIR="$(cd "$(dirname "$0")/jobs" && pwd)"

steps=(
  data-generator-inject_business_data.sh
  ad-stats-seed-ad_stats.sh
  init-hive-tables-init_hive.sh
  init-hbase-tables-init_hbase.sh
  mysql-to-ods-dim-migrate_menu_item_schema.sh
  mysql-to-ods-dim-mysql_to_ods_dim.sh
  flink-streaming-etl-cancel_existing_flink_job.sh
  flink-streaming-etl-submit_flink_etl_job.sh
  data-generator-run_data_generator.sh
  kafka-to-ods-kafka_to_ods.sh
  dwd-build-dwd_build.sh
  tag-extraction-tag_extraction.sh
  crowd-compute-crowd_compute.sh
  neo4j-graph-build-neo4j_graph_build.sh
  als-rec-als_rec.sh
  crowd-expand-neo4j_crowd_expand.sh
  redis-cache-warm-redis_cache_warm.sh
)

echo "=== DB Course native pipeline ==="
for step in "${steps[@]}"; do
  echo ""
  echo ">>> $step"
  bash "$JOBS_DIR/$step"
done
echo ""
echo "=== Pipeline complete ==="
