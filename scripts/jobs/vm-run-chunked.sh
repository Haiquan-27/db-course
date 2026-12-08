#!/bin/bash
# Serial, resumable 365-day backfill runner (run on N1 from the repo root).
#
# It slices [start, end] into N-day chunks, runs the configured Spark stages for
# each chunk, records progress in MySQL `etl_checkpoint`, and deletes the staging
# ODS/DWD partitions after the ADS rows are in MySQL.
#
# Usage:
#   bash scripts/jobs/vm-run-chunked.sh --start 2025-11-26 --end 2026-11-25 --days 7 --dry-run
#   bash scripts/jobs/vm-run-chunked.sh --start 2025-11-26 --end 2026-11-25 --days 7 --job-name events-365d
#   bash scripts/jobs/vm-run-chunked.sh ... --force            # rerun successful chunks
#   bash scripts/jobs/vm-run-chunked.sh ... --continue-on-error
#   bash scripts/jobs/vm-run-chunked.sh ... --keep-staging    # do not delete ODS/DWD
#   bash scripts/jobs/vm-run-chunked.sh ... --init-static     # load users/restaurants + dims once
#
# Stage spec syntax (override with --stages):
#   "stage|arg1 arg2;stage2|;stage3|--tables x,y"
#
# Default `events` pipeline:
#   dataset-to-ods(events) -> dwd-build(event) -> dws-build(user_daily)
#   -> ads-build(overview,event) -> ads-to-mysql
#   -> cleanup(ods.events,dwd.dwd_event)
#
# `dws_user_daily` is partitioned by dt and is **never** deleted by cleanup: the
# 30-day distribution windows need it long after the chunk's DWD is gone.
# `ads_distribution` is deliberately not part of the per-chunk pipeline: it needs
# 30 days of dws history, so it is computed once after the backfill by
# scripts/jobs/vm-finalize-distribution.sh.
#
# NOTE: dwd-build(event) needs dwd_user/dwd_restaurant/dwd_id_map/dwd_order to
# exist. On a fresh cluster run with --init-static first (and build the id map
# with a full window). On the current VM the 3-day smoke already created them.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
for f in "$REPO_ROOT/deploy/vm/.env" "$REPO_ROOT/.env"; do
  if [ -f "$f" ]; then set -a; source "$f"; set +a; fi
done

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_HOME="${SPARK_HOME:-/home/admin1/spark-3.5.9}"
export HIVE_HOME="${HIVE_HOME:-/home/admin1/hive-3.1.3}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$HIVE_HOME/bin:$PATH"

HDFS_URI="${HDFS_URI:-hdfs://n1:9000}"
WAREHOUSE_ROOT="${WAREHOUSE_ROOT:-$HDFS_URI/warehouse}"
HIVE_METASTORE_URI="${HIVE_METASTORE_URI:-thrift://n1:9083}"
MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DATABASE="${MYSQL_DATABASE:-db_course_analytics}"
MYSQL_USER="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-dbcourse123}"

START="${START:-2025-11-26}"
END="${END:-2026-11-25}"
DAYS="${DAYS:-7}"
JOB_NAME="${JOB_NAME:-events-365d}"
PIPELINE="${PIPELINE:-events}"
STAGES_SPEC="${STAGES_SPEC:-}"
CLEANUP_TABLES="${CLEANUP_TABLES:-}"
DRY_RUN=0
FORCE=0
CONTINUE_ON_ERROR=0
KEEP_STAGING=0
INIT_STATIC=0

usage() { sed -n '2,30p' "$0"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="$2"; shift 2 ;;
    --end) END="$2"; shift 2 ;;
    --days) DAYS="$2"; shift 2 ;;
    --job-name) JOB_NAME="$2"; shift 2 ;;
    --pipeline) PIPELINE="$2"; shift 2 ;;
    --stages) STAGES_SPEC="$2"; shift 2 ;;
    --cleanup-tables) CLEANUP_TABLES="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --force) FORCE=1; shift ;;
    --continue-on-error) CONTINUE_ON_ERROR=1; shift ;;
    --keep-staging) KEEP_STAGING=1; shift ;;
    --init-static) INIT_STATIC=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown arg: $1" >&2; usage >&2; exit 1 ;;
  esac
done

die() { echo "[ERROR] $*" >&2; exit 1; }
log() { echo "[$(date -u '+%F %T')] $*"; }

START="$(date -u -d "$START" +%F)" || die "bad --start"
END="$(date -u -d "$END" +%F)" || die "bad --end"
[[ "$START" < "$END" || "$START" == "$END" ]] || die "--start $START is after --end $END"
[[ "$DAYS" =~ ^[0-9]+$ ]] && [ "$DAYS" -gt 0 ] || die "--days must be a positive integer"
[[ "$JOB_NAME" =~ ^[A-Za-z0-9_.-]+$ ]] || die "--job-name may only contain letters/digits/_.-"

case "$PIPELINE" in
  events)
    # ad_clicks+ad_event+click_grid added so heatmap can be backfilled incrementally.
    # ad_impressions is intentionally omitted from ingest (very large); buildAdEvent
    # will read existing/missing impressions range as-is.
    [ -n "$STAGES_SPEC" ] || STAGES_SPEC='dataset-to-ods|--tables events,ad_clicks;dwd-build|--tables event,funnel,ad_event;dws-build|--tables user_daily;ads-build|--tables overview,event,funnel,click_grid;ads-to-mysql|'
    [ -n "$CLEANUP_TABLES" ] || CLEANUP_TABLES='ods.events,ods.ad_clicks,dwd.dwd_event,dwd.dwd_funnel_step,dwd.dwd_ad_event'
    ;;
  orders)
    # Incremental order-chain backfill (M2). Rebuilds DWD order facts and
    # refreshes overview+funnel ADS for the chunk. dwd_event is NOT rebuilt here
    # (events pipeline owns it); funnel rebuild needs dwd_event for steps 1-3, so
    # use this on chunks where dwd_event still exists, or after an event rebuild.
    [ -n "$STAGES_SPEC" ] || STAGES_SPEC='dataset-to-ods|--tables orders,order_items,reviews;dwd-build|--tables order,order_item,review,funnel;ads-build|--tables overview,funnel;ads-to-mysql|'
    [ -n "$CLEANUP_TABLES" ] || CLEANUP_TABLES='ods.orders,ods.order_items,ods.reviews,dwd.dwd_order,dwd.dwd_order_item,dwd.dwd_review,dwd.dwd_funnel_step'
    ;;
  full)
    [ -n "$STAGES_SPEC" ] || STAGES_SPEC='dataset-to-ods|--tables users,restaurants,menu_items,orders,order_items,reviews,ad_impressions,ad_clicks,events;id-map|;dim-to-hbase|;dwd-build|;dws-build|;ads-build|;ads-to-mysql|'
    [ -n "$CLEANUP_TABLES" ] || CLEANUP_TABLES='ods.events,dwd.dwd_event,dwd.dwd_order,dwd.dwd_order_item,dwd.dwd_review,dwd.dwd_ad_event,dwd.dwd_funnel_step'
    ;;
  *) die "unknown --pipeline '$PIPELINE' (events|full)" ;;
esac

command -v mysql >/dev/null 2>&1 || die "mysql CLI not found"
command -v hdfs >/dev/null 2>&1 || die "hdfs CLI not found"

mysql_q() {
  MYSQL_PWD="$MYSQL_PASSWORD" mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" \
    -u "$MYSQL_USER" "$MYSQL_DATABASE" -N -B -e "$1"
}
sql_escape() { printf '%s' "$1" | sed "s/'/''/g"; }

mysql_q "SELECT 1" >/dev/null 2>&1 || die "MySQL not reachable at $MYSQL_HOST:$MYSQL_PORT"
mysql_q "SHOW TABLES LIKE 'etl_checkpoint'" | grep -q etl_checkpoint \
  || die "etl_checkpoint missing; apply deploy/vm/schema/analytics.sql first"

# one runner per job name
LOCK_FILE="/tmp/db-course-chunked-${JOB_NAME}.lock"
if command -v flock >/dev/null 2>&1; then
  exec 9>"$LOCK_FILE"
  flock -n 9 || die "another chunked run is active ($LOCK_FILE)"
fi

LOG_DIR="${LOG_DIR:-/var/log/db-course/chunked}"
if ! mkdir -p "$LOG_DIR" 2>/dev/null; then
  LOG_DIR="/tmp"
  mkdir -p "$LOG_DIR"
fi
LOG_FILE="$LOG_DIR/${JOB_NAME}-$(date -u +%Y%m%dT%H%M%SZ).log"
exec > >(tee -a "$LOG_FILE") 2>&1

log "job=$JOB_NAME window=$START..$END days=$DAYS pipeline=$PIPELINE dry_run=$DRY_RUN"
log "checkpoint=mysql://$MYSQL_HOST:$MYSQL_PORT/$MYSQL_DATABASE.etl_checkpoint log=$LOG_FILE"
log "stages=$STAGES_SPEC"
log "cleanup_tables=$CLEANUP_TABLES keep_staging=$KEEP_STAGING"

ckpt_status() {
  local s="$1" e="$2"
  mysql_q "SELECT status FROM etl_checkpoint WHERE job_name='$(sql_escape "$JOB_NAME")' AND chunk_start='$s' AND chunk_end='$e' LIMIT 1" 2>/dev/null || true
}
ckpt_running() {
  local s="$1" e="$2"
  mysql_q "INSERT INTO etl_checkpoint (job_name, chunk_start, chunk_end, status, attempts, started_at, note)
           VALUES ('$(sql_escape "$JOB_NAME")','$s','$e','running',1,NOW(),'')
           ON DUPLICATE KEY UPDATE status='running', attempts=attempts+1, started_at=NOW(), finished_at=NULL, note='';"
}
ckpt_success() {
  local s="$1" e="$2" rows="$3"
  mysql_q "UPDATE etl_checkpoint SET status='success', row_count=$rows, finished_at=NOW(), note=''
           WHERE job_name='$(sql_escape "$JOB_NAME")' AND chunk_start='$s' AND chunk_end='$e';"
}
ckpt_failed() {
  local s="$1" e="$2" note="$3"
  note="$(sql_escape "${note:0:500}")"
  mysql_q "UPDATE etl_checkpoint SET status='failed', finished_at=NOW(), note='$note'
           WHERE job_name='$(sql_escape "$JOB_NAME")' AND chunk_start='$s' AND chunk_end='$e';"
}

run_stage() {
  local stage="$1" s="$2" e="$3"; shift 3
  local -a cmd=(bash "$HERE/vm-run-stage.sh" "$stage" --dt-from "$s" --dt-to "$e")
  if [ $# -gt 0 ]; then cmd+=(-- "$@"); fi
  log "+ ${cmd[*]}"
  [ "$DRY_RUN" = "1" ] && return 0
  "${cmd[@]}"
}

run_chunk_pipeline() {
  local s="$1" e="$2" spec stage argstr
  local -a specs=()
  IFS=';' read -r -a specs <<< "$STAGES_SPEC"
  for spec in "${specs[@]}"; do
    [ -n "$spec" ] || continue
    stage="${spec%%|*}"
    argstr=""
    [[ "$spec" == *"|"* ]] && argstr="${spec#*|}"
    local -a args=()
    [ -n "$argstr" ] && read -r -a args <<< "$argstr"
    run_stage "$stage" "$s" "$e" "${args[@]}" || return 1
  done
  return 0
}

count_chunk_rows() {
  local s="$1" e="$2" out
  # This is best-effort metadata only; never block the pipeline on it.
  out="$(timeout 60 "$SPARK_HOME/bin/spark-sql" \
    --conf spark.hadoop.fs.defaultFS="$HDFS_URI" \
    --conf spark.sql.warehouse.dir="$WAREHOUSE_ROOT" \
    --conf spark.hadoop.hive.metastore.uris="$HIVE_METASTORE_URI" \
    -e "SELECT COUNT(*) FROM dwd.dwd_event WHERE dt BETWEEN DATE'$s' AND DATE'$e';" \
    2>/dev/null | tail -1 | tr -d '[:space:]' || true)"
  [[ "$out" =~ ^[0-9]+$ ]] && printf '%s\n' "$out" || printf '0\n'
}

run_cleanup() {
  local s="$1" e="$2"
  local -a cmd=(bash "$HERE/vm-cleanup-chunk.sh" --start "$s" --end "$e" --tables "$CLEANUP_TABLES" --yes)
  log "+ ${cmd[*]}"
  [ "$DRY_RUN" = "1" ] && return 0
  "${cmd[@]}"
}

if [ "$INIT_STATIC" = "1" ]; then
  log "== static init: ODS users/restaurants + DWD dims =="
  run_stage dataset-to-ods "$START" "$END" --tables users,restaurants || die "static ODS init failed"
  run_stage dwd-build "$START" "$END" --tables user,restaurant || die "static DWD init failed"
elif [ "$PIPELINE" = "events" ]; then
  log "[note] assuming dwd_user/dwd_restaurant/dwd_id_map/dwd_order already exist; use --init-static on a fresh cluster"
fi

# Build the chunk list first, so --dry-run prints the whole plan up front.
chunks=()
cur="$START"
while [[ "$cur" < "$END" || "$cur" == "$END" ]]; do
  chunk_end="$(date -u -d "$cur +$((DAYS - 1)) days" +%F)"
  [[ "$chunk_end" > "$END" ]] && chunk_end="$END"
  chunks+=("$cur|$chunk_end")
  cur="$(date -u -d "$chunk_end +1 day" +%F)"
done
log "== ${#chunks[@]} chunks =="

ok=0
skipped=0
failed=0
for chunk in "${chunks[@]}"; do
  s="${chunk%%|*}"
  e="${chunk##*|}"
  status="$(ckpt_status "$s" "$e")"
  if [ "$status" = "success" ] && [ "$FORCE" = "0" ]; then
    log "[skip] $s .. $e (checkpoint success)"
    skipped=$((skipped + 1))
    continue
  fi

  log "== chunk $s .. $e (status=${status:-pending}) =="
  if [ "$DRY_RUN" = "1" ]; then
    run_chunk_pipeline "$s" "$e" || true
    [ "$KEEP_STAGING" = "0" ] && run_cleanup "$s" "$e" || true
    continue
  fi

  ckpt_running "$s" "$e"
  if run_chunk_pipeline "$s" "$e"; then
    rows="$(count_chunk_rows "$s" "$e")"
    ckpt_success "$s" "$e" "$rows"
    log "[ok] $s .. $e rows=$rows"
    ok=$((ok + 1))
    if [ "$KEEP_STAGING" = "0" ]; then
      if ! run_cleanup "$s" "$e"; then
        log "[warn] cleanup failed for $s .. $e (checkpoint stays success; data remains on HDFS)"
      fi
    fi
  else
    ckpt_failed "$s" "$e" "pipeline failed"
    failed=$((failed + 1))
    if [ "$CONTINUE_ON_ERROR" = "1" ]; then
      log "[warn] chunk failed; continuing (--continue-on-error)"
    else
      log "[error] chunk failed; stopping. Rerun the same command to resume from this chunk."
      exit 1
    fi
  fi
done

log "== summary: ok=$ok skipped=$skipped failed=$failed =="
[ "$failed" = "0" ] || exit 1
