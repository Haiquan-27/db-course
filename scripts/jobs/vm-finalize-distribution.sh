#!/bin/bash
# Finalize ads_distribution after the events backfill (run on N1).
#
# Why this is a separate step and not part of the per-chunk pipeline:
#   * ads_distribution needs a 30-day lookback over dws_user_daily. Computing it
#     while a chunk is only 7 days old would undervalue the 4-7/8-14/15-30 buckets.
#   * dws_user_daily is persisted by the chunked runner, but chunks that ran before
#     dws-build was added (2025-11-26..2025-12-09) have no dws partitions.
#
# This script does two things:
#   1. Catch-up: for every ADS overview day that has no dws_user_daily partition,
#      re-run dataset-to-ods -> dwd-build(event) -> dws-build(user_daily) on the
#      missing contiguous ranges, then clean the ODS/DWD staging.
#   2. Distribution: walk [start, end] in small batches and run
#      ads-build --tables distribution --lookback-from <batch_start - 30d>,
#      then load ads_distribution into MySQL with ads-to-mysql.
#
# The catch-up uses a separate checkpoint job (`<job-name>-dws`), so re-running this
# script is safe: finished ranges are skipped by the chunked runner.
#
# Usage:
#   bash scripts/jobs/vm-finalize-distribution.sh --dry-run
#   bash scripts/jobs/vm-finalize-distribution.sh --start 2025-11-26 --end 2026-11-25
#   bash scripts/jobs/vm-finalize-distribution.sh --skip-catchup        # only distribution
#   bash scripts/jobs/vm-finalize-distribution.sh --skip-distribution   # only dws catch-up
#
# Options:
#   --start D        first output day (default 2025-11-26)
#   --end D          last output day  (default 2026-11-25)
#   --days N         distribution batch size in days (default 7)
#   --job-name NAME  checkpoint prefix (default events-finalize-dist)
#   --lookback-days N  distribution lookback (default 30; must cover --funnel-windows)
#   --skip-catchup / --skip-distribution
#   --dry-run        print what would run; write nothing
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
MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DATABASE="${MYSQL_DATABASE:-db_course_analytics}"
MYSQL_USER="${MYSQL_USER:-dbcourse}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-dbcourse123}"

START="${START:-2025-11-26}"
END="${END:-2026-11-25}"
DAYS="${DAYS:-7}"
JOB_NAME="${JOB_NAME:-events-finalize-dist}"
LOOKBACK_DAYS="${LOOKBACK_DAYS:-30}"
SKIP_CATCHUP=0
SKIP_DISTRIBUTION=0
DRY_RUN=0

usage() { sed -n '2,38p' "$0"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="$2"; shift 2 ;;
    --end) END="$2"; shift 2 ;;
    --days) DAYS="$2"; shift 2 ;;
    --job-name) JOB_NAME="$2"; shift 2 ;;
    --lookback-days) LOOKBACK_DAYS="$2"; shift 2 ;;
    --skip-catchup) SKIP_CATCHUP=1; shift ;;
    --skip-distribution) SKIP_DISTRIBUTION=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown arg: $1" >&2; usage >&2; exit 1 ;;
  esac
done

START="$(date -u -d "$START" +%F)"
END="$(date -u -d "$END" +%F)"
[[ "$START" < "$END" || "$START" == "$END" ]] || { echo "--start $START is after --end $END" >&2; exit 1; }
[[ "$DAYS" =~ ^[0-9]+$ ]] && [ "$DAYS" -gt 0 ] || { echo "--days must be a positive integer" >&2; exit 1; }
[[ "$LOOKBACK_DAYS" =~ ^[0-9]+$ ]] && [ "$LOOKBACK_DAYS" -ge 0 ] || { echo "--lookback-days must be >= 0" >&2; exit 1; }

mysql_q() {
  mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" \
    -N -B "$MYSQL_DATABASE" -e "$1" 2>/dev/null
}

log() { echo "[$(date -u '+%F %T UTC')] $*"; }

run_catchup_range() {
  local s="$1" e="$2"
  log "== dws catch-up $s .. $e =="
  local -a cmd=(bash "$HERE/vm-run-chunked.sh" --start "$s" --end "$e" --days 7
    --job-name "${JOB_NAME}-dws"
    --stages 'dataset-to-ods|--tables events;dwd-build|--tables event,funnel;dws-build|--tables user_daily;ads-build|--tables overview,event,funnel;ads-to-mysql|'
    --cleanup-tables 'ods.events,dwd.dwd_event,dwd.dwd_funnel_step')
  [ "$DRY_RUN" = "1" ] && cmd+=(--dry-run)
  "${cmd[@]}"
}

# ---------------------------------------------------------------- 1. dws catch-up
if [ "$SKIP_CATCHUP" = "0" ]; then
  log "== find ADS overview days missing dws_user_daily ($START .. $END) =="
  ads_days="$(mysql_q "SELECT DISTINCT dt FROM ads_overview_daily
                       WHERE dt BETWEEN '$START' AND '$END' ORDER BY dt")"
  dws_days="$(hdfs dfs -ls "$WAREHOUSE_ROOT/dws.db/dws_user_daily" 2>/dev/null \
    | grep -o 'dt=[0-9-]*' | cut -d= -f2 | sort -u || true)"
  if [ -z "$ads_days" ]; then
    log "[warn] ads_overview_daily has no rows in $START .. $END; skipping catch-up"
  else
    missing="$(comm -23 <(printf '%s\n' "$ads_days" | sort -u) \
                        <(printf '%s\n' "$dws_days" | sed '/^$/d' | sort -u))"
    if [ -z "$missing" ]; then
      log "dws_user_daily is complete for ADS days in range"
    else
      log "missing dws days: $(printf '%s ' $missing)"
      range_start=""
      prev=""
      for d in $missing; do
        if [ -z "$range_start" ]; then
          range_start="$d"; prev="$d"; continue
        fi
        next="$(date -u -d "$prev +1 day" +%F)"
        if [ "$d" != "$next" ]; then
          run_catchup_range "$range_start" "$prev"
          range_start="$d"
        fi
        prev="$d"
      done
      [ -n "$range_start" ] && run_catchup_range "$range_start" "$prev"
    fi
  fi
fi

# ------------------------------------------------------------- 2. distribution
if [ "$SKIP_DISTRIBUTION" = "0" ]; then
  first="$(mysql_q "SELECT MIN(dt) FROM ads_overview_daily WHERE dt BETWEEN '$START' AND '$END'")"
  last="$(mysql_q "SELECT MAX(dt) FROM ads_overview_daily WHERE dt BETWEEN '$START' AND '$END'")"
  if [ -z "$first" ] || [ -z "$last" ]; then
    log "[warn] no ADS overview rows in $START .. $END; skipping distribution"
  else
    if [[ "$first" < "$START" ]]; then first="$START"; fi
    batch_start="$first"
    log "== distribution batches $first .. $last (batch=$DAYS d, lookback=$LOOKBACK_DAYS d) =="
    while [[ "$batch_start" < "$last" || "$batch_start" == "$last" ]]; do
      batch_end="$(date -u -d "$batch_start +$((DAYS - 1)) days" +%F)"
      [[ "$batch_end" > "$last" ]] && batch_end="$last"
      lookback_from="$(date -u -d "$batch_start -$LOOKBACK_DAYS days" +%F)"
      if [[ "$lookback_from" < "$START" ]]; then lookback_from="$START"; fi

      log "== distribution $batch_start .. $batch_end (lookback from $lookback_from) =="
      if [ "$DRY_RUN" = "1" ]; then
        echo "  bash scripts/jobs/vm-run-stage.sh ads-build --dt-from $batch_start --dt-to $batch_end -- --tables distribution --lookback-from $lookback_from"
        echo "  bash scripts/jobs/vm-run-stage.sh ads-to-mysql --dt-from $batch_start --dt-to $batch_end -- --tables ads_distribution"
      else
        bash "$HERE/vm-run-stage.sh" ads-build --dt-from "$batch_start" --dt-to "$batch_end" \
          -- --tables distribution --lookback-from "$lookback_from"
        bash "$HERE/vm-run-stage.sh" ads-to-mysql --dt-from "$batch_start" --dt-to "$batch_end" \
          -- --tables ads_distribution
      fi

      batch_start="$(date -u -d "$batch_end +1 day" +%F)"
    done
  fi
fi

log "== finalize done =="
