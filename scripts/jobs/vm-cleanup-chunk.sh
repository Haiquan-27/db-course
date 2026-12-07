#!/bin/bash
# Delete staging ODS/DWD partitions for a date range (used after a chunk is in MySQL).
#
# Run on N1 (needs hdfs + hive CLI), from the repo root:
#   bash scripts/jobs/vm-cleanup-chunk.sh --start 2025-11-26 --end 2025-12-02 --yes
#   bash scripts/jobs/vm-cleanup-chunk.sh --start 2025-11-26 --end 2025-12-02 --dry-run
#
# Safety:
#   * only `dt=YYYY-MM-DD` partitions under /warehouse/{ods,dwd.db,dws.db,ads.db}
#   * every table name is validated (letters/digits/underscore only)
#   * deletion is via `hdfs dfs -rm -r -skipTrash` (staging data; trash would waste space)
#   * without --yes and without --dry-run it asks for confirmation
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
for f in "$REPO_ROOT/deploy/vm/.env" "$REPO_ROOT/.env"; do
  if [ -f "$f" ]; then set -a; source "$f"; set +a; fi
done

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-8-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/home/admin1/hadoop-3.3.6}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export HIVE_HOME="${HIVE_HOME:-/home/admin1/hive-3.1.3}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"

HDFS_URI="${HDFS_URI:-hdfs://n1:9000}"
WAREHOUSE_ROOT="${WAREHOUSE_ROOT:-$HDFS_URI/warehouse}"

START=""
END=""
TABLES="${CLEANUP_TABLES:-ods.events,dwd.dwd_event}"
DRY_RUN=0
YES=0
DROP_PARTITIONS=1

usage() { sed -n '2,18p' "$0"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="$2"; shift 2 ;;
    --end) END="$2"; shift 2 ;;
    --tables) TABLES="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --yes) YES=1; shift ;;
    --no-drop-partitions) DROP_PARTITIONS=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown arg: $1" >&2; usage >&2; exit 1 ;;
  esac
done

[ -n "$START" ] && [ -n "$END" ] || { echo "need --start and --end" >&2; exit 1; }
START="$(date -u -d "$START" +%F)"
END="$(date -u -d "$END" +%F)"
[[ "$START" < "$END" || "$START" == "$END" ]] || { echo "--start $START is after --end $END" >&2; exit 1; }

table_base() {
  local t="$1" name="${1#*.}" base
  [[ "$t" == *.* ]] || { echo "table must be layer.name: $t" >&2; return 1; }
  [[ "$name" =~ ^[A-Za-z0-9_]+$ ]] || { echo "bad table name: $t" >&2; return 1; }
  case "${t%%.*}" in
    ods) base="$WAREHOUSE_ROOT/ods/$name" ;;
    dwd) base="$WAREHOUSE_ROOT/dwd.db/$name" ;;
    dws) base="$WAREHOUSE_ROOT/dws.db/$name" ;;
    ads) base="$WAREHOUSE_ROOT/ads.db/$name" ;;
    *) echo "unknown layer in $t (use ods./dwd./dws./ads.)" >&2; return 1 ;;
  esac
  printf '%s\n' "$base"
}

IFS=',' read -r -a table_list <<< "$TABLES"
[ ${#table_list[@]} -gt 0 ] || { echo "no tables" >&2; exit 1; }

# validate all tables before deleting anything
for t in "${table_list[@]}"; do
  t="$(echo "$t" | xargs)"
  [ -n "$t" ] || continue
  table_base "$t" >/dev/null
done

echo "== cleanup $START .. $END =="
echo "== tables: ${table_list[*]} =="
echo "== warehouse: $WAREHOUSE_ROOT =="
[ "$DRY_RUN" = "1" ] && echo "== DRY-RUN (nothing will be deleted) =="

if [ "$DRY_RUN" = "0" ] && [ "$YES" = "0" ]; then
  read -r -p "Delete these staging partitions under $WAREHOUSE_ROOT? [y/N] " ans
  [ "$ans" = "y" ] || [ "$ans" = "Y" ] || { echo "aborted"; exit 0; }
fi

removed=0
skipped=0
stmts=()

cur="$START"
while [[ "$cur" < "$END" || "$cur" == "$END" ]]; do
  for raw in "${table_list[@]}"; do
    t="$(echo "$raw" | xargs)"
    [ -n "$t" ] || continue
    base="$(table_base "$t")"
    path="$base/dt=$cur"
    if hdfs dfs -test -e "$path" 2>/dev/null; then
      echo "[cleanup] $path"
      if [ "$DRY_RUN" = "0" ]; then
        hdfs dfs -rm -r -skipTrash "$path" >/dev/null
      fi
      removed=$((removed + 1))
    else
      skipped=$((skipped + 1))
    fi
    if [ "$DROP_PARTITIONS" = "1" ]; then
      stmts+=("ALTER TABLE $t DROP PARTITION (dt='$cur');")
    fi
  done
  cur="$(date -u -d "$cur +1 day" +%F)"
done

echo "== paths: removed=$removed missing=$skipped =="

if [ "$DROP_PARTITIONS" = "1" ] && [ ${#stmts[@]} -gt 0 ]; then
  if [ "$DRY_RUN" = "1" ]; then
    echo "[dry-run] would run ${#stmts[@]} DROP PARTITION statements via hive"
  elif command -v hive >/dev/null 2>&1; then
    sql_file="$(mktemp /tmp/db-course-cleanup.XXXXXX.sql)"
    {
      echo "set hive.cli.errors.ignore=true;"
      printf '%s\n' "${stmts[@]}"
    } > "$sql_file"
    echo "[cleanup] dropping ${#stmts[@]} metastore partitions"
    if ! hive -S -f "$sql_file" >/tmp/db-course-cleanup.hive.log 2>&1; then
      echo "[warn] hive DROP PARTITION failed; see /tmp/db-course-cleanup.hive.log (HDFS data is already gone)"
    fi
    rm -f "$sql_file"
  else
    echo "[warn] hive CLI not found; skipped metastore partition drop (HDFS data is already gone)"
  fi
fi

# Drop the API's Redis query cache once the chunk is fully in MySQL.
#
# The cache is deliberately short-lived (default 300s), but during a backfill the
# point of a chunk is that it shows up on the page as soon as it lands. Waiting for
# the TTL means the operator sees "nothing changed" for five minutes after every
# successful chunk. Only `analytics:*` keys are touched, so the realtime counters
# written by Flink into the same Redis are left alone.
if [ "$DRY_RUN" = "0" ] && command -v redis-cli >/dev/null 2>&1; then
  redis_host="${REDIS_HOST:-127.0.0.1}"
  redis_port="${REDIS_PORT:-6379}"
  flushed=$(redis-cli -h "$redis_host" -p "$redis_port" --scan --pattern 'analytics:*' 2>/dev/null \
    | xargs -r -n 100 redis-cli -h "$redis_host" -p "$redis_port" del 2>/dev/null \
    | awk '{s+=$1} END {print s+0}') || flushed=0
  echo "[cleanup] flushed $flushed analytics cache key(s)"
fi

echo "== cleanup done =="
