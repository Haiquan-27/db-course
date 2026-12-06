#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
for f in "$SCRIPT_DIR/.env" "$REPO_ROOT/.env"; do [ -f "$f" ] && set -a && source "$f" && set +a; done
source "$SCRIPT_DIR/hosts.env"

export HBASE_HOME="${HBASE_HOME:-/home/admin1/hbase}"
export PATH="$HBASE_HOME/bin:$PATH"

HB="$HBASE_HOME/bin/hbase"
[ -x "$HB" ] || HB="hbase"

echo "== init HBase tables =="
# Use master config/hbase-create.txt; tolerate already-existing resources.
"$HB" shell <<'HBSH' || true
create_namespace 'dim'
HBSH

# Create tables idempotently via ruby one-liners
"$HB" shell <<'HBSH'
def ensure_table(name, *args)
  if exists?(name)
    puts "exists: #{name}"
  else
    create(name, *args)
    puts "created: #{name}"
  end
end

ensure_table('dim:user', {NAME => 'cf', VERSIONS => 1, COMPRESSION => 'SNAPPY', BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'FAST_DIFF', BLOCKCACHE => true, BLOCKSIZE => 65536, IN_MEMORY => false})
ensure_table('dim:restaurant', {NAME => 'cf', VERSIONS => 1, COMPRESSION => 'SNAPPY', BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'FAST_DIFF', BLOCKCACHE => true, BLOCKSIZE => 65536, IN_MEMORY => false})
ensure_table('dim:item', {NAME => 'cf', VERSIONS => 1, COMPRESSION => 'SNAPPY', BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'FAST_DIFF', BLOCKCACHE => true, BLOCKSIZE => 65536, IN_MEMORY => false})
ensure_table('dim:id_map', {NAME => 'cf', VERSIONS => 1, COMPRESSION => 'SNAPPY', BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'FAST_DIFF', BLOCKCACHE => true, BLOCKSIZE => 65536, IN_MEMORY => false})

# splits (best-effort)
begin
  split 'dim:user', ['u_000000125000', 'u_000000250000', 'u_000000375000', 'u_000000500000', 'u_000000625000', 'u_000000750000', 'u_000000875000']
rescue => e
  puts "split dim:user skipped: #{e}"
end
begin
  split 'dim:restaurant', ['r_00005236', 'r_00010472', 'r_00015708']
rescue => e
  puts "split dim:restaurant skipped: #{e}"
end
begin
  split 'dim:item', ['dish_00104744', 'dish_00209488', 'dish_00314232']
rescue => e
  puts "split dim:item skipped: #{e}"
end
begin
  split 'dim:id_map', ['0','1','2','3','4','5','6','7','8','9','a','b','c','d','e','f']
rescue => e
  puts "split dim:id_map skipped: #{e}"
end

list_namespace_tables 'dim'
HBSH
