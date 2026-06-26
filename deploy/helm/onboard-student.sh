#!/bin/bash
# 学生 onboarding 脚本 (全公用架构版)
#
# 全公用架构：不再为学生部署独立中间件 namespace/实例，所有中间件一套公用。
# 学生身份 = <id>；靠库名/表名/topic/目录/key/label 按 <id> 隔离数据。
#
# 本脚本只在公用 ns (bigdata-infra-mxk) 的公用中间件里创建"命名资源"，
# 不 helm install 任何中间件实例。
#
# 命名约定（与 plan / CLAUDE.md 一致）：
#   MySQL 库   : db_course_dining_<id> / db_course_crowd_<id>
#   HBase 表   : crowd:<id>_tag / crowd:<id>_packet
#   Kafka topic: track-raw-<id> / track-clean-<id>
#   HDFS 目录  : /db-course/<id>/{warehouse,hive-warehouse,jars}
#   Mongo db   : db_<id>
#   Neo4j      : Community 单 db，靠节点 student_id 属性/label 隔离（无需建库）
#   DS project : db-course-<id>（由 scripts/ds-onboard-student.py 创建）
#
# 用法: ./onboard-student.sh <student-id> [--uninstall|--status]
# 示例: ./onboard-student.sh t01
#       ./onboard-student.sh t01 --status
#       ./onboard-student.sh t01 --uninstall
set -euo pipefail

# ===== 参数 =====
if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <student-id> [--uninstall|--status]"
  exit 1
fi
ID="$1"
ACTION="${2:-deploy}"

# ID 合法性校验（与后端 MyDataController 一致，防注入）：小写字母/数字/_/-
if [[ ! "$ID" =~ ^[a-z0-9_-]+$ ]]; then
  echo "ERROR: 非法 student-id '$ID'，必须匹配 ^[a-z0-9_-]+\$"
  exit 2
fi

# ===== 常量 =====
NS="bigdata-infra-mxk"
REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DS_ONBOARD="$REPO_ROOT/scripts/ds-onboard-student.py"

# 公用层部署/StatefulSet 名（参考 deploy/helm/db-course/templates/infra/*.yaml）
HBASE_DEPLOY="${HBASE_DEPLOY:-hbase-master}"     # StatefulSet name=hbase-master
HDFS_DEPLOY="${HDFS_DEPLOY:-hdfs-nn}"            # StatefulSet name=hdfs-nn (ns serverless-yarn)
HDFS_NS="${HDFS_NS:-serverless-yarn}"            # HDFS 所在 ns（公用 YARN 集群）
KAFKA_DEPLOY="${KAFKA_DEPLOY:-kafka}"            # StatefulSet name=kafka
MYSQL_DEPLOY="${MYSQL_DEPLOY:-mysql}"            # StatefulSet name=mysql
MONGO_DEPLOY="${MONGO_DEPLOY:-mongodb}"          # StatefulSet name=mongodb
KAFKA_TOPICS_CMD="${KAFKA_TOPICS_CMD:-kafka-topics}"  # confluent cp-kafka 用 kafka-topics（无 .sh）

# 中间件凭证（与 db-course-secrets 一致）
MYSQL_ROOT_PW="${MYSQL_ROOT_PW:-dbcourse123}"    # root 实际密码 = mysql-password 值
MONGO_ROOT_USER="${MONGO_ROOT_USER:-admin}"
MONGO_ROOT_PW="${MONGO_ROOT_PW:-mongodb123}"

# 公用 HBase ZK（与 values.yaml hbase.zkQuorum 一致）
HBASE_ZK="${HBASE_ZK:-zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181}"
HBASE_ZNODE="${HBASE_ZNODE:-/hbase}"

# 命名资源
MYSQL_DB_DINING="db_course_dining_${ID}"
MYSQL_DB_CROWD="db_course_crowd_${ID}"
HBASE_TAG="crowd:${ID}_tag"
HBASE_PACKET="crowd:${ID}_packet"
KAFKA_RAW="track-raw-${ID}"
KAFKA_CLEAN="track-clean-${ID}"
HDFS_ROOT="/db-course/${ID}"
MONGO_DB="db_${ID}"

# ===== 工具函数 =====
log() { echo ">>> $*"; }
warn() { echo "  (WARN) $*" >&2; }

# 找到某个 Deployment/StatefulSet 的一个 ready pod 名
# 用法: pod_of <deploy-name>  → 输出 pod 名（取 -o jsonpath 第一个）
pod_of() {
  local deploy="$1"
  # 先按 name=<deploy> 找 StatefulSet/Deployment 的 pod；找不到再 fallback selector
  local pod
  pod="$(kubectl -n "$NS" get pods -l "app=${deploy}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "$pod" ]]; then
    # 退化用 deploy/<name> 形式（Deployment 没有显式 app label 时）
    pod="$(kubectl -n "$NS" get pod -l "app.kubernetes.io/name=${deploy}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  fi
  echo "$pod"
}

# ============================================================
# deploy：在公用中间件里按 <id> 创建命名资源
# ============================================================
do_deploy() {
  log "Onboarding 学生 ${ID} (全公用架构 — 仅创建命名资源，不部署中间件)"
  log "公用 ns: ${NS}"

  # ----- 1) MySQL 库 -----
  log "[1/6] MySQL: 建库 ${MYSQL_DB_DINING} / ${MYSQL_DB_CROWD}"
  local mysql_pod
  mysql_pod="$(pod_of "$MYSQL_DEPLOY")"
  if [[ -z "$mysql_pod" ]]; then
    warn "找不到 ${MYSQL_DEPLOY} pod，跳过 MySQL 建库（请确认公用层已部署 mysql）"
  else
    # IF NOT EXISTS 让脚本幂等
    kubectl -n "$NS" exec "$mysql_pod" -- \
      sh -c "MYSQL_PWD='${MYSQL_ROOT_PW}' mysql -uroot -e \"CREATE DATABASE IF NOT EXISTS ${MYSQL_DB_DINING} DEFAULT CHARSET utf8mb4;\"" \
      || warn "MySQL ${MYSQL_DB_DINING} 建库失败"
    kubectl -n "$NS" exec "$mysql_pod" -- \
      sh -c "MYSQL_PWD='${MYSQL_ROOT_PW}' mysql -uroot -e \"CREATE DATABASE IF NOT EXISTS ${MYSQL_DB_CROWD} DEFAULT CHARSET utf8mb4;\"" \
      || warn "MySQL ${MYSQL_DB_CROWD} 建库失败"
    echo "  MySQL 库已创建"
  fi

  # ----- 2) HBase 表 -----
  log "[2/6] HBase: 建表 ${HBASE_TAG} / ${HBASE_PACKET}"
  local hbase_pod
  hbase_pod="$(pod_of "$HBASE_DEPLOY")"
  if [[ -z "$hbase_pod" ]]; then
    warn "找不到 ${HBASE_DEPLOY} pod，跳过 HBase 建表"
  else
    # hbase shell 读 hbase-site.xml，不读 env — 用 printf 写入（参考 hooks/hbase-init.yaml）
    kubectl -n "$NS" exec "$hbase_pod" -- bash -c '
      set -e
      ZK="'"${HBASE_ZK}"'"
      ZNODE="'"${HBASE_ZNODE}"'"
      mkdir -p /tmp/hbconf
      printf "<?xml version=\"1.0\"?>\n<configuration>\n  <property><name>hbase.zookeeper.quorum</name><value>%s</value></property>\n  <property><name>zookeeper.znode.parent</name><value>%s</value></property>\n  <property><name>hbase.zookeeper.property.clientPort</name><value>2181</value></property>\n</configuration>\n" "${ZK}" "${ZNODE}" > /tmp/hbconf/hbase-site.xml
      export HBASE_CONF_DIR=/tmp/hbconf
      # create 'NS:TABLE', {NAME=>cf, ...}；表已存在则忽略
      echo "create "'"'"'"'"'"'"'"${HBASE_TAG}"'"'"'"'"'"'"'", {NAME=>"'"'"'"'"'"'"'"cf"'"'"'"'"'"'"'"}" | hbase shell -n 2>/dev/null || true
      echo "create "'"'"'"'"'"'"'"${HBASE_PACKET}"'"'"'"'"'"'"'", {NAME=>"'"'"'"'"'"'"'"cf"'"'"'"'"'"'"'"}" | hbase shell -n 2>/dev/null || true
    ' || warn "HBase 建表失败（可能表已存在，可忽略）"
    echo "  HBase 表已创建（已存在则忽略）"
  fi

  # ----- 3) Kafka topic -----
  log "[3/6] Kafka: 建 topic ${KAFKA_RAW} / ${KAFKA_CLEAN}"
  local kafka_pod
  kafka_pod="$(pod_of "$KAFKA_DEPLOY")"
  if [[ -z "$kafka_pod" ]]; then
    warn "找不到 ${KAFKA_DEPLOY} pod，跳过 Kafka 建 topic"
  else
    # --if-not-exists 幂等
    kubectl -n "$NS" exec "$kafka_pod" -- \
      ${KAFKA_TOPICS_CMD} --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "${KAFKA_RAW}" --partitions 3 --replication-factor 1 \
      || warn "Kafka topic ${KAFKA_RAW} 创建失败"
    kubectl -n "$NS" exec "$kafka_pod" -- \
      ${KAFKA_TOPICS_CMD} --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "${KAFKA_CLEAN}" --partitions 3 --replication-factor 1 \
      || warn "Kafka topic ${KAFKA_CLEAN} 创建失败"
    echo "  Kafka topic 已创建"
  fi

  # ----- 4) HDFS 目录 -----
  log "[4/6] HDFS: 建目录 ${HDFS_ROOT}/{warehouse,hive-warehouse,jars}"
  local hdfs_pod
  hdfs_pod="$(kubectl -n "$HDFS_NS" get pods -l "app=${HDFS_DEPLOY}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "$hdfs_pod" ]]; then
    # fallback: 尝试 sts pod 名（hdfs-nn-0）
    hdfs_pod="$(kubectl -n "$HDFS_NS" get pods 2>/dev/null | grep "^${HDFS_DEPLOY}" | head -1 | awk '{print $1}')"
  fi
  if [[ -z "$hdfs_pod" ]]; then
    warn "找不到 ${HDFS_DEPLOY} pod (ns ${HDFS_NS})，跳过 HDFS 建目录"
  else
    kubectl -n "$HDFS_NS" exec "$hdfs_pod" -- bash -c '
      set -e
      export HADOOP_USER_NAME=hdfs
      for d in warehouse hive-warehouse jars; do
        hdfs dfs -mkdir -p "'"${HDFS_ROOT}"'/${d}"
      done
      hdfs dfs -chmod -R 777 "'"${HDFS_ROOT}"'"
    ' || warn "HDFS 建目录失败"
    echo "  HDFS 目录已创建"
  fi

  # ----- 5) Hive 库（可选，由 Spark 作业自动建 <id>_ods/dws/ads）-----
  log "[5/6] Hive: 跳过（<id>_ods/<id>_dws/<id>_ads 由 Spark 作业首次运行时自动创建）"

  # ----- 6) Mongo / Neo4j -----
  log "[6a] Mongo: 建 db ${MONGO_DB} (ad_creatives 集合)"
  local mongo_pod
  mongo_pod="$(pod_of "$MONGO_DEPLOY")"
  if [[ -z "$mongo_pod" ]]; then
    warn "找不到 ${MONGO_DEPLOY} pod，跳过 Mongo 建库"
  else
    kubectl -n "$NS" exec "$mongo_pod" -- \
      mongosh -u "${MONGO_ROOT_USER}" -p "${MONGO_ROOT_PW}" --authenticationDatabase admin --quiet --eval \
      "db.getMongo().getDB('${MONGO_DB}').createCollection('ad_creatives')" \
      || warn "Mongo ${MONGO_DB} 建库失败"
    echo "  Mongo db 已创建"
  fi

  log "[6b] Neo4j: 跳过（Community 单 db，靠节点 student_id 属性 / label 隔离，无需建库）"

  # ----- DolphinScheduler 账号 + project + workflow -----
  log "[7/7] DolphinScheduler: 调用 ds-onboard-student.py"
  if [[ -f "$DS_ONBOARD" ]]; then
    python3 "$DS_ONBOARD" "$ID" \
      || warn "DS onboarding 未完成，可后续手动运行: python3 scripts/ds-onboard-student.py ${ID}"
  else
    warn "找不到 ${DS_ONBOARD}，跳过 DS onboarding（学生 DS 账号需手动创建）"
  fi

  # ----- 汇总 -----
  echo ""
  echo "=== Student ${ID} onboarded (全公用架构) ==="
  echo "  Namespace    : ${NS} (公用，不创建学生 ns)"
  echo "  MySQL 库     : ${MYSQL_DB_DINING} / ${MYSQL_DB_CROWD}"
  echo "  HBase 表     : ${HBASE_TAG} / ${HBASE_PACKET}"
  echo "  Kafka topic  : ${KAFKA_RAW} / ${KAFKA_CLEAN}"
  echo "  HDFS 目录    : ${HDFS_ROOT}/"
  echo "  Hive 库      : ${ID}_ods / ${ID}_dws / ${ID}_ads (Spark 首次运行时自动建)"
  echo "  Mongo db     : ${MONGO_DB}"
  echo "  Neo4j        : label/属性 student_id=${ID} (Community 单 db)"
  echo "  Redis key    : track:counter:total:${ID}:<dt>"
  echo "  Flink group  : flink-track-etl-${ID}"
  echo "  DS project   : db-course-${ID}"
  echo ""
  echo "访问：所有资源都在公用 ns，kubectl -n ${NS} ... 查询。"
}

# ============================================================
# uninstall：删除该学生的所有命名资源
# ============================================================
do_uninstall() {
  log "Uninstall 学生 ${ID} 的命名资源（不删中间件本身）"

  # MySQL
  local mysql_pod
  mysql_pod="$(pod_of "$MYSQL_DEPLOY")"
  if [[ -n "$mysql_pod" ]]; then
    kubectl -n "$NS" exec "$mysql_pod" -- \
      sh -c "MYSQL_PWD='${MYSQL_ROOT_PW}' mysql -uroot -e \"DROP DATABASE IF EXISTS ${MYSQL_DB_DINING}; DROP DATABASE IF EXISTS ${MYSQL_DB_CROWD};\"" \
      || warn "MySQL drop 失败"
    echo "  MySQL 库已删"
  else
    warn "找不到 ${MYSQL_DEPLOY} pod，跳过 MySQL 删除"
  fi

  # HBase
  local hbase_pod
  hbase_pod="$(pod_of "$HBASE_DEPLOY")"
  if [[ -n "$hbase_pod" ]]; then
    kubectl -n "$NS" exec "$hbase_pod" -- bash -c '
      ZK="'"${HBASE_ZK}"'"
      ZNODE="'"${HBASE_ZNODE}"'"
      mkdir -p /tmp/hbconf
      printf "<?xml version=\"1.0\"?>\n<configuration>\n  <property><name>hbase.zookeeper.quorum</name><value>%s</value></property>\n  <property><name>zookeeper.znode.parent</name><value>%s</value></property>\n  <property><name>hbase.zookeeper.property.clientPort</name><value>2181</value></property>\n</configuration>\n" "${ZK}" "${ZNODE}" > /tmp/hbconf/hbase-site.xml
      export HBASE_CONF_DIR=/tmp/hbconf
      for t in "'"${HBASE_TAG}"'" "'"${HBASE_PACKET}"'"; do
        echo "disable "'"'"'"'"'"'"'"'"'"'"'"'"${t}"'"'"'"'"'"'"'"'"'"'"'"'" | hbase shell -n 2>/dev/null || true
        echo "drop   "'"'"'"'"'"'"'"'"'"'"'"'"${t}"'"'"'"'"'"'"'"'"'"'"'"'" | hbase shell -n 2>/dev/null || true
      done
    ' || warn "HBase drop 失败（表可能不存在）"
    echo "  HBase 表已删"
  else
    warn "找不到 ${HBASE_DEPLOY} pod，跳过 HBase 删除"
  fi

  # Kafka
  local kafka_pod
  kafka_pod="$(pod_of "$KAFKA_DEPLOY")"
  if [[ -n "$kafka_pod" ]]; then
    kubectl -n "$NS" exec "$kafka_pod" -- \
      ${KAFKA_TOPICS_CMD} --bootstrap-server localhost:9092 --delete --if-exists --topic "${KAFKA_RAW}" \
      || warn "Kafka topic ${KAFKA_RAW} 删除失败"
    kubectl -n "$NS" exec "$kafka_pod" -- \
      ${KAFKA_TOPICS_CMD} --bootstrap-server localhost:9092 --delete --if-exists --topic "${KAFKA_CLEAN}" \
      || warn "Kafka topic ${KAFKA_CLEAN} 删除失败"
    echo "  Kafka topic 已删"
  else
    warn "找不到 ${KAFKA_DEPLOY} pod，跳过 Kafka 删除"
  fi

  # HDFS
  local hdfs_pod
  hdfs_pod="$(pod_of "$HDFS_DEPLOY")"
  if [[ -n "$hdfs_pod" ]]; then
    kubectl -n "$NS" exec "$hdfs_pod" -- bash -c '
      export HADOOP_USER_NAME=hdfs
      hdfs dfs -rm -r -f "'"${HDFS_ROOT}"'"
    ' || warn "HDFS 删除失败"
    echo "  HDFS 目录已删"
  else
    warn "找不到 ${HDFS_DEPLOY} pod，跳过 HDFS 删除"
  fi

  # Mongo
  local mongo_pod
  mongo_pod="$(pod_of "$MONGO_DEPLOY")"
  if [[ -n "$mongo_pod" ]]; then
    kubectl -n "$NS" exec "$mongo_pod" -- \
      mongosh -u "${MONGO_ROOT_USER}" -p "${MONGO_ROOT_PW}" --authenticationDatabase admin --quiet --eval \
      "db.getMongo().getDB('${MONGO_DB}').dropDatabase()" \
      || warn "Mongo drop 失败"
    echo "  Mongo db 已删"
  else
    warn "找不到 ${MONGO_DEPLOY} pod，跳过 Mongo 删除"
  fi

  # Neo4j：删除 student_id 节点（可选，需 cypher-shell）
  echo "  Neo4j：如需清理该学生节点，手动跑：MATCH (n) WHERE n.student_id='${ID}' DETACH DELETE n"

  # DS project 需手动删
  echo ""
  echo "  DolphinScheduler project 'db-course-${ID}' 需手动删除（DS API 或 Web UI）。"
  echo ""
  echo "=== Student ${ID} 命名资源已删除（中间件本身保留） ==="
}

# ============================================================
# status：查询该学生命名资源是否存在
# ============================================================
do_status() {
  log "Status 学生 ${ID} 的命名资源"
  echo ""

  echo "=== MySQL ==="
  local mysql_pod
  mysql_pod="$(pod_of "$MYSQL_DEPLOY")"
  if [[ -n "$mysql_pod" ]]; then
    kubectl -n "$NS" exec "$mysql_pod" -- \
      sh -c "MYSQL_PWD='${MYSQL_ROOT_PW}' mysql -uroot -N -e \"SHOW DATABASES LIKE 'db_course_%_${ID}';\"" \
      || warn "MySQL 查询失败"
  else
    warn "${MYSQL_DEPLOY} pod 不可达"
  fi

  echo ""
  echo "=== HBase ==="
  local hbase_pod
  hbase_pod="$(pod_of "$HBASE_DEPLOY")"
  if [[ -n "$hbase_pod" ]]; then
    kubectl -n "$NS" exec "$hbase_pod" -- bash -c '
      ZK="'"${HBASE_ZK}"'"
      ZNODE="'"${HBASE_ZNODE}"'"
      mkdir -p /tmp/hbconf
      printf "<?xml version=\"1.0\"?>\n<configuration>\n  <property><name>hbase.zookeeper.quorum</name><value>%s</value></property>\n  <property><name>zookeeper.znode.parent</name><value>%s</value></property>\n  <property><name>hbase.zookeeper.property.clientPort</name><value>2181</value></property>\n</configuration>\n" "${ZK}" "${ZNODE}" > /tmp/hbconf/hbase-site.xml
      export HBASE_CONF_DIR=/tmp/hbconf
      echo "list" | hbase shell -n 2>/dev/null | grep -E "'"${ID}"'_tag|'"${ID}"'_packet" || echo "  (no tables matching ${ID})"
    ' || warn "HBase 查询失败"
  else
    warn "${HBASE_DEPLOY} pod 不可达"
  fi

  echo ""
  echo "=== Kafka ==="
  local kafka_pod
  kafka_pod="$(pod_of "$KAFKA_DEPLOY")"
  if [[ -n "$kafka_pod" ]]; then
    kubectl -n "$NS" exec "$kafka_pod" -- \
      ${KAFKA_TOPICS_CMD} --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "track-(raw|clean)-${ID}" \
      || echo "  (no topics matching track-*-${ID})"
  else
    warn "${KAFKA_DEPLOY} pod 不可达"
  fi

  echo ""
  echo "=== HDFS ==="
  local hdfs_pod
  hdfs_pod="$(pod_of "$HDFS_DEPLOY")"
  if [[ -n "$hdfs_pod" ]]; then
    kubectl -n "$NS" exec "$hdfs_pod" -- bash -c '
      export HADOOP_USER_NAME=hdfs
      if hdfs dfs -test -d "'"${HDFS_ROOT}"'" 2>/dev/null; then
        echo "  存在: '"${HDFS_ROOT}"'"
        hdfs dfs -ls "'"${HDFS_ROOT}"'"
      else
        echo "  不存在: '"${HDFS_ROOT}"'"
      fi
    ' || warn "HDFS 查询失败"
  else
    warn "${HDFS_DEPLOY} pod 不可达"
  fi

  echo ""
  echo "=== Mongo ==="
  local mongo_pod
  mongo_pod="$(pod_of "$MONGO_DEPLOY")"
  if [[ -n "$mongo_pod" ]]; then
    kubectl -n "$NS" exec "$mongo_pod" -- \
      mongosh -u "${MONGO_ROOT_USER}" -p "${MONGO_ROOT_PW}" --authenticationDatabase admin --quiet --eval \
      "print('  db_${ID} collections:', Object.keys(db.getMongo().getDB('${MONGO_DB}').getCollectionNames()).length > 0 ? db.getMongo().getDB('${MONGO_DB}').getCollectionNames() : '(空/不存在)')" \
      || warn "Mongo 查询失败"
  else
    warn "${MONGO_DEPLOY} pod 不可达"
  fi

  echo ""
  echo "=== DolphinScheduler ==="
  if [[ -f "$DS_ONBOARD" ]]; then
    python3 "$DS_ONBOARD" "$ID" --status 2>/dev/null \
      || echo "  (DS 查询不可用，可手动在 Web UI 看 project db-course-${ID})"
  else
    echo "  DS project: db-course-${ID}（手动检查）"
  fi
}

# ===== dispatch =====
case "$ACTION" in
  deploy|--deploy|"")
    do_deploy
    ;;
  --uninstall|-u)
    do_uninstall
    ;;
  --status|-s)
    do_status
    ;;
  *)
    echo "未知动作: $ACTION"; echo "用法: $0 <student-id> [--uninstall|--status]"; exit 1;;
esac
