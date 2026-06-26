#!/usr/bin/env bash
#
# student-data-volume.sh — 学生"我的数据量"只读聚合脚本
#
# 用法:
#   ./scripts/student-data-volume.sh <id> [dt]
#
# 一条命令看全自己在各存储里的数据量。只读、幂等、容错
# (单项失败打 N/A 不中断整体)。全部走公用 ns `bigdata-infra-mxk`
# 的中间件 Pod,按库名/表名/topic/目录/key 隔离学生 <id>。
#
# 依赖: kubectl(已配置 bigdata-infra-mxk 的 kubeconfig)。
#
# 可通过环境变量覆盖 kubectl exec 的目标(默认匹配 helm chart 的
# 实际资源名 / 类型, 见下方注释):
#   NS_INFRA          公用命名空间           (默认 bigdata-infra-mxk)
#   HDFS_TARGET       HDFS 目标              (默认 sts/hdfs)        — StatefulSet "hdfs"
#   HBASE_TARGET      HBase 目标             (默认 sts/hbase-master)— StatefulSet "hbase-master"
#   KAFKA_TARGET      Kafka 目标             (默认 sts/kafka)       — StatefulSet "kafka"
#   MYSQL_TARGET      MySQL 目标             (默认 deploy/mysql)    — Deployment "mysql"
#   REDIS_TARGET      Redis 目标             (默认 deploy/redis)    — Deployment "redis"
#   MONGO_TARGET      MongoDB 目标           (默认 deploy/mongodb)  — Deployment "mongodb"
#   NEO4J_TARGET      Neo4j 目标             (默认 deploy/neo4j)    — Deployment "neo4j"
#   HIVE_TARGET       Hive/spark-sql 目标    (默认 deploy/yarn-historyserver) — 历史上有 spark-history/yarn-historyserver/dolphinscheduler 多个候选,脚本自动 fallback
#   HBASE_ZK_QUORUM   HBase 连接 zk 地址     (默认 zookeeper-svc.bigdata-infra-mxk.svc.sspu.local)
#   HBASE_ZNODE_PARENT zk znode parent       (默认 /hbase)
#   MYSQL_ROOT_USER   MySQL root 用户       (默认 root)
#   MYSQL_ROOT_PASS   MySQL root 密码       (默认 root)
#   NEO4J_USER        Neo4j 用户            (默认 neo4j)
#   NEO4J_PASS        Neo4j 密码            (默认 password)
#   MONGO_USER        Mongo 用户            (默认 root)
#   MONGO_PASS        Mongo 密码            (默认 root)

set -euo pipefail

# ---------- 默认值(可被同名环境变量覆盖) ----------
NS_INFRA="${NS_INFRA:-bigdata-infra-mxk}"
HDFS_TARGET="${HDFS_TARGET:-sts/hdfs}"
HBASE_TARGET="${HBASE_TARGET:-sts/hbase-master}"
KAFKA_TARGET="${KAFKA_TARGET:-sts/kafka}"
MYSQL_TARGET="${MYSQL_TARGET:-deploy/mysql}"
REDIS_TARGET="${REDIS_TARGET:-deploy/redis}"
MONGO_TARGET="${MONGO_TARGET:-deploy/mongodb}"
NEO4J_TARGET="${NEO4J_TARGET:-deploy/neo4j}"
HIVE_TARGET="${HIVE_TARGET:-deploy/yarn-historyserver}"
HBASE_ZK_QUORUM="${HBASE_ZK_QUORUM:-zookeeper-svc.bigdata-infra-mxk.svc.sspu.local}"
HBASE_ZNODE_PARENT="${HBASE_ZNODE_PARENT:-/hbase}"
MYSQL_ROOT_USER="${MYSQL_ROOT_USER:-root}"
MYSQL_ROOT_PASS="${MYSQL_ROOT_PASS:-root}"
NEO4J_USER="${NEO4J_USER:-neo4j}"
NEO4J_PASS="${NEO4J_PASS:-password}"
MONGO_USER="${MONGO_USER:-root}"
MONGO_PASS="${MONGO_PASS:-root}"

# ---------- 帮助 / 参数解析 ----------
usage() {
    cat <<'EOF'
学生"我的数据量"只读聚合脚本

用法:
  ./scripts/student-data-volume.sh <id> [dt]

参数:
  <id>   学生 ID(小写字母/数字/下划线/连字符, ^[a-z0-9_-]+$)
  [dt]   日期 YYYYMMDD(默认今天),用于 Redis 当日计数 key

示例:
  ./scripts/student-data-volume.sh t01
  ./scripts/student-data-volume.sh t01 20260626

环境变量覆盖(见脚本头注释): NS_INFRA, HDFS_TARGET, HBASE_TARGET,
  KAFKA_TARGET, MYSQL_TARGET, REDIS_TARGET, MONGO_TARGET, NEO4J_TARGET,
  HIVE_TARGET, HBASE_ZK_QUORUM, MYSQL_ROOT_PASS, NEO4J_PASS, MONGO_PASS ...
EOF
}

if [[ $# -lt 1 || $# -gt 2 || "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 1
fi

ID="$1"
DT="${2:-$(date +%Y%m%d)}"

# ---------- 校验 <id>(防注入,虽然只读) ----------
if ! [[ "$ID" =~ ^[a-z0-9_-]+$ ]]; then
    echo "ERROR: 非法学生 ID '$ID'(必须匹配 ^[a-z0-9_-]+$ )" >&2
    echo "只允许小写字母、数字、下划线、连字符。" >&2
    exit 2
fi
if ! [[ "$DT" =~ ^[0-9]{8}$ ]]; then
    echo "ERROR: 非法日期 '$DT'(必须 YYYYMMDD)" >&2
    exit 2
fi

# ---------- 工具函数 ----------
# 按命名约定拼资源名
crowd_db="db_course_crowd_${ID}"
dining_db="db_course_dining_${ID}"
hbase_tag="crowd:${ID}_tag"
hbase_packet="crowd:${ID}_packet"
kafka_topic="track-raw-${ID}"
hdfs_dir="/db-course/${ID}/"
redis_key="track:counter:total:${ID}:${DT}"
mongo_db="db_${ID}"

# 安全的 kubectl exec 封装:失败由调用方用 `|| true` 兜底,不中断整体
# 用法: kexec <target> -- <cmd...>     (显式 -- 兼容 kubectl 习惯,函数会吸收它)
kexec() {
    local target="$1"; shift
    [[ "${1:-}" == "--" ]] && shift   # 吸收显式的 -- 分隔符
    kubectl -n "$NS_INFRA" exec "$target" -- "$@"
}

# ---------- HBase count 封装 ----------
# hbase shell 需读 hbase-site.xml 才能连公用 zk。这里按
# hooks/hbase-init.yaml 的 printf 方式生成临时 site 文件,
# 再用 HBASE_CONF_DIR 指向它跑 hbase shell。
# 为避免在 bash 里嵌套引号/heredoc 出错,把要执行的脚本通过 stdin 喂给
#   kubectl exec -- bash -s   (stdin = 完整脚本,无额外转义)
# 用法: hbase_count <table>   -> stdout 输出整数行数(失败打 N/A)
hbase_count() {
    local table="$1"
    local table_esc="${table//\'/\'\\\'\'}"   # 单引号转义,防注入
    # 把完整的 pod 内脚本通过 stdin 传给 bash -s
    # (table / zk / znode / id 都已在外层校验过格式,无注入风险)
    printf '%s\n' \
        'set -e' \
        "mkdir -p /tmp/hbconf_${ID}" \
        "printf '<?xml version=\"1.0\"?>\\n<configuration>\\n  <property><name>hbase.zookeeper.quorum</name><value>${HBASE_ZK_QUORUM}</value></property>\\n  <property><name>zookeeper.znode.parent</name><value>${HBASE_ZNODE_PARENT}</value></property>\\n  <property><name>hbase.zookeeper.property.clientPort</name><value>2181</value></property>\\n</configuration>\\n' > /tmp/hbconf_${ID}/hbase-site.xml" \
        "export HBASE_CONF_DIR=/tmp/hbconf_${ID}" \
        "echo \"count '${table_esc}'\" | hbase shell -n 2>/dev/null | grep -E '^[0-9]+ row' | awk '{print \$1}'" \
        | kubectl -n "$NS_INFRA" exec -i "$HBASE_TARGET" -- bash -s
}

# 单项查询的统一兜底:每段已就地用 `[[ -z ... ]] && val=N/A`,
# 失败不中断整体(set -e 只对未受 `|| true` 保护的命令生效)。

# 打印区段标题
section() {
    echo
    echo "=== $1 ==="
}

# 打印单行键值(左对齐键,右对齐值)
row() {
    local k="$1" v="$2"
    printf "  %-32s %s\n" "$k" "$v"
}

# ---------- 头部 ----------
echo "############################################################"
echo "#  学生「我的数据量」聚合报告 (只读)"
echo "############################################################"
printf  "  %-32s %s\n" "学生 ID:" "$ID"
printf  "  %-32s %s\n" "日期(dt):" "$DT"
printf  "  %-32s %s\n" "公用命名空间:" "$NS_INFRA"
echo "############################################################"

# ============================================================
# HDFS — 目录大小
# ============================================================
section "HDFS (HDFS 目录 /db-course/<id>/)"
hdfs_size="$(kexec "$HDFS_TARGET" -- bash -c "hdfs dfs -du -s -h '${hdfs_dir}' 2>/dev/null | awk '{print \$1\" \"\$2}'" 2>/dev/null | tail -1 || true)"
if [[ -z "${hdfs_size// }" ]]; then
    # 退化到无 -h,或者目录可能不存在
    hdfs_size="$(kexec "$HDFS_TARGET" -- bash -c "hdfs dfs -du -s '${hdfs_dir}' 2>/dev/null | awk '{print \$1\" bytes\"}'" 2>/dev/null | tail -1 || true)"
fi
[[ -z "${hdfs_size// }" ]] && hdfs_size="N/A (目录可能未创建)"
row "目录大小 (${hdfs_dir})" "$hdfs_size"

# ============================================================
# HBase — 表行数(tag / packet)
# ============================================================
section "HBase (表 crowd:<id>_tag / crowd:<id>_packet)"
tag_cnt="$(hbase_count "$hbase_tag" 2>/dev/null | tail -1 || true)"
packet_cnt="$(hbase_count "$hbase_packet" 2>/dev/null | tail -1 || true)"
[[ -z "${tag_cnt// }" ]] && tag_cnt="N/A"
[[ -z "${packet_cnt// }" ]] && packet_cnt="N/A"
row "${hbase_tag} 行数" "$tag_cnt"
row "${hbase_packet} 行数" "$packet_cnt"

# ============================================================
# Hive — spark-sql / yarn-historyserver 上 COUNT
# ============================================================
section "Hive (库 <id>_ods.ods_track_event, dt=<dt>)"
hive_cnt=""
for cand in "$HIVE_TARGET" "deploy/spark-history" "deploy/dolphinscheduler"; do
    hive_cnt="$(kubectl -n "$NS_INFRA" exec "$cand" -- \
        spark-sql -e "SELECT COUNT(*) FROM ${ID}_ods.ods_track_event WHERE dt='${DT}'" 2>/dev/null \
        | tail -1 || true)"
    if [[ -n "$hive_cnt" && "$hive_cnt" =~ ^[0-9]+$ ]]; then
        break
    fi
done
[[ -z "$hive_cnt" || ! "$hive_cnt" =~ ^[0-9]+$ ]] && hive_cnt="N/A"
row "${ID}_ods.ods_track_event WHERE dt=${DT}" "$hive_cnt"

# ============================================================
# Kafka — topic 历史消息数(offset 求和)
# ============================================================
section "Kafka (topic track-raw-<id>, offset 求和=历史消息数)"
kafka_cnt="$(kubectl -n "$NS_INFRA" exec "$KAFKA_TARGET" -- bash -c "
    kafka-run-class kafka.tools.GetOffsetShell \
        --topic '${kafka_topic}' \
        --bootstrap-server localhost:9092 2>/dev/null \
    | awk -F: '{s+=\$3} END{print s+0}'
" 2>/dev/null | tail -1 || true)"
[[ -z "$kafka_cnt" || ! "$kafka_cnt" =~ ^[0-9]+$ ]] && kafka_cnt="N/A"
row "${kafka_topic} 历史消息数(offset 和)" "$kafka_cnt"

# ============================================================
# MySQL — crowd 元信息 / job run stats
# ============================================================
section "MySQL (库 db_course_crowd_<id>)"
crowd_cnt="$(kubectl -n "$NS_INFRA" exec "$MYSQL_TARGET" -- \
    mysql -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASS" -N -e \
    "SELECT COUNT(*) FROM ${crowd_db}.t_crowd_meta" 2>/dev/null \
    | tail -1 || true)"
total_users="$(kubectl -n "$NS_INFRA" exec "$MYSQL_TARGET" -- \
    mysql -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASS" -N -e \
    "SELECT COALESCE(SUM(user_count),0) FROM ${crowd_db}.t_crowd_meta" 2>/dev/null \
    | tail -1 || true)"
# t_job_run_stats 可能不存在(阶段2 才建) — 单独 try,失败 N/A 不影响其它
job_runs="$(kubectl -n "$NS_INFRA" exec "$MYSQL_TARGET" -- \
    mysql -u"$MYSQL_ROOT_USER" -p"$MYSQL_ROOT_PASS" -N -e \
    "SELECT COUNT(*) FROM ${crowd_db}.t_job_run_stats" 2>/dev/null \
    | tail -1 || true)"
[[ -z "$crowd_cnt" || ! "$crowd_cnt" =~ ^[0-9]+$ ]] && crowd_cnt="N/A"
[[ -z "$total_users" || ! "$total_users" =~ ^[0-9]+$ ]] && total_users="N/A"
[[ -z "$job_runs" || ! "$job_runs" =~ ^[0-9]+$ ]] && job_runs="N/A (表可能未建)"
row "${crowd_db}.t_crowd_meta 行数" "$crowd_cnt"
row "${crowd_db}.t_crowd_meta SUM(user_count)" "$total_users"
row "${crowd_db}.t_job_run_stats 行数" "$job_runs"

# ============================================================
# Redis — 当日埋点总数
# ============================================================
section "Redis (key track:counter:total:<id>:<dt>)"
redis_val="$(kubectl -n "$NS_INFRA" exec "$REDIS_TARGET" -- \
    redis-cli GET "$redis_key" 2>/dev/null | tail -1 || true)"
# redis-cli GET 不存在的 key 返回 nil(空行)
if [[ -z "$redis_val" ]]; then
    redis_val="(nil / 无当日数据)"
fi
row "GET ${redis_key}" "$redis_val"

# ============================================================
# MongoDB — db_<id> dataSize
# ============================================================
section "MongoDB (db db_<id>)"
mongo_size="$(kubectl -n "$NS_INFRA" exec "$MONGO_TARGET" -- \
    mongosh --quiet -u "$MONGO_USER" -p "$MONGO_PASS" --eval \
    "db.getSiblingDB('${mongo_db}').runCommand({dbStats:1}).dataSize" 2>/dev/null \
    | tail -1 || true)"
[[ -z "$mongo_size" || ! "$mongo_size" =~ ^-?[0-9]+$ ]] && mongo_size="N/A"
row "db_${ID} dataSize(bytes)" "$mongo_size"

# ============================================================
# Neo4j — student_id 属性节点数(主) + label 兜底
# ============================================================
section "Neo4j (节点 student_id='<id>')"
neo4j_cnt="$(kubectl -n "$NS_INFRA" exec "$NEO4J_TARGET" -- \
    cypher-shell -u "$NEO4J_USER" -p "$NEO4J_PASS" --format plain \
    "MATCH (n) WHERE n.student_id='${ID}' RETURN count(n) AS c" 2>/dev/null \
    | grep -E '^[[:space:]]*[0-9]+' | tail -1 | tr -d ' ' || true)"
# 用 student_id 属性为主;为空时尝试 label 隔离 :User_<id>
if [[ -z "$neo4j_cnt" || ! "$neo4j_cnt" =~ ^[0-9]+$ ]]; then
    neo4j_cnt="$(kubectl -n "$NS_INFRA" exec "$NEO4J_TARGET" -- \
        cypher-shell -u "$NEO4J_USER" -p "$NEO4J_PASS" --format plain \
        "MATCH (n:\`User_${ID}\`) RETURN count(n) AS c" 2>/dev/null \
        | grep -E '^[[:space:]]*[0-9]+' | tail -1 | tr -d ' ' || true)"
fi
[[ -z "$neo4j_cnt" || ! "$neo4j_cnt" =~ ^[0-9]+$ ]] && neo4j_cnt="N/A"
row "MATCH (n) WHERE n.student_id='${ID}'" "$neo4j_cnt"

# ---------- 收尾 ----------
echo
echo "############################################################"
echo "#  报告结束。单项 N/A 表示该存储尚未写入或目标 Pod 不可达。"
echo "############################################################"
