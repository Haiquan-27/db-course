#!/bin/bash
# 学生 onboarding 脚本
# 用法: ./onboard-student.sh <student-id> [--uninstall|--status]
set -euo pipefail
ID="${1:?Usage: onboard-student.sh <student-id> [--uninstall|--status]}"
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
NS="db-course-${ID}"
ACTION="${2:-deploy}"

case "$ACTION" in
  deploy)
    echo ">>> 部署学生层 ${ID} 到 ${NS} ..."
    helm upgrade --install "db-course-${ID}" "$CHART_DIR" -n "$NS" \
      --create-namespace \
      -f "$CHART_DIR/profiles/tenant.yaml" \
      --set "tenant.id=${ID}"
    echo ">>> 等待 init hooks 完成 (best-effort) ..."
    kubectl -n "$NS" wait --for=condition=complete job \
      -l job-name --timeout=300s 2>/dev/null || true
    echo ">>> 创建 DolphinScheduler 账号 + project ..."
    python3 "$(cd "$(dirname "$0")/../.." && pwd)/scripts/ds-onboard-student.py" "$ID" \
      || echo "  (WARN) DS onboarding 未完成, 可后续手动运行: python3 scripts/ds-onboard-student.py ${ID}"
    echo ""
    echo "=== Student ${ID} onboarded ==="
    echo "  Namespace    : ${NS}"
    echo "  MySQL 库     : db_course_dining_${ID} / db_course_crowd_${ID}"
    echo "  Kafka topic  : track-raw-${ID}"
    echo "  HBase 表     : crowd:${ID}_tag / crowd:${ID}_packet"
    echo "  HDFS 目录    : /db-course/${ID}/"
    echo "  Neo4j        : dedicated instance, default 'neo4j' db"
    echo "  DS project   : db-course-${ID}"
    echo ""
    echo "访问:"
    echo "  kubectl -n ${NS} get pods"
    ;;
  --uninstall)
    echo ">>> 卸载学生 ${ID} (namespace ${NS}) ..."
    helm uninstall "db-course-${ID}" -n "$NS"
    echo ">>> 提示: HDFS 目录 /db-course/${ID}/ 与 HBase 表 crowd:${ID}_* 需手动清理:"
    echo "  kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- hdfs dfs -rm -r /db-course/${ID}"
    echo "  kubectl -n bigdata-infra-mxk exec hbase-master-0 -- bash -c \"echo \\\"disable 'crowd:${ID}_tag'; drop 'crowd:${ID}_tag'\\\" | hbase shell\""
    kubectl delete namespace "$NS" --ignore-not-found
    ;;
  --status)
    helm status "db-course-${ID}" -n "$NS" || true
    kubectl -n "$NS" get pods
    ;;
esac
