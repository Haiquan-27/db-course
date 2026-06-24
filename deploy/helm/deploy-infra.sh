#!/bin/bash
# 教师脚本: 部署/重建公用中间件集群
# 用法: ./deploy-infra.sh [--rebuild]
set -euo pipefail
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
NS="bigdata-infra-mxk"

if [[ "${1:-}" == "--rebuild" ]]; then
  echo ">>> 部署公用层到 ${NS} ..."
  helm upgrade --install db-course-infra "$CHART_DIR" -n "$NS" \
    -f "$CHART_DIR/profiles/infra.yaml" --create-namespace
  echo ">>> 公用层就绪。验证:"
  kubectl -n "$NS" get sts,deploy -l app.kubernetes.io/name=db-course
elif [[ "${1:-}" == "--status" ]]; then
  kubectl -n "$NS" get sts,deploy | grep -E "hdfs|yarn|dolphin|kafka|hbase|zookeeper"
else
  echo "用法: $0 [--rebuild|--status]"
  echo "  --rebuild : helm 部署公用层 (首次或灾备)"
  echo "  --status  : 查看公用层状态"
  echo "  (无参默认 --status)"
  [[ "${1:-}" == "" ]] && exec "$0" --status
fi
