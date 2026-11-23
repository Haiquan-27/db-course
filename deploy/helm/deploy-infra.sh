#!/bin/bash
# 部署/重建 db-course 到单一 namespace（单实例，无学生隔离层）。
#
# 中间件与应用层放同一个 namespace，因此应用 ConfigMap 里的短服务名可直接解析。
# 用法:
#   ./deploy-infra.sh                 # 查看状态
#   ./deploy-infra.sh --infra         # 只装中间件 (kafka/hbase/zookeeper)
#   ./deploy-infra.sh --all           # 中间件 + 应用层（首次全量部署）
#   ./deploy-infra.sh --rebuild       # 同 --all，先做一次 dry-run 校验
set -euo pipefail
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
NS="${NS:-advisor-bbt}"
RELEASE="${RELEASE:-db-course}"

helm_up() {
  helm upgrade --install "$RELEASE" "$CHART_DIR" -n "$NS" --create-namespace "$@"
}

case "${1:---status}" in
  --infra)
    echo ">>> 部署中间件层到 ${NS} ..."
    helm_up -f "$CHART_DIR/profiles/infra.yaml"
    kubectl -n "$NS" get sts,deploy -l app.kubernetes.io/name=db-course
    ;;
  --all)
    echo ">>> 部署中间件层 + 应用层到 ${NS} ..."
    helm_up -f "$CHART_DIR/profiles/infra.yaml" -f "$CHART_DIR/profiles/app.yaml"
    echo ">>> 验证:"
    kubectl -n "$NS" get sts,deploy,ingress -l app.kubernetes.io/name=db-course
    kubectl -n "$NS" get ingress
    ;;
  --rebuild)
    echo ">>> dry-run 校验 ..."
    helm_up -f "$CHART_DIR/profiles/infra.yaml" -f "$CHART_DIR/profiles/app.yaml" --dry-run >/dev/null
    echo ">>> 渲染通过，正式部署 ..."
    helm_up -f "$CHART_DIR/profiles/infra.yaml" -f "$CHART_DIR/profiles/app.yaml"
    kubectl -n "$NS" get sts,deploy,ingress
    ;;
  --status)
    kubectl -n "$NS" get sts,deploy,ingress
    ;;
  *)
    echo "用法: $0 [--infra|--all|--rebuild|--status]"
    echo "  --infra   : 只部署中间件层"
    echo "  --all     : 中间件层 + 应用层"
    echo "  --rebuild : dry-run 校验后全量部署"
    echo "  --status  : 查看状态 (默认)"
    echo "  环境变量: NS=${NS} RELEASE=${RELEASE}"
    exit 1
    ;;
esac
