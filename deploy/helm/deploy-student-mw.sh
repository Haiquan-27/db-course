#!/bin/bash
# 学生私有数据中间件一键部署
# 学生只需指定自己的 namespace, 即可在该 ns 部署 mongodb + neo4j (用于私有实验/作业)。
# 用法:
#   ./deploy-student-mw.sh <namespace>            部署/升级
#   ./deploy-student-mw.sh <namespace> --status   查看状态
#   ./deploy-student-mw.sh <namespace> --uninstall 卸载
# 示例:
#   ./deploy-student-mw.sh db-course-zhangsan
#   ./deploy-student-mw.sh my-lab
set -euo pipefail
NS="${1:?Usage: deploy-student-mw.sh <namespace> [--status|--uninstall]}"
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
RELEASE="db-course-mw"
ACTION="${2:-deploy}"

case "$ACTION" in
  deploy)
    echo ">>> 在 namespace ${NS} 部署学生私有中间件 (mongodb + neo4j) ..."
    helm upgrade --install "$RELEASE" "$CHART_DIR" -n "$NS" \
      --create-namespace \
      -f "$CHART_DIR/profiles/student-middlewares.yaml"
    echo ">>> 等待 Pod 就绪 ..."
    kubectl -n "$NS" wait --for=condition=ready pod -l app=mongodb --timeout=180s 2>/dev/null || true
    kubectl -n "$NS" wait --for=condition=ready pod -l app=neo4j --timeout=180s 2>/dev/null || true
    echo ""
    echo "=== 学生私有中间件就绪 (ns: ${NS}) ==="
    echo "  MongoDB: mongodb-svc:27017  (同 ns 短名)"
    echo "           mongodb-svc.${NS}.svc.sspu.local:27017  (跨 ns FQDN)"
    echo "  Neo4j:   bolt://neo4j-svc:7687"
    echo "           bolt://neo4j-svc.${NS}.svc.sspu.local:7687  (跨 ns FQDN)"
    echo ""
    echo "Pods:"
    kubectl -n "$NS" get pods
    ;;
  --status)
    helm status "$RELEASE" -n "$NS" || true
    kubectl -n "$NS" get pods,svc
    ;;
  --uninstall)
    echo ">>> 卸载 ${NS} 里的学生中间件 ..."
    helm uninstall "$RELEASE" -n "$NS"
    echo ">>> namespace ${NS} 保留 (如需删除: kubectl delete ns ${NS})"
    ;;
  *)
    echo "未知动作: $ACTION"; echo "用法: $0 <namespace> [--status|--uninstall]"; exit 1;;
esac
