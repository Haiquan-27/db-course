#!/bin/bash
# ============================================================
# YARN NM DNS Sync — 将当前 NM pod hostnames 加入 RM deployment 的 hostAliases
#
# 背景: YARN NM 以 pod hostname 向 RM 注册，但 RM 无法解析这些 hostname。
# 本脚本获取所有 NM pod 的 IP，并将其作为 hostAliases 写入 RM deployment。
#
# 使用时机:
#   - NM DaemonSet 滚动更新后
#   - 新节点加入集群后
#   - 首次部署时
#
# 用法:
#   bash deploy/k8s/infra/yarn-nm-dns-sync.sh
# ============================================================
set -e

NAMESPACE="${NAMESPACE:-bigdata-infra-mxk}"
RM_DEPLOY="${RM_DEPLOY:-yarn-resourcemanager}"
NM_LABEL="${NM_LABEL:-app=yarn-nodemanager}"

echo "=== YARN NM DNS Sync ==="
echo "Namespace: $NAMESPACE"
echo "RM Deploy: $RM_DEPLOY"
echo ""

# 获取所有 NM pod 的 name 和 IP
NM_DATA=$(kubectl get pods -n "$NAMESPACE" -l "$NM_LABEL" -o json)
NM_COUNT=$(echo "$NM_DATA" | jq '.items | length')
echo "Found $NM_COUNT NM pods"

if [ "$NM_COUNT" -eq 0 ]; then
  echo "ERROR: No NM pods found with label $NM_LABEL"
  exit 1
fi

# 构建 hostAliases JSON
HOST_ENTRIES="["
echo "$NM_DATA" | jq -r '.items[] | "\(.status.podIP) \(.metadata.name)"' | while read ip name; do
  HOST_ENTRIES+="{\"ip\": \"$ip\", \"hostnames\": [\"$name\"]},"
  echo "  $name → $ip"
done
# Rebuild the list properly
HOST_ENTRIES=$(echo "$NM_DATA" | jq -r '[.items[] | {"ip": .status.podIP, "hostnames": [.metadata.name]}]' 2>/dev/null)

if [ -z "$HOST_ENTRIES" ] || [ "$HOST_ENTRIES" = "[]" ]; then
  echo "ERROR: Could not build hostAliases"
  exit 1
fi

echo ""
echo "Patching RM deployment with hostAliases..."

# Patch the RM deployment
kubectl patch deployment "$RM_DEPLOY" -n "$NAMESPACE" --type=json \
  -p="[{\"op\": \"replace\", \"path\": \"/spec/template/spec/hostAliases\", \"value\": $HOST_ENTRIES}]" 2>&1

echo "Waiting for RM rollout..."
kubectl rollout status deployment/"$RM_DEPLOY" -n "$NAMESPACE" --timeout=120s 2>&1

echo ""
echo "=== Sync complete ==="
echo "Verify with: kubectl exec -it deploy/$RM_DEPLOY -n $NAMESPACE -- yarn node -list"
