#!/bin/bash
set -e

# 先把渲染后的配置打一遍：出问题时 `kubectl logs` 里能直接看到 TAILDIR 的 filegroups
# 正则和 KafkaSink 的 bootstrap.servers，不用去猜 ConfigMap 渲染成了什么。
echo "=== Flume config (agent ${FLUME_AGENT_NAME:-a1}) ==="
cat "${FLUME_CONFIG_FILE:-/opt/flume-config/flume.conf}"
echo "=== End config ==="

# 堆大小由 chart 的 FLUME_JAVA_OPTS 给（replayer.yaml 里是 -Xms256m -Xmx1024m）。
# 这里只补日志级别，**不覆盖**它 —— 以前是无条件 export，chart 设的值被冲掉了。
# 默认 INFO：DEBUG 会把每条 TAILDIR 事件都打一行，agent 先被自己的日志拖慢。
# 要查细节时把 FLUME_ROOT_LOGGER 设成 "DEBUG,console"。
ROOT_LOGGER="${FLUME_ROOT_LOGGER:-INFO,console}"
if [ -z "${FLUME_JAVA_OPTS:-}" ]; then
  FLUME_JAVA_OPTS="-Xms256m -Xmx1024m"
fi
export FLUME_JAVA_OPTS="${FLUME_JAVA_OPTS} -Dflume.root.logger=${ROOT_LOGGER}"

exec /opt/flume/bin/flume-ng agent \
  -n "${FLUME_AGENT_NAME:-a1}" \
  -c "${FLUME_CONF_DIR:-/opt/flume/conf}" \
  -f "${FLUME_CONFIG_FILE:-/opt/flume-config/flume.conf}"
