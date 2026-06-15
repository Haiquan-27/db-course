#!/bin/bash
set -e

# Debug: dump the flume config
echo "=== Flume Config ==="
cat /opt/flume-config/flume.conf
echo "=== End Config ==="

# Execute flume-ng with debug logging
export FLUME_JAVA_OPTS="-Xms256m -Xmx1024m -Dflume.root.logger=DEBUG,console"
exec /opt/flume/bin/flume-ng agent -n a1 -c /opt/flume/conf -f /opt/flume-config/flume.conf
