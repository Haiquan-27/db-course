#!/bin/bash
set -e

# Overlay config from /tmp/hbase-config if present
if [ -d /tmp/hbase-config ]; then
    for f in /tmp/hbase-config/*; do
        [ -f "$f" ] && cp "$f" "$HBASE_CONF_DIR/"
    done
fi

# Overlay Hadoop config from /tmp/hadoop-config if present (for HDFS client)
if [ -d /tmp/hadoop-config ]; then
    for f in /tmp/hadoop-config/*; do
        [ -f "$f" ] && cp "$f" "$HBASE_CONF_DIR/"
    done
fi

# Execute the requested service
exec "$@"
