FROM apache/dolphinscheduler-standalone-server:3.2.0

# Add MySQL JDBC driver to all server lib directories
COPY mysql-connector-j-8.0.33.jar /tmp/mysql-connector.jar
RUN for d in /opt/dolphinscheduler/libs \
    /opt/dolphinscheduler/api-server/libs \
    /opt/dolphinscheduler/master-server/libs \
    /opt/dolphinscheduler/worker-server/libs \
    /opt/dolphinscheduler/alert-server/libs \
    /opt/dolphinscheduler/tools/libs; do \
    [ -d "$d" ] && cp /tmp/mysql-connector.jar "$d/"; done && \
    rm /tmp/mysql-connector.jar
