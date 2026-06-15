FROM eclipse-temurin:11-jre-jammy

ARG HBASE_VERSION=2.6.5
ARG HADOOP_VERSION=3.3.6

RUN apt-get update && apt-get install -y --no-install-recommends curl procps && rm -rf /var/lib/apt/lists/*

# Copy HBase tarball from build context and extract
COPY hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz /tmp/hbase.tar.gz
RUN tar -xzf /tmp/hbase.tar.gz -C /opt && \
    rm /tmp/hbase.tar.gz && \
    ln -s /opt/hbase-${HBASE_VERSION}-hadoop3 /opt/hbase && \
    test -x /opt/hbase/bin/hbase

ENV HBASE_HOME=/opt/hbase
ENV HBASE_CONF_DIR=/opt/hbase/conf
ENV PATH=$HBASE_HOME/bin:$PATH

WORKDIR /opt/hbase

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
