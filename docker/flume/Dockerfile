FROM eclipse-temurin:11-jre-jammy

ARG FLUME_VERSION=1.11.0

# Copy and extract Flume
COPY apache-flume-${FLUME_VERSION}-bin.tar.gz /tmp/flume.tar.gz
RUN tar -xzf /tmp/flume.tar.gz -C /opt && \
    rm /tmp/flume.tar.gz && \
    ln -s /opt/apache-flume-${FLUME_VERSION}-bin /opt/flume && \
    test -x /opt/flume/bin/flume-ng

ENV FLUME_HOME=/opt/flume
ENV FLUME_CONF_DIR=/opt/flume/conf
ENV PATH=$FLUME_HOME/bin:$PATH

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
WORKDIR /opt/flume
