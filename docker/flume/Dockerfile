# Flume 1.11.0 —— 回放器的采集 sidecar（TAILDIR 盯日志目录 → Kafka track-raw）。
#
# 87 MB 的发行包**不进仓库**（*.gz 在 .gitignore 里，也不该把二进制塞进 git），
# 构建时从国内 Apache 镜像拉取，并用 Apache 公布的 sha512 校验。国内 CI runner 到
# tsinghua/aliyun 是通的（kaggle-uploader 的 pip 也走国内镜像）。
#
# 拉取放在独立的 curl 阶段，最终镜像里不留 curl 和 ca-certificates —— 运行期只需要 JRE。
FROM curlimages/curl:8.6.0 AS fetch

ARG FLUME_VERSION=1.11.0
# Apache 官方 https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz.sha512
ARG FLUME_SHA512=a825020fa6f95332911a294fca098813d2f2ca371d2321b0ffd7297b6a4fcc11b1b819258364d84071ee8baa591cc12982c39c0e6c7793fecfaae4893d99a268

RUN set -eux; \
    for base in \
        https://mirrors.tuna.tsinghua.edu.cn/apache \
        https://mirrors.aliyun.com/apache \
        https://archive.apache.org/dist ; do \
      echo "fetching from ${base}"; \
      if curl -fSL --retry 3 --connect-timeout 20 \
           -o /tmp/flume.tar.gz \
           "${base}/flume/${FLUME_VERSION}/apache-flume-${FLUME_VERSION}-bin.tar.gz"; then \
        break; \
      fi; \
    done; \
    test -s /tmp/flume.tar.gz; \
    actual=$(sha512sum /tmp/flume.tar.gz | cut -d' ' -f1); \
    test "${actual}" = "${FLUME_SHA512}"

FROM eclipse-temurin:11-jre-jammy

ARG FLUME_VERSION=1.11.0

COPY --from=fetch /tmp/flume.tar.gz /tmp/flume.tar.gz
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
