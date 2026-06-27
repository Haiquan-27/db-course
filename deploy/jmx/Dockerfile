# jmx-exporter 镜像: jmx_prometheus_httpserver (官方 jar) + JRE
# CI 构建（.gitlab-ci.yml: jmx-exporter-image）→ harbor/sspu/jmx-exporter
# 因 bitnami/jmx-exporter 已从 docker.io 删除, 自建 vendor jar 版。
# ENTRYPOINT: java -jar /jmx.jar <port> <config.yml>
FROM eclipse-temurin:11-jre-alpine
COPY jmx_prometheus_httpserver.jar /jmx.jar
EXPOSE 9308
ENTRYPOINT ["java", "-jar", "/jmx.jar"]
