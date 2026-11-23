# 仅作为 MySQL JDBC driver 的载体镜像（alpine + mysql-connector-j），
# 供 hive-metastore 的 initContainer 拷进共享卷。
#
# 构建（需先把 mysql-connector-j-8.0.33.jar 放到本目录）：
#   docker build -t harbor.bbt.sspu.edu.cn/sspu/mysql-driver:8.0.33 .
#
# 注：registry 里现存的仍是旧名 harbor.bbt.sspu.edu.cn/sspu/dolphinscheduler-init:3.2.0
# （本文件原在 docker/dolphinscheduler/Dockerfile.init）。改名需要重新构建推送；
# 在那之前 deploy/helm/db-course/templates/tenant/hive-metastore.yaml 仍引用旧名。
FROM alpine:3.19
COPY mysql-connector-j-8.0.33.jar /driver/mysql-connector-j-8.0.33.jar
