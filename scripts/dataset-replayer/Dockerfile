# 数据集回放器镜像 —— 实时腿的数据源。
#
# 没有 npm 依赖（CSV 解析和最小堆都是手写的，见 src/csv.js 的注释），
# 所以这里不跑 npm install：镜像构建完全不碰 npm registry，
# 内网构建机上没有外网也能出镜像。
FROM node:20-alpine

# 时区固定 UTC：回放器读的是数据集里的 UTC 时间戳，容器时区若为 +08
# 会让日志时间戳和事件时间对不上，排障时容易被带偏。
ENV TZ=UTC
WORKDIR /app

COPY package.json ./
COPY src ./src

# 回放器以非 root 跑：它挂的是数据集只读卷，写的是日志卷，不需要任何特权。
USER node

ENTRYPOINT ["node", "/app/src/index.js"]
