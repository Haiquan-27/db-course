FROM node:20-slim

WORKDIR /app

# Install deps first (layer caching)
COPY package.json package-lock.json ./
RUN npm config set registry http://mirrors.bbt.sspu.edu.cn/repository/npm && \
    npm install --omit=dev && \
    npm cache clean --force

# Install mysql client for debugging
RUN apt-get update -qq && apt-get install -y -qq default-mysql-client > /dev/null 2>&1 && rm -rf /var/lib/apt/lists/*

# Copy app code
COPY *.js *.cjs ./

# Shared algorithm layer (offline dataset generator + online simulators both use it)
COPY lib/ ./lib/

# Copy seed data
COPY seed/ ./seed/

# Copy profiles
COPY profiles.yml ./

# Default: inject seed + bulk data directly into MySQL
ENTRYPOINT ["node", "inject-data.js"]
