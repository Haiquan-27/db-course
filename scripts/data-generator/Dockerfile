FROM node:20-slim

WORKDIR /app

# Install deps first (layer caching)
COPY package.json package-lock.json ./
RUN npm config set registry https://registry.npmmirror.com && \
    npm install --omit=dev && \
    npm cache clean --force

# Copy app code
COPY *.js *.cjs ./

# Copy seed data
COPY seed/ ./seed/
COPY seed_sql/ ./seed_sql/

# Copy profiles
COPY profiles.yml ./

# Output directory
RUN mkdir -p /app/bulk_sql

# Default: generate seed SQL + bulk SQL, then print load commands
ENTRYPOINT ["node", "master-coordinator.js"]
