FROM node:20-slim

WORKDIR /app

# Install deps first (layer caching)
COPY package.json package-lock.json ./
RUN npm config set registry https://registry.npmmirror.com && \
    npm install --omit=dev && \
    npm cache clean --force

# Copy app code
COPY *.js ./

# Copy seed data
COPY seed/ ./seed/

# Copy profiles
COPY profiles.yml ./

ENTRYPOINT ["node", "master-coordinator.js"]
