# Build via db-course-asset-gen/build.sh — it assembles a self-contained temp context
# (asset-gen code + scripts/data-generator/seed) because the repo-root .dockerignore
# excludes scripts/, and config.yaml resolves ../scripts/* -> /scripts in-image.
FROM python:3.11-slim

# China mirrors for apt + pip
RUN sed -i 's|deb.debian.org|mirrors.aliyun.com|g; s|security.debian.org|mirrors.aliyun.com|g' \
        /etc/apt/sources.list.d/debian.sources 2>/dev/null || \
    sed -i 's|deb.debian.org|mirrors.aliyun.com|g; s|security.debian.org|mirrors.aliyun.com|g' \
        /etc/apt/sources.list 2>/dev/null || true
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
RUN pip install --no-cache-dir -i https://pypi.tuna.tsinghua.edu.cn/simple \
        httpx pyyaml ffmpeg-python rich boto3 pillow

# asset-gen code (config.yaml uses ../scripts/* paths which resolve to /scripts in-image)
COPY db-course-asset-gen/ /app/
RUN rm -rf /app/output /app/tests /app/__pycache__ /app/main.py

# seed data so config.yaml ../scripts/* paths resolve inside the image
COPY scripts/data-generator/seed/ /scripts/data-generator/seed/
COPY scripts/data-generator/seed_sql/ad_creatives.jsonl /scripts/data-generator/seed_sql/ad_creatives.jsonl

ENTRYPOINT ["python", "pipeline.py"]
