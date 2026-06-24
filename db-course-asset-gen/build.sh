#!/usr/bin/env bash
# Build the asset-gen image with a self-contained context (seed data baked in).
# Usage: ./build.sh [image]   (default harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0)
set -euo pipefail
cd "$(dirname "$0")/.."   # repo root
IMG="${1:-harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0}"
CTX="$(mktemp -d)"
trap 'rm -rf "$CTX"' EXIT
mkdir -p "$CTX/scripts/data-generator/seed_sql"
cp -r db-course-asset-gen "$CTX/"
cp -r scripts/data-generator/seed "$CTX/scripts/data-generator/seed"
cp scripts/data-generator/seed_sql/ad_creatives.jsonl "$CTX/scripts/data-generator/seed_sql/"
printf 'output/\ntests/\n__pycache__/\n*.pyc\n.git/\nmain.py\n' > "$CTX/db-course-asset-gen/.dockerignore"
docker build -f db-course-asset-gen/Dockerfile -t "$IMG" "$CTX"
echo "Built $IMG"
