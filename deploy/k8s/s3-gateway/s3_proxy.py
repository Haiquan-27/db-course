"""Minimal SigV4 S3 signing proxy.

Maps /img/* and /video/* to s3://s3/bigdata-imgs/* and streams the object back
with signed requests (bucket stays private). Run: uvicorn s3_proxy:app --host 0.0.0.0 --port 80
"""
import os

from starlette.applications import Starlette
from starlette.routing import Route
from starlette.responses import Response, PlainTextResponse

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKET = os.environ.get("S3_BUCKET", "s3")
PREFIX = "bigdata-imgs"
CT_MAP = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".mp4": "video/mp4",
    ".webp": "image/webp",
}

_client = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["S3_SECRET_ACCESS_KEY"],
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    region_name=os.environ.get("S3_REGION", "us-east-1"),
)


async def fetch(request):
    rel = request["path"].lstrip("/")  # e.g. img/dish/cantonese-01.jpg
    key = f"{PREFIX}/{rel}"
    try:
        obj = _client.get_object(Bucket=BUCKET, Key=key)
    except ClientError as e:
        code = e.response["Error"]["Code"]
        status = 404 if code in ("NoSuchKey", "404") else 500
        return PlainTextResponse(f"S3 {code}", status_code=status)
    body = obj["Body"].read()
    ext = "." + key.rsplit(".", 1)[-1].lower() if "." in key else ""
    content_type = CT_MAP.get(ext, obj.get("ContentType", "application/octet-stream"))
    headers = {
        "Content-Type": content_type,
        "Cache-Control": "public, max-age=2592000, immutable",
        "Content-Length": str(len(body)),
    }
    return Response(body, status_code=200, headers=headers)


async def health(request):
    return PlainTextResponse("ok")


app = Starlette(routes=[
    Route("/img/{path:path}", fetch),
    Route("/video/{path:path}", fetch),
    Route("/health", health),
])
