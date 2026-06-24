"""boto3 path-style S3 uploader (SigV4). Bucket is shared 's3'; prefix 'bigdata-imgs/'."""
import os
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from asset_paths import full_key

CACHE = "public, max-age=2592000, immutable"


class S3Uploader:
    def __init__(self, endpoint: str, bucket: str, access_key: str, secret_key: str, region: str = "us-east-1"):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            region_name=region,
        )

    def _put(self, rel_key: str, data: bytes, content_type: str):
        return self.client.put_object(
            Bucket=self.bucket, Key=full_key(rel_key), Body=data,
            ContentType=content_type, CacheControl=CACHE,
        )

    def put_image(self, rel_key: str, jpg_bytes: bytes):
        return self._put(rel_key, jpg_bytes, "image/jpeg")

    def put_video(self, rel_key: str, mp4_bytes: bytes):
        return self._put(rel_key, mp4_bytes, "video/mp4")

    def exists(self, rel_key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=full_key(rel_key))
            return True
        except ClientError:
            return False

    @classmethod
    def from_env(cls):
        return cls(
            endpoint=os.environ["S3_ENDPOINT"],
            bucket=os.environ.get("S3_BUCKET", "s3"),
            access_key=os.environ["S3_ACCESS_KEY_ID"],
            secret_key=os.environ["S3_SECRET_ACCESS_KEY"],
            region=os.environ.get("S3_REGION", "us-east-1"),
        )
