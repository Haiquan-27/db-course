from unittest.mock import MagicMock, patch
from s3_uploader import S3Uploader


def _cfg():
    return dict(endpoint="http://s3:30480", bucket="s3", access_key="k", secret_key="s", region="us-east-1")


def test_put_jpg_sets_content_type_and_prefix():
    with patch("s3_uploader.boto3") as mboto:
        client = MagicMock()
        mboto.client.return_value = client
        up = S3Uploader(**_cfg())
        up.put_image("img/dish/cantonese-01.jpg", b"\xff\xd8\xffdata")
        kwargs = client.put_object.call_args.kwargs
        assert kwargs["Bucket"] == "s3"
        assert kwargs["Key"] == "bigdata-imgs/img/dish/cantonese-01.jpg"
        assert kwargs["ContentType"] == "image/jpeg"
        assert "immutable" in kwargs["CacheControl"]


def test_put_video_sets_mp4_content_type():
    with patch("s3_uploader.boto3") as mboto:
        client = MagicMock()
        mboto.client.return_value = client
        up = S3Uploader(**_cfg())
        up.put_video("video/ad/ad_adv_00000001_camp_00000001_promo.mp4", b"MP4DATA")
        kwargs = client.put_object.call_args.kwargs
        assert kwargs["ContentType"] == "video/mp4"
        assert kwargs["Key"] == "bigdata-imgs/video/ad/ad_adv_00000001_camp_00000001_promo.mp4"
