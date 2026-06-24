"""Derive S3 object keys and local filenames from DB paths / ad_ids.

All keys are relative to the bigdata-imgs/ prefix (caller prepends it).
Images are normalized to .jpg; videos stay .mp4.
"""
from pathlib import Path

PREFIX = "bigdata-imgs"


def public_url_to_stem(image_url: str) -> str:
    """'/img/dish/cantonese-01.png' -> 'cantonese-01'."""
    return Path(image_url).stem


def dish_filename(image_url: str) -> str:
    return public_url_to_stem(image_url)


def dish_s3_key(image_url: str) -> str:
    """'/img/dish/cantonese-01.png' -> 'img/dish/cantonese-01.jpg'."""
    return f"img/dish/{public_url_to_stem(image_url)}.jpg"


def restaurant_s3_key(image_url_or_name: str) -> str:
    """'restaurant_cantonese_01.png' -> 'img/restaurant/restaurant_cantonese_01.jpg'."""
    return f"img/restaurant/{Path(image_url_or_name).stem}.jpg"


def ad_image_s3_key(ad_id: str) -> str:
    return f"img/ad/{ad_id}_banner.jpg"


def ad_video_s3_key(ad_id: str) -> str:
    return f"video/ad/{ad_id}_promo.mp4"


def full_key(rel_key: str) -> str:
    """Prepend the bigdata-imgs prefix."""
    return f"{PREFIX}/{rel_key}"
