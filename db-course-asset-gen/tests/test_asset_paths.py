from asset_paths import (
    dish_s3_key, dish_filename, ad_image_s3_key, ad_video_s3_key,
    restaurant_s3_key, public_url_to_stem,
)

def test_dish_filename_from_image_url():
    assert dish_filename("/img/dish/cantonese-01.png") == "cantonese-01"

def test_dish_s3_key_jpg():
    assert dish_s3_key("/img/dish/cantonese-01.png") == "img/dish/cantonese-01.jpg"

def test_dish_s3_key_already_jpg():
    assert dish_s3_key("/img/dish/cantonese-01.jpg") == "img/dish/cantonese-01.jpg"

def test_ad_image_s3_key():
    assert ad_image_s3_key("ad_adv_00000001_camp_00000001") == "img/ad/ad_adv_00000001_camp_00000001_banner.jpg"

def test_ad_video_s3_key():
    assert ad_video_s3_key("ad_adv_00000002_camp_00000003") == "video/ad/ad_adv_00000002_camp_00000003_promo.mp4"

def test_restaurant_s3_key():
    assert restaurant_s3_key("restaurant_cantonese_01.png") == "img/restaurant/restaurant_cantonese_01.jpg"
