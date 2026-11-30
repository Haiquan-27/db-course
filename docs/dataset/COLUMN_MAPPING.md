# Column mapping — `dining-user-behavior` ↔ platform schema

The published dataset uses public-dataset naming. The table below maps each column to the
platform's internal storage schema, so the dataset can be joined against a running instance.

| Published table | Published column | Internal table.column |
|---|---|---|
| `users` | `user_id` | `t_user.user_id` |
| `users` | `phone` | `t_user.phone` |
| `users` | `nickname` | `t_user.nickname` |
| `users` | `gender` | — (derived) |
| `users` | `birth_year` | — (derived) |
| `users` | `city` | `t_user.city` |
| `users` | `province` | — (derived) |
| `users` | `district` | `t_user.district` |
| `users` | `latitude` | — (derived) |
| `users` | `longitude` | — (derived) |
| `users` | `register_time` | `t_user.register_time` |
| `users` | `register_channel` | — (derived) |
| `users` | `device_type` | — (derived) |
| `users` | `os_type` | — (derived) |
| `users` | `price_level` | — (derived) |
| `users` | `cuisine_pref_top` | — (derived) |
| `users` | `activity_tier` | — (derived) |
| `users` | `is_anonymous` | — (derived) |
| `users` | `last_active_time` | `t_id_mapping.last_active_time` |
| `restaurants` | `restaurant_id` | `t_restaurant.restaurant_id` |
| `restaurants` | `restaurant_name` | `t_restaurant.name` |
| `restaurants` | `brand_name` | — (derived) |
| `restaurants` | `is_chain` | — (derived) |
| `restaurants` | `cuisine` | `t_restaurant.cuisine_type` |
| `restaurants` | `price_level` | `t_restaurant.price_level` |
| `restaurants` | `city` | `t_restaurant.city` |
| `restaurants` | `province` | — (derived) |
| `restaurants` | `district` | `t_restaurant.district` |
| `restaurants` | `address` | `t_restaurant.address` |
| `restaurants` | `latitude` | `t_restaurant.latitude` |
| `restaurants` | `longitude` | `t_restaurant.longitude` |
| `restaurants` | `avg_rating` | `t_restaurant.avg_rating` |
| `restaurants` | `rating_count` | — (derived) |
| `restaurants` | `monthly_sales` | — (derived) |
| `restaurants` | `delivery_fee` | — (derived) |
| `restaurants` | `min_order_amount` | — (derived) |
| `restaurants` | `avg_delivery_minutes` | — (derived) |
| `restaurants` | `open_date` | — (derived) |
| `restaurants` | `business_hours` | — (derived) |
| `restaurants` | `meal_tags` | `t_restaurant.tags` |
| `restaurants` | `scene_tags` | `t_restaurant.tags` |
| `restaurants` | `status` | — (derived) |
| `menu_items` | `item_id` | `t_menu_item.dish_id` |
| `menu_items` | `restaurant_id` | `t_menu_item.restaurant_id` |
| `menu_items` | `cuisine` | `t_menu_item.cuisine_tag` |
| `menu_items` | `category` | `t_menu_category.name` |
| `menu_items` | `item_name` | `t_menu_item.name` |
| `menu_items` | `description` | `t_menu_item.description` |
| `menu_items` | `price` | `t_menu_item.price` |
| `menu_items` | `original_price` | `t_menu_item.original_price` |
| `menu_items` | `taste_tags` | `t_menu_item.taste_tags` |
| `menu_items` | `meal_time_tag` | `t_menu_item.meal_time_tag` |
| `menu_items` | `scene_tag` | `t_menu_item.scene_tag` |
| `menu_items` | `is_signature` | `t_menu_item.is_recommended` |
| `menu_items` | `is_available` | `t_menu_item.is_available` |
| `menu_items` | `sales_count` | `t_menu_item.sales_count` |
| `menu_items` | `sort_order` | `t_menu_item.sort_order` |
| `orders` | `order_id` | `t_order.order_id` |
| `orders` | `user_id` | `t_order.user_id` |
| `orders` | `device_id` | `t_order.device_id` |
| `orders` | `restaurant_id` | `t_order.restaurant_id` |
| `orders` | `city` | — (derived) |
| `orders` | `district` | — (derived) |
| `orders` | `status` | `t_order.status` |
| `orders` | `item_count` | — (derived) |
| `orders` | `total_amount` | `t_order.total_amount` |
| `orders` | `discount_amount` | `t_order.discount_amount` |
| `orders` | `delivery_fee` | — (derived) |
| `orders` | `actual_amount` | `t_order.actual_amount` |
| `orders` | `payment_method` | — (derived) |
| `orders` | `coupon_code` | — (derived) |
| `orders` | `create_time` | `t_order.create_time` |
| `orders` | `pay_time` | `t_order.pay_time` |
| `orders` | `complete_time` | `t_order.complete_time` |
| `orders` | `cancel_time` | — (derived) |
| `orders` | `cancel_reason` | — (derived) |
| `orders` | `refund_time` | — (derived) |
| `orders` | `remark` | `t_order.remark` |
| `order_items` | `order_item_id` | `t_order_item.item_id` |
| `order_items` | `order_id` | `t_order_item.order_id` |
| `order_items` | `item_id` | `t_order_item.dish_id` |
| `order_items` | `item_name` | `t_order_item.dish_name` |
| `order_items` | `spec_name` | `t_order_item.spec_desc` |
| `order_items` | `quantity` | `t_order_item.quantity` |
| `order_items` | `unit_price` | `t_order_item.unit_price` |
| `order_items` | `subtotal` | — (derived) |
| `reviews` | `review_id` | — (derived) |
| `reviews` | `order_id` | — (derived) |
| `reviews` | `user_id` | — (derived) |
| `reviews` | `restaurant_id` | — (derived) |
| `reviews` | `rating` | — (derived) |
| `reviews` | `review_text` | — (derived) |
| `reviews` | `review_time` | — (derived) |
| `reviews` | `reply_text` | — (derived) |
| `reviews` | `reply_time` | — (derived) |
| `reviews` | `is_anonymous` | — (derived) |
| `reviews` | `image_count` | — (derived) |
| `reviews` | `useful_count` | — (derived) |
| `reviews` | `tags` | — (derived) |
| `ad_impressions` | `impression_id` | — (derived) |
| `ad_impressions` | `ad_id` | `t_ad_campaign.ad_id` |
| `ad_impressions` | `campaign_id` | `t_ad_campaign.campaign_id` |
| `ad_impressions` | `advertiser_id` | `t_ad_campaign.advertiser_id` |
| `ad_impressions` | `user_id` | — (derived) |
| `ad_impressions` | `device_id` | — (derived) |
| `ad_impressions` | `session_id` | — (derived) |
| `ad_impressions` | `placement` | — (derived) |
| `ad_impressions` | `city` | — (derived) |
| `ad_impressions` | `district` | — (derived) |
| `ad_impressions` | `device_type` | — (derived) |
| `ad_impressions` | `impression_time` | — (derived) |
| `ad_clicks` | `click_id` | — (derived) |
| `ad_clicks` | `impression_id` | — (derived) |
| `ad_clicks` | `ad_id` | `t_ad_campaign.ad_id` |
| `ad_clicks` | `campaign_id` | `t_ad_campaign.campaign_id` |
| `ad_clicks` | `advertiser_id` | `t_ad_campaign.advertiser_id` |
| `ad_clicks` | `user_id` | — (derived) |
| `ad_clicks` | `device_id` | — (derived) |
| `ad_clicks` | `session_id` | — (derived) |
| `ad_clicks` | `placement` | — (derived) |
| `ad_clicks` | `city` | — (derived) |
| `ad_clicks` | `district` | — (derived) |
| `ad_clicks` | `device_type` | — (derived) |
| `ad_clicks` | `click_time` | — (derived) |
| `ad_clicks` | `click_x` | `extra_data.click_x` |
| `ad_clicks` | `click_y` | `extra_data.click_y` |
| `ad_clicks` | `viewport_width` | `extra_data.viewport_width` |
| `ad_clicks` | `viewport_height` | `extra_data.viewport_height` |
| `ad_clicks` | `cost` | — (derived) |
| `events` | `event_id` | `t_track_event.event_id` |
| `events` | `event_name` | `t_track_event.event_type` |
| `events` | `event_date` | — (derived) |
| `events` | `event_time` | `t_track_event.event_time` |
| `events` | `user_id` | `t_track_event.user_id` |
| `events` | `device_id` | `t_track_event.device_id` |
| `events` | `session_id` | `t_track_event.session_id` |
| `events` | `page_name` | — (derived) |
| `events` | `page_url` | `t_track_event.page_url` |
| `events` | `element_id` | `t_track_event.element_id` |
| `events` | `restaurant_id` | `t_track_event.restaurant_id` |
| `events` | `item_id` | `extra_data.dish_id` |
| `events` | `duration_ms` | `t_track_event.duration_ms` |
| `events` | `referrer` | `t_track_event.referrer` |
| `events` | `utm_source` | `t_track_event.utm_source` |
| `events` | `utm_medium` | `t_track_event.utm_medium` |
| `events` | `utm_campaign` | `t_track_event.utm_campaign` |
| `events` | `city` | `t_track_event.city` |
| `events` | `province` | — (derived) |
| `events` | `district` | `t_track_event.district` |
| `events` | `device_type` | `t_track_event.device_type` |
| `events` | `os_type` | `t_track_event.os_type` |
| `events` | `app_version` | — (derived) |
| `events` | `properties` | `t_track_event.extra_data` |

## Name changes worth calling out

| Published | Internal |
|---|---|
| `event_name` | `t_track_event.event_type` |
| `properties` | `t_track_event.extra_data` |
| `item_id` | `t_menu_item.dish_id` / `t_order_item.dish_id` |
| `spec_name` | `t_order_item.spec_desc` |
| `ad_impressions.placement` | `t_ad_campaign` placement (denormalised) |
