# Data dictionary — `dining-user-behavior` v1

All timestamps are UTC. Amounts are in CNY (¥). Booleans are written as `true` / `false`.
Empty means the value is absent, not zero.

> This page describes the dataset **as published** — it has no `login` event and no `order`
> event, and ~15% of events carry no `user_id`. The platform computes those away in the ETL
> layer (`id-map` + DWD derivation, **12 event names**). Those rules are part of the platform,
> not the dataset; see the [数据流全景](../architecture/data-flow.md) (DWD 一节).

## `users`

One row per user account.

| Column | Type | Description |
|---|---|---|
| `user_id` | text | Stable user identifier |
| `phone` | text | 11-digit mobile number; empty for guest accounts |
| `nickname` | text | Display name (surname + given name) |
| `gender` | text | male | female |
| `birth_year` | int | Year of birth; empty for ~8% of users |
| `city` | text | City name |
| `province` | text | Province name |
| `district` | text | District / county |
| `latitude` | float | Approximate latitude (home location, city centroid + offset) |
| `longitude` | float | Approximate longitude |
| `register_time` | datetime | Account creation time (UTC) |
| `register_channel` | text | app_store | wechat_mini | h5 | web | friend_invite |
| `device_type` | text | mobile | desktop | tablet |
| `os_type` | text | android | ios | windows | mac |
| `price_level` | int | Habitual spend level 1 (low) – 5 (high) |
| `cuisine_pref_top` | text | Most preferred cuisine |
| `activity_tier` | text | Coarse activity bucket: very_active | active | casual | dormant |
| `is_anonymous` | bool | Guest account (no phone bound) |
| `last_active_time` | datetime | Time of the last observed event (UTC) |

## `restaurants`

One row per restaurant.

| Column | Type | Description |
|---|---|---|
| `restaurant_id` | text | Stable restaurant identifier |
| `restaurant_name` | text | Store name |
| `brand_name` | text | Chain brand, empty for independents |
| `is_chain` | bool | Operated by a chain brand |
| `cuisine` | text | Cuisine category |
| `price_level` | int | Price level 1–5 |
| `city` | text | City |
| `province` | text | Province |
| `district` | text | District |
| `address` | text | Street address |
| `latitude` | float | Latitude |
| `longitude` | float | Longitude |
| `avg_rating` | float | Mean rating 1.0–5.0; empty for ~3% of stores |
| `rating_count` | int | Number of ratings |
| `monthly_sales` | int | Orders in the last 30 days |
| `delivery_fee` | money | Delivery fee in CNY |
| `min_order_amount` | money | Minimum order amount in CNY |
| `avg_delivery_minutes` | int | Mean delivery time in minutes |
| `open_date` | date | Store opening date |
| `business_hours` | text | Opening hours, e.g. `10:00-22:00` |
| `meal_tags` | text | Comma-separated meal periods served |
| `scene_tags` | text | Comma-separated dining scenes |
| `status` | text | open | paused | closed |

## `menu_items`

One row per menu item.

| Column | Type | Description |
|---|---|---|
| `item_id` | text | Stable menu item identifier |
| `restaurant_id` | text | Owning restaurant |
| `cuisine` | text | Cuisine (denormalised) |
| `category` | text | Menu category |
| `item_name` | text | Dish name |
| `description` | text | Dish description |
| `price` | money | List price in CNY |
| `original_price` | money | Pre-discount price in CNY |
| `taste_tags` | text | Comma-separated taste tags |
| `meal_time_tag` | text | Meal periods this item suits |
| `scene_tag` | text | Dining scenes this item suits |
| `is_signature` | bool | Signature dish |
| `is_available` | bool | Currently on sale |
| `sales_count` | int | Cumulative sales |
| `sort_order` | int | Position within its menu category |

## `orders`

One row per order.

| Column | Type | Description |
|---|---|---|
| `order_id` | text | Stable order identifier |
| `user_id` | text | Ordering user |
| `device_id` | text | Device the order was placed from |
| `restaurant_id` | text | Restaurant ordered from |
| `city` | text | Delivery city |
| `district` | text | Delivery district |
| `status` | text | pending | paid | cooking | delivering | completed | cancelled | refunded |
| `item_count` | int | Number of order lines |
| `total_amount` | money | Sum of line subtotals before discount |
| `discount_amount` | money | Discount applied |
| `delivery_fee` | money | Delivery fee |
| `actual_amount` | money | Amount actually paid; negative for refunded orders |
| `payment_method` | text | alipay | wechat | card; empty if never paid |
| `coupon_code` | text | Coupon used; empty for ~70% of orders |
| `create_time` | datetime | Order creation time (UTC) |
| `pay_time` | datetime | Payment time (UTC) |
| `complete_time` | datetime | Completion time (UTC) |
| `cancel_time` | datetime | Cancellation time (UTC); set for cancelled orders |
| `cancel_reason` | text | Cancellation reason; set for cancelled orders |
| `refund_time` | datetime | Refund time (UTC); set for refunded orders |
| `remark` | text | Free-text order note; empty for ~80% of orders |

## `order_items`

One row per order line.

| Column | Type | Description |
|---|---|---|
| `order_item_id` | text | Stable order line identifier |
| `order_id` | text | Parent order |
| `item_id` | text | Menu item ordered |
| `item_name` | text | Dish name as ordered (denormalised) |
| `spec_name` | text | Portion: 小份 | 中份 | 大份 |
| `quantity` | int | Quantity |
| `unit_price` | money | Unit price after portion adjustment |
| `subtotal` | money | quantity × unit_price |

## `reviews`

One row per review.

| Column | Type | Description |
|---|---|---|
| `review_id` | text | Stable review identifier |
| `order_id` | text | Reviewed order |
| `user_id` | text | Reviewing user |
| `restaurant_id` | text | Reviewed restaurant |
| `rating` | int | Star rating 1–5 |
| `review_text` | text | Review body |
| `review_time` | datetime | Review time (UTC) |
| `reply_text` | text | Merchant reply; empty for ~60% of reviews |
| `reply_time` | datetime | Merchant reply time (UTC) |
| `is_anonymous` | bool | Review posted anonymously |
| `image_count` | int | Number of attached images |
| `useful_count` | int | Number of "useful" votes |
| `tags` | text | Comma-separated review tags |

## `ad_impressions`

One row per ad impression.

| Column | Type | Description |
|---|---|---|
| `impression_id` | text | Stable impression identifier |
| `ad_id` | text | Ad creative shown |
| `campaign_id` | text | Campaign |
| `advertiser_id` | text | Advertiser |
| `user_id` | text | User who saw the ad; empty for anonymous sessions |
| `device_id` | text | Device |
| `session_id` | text | Session the impression belongs to |
| `placement` | text | home_banner | home_recommend | search_top | order_success |
| `city` | text | City |
| `district` | text | District |
| `device_type` | text | Device type |
| `impression_time` | datetime | Impression time (UTC) |

## `ad_clicks`

One row per ad click.

| Column | Type | Description |
|---|---|---|
| `click_id` | text | Stable click identifier |
| `impression_id` | text | Impression that led to this click |
| `ad_id` | text | Ad creative clicked |
| `campaign_id` | text | Campaign |
| `advertiser_id` | text | Advertiser |
| `user_id` | text | User; empty for anonymous sessions |
| `device_id` | text | Device |
| `session_id` | text | Session |
| `placement` | text | Placement the ad was clicked in |
| `city` | text | City |
| `district` | text | District |
| `device_type` | text | Device type |
| `click_time` | datetime | Click time (UTC) |
| `click_x` | int | Click x coordinate in CSS pixels |
| `click_y` | int | Click y coordinate in CSS pixels |
| `viewport_width` | int | Viewport width in CSS pixels |
| `viewport_height` | int | Viewport height in CSS pixels |
| `cost` | money | CPC charged for this click in CNY |

## `events`

One row per tracked event, partitioned by `event_date`.

| Column | Type | Description |
|---|---|---|
| `event_id` | text | Stable event identifier |
| `event_name` | text | page_view | click | scroll | search | filter_change | add_to_cart | form_submit | pay | refund | js_error |
| `event_date` | date | Event date (UTC) — equals the `dt=` partition |
| `event_time` | datetime | Event time (UTC) |
| `user_id` | text | User; empty for ~15% of sessions that are anonymous |
| `device_id` | text | Device — always present, even when user_id is empty |
| `session_id` | text | Session (one browsing journey) |
| `page_name` | text | Logical screen name |
| `page_url` | text | Page path |
| `element_id` | text | Interacted element |
| `restaurant_id` | text | Restaurant in context; empty before one is chosen |
| `item_id` | text | Menu item in context; set on dish interactions |
| `duration_ms` | int | Time spent on the event in ms (0 for clicks) |
| `referrer` | text | Traffic referrer; empty for ~50% of journeys |
| `utm_source` | text | UTM source; empty for ~60% of journeys |
| `utm_medium` | text | UTM medium |
| `utm_campaign` | text | UTM campaign |
| `city` | text | City |
| `province` | text | Province |
| `district` | text | District |
| `device_type` | text | Device type |
| `os_type` | text | Operating system |
| `app_version` | text | Client version |
| `properties` | json | Event-specific payload (JSON object) |
