/**
 * @fileoverview The single source of truth for the published dataset's shape.
 *
 * Column names, order and types are declared here **once**; the CSV headers, the
 * data dictionary (`DATA_DICTIONARY.md`), the internal-schema mapping
 * (`COLUMN_MAPPING.md`), the sample extractor and the verifier are all rendered
 * from this file. Add a column here and every artifact picks it up.
 *
 * Design note: names follow public-dataset convention (`event_name`,
 * `page_name`, `properties`, `item_id`, …) rather than the course schema's
 * (`event_type`, `extra_data`, `dish_id`). `COLUMN_MAPPING.md` carries the
 * translation table.
 */

/** Dataset identity — also rendered into README.md and manifest.json. */
export const DATASET = {
  name: 'dining-user-behavior',
  version: 'v1',
  title: 'Online Food-Delivery User Behavior Dataset',
  license: 'CC-BY-4.0',
  citation: 'Online Food-Delivery User Behavior Dataset (dining-user-behavior), v1. 2026.',
  homepage: 'https://example.org/datasets/dining-user-behavior',
};

/**
 * Column type vocabulary:
 *   text      — string, quoted when it looks numeric (keeps phone numbers / ids intact)
 *   int       — integer
 *   money     — 2-decimal amount
 *   float     — 2-decimal measurement (ratings, coordinates)
 *   datetime  — `YYYY-MM-DD HH:MM:SS` UTC
 *   date      — `YYYY-MM-DD`
 *   bool      — `true` / `false`
 *   json      — pre-serialized JSON string with stable key order
 *
 * @typedef {{name: string, type: string, desc: string, internal?: string}} Column
 */

const C = (name, type, desc, internal = '') => ({ name, type, desc, internal });

// ─────────────────────────────────────────────────────────────────────────────
// Dimension tables
// ─────────────────────────────────────────────────────────────────────────────

export const USERS_COLUMNS = [
  C('user_id', 'text', 'Stable user identifier', 't_user.user_id'),
  C('phone', 'text', '11-digit mobile number; empty for guest accounts', 't_user.phone'),
  C('nickname', 'text', 'Display name (surname + given name)', 't_user.nickname'),
  C('gender', 'text', 'male | female', ''),
  C('birth_year', 'int', 'Year of birth; empty for ~8% of users', ''),
  C('city', 'text', 'City name', 't_user.city'),
  C('province', 'text', 'Province name', ''),
  C('district', 'text', 'District / county', 't_user.district'),
  C('latitude', 'float', 'Approximate latitude (home location, city centroid + offset)', ''),
  C('longitude', 'float', 'Approximate longitude', ''),
  C('register_time', 'datetime', 'Account creation time (UTC)', 't_user.register_time'),
  C('register_channel', 'text', 'app_store | wechat_mini | h5 | web | friend_invite', ''),
  C('device_type', 'text', 'mobile | desktop | tablet', ''),
  C('os_type', 'text', 'android | ios | windows | mac', ''),
  C('price_level', 'int', 'Habitual spend level 1 (low) – 5 (high)', ''),
  C('cuisine_pref_top', 'text', 'Most preferred cuisine', ''),
  C('activity_tier', 'text', 'Coarse activity bucket: very_active | active | casual | dormant', ''),
  C('is_anonymous', 'bool', 'Guest account (no phone bound)', ''),
  C('last_active_time', 'datetime', 'Time of the last observed event (UTC)', 't_id_mapping.last_active_time'),
];

export const RESTAURANTS_COLUMNS = [
  C('restaurant_id', 'text', 'Stable restaurant identifier', 't_restaurant.restaurant_id'),
  C('restaurant_name', 'text', 'Store name', 't_restaurant.name'),
  C('brand_name', 'text', 'Chain brand, empty for independents', ''),
  C('is_chain', 'bool', 'Operated by a chain brand', ''),
  C('cuisine', 'text', 'Cuisine category', 't_restaurant.cuisine_type'),
  C('price_level', 'int', 'Price level 1–5', 't_restaurant.price_level'),
  C('city', 'text', 'City', 't_restaurant.city'),
  C('province', 'text', 'Province', ''),
  C('district', 'text', 'District', 't_restaurant.district'),
  C('address', 'text', 'Street address', 't_restaurant.address'),
  C('latitude', 'float', 'Latitude', 't_restaurant.latitude'),
  C('longitude', 'float', 'Longitude', 't_restaurant.longitude'),
  C('avg_rating', 'float', 'Mean rating 1.0–5.0; empty for ~3% of stores', 't_restaurant.avg_rating'),
  C('rating_count', 'int', 'Number of ratings', ''),
  C('monthly_sales', 'int', 'Orders in the last 30 days', ''),
  C('delivery_fee', 'money', 'Delivery fee in CNY', ''),
  C('min_order_amount', 'money', 'Minimum order amount in CNY', ''),
  C('avg_delivery_minutes', 'int', 'Mean delivery time in minutes', ''),
  C('open_date', 'date', 'Store opening date', ''),
  C('business_hours', 'text', 'Opening hours, e.g. `10:00-22:00`', ''),
  C('meal_tags', 'text', 'Comma-separated meal periods served', 't_restaurant.tags'),
  C('scene_tags', 'text', 'Comma-separated dining scenes', 't_restaurant.tags'),
  C('status', 'text', 'open | paused | closed', ''),
];

export const MENU_ITEMS_COLUMNS = [
  C('item_id', 'text', 'Stable menu item identifier', 't_menu_item.dish_id'),
  C('restaurant_id', 'text', 'Owning restaurant', 't_menu_item.restaurant_id'),
  C('cuisine', 'text', 'Cuisine (denormalised)', 't_menu_item.cuisine_tag'),
  C('category', 'text', 'Menu category', 't_menu_category.name'),
  C('item_name', 'text', 'Dish name', 't_menu_item.name'),
  C('description', 'text', 'Dish description', 't_menu_item.description'),
  C('price', 'money', 'List price in CNY', 't_menu_item.price'),
  C('original_price', 'money', 'Pre-discount price in CNY', 't_menu_item.original_price'),
  C('taste_tags', 'text', 'Comma-separated taste tags', 't_menu_item.taste_tags'),
  C('meal_time_tag', 'text', 'Meal periods this item suits', 't_menu_item.meal_time_tag'),
  C('scene_tag', 'text', 'Dining scenes this item suits', 't_menu_item.scene_tag'),
  C('is_signature', 'bool', 'Signature dish', 't_menu_item.is_recommended'),
  C('is_available', 'bool', 'Currently on sale', 't_menu_item.is_available'),
  C('sales_count', 'int', 'Cumulative sales', 't_menu_item.sales_count'),
  C('sort_order', 'int', 'Position within its menu category', 't_menu_item.sort_order'),
];

// ─────────────────────────────────────────────────────────────────────────────
// Fact tables
// ─────────────────────────────────────────────────────────────────────────────

export const ORDERS_COLUMNS = [
  C('order_id', 'text', 'Stable order identifier', 't_order.order_id'),
  C('user_id', 'text', 'Ordering user', 't_order.user_id'),
  C('device_id', 'text', 'Device the order was placed from', 't_order.device_id'),
  C('restaurant_id', 'text', 'Restaurant ordered from', 't_order.restaurant_id'),
  C('city', 'text', 'Delivery city', ''),
  C('district', 'text', 'Delivery district', ''),
  C('status', 'text', 'pending | paid | cooking | delivering | completed | cancelled | refunded', 't_order.status'),
  C('item_count', 'int', 'Number of order lines', ''),
  C('total_amount', 'money', 'Sum of line subtotals before discount', 't_order.total_amount'),
  C('discount_amount', 'money', 'Discount applied', 't_order.discount_amount'),
  C('delivery_fee', 'money', 'Delivery fee', ''),
  C('actual_amount', 'money', 'Amount actually paid; negative for refunded orders', 't_order.actual_amount'),
  C('payment_method', 'text', 'alipay | wechat | card; empty if never paid', ''),
  C('coupon_code', 'text', 'Coupon used; empty for ~70% of orders', ''),
  C('create_time', 'datetime', 'Order creation time (UTC)', 't_order.create_time'),
  C('pay_time', 'datetime', 'Payment time (UTC)', 't_order.pay_time'),
  C('complete_time', 'datetime', 'Completion time (UTC)', 't_order.complete_time'),
  C('cancel_time', 'datetime', 'Cancellation time (UTC); set for cancelled orders', ''),
  C('cancel_reason', 'text', 'Cancellation reason; set for cancelled orders', ''),
  C('refund_time', 'datetime', 'Refund time (UTC); set for refunded orders', ''),
  C('remark', 'text', 'Free-text order note; empty for ~80% of orders', 't_order.remark'),
];

export const ORDER_ITEMS_COLUMNS = [
  C('order_item_id', 'text', 'Stable order line identifier', 't_order_item.item_id'),
  C('order_id', 'text', 'Parent order', 't_order_item.order_id'),
  C('item_id', 'text', 'Menu item ordered', 't_order_item.dish_id'),
  C('item_name', 'text', 'Dish name as ordered (denormalised)', 't_order_item.dish_name'),
  C('spec_name', 'text', 'Portion: 小份 | 中份 | 大份', 't_order_item.spec_desc'),
  C('quantity', 'int', 'Quantity', 't_order_item.quantity'),
  C('unit_price', 'money', 'Unit price after portion adjustment', 't_order_item.unit_price'),
  C('subtotal', 'money', 'quantity × unit_price', ''),
];

export const REVIEWS_COLUMNS = [
  C('review_id', 'text', 'Stable review identifier', ''),
  C('order_id', 'text', 'Reviewed order', ''),
  C('user_id', 'text', 'Reviewing user', ''),
  C('restaurant_id', 'text', 'Reviewed restaurant', ''),
  C('rating', 'int', 'Star rating 1–5', ''),
  C('review_text', 'text', 'Review body', ''),
  C('review_time', 'datetime', 'Review time (UTC)', ''),
  C('reply_text', 'text', 'Merchant reply; empty for ~60% of reviews', ''),
  C('reply_time', 'datetime', 'Merchant reply time (UTC)', ''),
  C('is_anonymous', 'bool', 'Review posted anonymously', ''),
  C('image_count', 'int', 'Number of attached images', ''),
  C('useful_count', 'int', 'Number of "useful" votes', ''),
  C('tags', 'text', 'Comma-separated review tags', ''),
];

export const AD_IMPRESSIONS_COLUMNS = [
  C('impression_id', 'text', 'Stable impression identifier', ''),
  C('ad_id', 'text', 'Ad creative shown', 't_ad_campaign.ad_id'),
  C('campaign_id', 'text', 'Campaign', 't_ad_campaign.campaign_id'),
  C('advertiser_id', 'text', 'Advertiser', 't_ad_campaign.advertiser_id'),
  C('user_id', 'text', 'User who saw the ad; empty for anonymous sessions', ''),
  C('device_id', 'text', 'Device', ''),
  C('session_id', 'text', 'Session the impression belongs to', ''),
  C('placement', 'text', 'home_banner | home_recommend | search_top | order_success', ''),
  C('city', 'text', 'City', ''),
  C('district', 'text', 'District', ''),
  C('device_type', 'text', 'Device type', ''),
  C('impression_time', 'datetime', 'Impression time (UTC)', ''),
];

export const AD_CLICKS_COLUMNS = [
  C('click_id', 'text', 'Stable click identifier', ''),
  C('impression_id', 'text', 'Impression that led to this click', ''),
  C('ad_id', 'text', 'Ad creative clicked', 't_ad_campaign.ad_id'),
  C('campaign_id', 'text', 'Campaign', 't_ad_campaign.campaign_id'),
  C('advertiser_id', 'text', 'Advertiser', 't_ad_campaign.advertiser_id'),
  C('user_id', 'text', 'User; empty for anonymous sessions', ''),
  C('device_id', 'text', 'Device', ''),
  C('session_id', 'text', 'Session', ''),
  C('placement', 'text', 'Placement the ad was clicked in', ''),
  C('city', 'text', 'City', ''),
  C('district', 'text', 'District', ''),
  C('device_type', 'text', 'Device type', ''),
  C('click_time', 'datetime', 'Click time (UTC)', ''),
  C('click_x', 'int', 'Click x coordinate in CSS pixels', 'extra_data.click_x'),
  C('click_y', 'int', 'Click y coordinate in CSS pixels', 'extra_data.click_y'),
  C('viewport_width', 'int', 'Viewport width in CSS pixels', 'extra_data.viewport_width'),
  C('viewport_height', 'int', 'Viewport height in CSS pixels', 'extra_data.viewport_height'),
  C('cost', 'money', 'CPC charged for this click in CNY', ''),
];

export const EVENT_COLUMNS = [
  C('event_id', 'text', 'Stable event identifier', 't_track_event.event_id'),
  C('event_name', 'text', 'page_view | click | scroll | search | filter_change | add_to_cart | form_submit | pay | refund | js_error', 't_track_event.event_type'),
  C('event_date', 'date', 'Event date (UTC) — equals the `dt=` partition', ''),
  C('event_time', 'datetime', 'Event time (UTC)', 't_track_event.event_time'),
  C('user_id', 'text', 'User; empty for ~15% of sessions that are anonymous', 't_track_event.user_id'),
  C('device_id', 'text', 'Device — always present, even when user_id is empty', 't_track_event.device_id'),
  C('session_id', 'text', 'Session (one browsing journey)', 't_track_event.session_id'),
  C('page_name', 'text', 'Logical screen name', ''),
  C('page_url', 'text', 'Page path', 't_track_event.page_url'),
  C('element_id', 'text', 'Interacted element', 't_track_event.element_id'),
  C('restaurant_id', 'text', 'Restaurant in context; empty before one is chosen', 't_track_event.restaurant_id'),
  C('item_id', 'text', 'Menu item in context; set on dish interactions', 'extra_data.dish_id'),
  C('duration_ms', 'int', 'Time spent on the event in ms (0 for clicks)', 't_track_event.duration_ms'),
  C('referrer', 'text', 'Traffic referrer; empty for ~50% of journeys', 't_track_event.referrer'),
  C('utm_source', 'text', 'UTM source; empty for ~60% of journeys', 't_track_event.utm_source'),
  C('utm_medium', 'text', 'UTM medium', 't_track_event.utm_medium'),
  C('utm_campaign', 'text', 'UTM campaign', 't_track_event.utm_campaign'),
  C('city', 'text', 'City', 't_track_event.city'),
  C('province', 'text', 'Province', ''),
  C('district', 'text', 'District', 't_track_event.district'),
  C('device_type', 'text', 'Device type', 't_track_event.device_type'),
  C('os_type', 'text', 'Operating system', 't_track_event.os_type'),
  C('app_version', 'text', 'Client version', ''),
  C('properties', 'json', 'Event-specific payload (JSON object)', 't_track_event.extra_data'),
];

// ─────────────────────────────────────────────────────────────────────────────
// Layout
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Tables written as one file per shard (or a single file when shardCount is 1).
 * `dim: true` means rows are sharded by entity index; otherwise they come out of
 * the same per-day journey loop as the events.
 */
export const TABLES = {
  users: { key: 'users', columns: USERS_COLUMNS, dim: true, gzip: true, desc: 'One row per user account.' },
  restaurants: { key: 'restaurants', columns: RESTAURANTS_COLUMNS, dim: true, gzip: true, desc: 'One row per restaurant.' },
  menu_items: { key: 'menu_items', columns: MENU_ITEMS_COLUMNS, dim: true, gzip: true, desc: 'One row per menu item.' },
  orders: { key: 'orders', columns: ORDERS_COLUMNS, dim: false, gzip: true, desc: 'One row per order.' },
  order_items: { key: 'order_items', columns: ORDER_ITEMS_COLUMNS, dim: false, gzip: true, desc: 'One row per order line.' },
  reviews: { key: 'reviews', columns: REVIEWS_COLUMNS, dim: false, gzip: true, desc: 'One row per review.' },
  ad_impressions: { key: 'ad_impressions', columns: AD_IMPRESSIONS_COLUMNS, dim: false, gzip: true, desc: 'One row per ad impression.' },
  ad_clicks: { key: 'ad_clicks', columns: AD_CLICKS_COLUMNS, dim: false, gzip: true, desc: 'One row per ad click.' },
  events: { key: 'events', columns: EVENT_COLUMNS, dim: false, gzip: true, desc: 'One row per tracked event, partitioned by `event_date`.' },
};

/**
 * File path for a table, relative to the dataset root.
 *
 * @param {string} key - Table key.
 * @param {object} [opts] - `{ partIndex, partCount, dt }`.
 * @returns {string} Relative path.
 */
export function tablePath(key, opts = {}) {
  const table = TABLES[key];
  if (!table) throw new Error(`unknown table: ${key}`);
  const ext = table.gzip ? 'csv.gz' : 'csv';
  const { partIndex = 0, partCount = 1, dt = null } = opts;

  if (key === 'events') {
    const part = String(partIndex).padStart(2, '0');
    return `events/dt=${dt}/part-${part}.${ext}`;
  }
  if (partCount > 1) {
    const part = String(partIndex).padStart(2, '0');
    return `${key}/${key}-part-${part}.${ext}`;
  }
  return `${key}/${key}.${ext}`;
}

/**
 * Column definitions for a table.
 *
 * @param {string} key - Table key.
 * @returns {Array<object>} Columns.
 */
export function columnsOf(key) {
  const table = TABLES[key];
  if (!table) throw new Error(`unknown table: ${key}`);
  return table.columns;
}
