/**
 * @fileoverview Track-event schema helpers: state → event_type / URL / element,
 * device & OS pools, and the `extra_data` payload builder.
 *
 * Moved verbatim from `user-journey-generator.js`; the only change is that the
 * random-consuming helpers take a trailing `rng` (default `Math.random`) so the
 * offline generator can drive them deterministically without altering the online
 * simulators' behaviour.
 *
 * ⚠️ Two device/OS pools and two click viewports exist on purpose:
 *   - `DEVICE_TYPES` / `OS_TYPES`        → journey generator, weighted objects
 *   - `REALTIME_DEVICE_TYPES` / `REALTIME_OS_TYPES` → realtime simulator, flat arrays
 *   - `getExtraData` uses a 1920×1080 viewport, `_track` uses 1440×900.
 * Do not unify them; see `tests/parity/`.
 */

import { randInt, weightedRandomPick } from './rng.js';

/** Map Markov-chain states to TrackEvent event_type values. */
export const STATE_TO_EVENT_TYPE = {
  home:               'page_view',
  search:             'search',
  search_again:       'search',
  search_result_view: 'page_view',
  filter_change:      'filter_change',
  restaurant_detail:  'page_view',
  restaurant_list:    'page_view',
  click_recommend:    'click',
  click_banner:       'click',
  click_cuisine_nav:  'click',
  click_coupon:       'click',
  click_dish:         'click',
  add_to_cart:        'add_to_cart',
  scroll:             'scroll',
  menu_view:          'page_view',
  back:               'click',
  back_to_detail:     'click',
  back_to_menu:       'click',
  order:              'form_submit',
  form_submit:        'form_submit',
  order_success:      'page_view',
  cancel:             'click',
  order_history:      'page_view',
  reorder:            'click',
  pay:                'pay',
  refund:             'refund'
};

/** Map Markov-chain states to page URL paths. */
export const STATE_TO_URL = {
  home:               '/',
  search:             '/search',
  search_again:       '/search',
  search_result_view: '/search',
  filter_change:      '/search',
  restaurant_detail:  '/restaurant',
  restaurant_list:    '/restaurants',
  click_recommend:    '/',
  click_banner:       '/',
  click_cuisine_nav:  '/restaurants',
  click_coupon:       '/restaurant',
  click_dish:         '/restaurant',
  add_to_cart:        '/restaurant',
  scroll:             '/',
  menu_view:          '/restaurant',
  back:               '/',
  back_to_detail:     '/restaurant',
  back_to_menu:       '/restaurant',
  order:              '/order/confirm',
  form_submit:        '/order/confirm',
  order_success:      '/order',
  cancel:             '/order/confirm',
  order_history:      '/profile/orders',
  reorder:            '/order/confirm',
  pay:                '/order',
  refund:             '/order'
};

/**
 * Public-dataset column `page_name` — the logical screen a state happens on.
 * Derived from STATE_TO_URL but named per screen (search / restaurant_detail / …)
 * because downstream analysts group by screen, not by raw path.
 */
export const STATE_TO_PAGE_NAME = {
  home:               'home',
  search:             'search',
  search_again:       'search',
  search_result_view: 'search_result',
  filter_change:      'search',
  restaurant_detail:  'restaurant_detail',
  restaurant_list:    'restaurant_list',
  click_recommend:    'home',
  click_banner:       'home',
  click_cuisine_nav:  'restaurant_list',
  click_coupon:       'restaurant_detail',
  click_dish:         'menu',
  add_to_cart:        'menu',
  scroll:             'unknown',
  menu_view:          'menu',
  back:               'unknown',
  back_to_detail:     'restaurant_detail',
  back_to_menu:       'menu',
  order:              'order_confirm',
  form_submit:        'order_confirm',
  order_success:      'order_success',
  cancel:             'order_confirm',
  order_history:      'order_history',
  reorder:            'order_confirm',
  pay:                'order_success',
  refund:             'order_success',
  js_error:           'unknown'
};

/** Device types and their weights (journey generator, weighted form). */
export const DEVICE_TYPES = [
  { value: 'mobile', weight: 0.55 },
  { value: 'desktop', weight: 0.35 },
  { value: 'tablet', weight: 0.10 }
];

/** OS types and their weights (journey generator, weighted form). */
export const OS_TYPES = [
  { value: 'ios', weight: 0.32 },
  { value: 'android', weight: 0.58 },
  { value: 'windows', weight: 0.07 },
  { value: 'mac', weight: 0.03 }
];

/** Realtime simulator device pool (flat array, deliberately different from DEVICE_TYPES). */
export const REALTIME_DEVICE_TYPES = ['mobile', 'mobile', 'mobile', 'desktop', 'tablet'];

/** Realtime simulator OS pool (flat array). */
export const REALTIME_OS_TYPES = ['android', 'android', 'ios', 'ios', 'windows'];

/** User-agent strings per device/OS pair. */
export const USER_AGENTS = {
  mobile: {
    android: 'Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/126.0 Mobile',
    ios: 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 Mobile',
  },
  desktop: {
    windows: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0',
  },
  tablet: {
    android: 'Mozilla/5.0 (Linux; Android 14; SM-X900) AppleWebKit/537.36 Chrome/126.0 Safari/537.36',
    ios: 'Mozilla/5.0 (iPad; CPU OS 17_5 like Mac OS X) AppleWebKit/605.1.15',
  },
};

/** Cuisines used by the realtime simulator's restaurant picker. */
export const CUISINES = ['火锅', '川菜', '粤菜', '日料', '西餐', '快餐', '烧烤', '湘菜', '本帮菜', '韩餐'];

/** Shanghai districts (realtime simulator fallback pool). */
export const DISTRICTS_SH = ['浦东新区', '黄浦区', '徐汇区', '长宁区', '静安区', '普陀区', '虹口区', '杨浦区', '闵行区', '宝山区'];

/** States that emit a click with viewport coordinates (see HeatmapAggregator). */
export const CLICK_STATES = new Set([
  'click_recommend', 'click_banner', 'click_cuisine_nav', 'click_coupon',
  'click_dish', 'back', 'back_to_detail', 'back_to_menu', 'cancel', 'reorder'
]);

/**
 * Viewports used by the two simulators. Kept separate on purpose.
 */
export const VIEWPORT_JOURNEY = { width: 1920, height: 1080 };
export const VIEWPORT_REALTIME = { width: 1440, height: 900 };

/**
 * Return a plausible element_id for a given state.
 *
 * @param {string} state - Current Markov state.
 * @param {object} [restaurant] - Restaurant object (unused, kept for signature parity).
 * @returns {string} Element identifier string.
 */
export function getElementId(state, restaurant = null) {
  const map = {
    search:             'search-input',
    search_again:       'search-input',
    filter_change:      'filter-control',
    click_recommend:    'recommend-card',
    click_banner:       'banner-ad',
    click_cuisine_nav:  'cuisine-nav',
    click_coupon:       'coupon-btn',
    click_dish:         'dish-item',
    add_to_cart:        'add-to-cart-btn',
    form_submit:        'submit-order-btn',
    order:              'place-order-btn',
    reorder:            'reorder-btn',
    cancel:             'cancel-order-btn',
    scroll:             'page-content',
    // The three back states exist only in the offline template set; without an entry
    // they would publish the generic 'page-element' and the button-ranking aggregate
    // would show a meaningless bucket.
    back:               'back-btn',
    back_to_detail:     'back-btn',
    back_to_menu:       'back-btn'
  };
  return map[state] || 'page-element';
}

/**
 * Build a realistic page_url for a given state and optional restaurant.
 *
 * @param {string} state - Current Markov state.
 * @param {object} [restaurant] - Restaurant object (if available).
 * @returns {string} URL path.
 */
export function getPageUrl(state, restaurant = null) {
  const base = STATE_TO_URL[state] || '/';
  if (!restaurant) return base;

  if (base === '/restaurant' || state === 'restaurant_detail' || state === 'menu_view') {
    return `/restaurant/${restaurant.restaurant_id || restaurant.id}`;
  }
  if (state === 'click_dish' || state === 'add_to_cart') {
    return `/restaurant/${restaurant.restaurant_id || restaurant.id}/menu`;
  }
  if (base === '/order' || state === 'order_success') {
    return `/order/${restaurant.order_id || ''}`;
  }
  if (base === '/order/confirm') {
    return `/order/confirm?restaurant_id=${restaurant.restaurant_id || restaurant.id}`;
  }
  if (base === '/search') {
    const cuisine = restaurant.cuisine_type || restaurant.cuisine || '';
    return `/search?kw=${encodeURIComponent(cuisine)}`;
  }
  return base;
}

/**
 * Add click coordinates + viewport size to an `extra_data` object.
 *
 * Flink's HeatmapAggregator only emits a grid cell for `click` events whose
 * extra_data carries all four fields; missing one drops the event silently.
 *
 * @param {object} extra - Extra-data object (mutated in place).
 * @param {object} [viewport] - `{ width, height }`; defaults to the journey viewport.
 * @param {function(): number} [rng] - Random source.
 * @returns {object} The same object.
 */
export function withClickCoords(extra, viewport = VIEWPORT_JOURNEY, rng = Math.random) {
  extra.viewport_width = viewport.width;
  extra.viewport_height = viewport.height;
  extra.click_x = randInt(0, viewport.width, rng);
  extra.click_y = randInt(0, viewport.height, rng);
  return extra;
}

/**
 * Public-dataset `page_name` for a track event.
 *
 * Prefers the Markov state when the generator was asked to expose it
 * (`exposeState`), because several states share one URL (`menu_view` and
 * `restaurant_detail` both use `/restaurant/{id}`). Falls back to a URL/heuristic
 * mapping so it also works on events produced by the online path.
 *
 * @param {object} e - Track event (with an optional `_state`).
 * @returns {string} Page name.
 */
export function pageNameFor(e) {
  if (e && e._state && STATE_TO_PAGE_NAME[e._state]) return STATE_TO_PAGE_NAME[e._state];
  const url = (e && e.page_url) || '';
  if (url === '/') return 'home';
  if (url.startsWith('/search')) return 'search';
  if (url === '/restaurants') return 'restaurant_list';
  if (url.startsWith('/restaurant/')) return url.endsWith('/menu') ? 'menu' : 'restaurant_detail';
  if (url.startsWith('/order/confirm')) return 'order_confirm';
  if (url.startsWith('/order')) return 'order_success';
  if (url.startsWith('/profile/orders')) return 'order_history';
  return 'unknown';
}

/**
 * Build the extra_data JSON payload for a given event.
 *
 * @param {object} event - Partial event with state / user / restaurant context.
 * @param {function(): number} [rng] - Random source.
 * @returns {string} JSON string for the extra_data field.
 */
export function getExtraData(event, rng = Math.random) {
  const extra = {};

  // Flink 的 HeatmapAggregator 只对 extra_data 里带点击坐标 + 视口尺寸的 click 事件
  // 产出网格点。给每个点击类状态补上这些字段，热力图看板才有真实数据。
  if (CLICK_STATES.has(event.state)) {
    withClickCoords(extra, VIEWPORT_JOURNEY, rng);
  }

  if (event.state === 'search') {
    extra.keyword = event.cuisineKeyword || '火锅';
    extra.source = 'search_bar';
  } else if (event.state === 'filter_change') {
    extra.filter_type = weightedRandomPick(['cuisine', 'price', 'distance', 'rating'], () => 1, rng);
    extra.filter_value = extra.filter_type === 'price' ? `${randInt(1, 4, rng)}` : extra.filter_type;
    extra.source = 'search_bar';
  } else if (event.state === 'click_banner') {
    extra.source = 'ad_banner';
    extra.ad_position = 'top';
  } else if (event.state === 'click_recommend') {
    extra.source = 'recommend';
    extra.position = randInt(1, 20, rng);
  } else if (event.state === 'form_submit') {
    extra.order_amount = event.orderAmount || 0;
    extra.dish_count = event.dishCount || 1;
    extra.is_first_order = rng() < 0.15;
  } else if (event.state === 'pay') {
    extra.pay_method = rng() < 0.6 ? 'alipay' : 'wechat';
    extra.order_amount = event.orderAmount || 0;
  } else if (event.state === 'refund') {
    extra.refund_reason = '用户申请退款';
  } else if (event.state === 'scroll') {
    extra.scroll_depth_pct = randInt(10, 95, rng);
  } else if (event.state === 'click_dish') {
    extra.dish_id = event.dishId || '';
  } else if (event.state === 'add_to_cart') {
    extra.dish_id = event.dishId || '';
    extra.quantity = randInt(1, 3, rng);
    extra.source = 'menu';
  } else if (event.state === 'click_coupon') {
    extra.coupon_type = 'discount';
    extra.discount_pct = randInt(5, 30, rng);
  }

  return JSON.stringify(extra);
}
