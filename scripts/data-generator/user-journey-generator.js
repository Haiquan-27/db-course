/**
 * @fileoverview UserJourneyGenerator — Markov-chain based behavior sequence generator.
 *
 * Generates realistic user behavior sequences (browse → search → order) for the
 * db-course crowd-packet teaching project.
 *
 * Design (see spec §10.5):
 *   - 4 journey templates (search, recommend, reorder, browse)
 *   - Per-user profile (cuisine prefs, price sensitivity, meal-time weights)
 *   - Weighted restaurant scoring: cuisineMatch*0.4 + rating*0.3 + distance*0.2 + history*0.1
 *   - Markov chain walks: start at "home", follow transition probabilities, max 15 steps
 *   - Gaussian-distributed event times around each meal peak hour
 *
 * @example
 * import { UserJourneyGenerator } from './user-journey-generator.js';
 * const generator = new UserJourneyGenerator(seedData);
 * const events = generator.generateDayJourney(user, new Date('2026-06-05'));
 */

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

/** Default journey templates (embedded copy of seed/behavior/user_journey_templates.json) */
const DEFAULT_TEMPLATES = {
  journeys: [
    {
      name: 'search_order',
      weight: 0.35,
      states: [
        { state: 'home', next: { search: 0.6, scroll: 0.3, click_banner: 0.1 } },
        { state: 'search', next: { filter_change: 0.4, search_result_view: 0.45, search_again: 0.15 } },
        { state: 'filter_change', next: { search_result_view: 0.7, search: 0.3 } },
        { state: 'search_result_view', next: { restaurant_detail: 0.5, scroll: 0.3, search_again: 0.2 } },
        { state: 'restaurant_detail', next: { menu_view: 0.4, click_coupon: 0.1, back: 0.2, scroll: 0.2, order: 0.1 } },
        { state: 'menu_view', next: { add_to_cart: 0.15, back_to_detail: 0.3, scroll: 0.4, click_dish: 0.15 } },
        { state: 'add_to_cart', next: { order: 0.7, back_to_menu: 0.2, scroll: 0.1 } },
        { state: 'order', next: { form_submit: 0.6, back_to_menu: 0.4 } },
        { state: 'form_submit', next: { order_success: 0.85, cancel: 0.15 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'recommend_order',
      weight: 0.30,
      states: [
        { state: 'home', next: { click_recommend: 0.5, scroll: 0.35, search: 0.15 } },
        { state: 'click_recommend', next: { restaurant_detail: 1.0 } },
        { state: 'restaurant_detail', next: { menu_view: 0.5, order: 0.15, scroll: 0.25, back: 0.1 } },
        { state: 'menu_view', next: { add_to_cart: 0.15, back_to_detail: 0.3, scroll: 0.35, click_dish: 0.2 } },
        { state: 'add_to_cart', next: { order: 0.7, back_to_menu: 0.2, scroll: 0.1 } },
        { state: 'order', next: { form_submit: 0.65, back_to_menu: 0.35 } },
        { state: 'form_submit', next: { order_success: 0.88, cancel: 0.12 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'reorder',
      weight: 0.20,
      states: [
        { state: 'home', next: { order_history: 0.4, click_recommend: 0.3, scroll: 0.3 } },
        { state: 'order_history', next: { reorder: 0.5, restaurant_detail: 0.3, scroll: 0.2 } },
        { state: 'reorder', next: { order: 0.9, menu_view: 0.1 } },
        { state: 'order', next: { form_submit: 0.75, back: 0.25 } },
        { state: 'form_submit', next: { order_success: 0.92, cancel: 0.08 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'browse',
      weight: 0.15,
      states: [
        { state: 'home', next: { scroll: 0.6, click_recommend: 0.2, click_cuisine_nav: 0.2 } },
        { state: 'click_cuisine_nav', next: { restaurant_list: 1.0 } },
        { state: 'restaurant_list', next: { restaurant_detail: 0.3, scroll: 0.5, click_cuisine_nav: 0.2 } },
        { state: 'restaurant_detail', next: { menu_view: 0.3, scroll: 0.3, back: 0.35, click_coupon: 0.05 } },
        { state: 'menu_view', next: { scroll: 0.5, back_to_detail: 0.4, click_dish: 0.1 } }
      ]
    }
  ],
  event_time_distribution: {
    breakfast:  { start_hour: 6,  peak_hour: 8,  stddev: 2.0, weight: 0.08 },
    lunch:      { start_hour: 11, peak_hour: 12, stddev: 1.5, weight: 0.28 },
    afternoon:  { start_hour: 14, peak_hour: 15, stddev: 1.5, weight: 0.10 },
    dinner:     { start_hour: 17, peak_hour: 19, stddev: 2.0, weight: 0.38 },
    latenight:  { start_hour: 21, peak_hour: 22, stddev: 1.5, weight: 0.16 }
  }
};

/** Map Markov-chain states to TrackEvent event_type values */
const STATE_TO_EVENT_TYPE = {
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

/**
 * Map Markov-chain states to page URL paths.
 * Used by `createTrackEvent` to produce realistic page_url values.
 */
const STATE_TO_URL = {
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

/** Device types and their weights for random assignment */
const DEVICE_TYPES = [
  { value: 'mobile', weight: 0.55 },
  { value: 'desktop', weight: 0.35 },
  { value: 'tablet', weight: 0.10 }
];

/** OS types and their weights */
const OS_TYPES = [
  { value: 'ios', weight: 0.32 },
  { value: 'android', weight: 0.58 },
  { value: 'windows', weight: 0.07 },
  { value: 'mac', weight: 0.03 }
];

// ─────────────────────────────────────────────────────────────────────────────
// Utility helpers
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Pick a random element from an array using weighted probabilities.
 *
 * @param {Array<*>} items - Array of items to pick from.
 * @param {Function} [weightFn] - Function returning the weight of an item.
 *   If omitted, uniform random is used.
 * @returns {*} Selected item.
 */
function weightedRandomPick(items, weightFn = null) {
  if (!items || items.length === 0) return null;
  if (items.length === 1) return items[0];

  if (weightFn) {
    const weights = items.map(weightFn);
    const total = weights.reduce((s, w) => s + w, 0);
    if (total <= 0) return items[Math.floor(Math.random() * items.length)];

    let r = Math.random() * total;
    for (let i = 0; i < items.length; i++) {
      r -= weights[i];
      if (r <= 0) return items[i];
    }
    return items[items.length - 1];
  }

  return items[Math.floor(Math.random() * items.length)];
}

/**
 * Sample a random value from a Gaussian (normal) distribution.
 * Uses the Box-Muller transform.
 *
 * @param {number} mean - Mean of the distribution.
 * @param {number} stddev - Standard deviation.
 * @returns {number} Sampled value.
 */
function gaussianRandom(mean = 0, stddev = 1) {
  let u = 0, v = 0;
  while (u === 0) u = Math.random();
  while (v === 0) v = Math.random();
  const z = Math.sqrt(-2.0 * Math.log(u)) * Math.cos(2.0 * Math.PI * v);
  return mean + z * stddev;
}

/**
 * Clamp a value between min and max.
 *
 * @param {number} val - Value to clamp.
 * @param {number} min - Lower bound.
 * @param {number} max - Upper bound.
 * @returns {number} Clamped value.
 */
function clamp(val, min, max) {
  return Math.max(min, Math.min(max, val));
}

/**
 * Generate a random integer between min and max (inclusive).
 *
 * @param {number} min - Lower bound.
 * @param {number} max - Upper bound.
 * @returns {number} Random integer.
 */
function randInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

// ─────────────────────────────────────────────────────────────────────────────
// Element / page URL helpers
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Return a plausible element_id for a given state and optional restaurant.
 *
 * @param {string} state - Current Markov state.
 * @param {object} [restaurant] - Restaurant object (if available).
 * @returns {string} Element identifier string.
 */
function getElementId(state, restaurant = null) {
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
    scroll:             'page-content'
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
function getPageUrl(state, restaurant = null) {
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
 * Build the extra_data JSON payload for a given event.
 *
 * @param {object} event - Partial event object with state, user, restaurant context.
 * @returns {string} JSON string for the extra_data field.
 */
function getExtraData(event) {
  const extra = {};

  // The Flink HeatmapAggregator only emits grid points for click events whose
  // extra_data carries click coordinates + viewport dimensions. Attach them to
  // every click-type state so the heatmap board receives real data points.
  const CLICK_STATES = new Set([
    'click_recommend', 'click_banner', 'click_cuisine_nav', 'click_coupon',
    'click_dish', 'back', 'back_to_detail', 'back_to_menu', 'cancel', 'reorder'
  ]);
  if (CLICK_STATES.has(event.state)) {
    extra.viewport_width = 1920;
    extra.viewport_height = 1080;
    extra.click_x = randInt(0, 1920);
    extra.click_y = randInt(0, 1080);
  }

  if (event.state === 'search') {
    extra.keyword = event.cuisineKeyword || '火锅';
    extra.source = 'search_bar';
  } else if (event.state === 'filter_change') {
    extra.filter_type = weightedRandomPick(['cuisine', 'price', 'distance', 'rating'], () => 1);
    extra.filter_value = extra.filter_type === 'price' ? `${randInt(1, 4)}` : extra.filter_type;
    extra.source = 'search_bar';
  } else if (event.state === 'click_banner') {
    extra.source = 'ad_banner';
    extra.ad_position = 'top';
  } else if (event.state === 'click_recommend') {
    extra.source = 'recommend';
    extra.position = randInt(1, 20);
  } else if (event.state === 'form_submit') {
    extra.order_amount = event.orderAmount || 0;
    extra.dish_count = event.dishCount || 1;
    extra.is_first_order = Math.random() < 0.15;
  } else if (event.state === 'pay') {
    extra.pay_method = Math.random() < 0.6 ? 'alipay' : 'wechat';
    extra.order_amount = event.orderAmount || 0;
  } else if (event.state === 'refund') {
    extra.refund_reason = '用户申请退款';
  } else if (event.state === 'scroll') {
    extra.scroll_depth_pct = randInt(10, 95);
  } else if (event.state === 'click_dish') {
    extra.dish_id = event.dishId || '';
  } else if (event.state === 'add_to_cart') {
    extra.dish_id = event.dishId || '';
    extra.quantity = randInt(1, 3);
    extra.source = 'menu';
  } else if (event.state === 'click_coupon') {
    extra.coupon_type = 'discount';
    extra.discount_pct = randInt(5, 30);
  }

  return JSON.stringify(extra);
}

// ─────────────────────────────────────────────────────────────────────────────
// UserJourneyGenerator
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Generates realistic daily user behavior sequences using Markov-chain journey
 * templates and weighted restaurant selection, producing TrackEvent objects
 * that match the db-course API schema.
 *
 * Seed data should include:
 *   - templates: Journey templates (from seed/behavior/user_journey_templates.json)
 *   - restaurants: Array of restaurant objects
 *   - cities: Array of city objects with population weights
 *   - mealWeights: Per-city meal-time weight distribution
 *   - priceSensitivity: Per-city price sensitivity levels
 */
export class UserJourneyGenerator {

  /**
   * @param {object} seedData - Pre-loaded seed data.
   * @param {object[]} seedData.templates - Journey templates (Markov chains).
   * @param {object[]} seedData.restaurants - Pool of restaurants.
   * @param {object[]} seedData.cities - Cities with population weights.
   * @param {object} seedData.mealWeights - Per-city meal-time weight maps.
   * @param {object} seedData.priceSensitivity - Per-city price sensitivity config.
   */
  constructor(seedData = {}) {
    this.templates = seedData.templates || DEFAULT_TEMPLATES.journeys;
    this.restaurantPool = seedData.restaurants || [];
    this.cities = seedData.cities || [];
    this.mealWeights = seedData.mealWeights || {};
    this.priceSensitivity = seedData.priceSensitivity || {};

    /** Internal cache for meal-time distribution (built from DEFAULT_TEMPLATES if none provided). */
    this._timeDist = seedData.timeDistribution || DEFAULT_TEMPLATES.event_time_distribution;
  }

  // ─── Public API ──────────────────────────────────────────────────────────

  /**
   * Generate a complete day's journey for a single user.
   *
   * @param {object} user - User profile object.
   * @param {Date|string} date - The target date.
   * @returns {object[]} Array of TrackEvent objects, sorted by event_time.
   */
  generateDayJourney(user, date) {
    const d = date instanceof Date ? date : new Date(date);
    const dayOfWeek = d.getDay();
    const isWeekend = dayOfWeek === 0 || dayOfWeek === 6;

    const mealCount = this.pickMealCount(isWeekend);
    const allEvents = [];

    for (let m = 0; m < mealCount; m++) {
      const mealType = this.pickMealType(user);
      const template = this.pickTemplate(user);
      const restaurant = this.pickRestaurant(user, mealType);
      if (!restaurant) continue;

      const mealHour = this.getMealHour(mealType);
      const events = this.walkMarkovChain(template, user, restaurant, d, mealType, mealHour);

      if (events && events.length > 0) {
        allEvents.push(...events);
      }
    }

    return this._sortByTime(allEvents);
  }

  /**
   * Generate journeys for a batch of users on the same date.
   *
   * @param {object[]} users - Array of user profiles.
   * @param {Date|string} date - The target date.
   * @returns {Map<string, object[]>} Map keyed by user_id → array of TrackEvent objects.
   */
  generateBatchJourney(users, date) {
    const results = new Map();
    for (const user of users) {
      results.set(user.user_id || user.id, this.generateDayJourney(user, date));
    }
    return results;
  }

  // ─── Meal selection ──────────────────────────────────────────────────────

  /**
   * Pick number of meals for the day based on weekday/weekend.
   *
   * @param {boolean} isWeekend - Whether the day is a weekend.
   * @returns {number} Number of meals (1-2 weekday, 2-4 weekend).
   */
  pickMealCount(isWeekend) {
    if (isWeekend) {
      // weekend: 2-4 meals
      const weights = [0, 0, 0.30, 0.45, 0.25];
      return weightedRandomPick([1, 2, 3, 4, 5], (v) => weights[v]);
    }
    // weekday: 1-2 meals
    return weightedRandomPick([1, 2], (v) => v === 1 ? 0.45 : 0.55);
  }

  /**
   * Pick a meal type (breakfast, lunch, afternoon, dinner, latenight)
   * weighted by the user's city meal-time distribution.
   *
   * @param {object} user - User profile.
   * @returns {string} Meal type key.
   */
  pickMealType(user) {
    const cityMealWeights = (user && user.city && this.mealWeights[user.city])
      ? this.mealWeights[user.city]
      : null;

    if (cityMealWeights) {
      const mealKeys = Object.keys(cityMealWeights);
      return weightedRandomPick(mealKeys, (k) => cityMealWeights[k]);
    }

    // Fall back to global distribution
    const dist = this._timeDist;
    const mealKeys = Object.keys(dist);
    return weightedRandomPick(mealKeys, (k) => dist[k].weight);
  }

  // ─── Template selection ──────────────────────────────────────────────────

  /**
   * Pick a journey template weighted by template weight.
   *
   * @param {object} [user] - User profile (may influence template choice).
   * @returns {object} Selected template.
   */
  pickTemplate(user = null) {
    return weightedRandomPick(this.templates, (t) => t.weight);
  }

  // ─── Restaurant selection ────────────────────────────────────────────────

  /**
   * Select a restaurant for a user given a meal type.
   * Filters by city, meal-time support, and price affordability,
   * then scores candidates and picks via weighted random.
   *
   * @param {object} user - User profile (must have city, cuisinePrefs, priceLevel).
   * @param {string} mealType - Meal type key.
   * @returns {object|null} Selected restaurant or null if none available.
   */
  pickRestaurant(user, mealType) {
    if (!this.restaurantPool || this.restaurantPool.length === 0) return null;
    if (!user || !user.city) return this.restaurantPool[randInt(0, this.restaurantPool.length - 1)];

    const userPriceLevel = user.priceLevel || 3;

    const candidates = this.restaurantPool
      .filter((r) => r.city === user.city)
      .filter((r) => this._supportsMealTime(r, mealType))
      .filter((r) => (r.priceLevel || 3) <= userPriceLevel + 1)
      .map((r) => ({
        ...r,
        _score: this._scoreRestaurant(r, user)
      }))
      .filter((r) => r._score > 0);

    if (candidates.length === 0) {
      // Fallback: any restaurant in the user's city
      const fallback = this.restaurantPool.filter((r) => r.city === user.city);
      if (fallback.length === 0) return null;
      return weightedRandomPick(fallback, () => 1);
    }

    return weightedRandomPick(candidates, (r) => r._score);
  }

  /**
   * Score a restaurant for a given user.
   * Formula: cuisineMatch*0.4 + rating*0.3 + distance*0.2 + history*0.1
   *
   * @param {object} restaurant - Restaurant object.
   * @param {object} user - User profile.
   * @returns {number} Score (0-1 range typically).
   */
  _scoreRestaurant(restaurant, user) {
    const cuisineMatch = (user.cuisinePrefs && restaurant.cuisine_type)
      ? (user.cuisinePrefs[restaurant.cuisine_type] || 0)
      : 0.5;

    const rating = restaurant.avgRating ? restaurant.avgRating / 5.0 : 0.5;
    const distance = 0.8; // simplified; not modeling geo-distance in this version

    const history = (user.restaurantHistory && restaurant.restaurant_id)
      ? Math.min(user.restaurantHistory[restaurant.restaurant_id] || 0, 1)
      : 0;

    return cuisineMatch * 0.4 + rating * 0.3 + distance * 0.2 + history * 0.1;
  }

  /**
   * Check if a restaurant serves meals at the given meal type.
   *
   * @param {object} restaurant - Restaurant object.
   * @param {string} mealType - Meal type key.
   * @returns {boolean} True if restaurant supports this meal time.
   */
  _supportsMealTime(restaurant, mealType) {
    if (restaurant.mealTags) {
      return restaurant.mealTags.includes(mealType);
    }
    // Fallback: assume all restaurants serve lunch and dinner
    return mealType === 'lunch' || mealType === 'dinner';
  }

  // ─── Markov chain walk ───────────────────────────────────────────────────

  /**
   * Walk through a Markov chain template starting from "home" state,
   * creating TrackEvent objects at each step.
   *
   * @param {object} template - Journey template with states array.
   * @param {object} user - User profile.
   * @param {object} restaurant - Selected restaurant.
   * @param {Date} date - Base date.
   * @param {string} mealType - Current meal type.
   * @param {number} [mealHour] - Base hour for the meal (for event timing).
   * @returns {object[]} Array of TrackEvent objects from this walk.
   */
  walkMarkovChain(template, user, restaurant, date, mealType, mealHour) {
    const events = [];
    const maxSteps = 15;

    // Find the starting state (should be "home")
    let currentState = template.states[0];
    if (!currentState) return events;

    let currentHour = (mealHour !== undefined) ? mealHour : 12;
    let currentMinute = randInt(0, 59);
    let stepCount = 0;

    // Session tracking: generate initial session_id, reset if gap > 30 min
    let sessionId = this._generateSessionId();
    let lastEventTime = null;

    // Referrer and UTM simulation for this journey
    const referrer = weightedRandomPick(['', '', '', 'https://m.example.com', 'https://mp.weixin.qq.com', 'https://share.example.com'], () => 1);
    const utmSource = weightedRandomPick(['', '', 'wechat', 'douyin', 'alipay'], () => 1);
    const utmMedium = weightedRandomPick(['', '', 'social', 'cpc', 'qrcode'], () => 1);
    const utmCampaign = weightedRandomPick(['', '', 'summer2026', 'newuser', 'hotpot_fest'], () => 1);

    while (currentState && stepCount < maxSteps) {
      stepCount++;

      // Determine event time for this step
      const eventTime = this._nextEventTime(date, currentHour, currentMinute, stepCount);

      // Reset session_id if gap > 30 minutes between events
      if (lastEventTime !== null) {
        const gapMs = eventTime.getTime() - lastEventTime.getTime();
        if (gapMs > 30 * 60 * 1000) {
          sessionId = this._generateSessionId();
        }
      }
      lastEventTime = eventTime;

      currentHour = eventTime.getHours();
      currentMinute = eventTime.getMinutes();

      // Pick a cuisine keyword for search events
      let cuisineKeyword = null;
      if (currentState.state === 'search' && user && user.cuisinePrefs) {
        const prefs = Object.entries(user.cuisinePrefs).sort((a, b) => b[1] - a[1]);
        cuisineKeyword = prefs.length > 0 ? prefs[0][0] : '火锅';
      }

      // Build the TrackEvent
      const trackEvent = this.createTrackEvent(
        currentState.state,
        user,
        restaurant,
        eventTime,
        mealType,
        cuisineKeyword,
        { sessionId, referrer, utmSource, utmMedium, utmCampaign }
      );
      events.push(trackEvent);

      // Transition to next state
      const nextStateName = weightedRandomPick(
        Object.keys(currentState.next),
        (k) => currentState.next[k]
      );

      if (!nextStateName || nextStateName === 'exit') break;

      currentState = template.states.find((s) => s.state === nextStateName);
      if (!currentState) break;

      // Advance time a bit for the next event (5-120 seconds between steps)
      const intervalSeconds = randInt(5, 120);
      const intervalMinutes = Math.ceil(intervalSeconds / 60);
      currentMinute += intervalMinutes;
      if (currentMinute >= 60) {
        currentHour += Math.floor(currentMinute / 60);
        currentMinute = currentMinute % 60;
        if (currentHour >= 24) currentHour = 23;
      }
    }

    // 0.5% probability: emit a js_error event
    if (Math.random() < 0.005) {
      const errorTime = new Date(lastEventTime || date);
      errorTime.setSeconds(errorTime.getSeconds() + randInt(1, 10));
      const errorEvent = this.createTrackEvent(
        'js_error',
        user,
        restaurant,
        errorTime,
        mealType,
        null,
        { sessionId, referrer, utmSource, utmMedium, utmCampaign }
      );
      events.push(errorEvent);
    }

    return events;
  }

  // ─── TrackEvent creation ──────────────────────────────────────────────────

  /**
   * Create a single TrackEvent object matching the db-course API schema.
   *
   * @param {string} state - Markov chain state name.
   * @param {object} user - User profile (must have user_id, device_id, city, district).
   * @param {object} restaurant - Restaurant object (may be null for home/search events).
   * @param {Date} eventTime - Timestamp for the event.
   * @param {string} [mealType] - Optional meal type for context.
   * @param {string} [cuisineKeyword] - Cuisine keyword for search events.
   * @param {object} [journeyContext] - Journey-level context (session_id, referrer, UTM).
   * @returns {object} TrackEvent object ready for API submission.
   */
  createTrackEvent(state, user, restaurant, eventTime, mealType = null, cuisineKeyword = null, journeyContext = {}) {
    // Handle js_error as a special event type not in STATE_TO_EVENT_TYPE
    const eventType = state === 'js_error' ? 'js_error' : (STATE_TO_EVENT_TYPE[state] || 'page_view');
    const userCity = (user && user.city) || '上海';
    const userDistrict = (user && user.district) || '浦东新区';

    // Determine device type and OS
    const userDeviceType = (user && user.deviceType) || weightedRandomPick(DEVICE_TYPES, (d) => d.weight).value;
    const userOsType = (user && user.osType) || weightedRandomPick(OS_TYPES, (o) => o.weight).value;

    // Duration: 0 for clicks/submits, 10-120s for page views, 3-30s for scrolls
    let durationMs = 0;
    if (eventType === 'page_view') durationMs = randInt(5000, 120000);
    else if (eventType === 'scroll') durationMs = randInt(3000, 30000);

    // Generate a dish_id for click_dish and add_to_cart events
    let dishId = '';
    if (state === 'click_dish' || state === 'add_to_cart') {
      dishId = `dish_${randInt(1, 500)}`;
    }

    // Build extra_data context
    let eventCtx;
    let extraData;

    if (state === 'js_error') {
      // Special extra_data for js_error events
      extraData = JSON.stringify({
        type: 'runtime',
        message: 'TypeError: Cannot read property',
        filename: '/assets/app.js'
      });
    } else {
      eventCtx = {
        state,
        cuisineKeyword,
        orderAmount: restaurant ? randInt(30, 300) : 0,
        dishCount: randInt(1, 5),
        dishId
      };
      extraData = getExtraData(eventCtx);
    }

    const event = {
      event_id: 'evt_' + Date.now().toString(36) + '_' + Math.random().toString(36).substr(2, 12),
      device_id: (user && user.device_id) || `d_${Math.random().toString(36).substring(2, 14).toUpperCase()}`,
      user_id: (user && user.user_id) || (user && user.id) || '',
      event_type: eventType,
      page_url: state === 'js_error' ? '/assets/app.js' : getPageUrl(state, restaurant),
      element_id: state === 'js_error' ? '' : getElementId(state, restaurant),
      restaurant_id: (restaurant && (restaurant.restaurant_id || restaurant.id)) || '',
      duration_ms: durationMs,
      city: userCity,
      district: userDistrict,
      device_type: userDeviceType,
      os_type: userOsType,
      session_id: journeyContext.sessionId || '',
      referrer: journeyContext.referrer || '',
      utm_source: journeyContext.utmSource || '',
      utm_medium: journeyContext.utmMedium || '',
      utm_campaign: journeyContext.utmCampaign || '',
      extra_data: extraData,
      event_time: eventTime.toISOString().replace('Z', '')
    };

    // Clean up empty strings (API may accept empty, but keep schema clean)
    return event;
  }

  /**
   * Generate a session ID in the format 'sess_<timestamp>_<random>'.
   *
   * @returns {string} Session identifier.
   */
  _generateSessionId() {
    return 'sess_' + Date.now().toString(36) + '_' + Math.random().toString(36).substr(2, 9);
  }

  // ─── Time helpers ────────────────────────────────────────────────────────

  /**
   * Get a random hour for a meal type, sampled from a Gaussian around the
   * meal's peak hour.
   *
   * @param {string} mealType - Meal type key.
   * @returns {number} Hour (0-23, clamped).
   */
  getMealHour(mealType) {
    const dist = this._timeDist[mealType];
    if (!dist) return 12;

    const rawHour = gaussianRandom(dist.peak_hour, dist.stddev);
    return clamp(Math.round(rawHour), dist.start_hour, dist.start_hour + 6);
  }

  /**
   * Produce the next event timestamp given a base date and current time.
   *
   * @param {Date} date - Base date.
   * @param {number} hour - Current hour.
   * @param {number} minute - Current minute.
   * @param {number} stepIndex - Step in the walk (used to vary seconds).
   * @returns {Date} New Date for the event.
   */
  _nextEventTime(date, hour, minute, stepIndex) {
    const d = new Date(date);
    d.setHours(
      clamp(hour, 0, 23),
      clamp(minute, 0, 59),
      randInt(0, 59),
      randInt(0, 999)
    );
    return d;
  }

  /**
   * Sort an array of events by their event_time.
   *
   * @param {object[]} events - Array of TrackEvent objects.
   * @returns {object[]} Sorted array.
   */
  _sortByTime(events) {
    return events.sort((a, b) => {
      const ta = new Date(a.event_time).getTime();
      const tb = new Date(b.event_time).getTime();
      return ta - tb;
    });
  }
}

/**
 * Build a user profile object for use with UserJourneyGenerator.
 * Creates realistic culinary preferences, price levels, and meal-time distributions
 * based on the user's demographic attributes.
 *
 * @param {object} seedData - Seed data for generation.
 * @param {object} rawUser - Raw user data from CSV/YAML.
 * @param {object} [options] - Generation options.
 * @param {string} [options.city] - Override city.
 * @returns {object} User profile suitable for generateDayJourney().
 */
export function buildUserProfile(seedData, rawUser, options = {}) {
  const city = rawUser.city || options.city || '上海';
  const user = {
    user_id: rawUser.user_id || rawUser.id,
    device_id: rawUser.device_id || `d_${Math.random().toString(36).substring(2, 14).toUpperCase()}`,
    nickname: rawUser.nickname || '',
    city,
    district: rawUser.district || '浦东新区',
    priceLevel: rawUser.price_level || 3,
    cuisinePrefs: rawUser.cuisine_prefs || { '火锅': 0.25, '川菜': 0.2, '粤菜': 0.15, '日料': 0.1, '西餐': 0.1, '快餐': 0.1, '烧烤': 0.1 },
    tasteTags: rawUser.taste_tags || ['辣'],
    restaurantHistory: rawUser.restaurant_history || {},
    deviceType: rawUser.device_type || 'mobile',
    osType: rawUser.os_type || 'android',
  };

  return user;
}
