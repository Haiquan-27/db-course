/**
 * @fileoverview Realtime User Simulator — continuous real-user behavior simulation.
 *
 * Simulates real users browsing, searching, ordering, paying, and cancelling
 * through actual HTTP calls to the dining-api. Track events are sent alongside
 * business calls so data flows through the real pipeline:
 *
 *   API call → events.log → Flume → Kafka → Flink
 *
 * Usage:
 *   node realtime-generator.js --api-base http://localhost:8080
 *   node realtime-generator.js --api-base http://dining-api:8080 --concurrency 20 --qps 30
 *   node realtime-generator.js --api-base http://dining-api:8080 --sim-users 200 --anonymous-ratio 0.4
 */

import mysql from 'mysql2/promise';
import axios from 'axios';
import { Command } from 'commander';
import chalk from 'chalk';
import { computeStopAt, isExpired, remainingSec } from './stress-timer.js';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

const SIM_PASSWORD = 'Sim@2026!';
const SIM_PHONE_PREFIX = '200';

/** Circadian hourly weights — fraction of max concurrency active at each hour. */
const HOURLY_WEIGHTS = [
  0.02, 0.01, 0.01, 0.01, 0.01, 0.02, // 0-5
  0.08, 0.15, 0.20, 0.15, 0.12, 0.25, // 6-11
  0.40, 0.30, 0.15, 0.12, 0.15, 0.30, // 12-17
  0.50, 0.55, 0.45, 0.30, 0.20, 0.10, // 18-23
];

/**
 * 保底流量：凌晨（0-5 点）原始权重仅 0.01~0.02，几乎是峰值的 1%，导致夜间 Kafka/管道
 * 几乎无数据、监控面板断流。用此下限把有效权重抬高——effectiveWeight = max(weight, MIN)，
 * 即使在最冷门的小时也至少有 MIN 比例的并发在产流。可用 --min-weight 覆盖。
 */
const MIN_HOURLY_WEIGHT_DEFAULT = 0.15;

/** Journey templates with Markov states and transition probabilities. */
const JOURNEY_TEMPLATES = [
  {
    name: 'search_order',
    weight: 0.35,
    states: [
      { state: 'home',               next: { search: 0.6, scroll: 0.25, click_banner: 0.15 } },
      { state: 'search',             next: { filter_change: 0.35, search_result_view: 0.45, back: 0.2 } },
      { state: 'filter_change',      next: { search_result_view: 0.7, back: 0.3 } },
      { state: 'search_result_view', next: { restaurant_detail: 0.5, scroll: 0.25, back: 0.25 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.4, click_coupon: 0.1, back: 0.2, scroll: 0.2, order: 0.1 } },
      { state: 'menu_view',          next: { click_dish: 0.15, add_to_cart: 0.1, back: 0.25, scroll: 0.4, order: 0.1 } },
      { state: 'add_to_cart',        next: { order: 0.7, back: 0.25, scroll: 0.05 } },
      { state: 'order',              next: { form_submit: 0.6, back: 0.4 } },
      { state: 'form_submit',        next: { order_success: 0.85, cancel: 0.15 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.08, exit: 0.92 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'recommend_order',
    weight: 0.30,
    states: [
      { state: 'home',               next: { click_recommend: 0.5, scroll: 0.3, click_banner: 0.2 } },
      { state: 'click_recommend',    next: { restaurant_detail: 1.0 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.5, order: 0.15, back: 0.15, scroll: 0.2 } },
      { state: 'menu_view',          next: { click_dish: 0.15, add_to_cart: 0.1, back: 0.25, scroll: 0.35, order: 0.15 } },
      { state: 'add_to_cart',        next: { order: 0.7, back: 0.25, scroll: 0.05 } },
      { state: 'order',              next: { form_submit: 0.65, back: 0.35 } },
      { state: 'form_submit',        next: { order_success: 0.88, cancel: 0.12 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.08, exit: 0.92 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'reorder',
    weight: 0.20,
    states: [
      { state: 'home',               next: { order_history: 0.5, click_recommend: 0.3, search: 0.2 } },
      { state: 'order_history',      next: { reorder: 0.5, restaurant_detail: 0.3, back: 0.2 } },
      { state: 'reorder',            next: { order: 0.9, menu_view: 0.1 } },
      { state: 'order',              next: { form_submit: 0.75, back: 0.25 } },
      { state: 'form_submit',        next: { order_success: 0.92, cancel: 0.08 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.05, exit: 0.95 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'browse',
    weight: 0.15,
    states: [
      { state: 'home',               next: { scroll: 0.5, click_recommend: 0.2, click_cuisine_nav: 0.15, click_banner: 0.15 } },
      { state: 'click_cuisine_nav',  next: { search_result_view: 1.0 } },
      { state: 'search_result_view', next: { restaurant_detail: 0.3, scroll: 0.4, back: 0.3 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.3, scroll: 0.3, back: 0.35, click_coupon: 0.05 } },
      { state: 'menu_view',          next: { scroll: 0.4, back: 0.5, click_dish: 0.1 } },
      { state: 'click_dish',         next: { back: 0.6, scroll: 0.4 } },
    ],
  },
];

const DEVICE_TYPES = ['mobile', 'mobile', 'mobile', 'desktop', 'tablet'];
const OS_TYPES = ['android', 'android', 'ios', 'ios', 'windows'];
const USER_AGENTS = {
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

const CUISINES = ['火锅', '川菜', '粤菜', '日料', '西餐', '快餐', '烧烤', '湘菜', '本帮菜', '韩餐'];
const DISTRICTS_SH = ['浦东新区', '黄浦区', '徐汇区', '长宁区', '静安区', '普陀区', '虹口区', '杨浦区', '闵行区', '宝山区'];

// ─────────────────────────────────────────────────────────────────────────────
// Utility
// ─────────────────────────────────────────────────────────────────────────────

function pick(arr) { return arr[Math.floor(Math.random() * arr.length)]; }
function randInt(min, max) { return Math.floor(Math.random() * (max - min + 1)) + min; }
function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

function weightedPick(items, weightFn) {
  const total = items.reduce((s, i) => s + weightFn(i), 0);
  let r = Math.random() * total;
  for (const item of items) {
    r -= weightFn(item);
    if (r <= 0) return item;
  }
  return items[items.length - 1];
}

function sessionId() {
  return 'sess_' + Date.now().toString(36) + '_' + Math.random().toString(36).substring(2, 8);
}

function nowISO() {
  return new Date().toISOString().replace('Z', '');
}

// ─────────────────────────────────────────────────────────────────────────────
// User Session
// ─────────────────────────────────────────────────────────────────────────────

class UserSession {
  constructor({ userId, deviceId, token, phone, city, district, deviceType, osType, anonymous }) {
    this.userId = userId;
    this.deviceId = deviceId;
    this.token = token;
    this.phone = phone;
    this.city = city;
    this.district = district;
    this.deviceType = deviceType;
    this.osType = osType;
    this.anonymous = anonymous;
    this.userAgent = USER_AGENTS[deviceType]?.[osType] || USER_AGENTS.mobile.android;
    this.sessionId = sessionId();
    this.referrer = '';
    this.utmSource = '';
  }

  get authHeaders() {
    const h = {
      'Content-Type': 'application/json',
      'X-Device-Id': this.deviceId,
      'User-Agent': this.userAgent,
    };
    if (this.token) h['Authorization'] = `Bearer ${this.token}`;
    return h;
  }

  get trackDevice() {
    return {
      device_id: this.deviceId,
      user_id: this.anonymous ? '' : this.userId,
      city: this.city,
      district: this.district,
      device_type: this.deviceType,
      os_type: this.osType,
    };
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// API Client
// ─────────────────────────────────────────────────────────────────────────────

class ApiClient {
  constructor(baseURL, logger) {
    this.logger = logger;
    this.http = axios.create({ baseURL, timeout: 15000 });
  }

  async _get(path, params, session) {
    try {
      const res = await this.http.get(path, { params, headers: session.authHeaders });
      return res.data?.data ?? res.data;
    } catch (e) {
      this.logger.debug(`GET ${path} failed: ${e.message}`);
      return null;
    }
  }

  async _post(path, body, session) {
    try {
      const res = await this.http.post(path, body, { headers: session.authHeaders });
      return res.data?.data ?? res.data;
    } catch (e) {
      this.logger.debug(`POST ${path} failed: ${e.message}`);
      return null;
    }
  }

  async _put(path, body, session) {
    try {
      const res = await this.http.put(path, body, { headers: session.authHeaders });
      return res.data?.data ?? res.data;
    } catch (e) {
      this.logger.debug(`PUT ${path} failed: ${e.message}`);
      return null;
    }
  }

  // Auth
  async register(phone, password, nickname, city, district, deviceId) {
    return this._post('/api/v1/auth/register', { phone, password, nickname, city, district },
      { authHeaders: { 'Content-Type': 'application/json', 'X-Device-Id': deviceId } });
  }

  async login(phone, password, deviceId) {
    return this._post('/api/v1/auth/login', { phone, password },
      { authHeaders: { 'Content-Type': 'application/json', 'X-Device-Id': deviceId } });
  }

  // Homepage
  getAds(limit = 5) { return this._get('/api/v1/homepage/ads', { limit }, { authHeaders: {} }); }
  getHotKeywords(limit = 10) { return this._get('/api/v1/homepage/hot-keywords', { limit }, { authHeaders: {} }); }
  getCuisines() { return this._get('/api/v1/homepage/cuisines', null, { authHeaders: {} }); }

  // Restaurants
  listRestaurants(params) { return this._get('/api/v1/restaurants', params, { authHeaders: {} }); }
  searchRestaurants(params) { return this._get('/api/v1/restaurants/search', params, { authHeaders: {} }); }
  getRestaurantDetail(id, session) { return this._get(`/api/v1/restaurants/${id}`, null, session); }
  getRestaurantMenu(id, session) { return this._get(`/api/v1/restaurants/${id}/menu`, null, session); }
  getRecommendations(params) { return this._get('/api/v1/restaurants/recommendations', params, { authHeaders: {} }); }

  // Menu
  getDishDetail(dishId, session) { return this._get(`/api/v1/menu/items/${dishId}`, null, session); }

  // Orders
  createOrder(session, restaurantId, items, remark) {
    return this._post('/api/v1/orders', {
      restaurant_id: restaurantId,
      device_id: session.deviceId,
      items,
      remark: remark || '',
    }, session);
  }

  payOrder(session, orderId, payMethod = 'wechat') {
    return this._post(`/api/v1/orders/${orderId}/pay`, { payMethod }, session);
  }

  cancelOrder(session, orderId) {
    return this._put(`/api/v1/orders/${orderId}/cancel`, null, session);
  }

  refundOrder(session, orderId, reason) {
    return this._post(`/api/v1/orders/${orderId}/refund`, { reason: reason || '不想要了' }, session);
  }

  getUserOrders(session, page = 1, size = 10) {
    return this._get('/api/v1/orders/user/current', { page, size }, session);
  }

  // Tracking
  trackEvent(session, event) {
    const payload = { ...session.trackDevice, ...event, event_time: event.event_time || nowISO() };
    return this._post('/api/v1/track/event', payload, session);
  }

  trackBatch(session, events) {
    const payloads = events.map(e => ({ ...session.trackDevice, ...e, event_time: e.event_time || nowISO() }));
    return this._post('/api/v1/track/batch', payloads, session);
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Journey Engine — walks a Markov chain and makes real API calls
// ─────────────────────────────────────────────────────────────────────────────

class JourneyEngine {
  constructor(api, restaurants, logger) {
    this.api = api;
    this.restaurants = restaurants;
    this.logger = logger;
    this.stats = { journeys: 0, apiCalls: 0, orders: 0, payments: 0, cancellations: 0, refunds: 0, errors: 0 };
  }

  /** Pick a random restaurant from the pool, optionally filtered by city/cuisine. */
  pickRestaurant(city, cuisine) {
    let pool = this.restaurants;
    if (city) pool = pool.filter(r => r.city === city);
    if (cuisine && pool.length > 5) pool = pool.filter(r => r.cuisine === cuisine);
    if (pool.length === 0) pool = this.restaurants;
    return pick(pool);
  }

  /** Execute a complete user journey for the given session. */
  async runJourney(session) {
    const template = weightedPick(JOURNEY_TEMPLATES, t => t.weight);
    const cuisine = pick(CUISINES);
    const restaurant = this.pickRestaurant(session.city, cuisine);
    const menuCache = new Map();
    let currentState = template.states[0];
    let stepCount = 0;
    const maxSteps = 15;
    let lastOrderId = null;
    let lastOrderItems = null;

    // Journey-level tracking context
    session.sessionId = sessionId();
    session.referrer = pick(['', '', 'https://m.example.com', 'https://mp.weixin.qq.com']);
    session.utmSource = pick(['', '', 'wechat', 'douyin', 'alipay']);

    // Emit initial page_view for home
    await this._trackPageView(session, '/', 'home-page');

    while (currentState && stepCount < maxSteps) {
      stepCount++;
      const state = currentState.state;

      // Realistic delay between actions (1-8 seconds, longer for viewing)
      const delay = state === 'scroll' ? randInt(500, 2000) :
                    state === 'page_view' ? randInt(1500, 5000) :
                    randInt(800, 3000);
      await sleep(delay);

      try {
        switch (state) {
          // ─── Home ───
          case 'home': {
            // Load homepage data
            const [ads, keywords] = await Promise.all([
              this.api.getAds(5).catch(() => null),
              this.api.getHotKeywords(8).catch(() => null),
            ]);
            this.stats.apiCalls += 2;
            await this._trackPageView(session, '/', 'home-page');
            break;
          }

          // ─── Search ───
          case 'search': {
            const keyword = cuisine || pick(CUISINES);
            const results = await this.api.searchRestaurants({ keyword, city: session.city, page: 1, size: 20 });
            this.stats.apiCalls++;
            await this._track(session, 'search', '/search', 'search-input', {
              keyword, source: 'search_bar',
            });
            break;
          }

          case 'search_again': {
            const keyword = pick(CUISINES.filter(c => c !== cuisine));
            await this.api.searchRestaurants({ keyword, city: session.city, page: 1, size: 20 });
            this.stats.apiCalls++;
            await this._track(session, 'search', '/search', 'search-input', {
              keyword, source: 'search_bar',
            });
            break;
          }

          case 'search_result_view': {
            await this._trackPageView(session, '/search', 'search-results');
            break;
          }

          // ─── Filter ───
          case 'filter_change': {
            const filterType = pick(['cuisine', 'price', 'distance', 'rating']);
            const filterValue = filterType === 'price' ? String(randInt(1, 4)) : pick(CUISINES);
            await this.api.listRestaurants({ city: session.city, [filterType === 'cuisine' ? 'cuisine' : 'sort']: filterValue, page: 1, size: 20 });
            this.stats.apiCalls++;
            await this._track(session, 'filter_change', '/search', 'filter-control', {
              filter_type: filterType, filter_value: filterValue, source: 'search_bar',
            });
            break;
          }

          // ─── Browse restaurants ───
          case 'scroll': {
            await this._track(session, 'scroll', '/', 'page-content', {
              scroll_depth_pct: randInt(10, 95),
            });
            break;
          }

          case 'click_banner': {
            const ads = await this.api.getAds(3).catch(() => null);
            this.stats.apiCalls++;
            const adId = (ads && Array.isArray(ads) && ads.length > 0)
              ? (ads[0].adId || ads[0].id || 'banner-ad-1')
              : 'banner-ad-1';
            await this._track(session, 'click', '/', `ad-banner-${adId}`, {
              source: 'ad_banner', ad_position: 'top',
            });
            // Banner click → navigate to restaurant
            if (restaurant) {
              await this.api.getRestaurantDetail(restaurant.id, session);
              this.stats.apiCalls++;
            }
            break;
          }

          case 'click_recommend': {
            const recs = await this.api.getRecommendations({ city: session.city, limit: 10 }).catch(() => null);
            this.stats.apiCalls++;
            const position = randInt(1, 10);
            await this._track(session, 'click', '/', 'recommend-card', {
              source: 'recommend', position,
            });
            break;
          }

          case 'click_cuisine_nav': {
            await this.api.getCuisines().catch(() => null);
            this.stats.apiCalls++;
            await this._track(session, 'click', '/restaurants', 'cuisine-nav', {});
            // Then search by that cuisine
            const c = pick(CUISINES);
            await this.api.searchRestaurants({ cuisine: c, city: session.city, page: 1, size: 20 });
            this.stats.apiCalls++;
            break;
          }

          // ─── Restaurant detail ───
          case 'restaurant_detail': {
            if (!restaurant) break;
            const detail = await this.api.getRestaurantDetail(restaurant.id, session);
            this.stats.apiCalls++;
            await this._trackPageView(session, `/restaurant/${restaurant.id}`, 'restaurant-detail', restaurant.id);
            break;
          }

          case 'click_coupon': {
            await this._track(session, 'click', `/restaurant/${restaurant?.id || ''}`, 'coupon-btn', {
              coupon_type: 'discount', discount_pct: randInt(5, 30),
            }, restaurant?.id || '');
            break;
          }

          // ─── Menu ───
          case 'menu_view': {
            if (!restaurant) break;
            const menu = await this.api.getRestaurantMenu(restaurant.id, session);
            this.stats.apiCalls++;
            if (menu) {
              // Cache menu items for ordering later
              const items = [];
              if (Array.isArray(menu.categories)) {
                for (const cat of menu.categories) {
                  if (Array.isArray(cat.dishes)) items.push(...cat.dishes);
                }
              }
              if (Array.isArray(menu.items)) items.push(...menu.items);
              menuCache.set(restaurant.id, items);
            }
            await this._trackPageView(session, `/restaurant/${restaurant.id}/menu`, 'menu-page', restaurant.id);
            break;
          }

          case 'click_dish': {
            const menuItems = menuCache.get(restaurant?.id) || [];
            if (menuItems.length > 0) {
              const dish = pick(menuItems);
              await this.api.getDishDetail(dish.dish_id, session);
              this.stats.apiCalls++;
              await this._track(session, 'click', `/restaurant/${restaurant?.id}/menu`, 'dish-item', {
                dish_id: dish.dish_id,
              }, restaurant?.id || '');
            }
            break;
          }

          // ─── Cart / Order ───
          case 'add_to_cart': {
            const menuItems = menuCache.get(restaurant?.id) || [];
            const dish = menuItems.length > 0 ? pick(menuItems) : null;
            await this._track(session, 'add_to_cart', `/restaurant/${restaurant?.id}/menu`, 'add-to-cart-btn', {
              dish_id: dish?.dish_id || '', quantity: randInt(1, 3), source: 'menu',
            }, restaurant?.id || '');
            break;
          }

          case 'order': {
            if (!restaurant) {
              await this._track(session, 'page_view', '/order/confirm', 'order-page');
              break;
            }
            // Get menu if not cached
            let menuItems = menuCache.get(restaurant.id);
            if (!menuItems) {
              const menu = await this.api.getRestaurantMenu(restaurant.id, session);
              this.stats.apiCalls++;
              menuItems = [];
              if (menu) {
                if (Array.isArray(menu.categories)) {
                  for (const cat of menu.categories) {
                    if (Array.isArray(cat.dishes)) menuItems.push(...cat.dishes);
                  }
                }
                if (Array.isArray(menu.items)) menuItems.push(...menu.items);
              }
              menuCache.set(restaurant.id, menuItems);
            }
            if (menuItems.length === 0) break;

            // Pick 1-3 dishes
            const count = randInt(1, 3);
            const items = [];
            for (let i = 0; i < count && menuItems.length > 0; i++) {
              const dish = pick(menuItems);
              const sku = Array.isArray(dish.skus) && dish.skus.length > 0 ? pick(dish.skus) : null;
              items.push({
                dish_id: dish.dish_id,
                sku_id: sku?.sku_id || undefined,
                quantity: randInt(1, 2),
              });
            }

            lastOrderItems = items;
            await this._trackPageView(session, `/order/confirm?restaurant_id=${restaurant.id}`, 'order-confirm');
            break;
          }

          case 'form_submit': {
            if (!restaurant || !lastOrderItems) {
              await this._track(session, 'form_submit', '/order/confirm', 'submit-order-btn', {
                order_amount: 0, dish_count: 0, is_first_order: true,
              }, restaurant?.id || '');
              break;
            }
            const result = await this.api.createOrder(session, restaurant.id, lastOrderItems, '');
            this.stats.apiCalls++;
            if (result && result.order_id) {
              lastOrderId = result.order_id;
              this.stats.orders++;
              const amount = result.actual_amount || 0;
              await this._track(session, 'form_submit', '/order/confirm', 'submit-order-btn', {
                order_amount: amount, dish_count: lastOrderItems.length, is_first_order: Math.random() < 0.15,
              }, restaurant.id);
            } else {
              await this._track(session, 'form_submit', '/order/confirm', 'submit-order-btn', {
                order_amount: 0, dish_count: 0, is_first_order: true,
              }, restaurant.id);
            }
            break;
          }

          case 'order_success': {
            await this._trackPageView(session, lastOrderId ? `/order/${lastOrderId}` : '/order', 'order-success', restaurant?.id || '');
            break;
          }

          // ─── Pay / Cancel / Refund ───
          case 'pay': {
            if (lastOrderId) {
              const result = await this.api.payOrder(session, lastOrderId, pick(['wechat', 'alipay']));
              this.stats.apiCalls++;
              if (result) {
                this.stats.payments++;
                await this._track(session, 'pay', `/order/${lastOrderId}`, 'pay-btn', {
                  pay_method: pick(['wechat', 'alipay']),
                  order_amount: 0,
                });
              }
            } else {
              await this._track(session, 'pay', '/order', 'pay-btn', {
                pay_method: pick(['wechat', 'alipay']), order_amount: 0,
              });
            }
            break;
          }

          case 'cancel': {
            if (lastOrderId) {
              const result = await this.api.cancelOrder(session, lastOrderId);
              this.stats.apiCalls++;
              if (result) {
                this.stats.cancellations++;
                lastOrderId = null;
              }
            }
            await this._track(session, 'click', '/order/confirm', 'cancel-order-btn', {});
            break;
          }

          case 'refund': {
            if (lastOrderId) {
              const result = await this.api.refundOrder(session, lastOrderId, pick(['不想要了', '送太慢了', '口味不满意']));
              this.stats.apiCalls++;
              if (result) {
                this.stats.refunds++;
                lastOrderId = null;
              }
            }
            await this._track(session, 'refund', '/order', 'refund-btn', {
              refund_reason: pick(['不想要了', '送太慢了', '口味不满意']),
            });
            break;
          }

          // ─── History ───
          case 'order_history': {
            if (session.token) {
              await this.api.getUserOrders(session, 1, 10);
              this.stats.apiCalls++;
            }
            await this._trackPageView(session, '/profile/orders', 'order-history');
            break;
          }

          case 'reorder': {
            // Try to repeat last order
            if (lastOrderItems && restaurant) {
              const result = await this.api.createOrder(session, restaurant.id, lastOrderItems, '再来一单');
              this.stats.apiCalls++;
              if (result && result.order_id) {
                lastOrderId = result.order_id;
                this.stats.orders++;
              }
            }
            await this._track(session, 'click', '/profile/orders', 'reorder-btn', {});
            break;
          }

          // ─── Back navigation ───
          case 'back':
          case 'back_to_detail':
          case 'back_to_menu': {
            const backUrl = state === 'back_to_detail' ? `/restaurant/${restaurant?.id || ''}`
              : state === 'back_to_menu' ? `/restaurant/${restaurant?.id || ''}/menu`
              : '/';
            await this._track(session, 'click', backUrl, 'back-btn', {});
            break;
          }

          default:
            break;
        }
      } catch (err) {
        this.stats.errors++;
        this.logger.debug(`Journey step ${state} error: ${err.message}`);
      }

      // Transition to next state
      const nextName = weightedPick(Object.keys(currentState.next), k => currentState.next[k]);
      if (!nextName || nextName === 'exit') break;
      currentState = template.states.find(s => s.state === nextName);
    }

    // 0.5% chance: js_error
    if (Math.random() < 0.005) {
      await this.api.trackEvent(session, {
        event_type: 'js_error',
        page_url: '/assets/app.js',
        element_id: '',
        restaurant_id: restaurant?.id || '',
        duration_ms: 0,
        extra_data: JSON.stringify({ type: 'runtime', message: 'TypeError: Cannot read property', filename: '/assets/app.js' }),
      });
    }

    this.stats.journeys++;
  }

  async _trackPageView(session, pageUrl, elementId, restaurantId = '') {
    await this.api.trackEvent(session, {
      event_type: 'page_view',
      page_url: pageUrl,
      element_id: elementId || '',
      restaurant_id: restaurantId,
      duration_ms: randInt(3000, 60000),
      session_id: session.sessionId,
      referrer: session.referrer,
      utm_source: session.utmSource,
    });
    this.stats.apiCalls++;
  }

  async _track(session, eventType, pageUrl, elementId, extraData, restaurantId = '') {
    // 点击必须带点击坐标，否则看板的「热力网格 / 元素排行」永远是空的：
    // Flink 的 HeatmapAggregator 只收 event_type=click 且 extra_data 里同时有
    // click_x / click_y / viewport_width / viewport_height 的事件，缺一个就直接 return。
    // 模拟器原来只发 {source, position} 这类业务字段，于是热力图只有真浏览器点出来的几个点。
    const extra = extraData ? { ...extraData } : {};
    if (eventType === 'click' && extra.click_x === undefined) {
      extra.viewport_width = 1440;
      extra.viewport_height = 900;
      extra.click_x = randInt(0, 1439);
      extra.click_y = randInt(0, 899);
    }
    await this.api.trackEvent(session, {
      event_type: eventType,
      page_url: pageUrl,
      element_id: elementId || '',
      restaurant_id: restaurantId,
      duration_ms: eventType === 'scroll' ? randInt(1000, 15000) : 0,
      extra_data: JSON.stringify(extra),
      session_id: session.sessionId,
      referrer: session.referrer,
      utm_source: session.utmSource,
    });
    this.stats.apiCalls++;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Token-bucket rate limiter
// ─────────────────────────────────────────────────────────────────────────────

class TokenBucket {
  constructor(rate) {
    this.rate = rate;
    this.tokens = rate;
    this.last = Date.now();
  }
  async acquire(n = 1) {
    while (true) {
      this._refill();
      if (this.tokens >= n) { this.tokens -= n; return; }
      await sleep(Math.ceil(1000 / this.rate));
    }
  }
  _refill() {
    const now = Date.now();
    this.tokens = Math.min(this.rate, this.tokens + (now - this.last) / 1000 * this.rate);
    this.last = now;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Realtime Simulator — main orchestrator
// ─────────────────────────────────────────────────────────────────────────────

class RealtimeSimulator {
  constructor(opts) {
    this.apiBase = opts.apiBase || 'http://localhost:8080';
    this.concurrency = opts.concurrency || 10;
    this.qps = opts.qps || 20;
    this.simUsers = opts.simUsers || 100;
    this.anonymousRatio = opts.anonymousRatio ?? 0.99;
    this.adminPort = opts.adminPort || 0;
    // 保底流量下限（凌晨等冷门时段的有效权重地板）
    this.minWeight = Math.max(0, Math.min(1, opts.minWeight != null ? opts.minWeight : MIN_HOURLY_WEIGHT_DEFAULT));
    this.mysqlHost = opts.mysqlHost || 'mysql-svc';
    this.mysqlPort = opts.mysqlPort || 3306;
    this.mysqlUser = opts.mysqlUser || 'root';
    this.mysqlPassword = opts.mysqlPassword || 'dbcourse123';

    this.api = new ApiClient(this.apiBase, console);
    this.bucket = new TokenBucket(this.qps);
    this.sessions = [];
    this.restaurants = [];
    this.engine = null;
    this.running = false;
    this.activeJourneys = 0;
    this.stats = { journeys: 0, errors: 0 };
    this._loopRunning = false;   // 防止 runLoop 重入
    this.stopAt = 0;             // 0 = 不限时压测；>0 = 应停止的时刻（ms）
  }

  /** Load restaurants + register sessions + build engine. Idempotent-ish (re-runs loaders). */
  async prepare() {
    console.log(chalk.bold(`\n  ═════════════════════════════════════════════════`));
    console.log(chalk.bold(`  Realtime User Simulator`));
    console.log(chalk.bold(`  ═════════════════════════════════════════════════\n`));
    console.log(`  API:          ${chalk.cyan(this.apiBase)}`);
    console.log(`  Concurrency:  ${chalk.cyan(this.concurrency)}`);
    console.log(`  Max QPS:      ${chalk.cyan(this.qps)}`);
    console.log(`  Sim users:    ${chalk.cyan(this.simUsers)}`);
    console.log(`  Anon ratio:   ${chalk.cyan(`${(this.anonymousRatio * 100).toFixed(0)}%`)}`);
    console.log(`  Min weight:   ${chalk.cyan(this.minWeight)} ${chalk.gray('(凌晨保底有效权重地板)')}`);
    if (this.adminPort > 0) console.log(`  Admin port:   ${chalk.cyan(this.adminPort)}\n`);

    // 1. Load restaurants from MySQL
    await this._loadRestaurants();
    if (this.restaurants.length === 0) {
      console.error(chalk.red('  No restaurants found in database. Run inject-data.js first.'));
      process.exit(1);
    }
    console.log(chalk.green(`  Loaded ${this.restaurants.length} restaurants from DB`));

    // 2. Register / login simulator users
    await this._initSessions();
    console.log(chalk.green(`  Initialized ${this.sessions.length} user sessions`));
    console.log(`    Authenticated: ${chalk.cyan(this.sessions.filter(s => !s.anonymous).length)}`);
    console.log(`    Anonymous:     ${chalk.cyan(this.sessions.filter(s => s.anonymous).length)}\n`);

    this.engine = new JourneyEngine(this.api, this.restaurants, console);
  }

  /** Legacy CLI entrypoint: prepare + setup shutdown + run loop. */
  async start() {
    if (this.running) return;
    await this.prepare();
    this.running = true;
    this._setupShutdown();
    this._printStatsLoop();
    console.log(chalk.green('  Simulation started. Press Ctrl+C to stop.\n'));
    await this._runLoopGuarded();
  }

  /** Admin /start entrypoint (already prepared). Sets running + stopAt + kicks loop.
   *  durationSec<=0 / undefined → 不限（stopAt=0），跑到 /stop。 */
  async runLoop(durationSec) {
    this.running = true;
    this.stopAt = computeStopAt(durationSec);
    await this._runLoopGuarded();
  }

  /** Idempotent loop driver — re-entry safe via _loopRunning guard. */
  async _runLoopGuarded() {
    if (this._loopRunning) return;
    this._loopRunning = true;
    try {
      const workers = [];
      for (let i = 0; i < this.concurrency; i++) {
        workers.push(this._workerLoop(i));
      }
      await Promise.all(workers);
    } finally {
      this._loopRunning = false;
      if (isExpired(this.stopAt)) this.running = false;   // 时长到期：让 status 正确转非运行
    }
  }

  /** Admin /stop: workerLoop checks this.running and exits. */
  stop() { this.running = false; }

  setQps(q) { this.qps = q; this.bucket = new TokenBucket(q); }

  getStatus() {
    const eng = this.engine?.stats || {};
    return {
      running: this.running,
      activeJourneys: this.activeJourneys,
      qps: this.qps,
      concurrency: this.concurrency,
      journeys: eng.journeys ?? this.stats.journeys,
      apiCalls: eng.apiCalls ?? 0,
      orders: eng.orders ?? 0,
      errors: eng.errors ?? this.stats.errors,
      remainingSec: remainingSec(this.stopAt),
      minWeight: this.minWeight,
      hourWeight: Math.max(HOURLY_WEIGHTS[new Date().getHours()] ?? 0, this.minWeight),
    };
  }

  async _loadRestaurants() {
    console.log(chalk.gray('  Loading restaurants from MySQL...'));
    const pool = mysql.createPool({
      host: this.mysqlHost, port: this.mysqlPort,
      user: this.mysqlUser, password: this.mysqlPassword,
      waitForConnections: true, connectionLimit: 5,
    });
    try {
      const conn = await pool.getConnection();
      await conn.changeUser({ database: 'db_course_dining' });
      const [rows] = await conn.query('SELECT restaurant_id, name, cuisine_type, price_level, city, district, avg_rating FROM t_restaurant');
      conn.release();
      this.restaurants = rows.map(r => ({
        id: r.restaurant_id, name: r.name, cuisine: r.cuisine_type,
        priceLevel: r.price_level, city: r.city, district: r.district,
        rating: r.avg_rating,
      }));
    } catch (err) {
      console.error(chalk.red(`  Failed to load restaurants: ${err.message}`));
      // Fallback: try API
      try {
        let page = 1;
        while (true) {
          const data = await this.api.listRestaurants({ page, size: 500 });
          const list = data?.list || data || [];
          if (!Array.isArray(list) || list.length === 0) break;
          for (const r of list) {
            this.restaurants.push({
              id: r.restaurant_id, name: r.name, cuisine: r.cuisine_type,
              priceLevel: r.price_level, city: r.city, district: r.district,
              rating: r.avg_rating,
            });
          }
          if (page * 500 >= (data?.total || list.length)) break;
          page++;
          if (page > 50) break;
        }
      } catch (e) {
        console.error(chalk.red(`  API fallback also failed: ${e.message}`));
      }
    }
    await pool.end();
  }

  async _initSessions() {
    const authenticatedCount = Math.ceil(this.simUsers * (1 - this.anonymousRatio));
    const anonymousCount = this.simUsers - authenticatedCount;
    let registered = 0;
    let loggedIn = 0;

    // City distribution matching inject-data.js population weights
    const CITIES = [
      { name: '上海', w: 0.12 }, { name: '北京', w: 0.10 }, { name: '深圳', w: 0.09 },
      { name: '广州', w: 0.08 }, { name: '成都', w: 0.07 }, { name: '杭州', w: 0.06 },
      { name: '武汉', w: 0.05 }, { name: '南京', w: 0.05 }, { name: '重庆', w: 0.04 },
      { name: '西安', w: 0.04 }, { name: '其他', w: 0.30 },
    ];
    const EXTRA_CITIES = ['长沙', '苏州', '天津', '郑州', '东莞', '青岛', '沈阳', '合肥', '佛山', '昆明'];
    function pickCity() {
      let r = Math.random();
      for (const c of CITIES) { r -= c.w; if (r <= 0) return c.name === '其他' ? pick(EXTRA_CITIES) : c.name; }
      return pick(EXTRA_CITIES);
    }

    console.log(chalk.gray(`  Initializing ${authenticatedCount} authenticated + ${anonymousCount} anonymous sessions...`));

    // Register authenticated users in small concurrent batches to avoid API overload
    const batchSize = 5;
    const startTime = Date.now();

    for (let i = 0; i < authenticatedCount; i += batchSize) {
      const batch = Math.min(batchSize, authenticatedCount - i);
      const promises = [];

      for (let j = 0; j < batch; j++) {
        const idx = i + j;
        const phone = `${SIM_PHONE_PREFIX}${String(idx + 1).padStart(9, '0')}`;
        const city = pickCity();
        const district = pick(DISTRICTS_SH);
        const deviceType = pick(DEVICE_TYPES);
        const osType = pick(OS_TYPES);
        const deviceId = `d_sim_${(idx + 1).toString(16).padStart(10, '0').toUpperCase()}`;

        promises.push((async () => {
          // Retry logic for registration
          for (let attempt = 0; attempt < 3; attempt++) {
            try {
              const regResult = await this.api.register(phone, SIM_PASSWORD, `用户${idx + 1}`, city, district, deviceId);
              if (regResult && regResult.token) {
                return new UserSession({
                  userId: regResult.user_id, deviceId, token: regResult.token,
                  phone, city, district, deviceType, osType, anonymous: false,
                });
              }
              const loginResult = await this.api.login(phone, SIM_PASSWORD, deviceId);
              if (loginResult && loginResult.token) {
                return new UserSession({
                  userId: loginResult.user_id, deviceId, token: loginResult.token,
                  phone, city, district, deviceType, osType, anonymous: false,
                });
              }
            } catch (e) {
              if (attempt < 2) await sleep(500 * (attempt + 1));
            }
          }
          // Fallback: anonymous session
          return new UserSession({
            userId: `sim_${idx + 1}`, deviceId, token: null,
            phone, city, district, deviceType, osType, anonymous: true,
          });
        })());
      }

      const results = await Promise.allSettled(promises);
      for (const r of results) {
        if (r.status === 'fulfilled' && r.value) {
          this.sessions.push(r.value);
          if (!r.value.anonymous) loggedIn++;
        }
      }
      registered += batch;

      // Progress every 500 or at end
      if (registered % 500 === 0 || registered >= authenticatedCount) {
        const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
        const rate = (registered / ((Date.now() - startTime) / 1000)).toFixed(0);
        process.stdout.write(`\r    Users: ${registered}/${authenticatedCount} (${loggedIn} auth) — ${rate} users/s — ${elapsed}s  `);
      }

      // Small delay between batches to avoid overwhelming the API
      if (i + batchSize < authenticatedCount) {
        await sleep(50);
      }
    }
    console.log('');

    // Anonymous sessions — no API calls needed, just device_ids
    for (let i = 0; i < anonymousCount; i++) {
      const idx = authenticatedCount + i;
      const city = pickCity();
      const district = pick(DISTRICTS_SH);
      const deviceType = pick(DEVICE_TYPES);
      const osType = pick(OS_TYPES);
      const deviceId = `d_anon_${(idx + 1).toString(16).padStart(10, '0').toUpperCase()}`;

      this.sessions.push(new UserSession({
        userId: '', deviceId, token: null,
        phone: '', city, district, deviceType, osType, anonymous: true,
      }));
    }
  }

  async _workerLoop(workerId) {
    while (this.running && !isExpired(this.stopAt)) {
      // Check circadian target — sleep if above target
      const hour = new Date().getHours();
      const weight = Math.max(HOURLY_WEIGHTS[hour], this.minWeight);
      const targetActive = Math.max(1, Math.round(this.concurrency * weight));

      // If too many workers active, this worker sleeps longer
      if (this.activeJourneys >= targetActive + 5) {
        await sleep(randInt(5000, 15000));
        continue;
      }

      // Pick a random session
      const session = pick(this.sessions);
      this.activeJourneys++;

      try {
        await this.bucket.acquire(1);
        await this.engine.runJourney(session);
      } catch (err) {
        this.engine.stats.errors++;
      } finally {
        this.activeJourneys--;
      }

      // Brief pause between journeys (1-5 seconds)
      await sleep(randInt(1000, 5000));
    }
  }

  _printStatsLoop() {
    const interval = setInterval(() => {
      if (!this.running) { clearInterval(interval); return; }
      const s = this.engine?.stats || {};
      const hour = new Date().getHours();
      const weight = Math.max(HOURLY_WEIGHTS[hour], this.minWeight);
      const target = Math.max(1, Math.round(this.concurrency * weight));
      process.stdout.write(
        `\r  ${chalk.cyan(new Date().toLocaleTimeString())} ` +
        `active: ${chalk.yellow(this.activeJourneys)}/${target} ` +
        `journeys: ${chalk.green(s.journeys || 0)} ` +
        `apiCalls: ${chalk.blue(s.apiCalls || 0)} ` +
        `orders: ${chalk.magenta(s.orders || 0)} ` +
        `paid: ${chalk.green(s.payments || 0)} ` +
        `cancel: ${chalk.red(s.cancellations || 0)} ` +
        `refund: ${chalk.red(s.refunds || 0)} ` +
        `errors: ${chalk.red(s.errors || 0)} `
      );
    }, 5000);
  }

  _setupShutdown() {
    let shuttingDown = false;
    const shutdown = async () => {
      if (shuttingDown) return;
      shuttingDown = true;
      console.log(chalk.yellow('\n\n  Shutting down gracefully...'));
      this.running = false;

      // Print final stats
      const s = this.engine?.stats || {};
      console.log(chalk.bold('\n  ═════════════════════════════════════════════════'));
      console.log(chalk.bold('  Simulation Summary'));
      console.log(chalk.bold('  ═════════════════════════════════════════════════'));
      console.log(`  Total journeys:    ${chalk.green(s.journeys || 0)}`);
      console.log(`  Total API calls:   ${chalk.blue(s.apiCalls || 0)}`);
      console.log(`  Orders placed:     ${chalk.magenta(s.orders || 0)}`);
      console.log(`  Payments:          ${chalk.green(s.payments || 0)}`);
      console.log(`  Cancellations:     ${chalk.red(s.cancellations || 0)}`);
      console.log(`  Refunds:           ${chalk.red(s.refunds || 0)}`);
      console.log(`  Errors:            ${chalk.red(s.errors || 0)}`);
      console.log(chalk.bold('  ═════════════════════════════════════════════════\n'));

      process.exit(0);
    };
    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// CLI
// ─────────────────────────────────────────────────────────────────────────────

function main() {
  const program = new Command();
  program
    .name('realtime-generator')
    .description('Continuous real-user behavior simulator for db-course dining platform')
    .option('--api-base <url>', 'Dining API base URL', 'http://localhost:8080')
    .option('--concurrency <n>', 'Max concurrent user sessions', '10')
    .option('--qps <n>', 'Max requests per second', '20')
    .option('--sim-users <n>', 'Number of simulator users to register', '100')
    .option('--anonymous-ratio <r>', 'Ratio of anonymous sessions (0-1)', '0.3')
    .option('--mysql-host <host>', 'MySQL host for restaurant data', 'mysql-svc')
    .option('--mysql-port <port>', 'MySQL port', '3306')
    .option('--mysql-user <user>', 'MySQL user', 'root')
    .option('--mysql-password <pwd>', 'MySQL password', 'dbcourse123')
    .option('--min-weight <f>', '保底流量：每小时有效权重下限（凌晨冷门时段地板，0-1）', '0.15')
    .option('--admin-port <port>', 'Enable admin API server on this port (0=off)', '0')
    // 长驻部署用：有 admin-port 时默认是"prepare 完待命，等 /start"，Pod 一重启
    // 就停摆，必须有人手工打一次 /start。--auto-start 让它 prepare 完立即开跑，
    // 同时仍保留管理口（/config 调速率、/stop 停）。
    .option('--auto-start', 'With --admin-port: start simulating immediately instead of waiting for POST /start', false)
    .parse(process.argv);

  const opts = program.opts();
  const adminPort = parseInt(opts.adminPort);

  const sim = new RealtimeSimulator({
    apiBase: opts.apiBase,
    concurrency: parseInt(opts.concurrency),
    qps: parseInt(opts.qps),
    simUsers: parseInt(opts.simUsers),
    anonymousRatio: parseFloat(opts.anonymousRatio),
    mysqlHost: opts.mysqlHost,
    mysqlPort: parseInt(opts.mysqlPort),
    mysqlUser: opts.mysqlUser,
    mysqlPassword: opts.mysqlPassword,
    minWeight: parseFloat(opts.minWeight),
    adminPort,
  });

  if (adminPort > 0) {
    // 生产/admin 模式：prepare 后待命，admin /start 触发（--auto-start 则立即开跑）
    sim.prepare().then(() => {
      import('./admin-server.js').then(({ startAdminServer }) => {
        startAdminServer(sim, adminPort);
        if (opts.autoStart) {
          console.log(chalk.green('  --auto-start: 模拟立即开始（仍可用 /stop /config 控制）\n'));
          sim.runLoop(0).catch(err => {
            console.error(chalk.red(`\n  Fatal: ${err.message}`));
            process.exit(1);
          });
        }
      });
    }).catch(err => {
      console.error(chalk.red(`\n  Fatal: ${err.message}`));
      process.exit(1);
    });
  } else {
    // 兼容旧 CLI：直接跑
    sim.start().catch(err => {
      console.error(chalk.red(`\n  Fatal: ${err.message}`));
      process.exit(1);
    });
  }
}

main();
