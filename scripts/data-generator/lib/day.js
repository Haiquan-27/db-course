/**
 * @fileoverview One user-day: journeys → events → orders → reviews → ad rows.
 *
 * This mirrors `UserJourneyGenerator.generateDayJourney`'s meal loop but keeps the
 * **journey boundary**, which the flat event list loses. That boundary is what
 * makes the fact tables coherent: an order belongs to exactly one journey (same
 * restaurant, same session), reviews hang off that order, and ad clicks reference
 * an impression from the same session.
 *
 * Rows are pushed straight into caller-provided sinks, so nothing accumulates
 * beyond the current day.
 */

import { UserJourneyGenerator } from './journey.js';
import { OFFLINE_JOURNEY_TEMPLATES } from './markov.js';
import { rngFor } from './rng.js';
import { journeyCountFor } from './user-profile.js';
import { STATE_TO_PAGE_NAME, pageNameFor } from './event-schema.js';
import { buildMenuForRestaurant } from './catalog.js';
import { sessionId as sessionIdFor } from './ids.js';
import { buildOrder } from './orders.js';
import { buildReview } from './reviews.js';
import { buildAdRows, campaignsOnDay } from './ads.js';
import { maybeAliasCity } from './dirty.js';
import { dtString, stableJson } from './stream-csv.js';

/** Cap on the menu cache (restaurants whose menus are kept in memory). */
export const MENU_CACHE_MAX = 4000;

/** Share of journeys that are anonymous (no user_id on the events). */
export const ANONYMOUS_SESSION_RATE = 0.15;

/** Client versions, weighted towards the current one. */
const APP_VERSIONS = [
  { value: '5.4.2', weight: 0.42 },
  { value: '5.4.1', weight: 0.21 },
  { value: '5.3.9', weight: 0.18 },
  { value: '5.3.7', weight: 0.11 },
  { value: '5.2.4', weight: 0.08 },
];

/**
 * Build the shared, reusable state for a generation run.
 *
 * @param {object} params - Parameters.
 * @param {number} params.seed - Dataset seed.
 * @param {object} params.seedData - Result of `loadAllSeedData()`.
 * @param {object[]} params.restaurants - Full restaurant pool.
 * @param {object[]} params.campaigns - All campaigns.
 * @param {object} params.policy - Dirty policy.
 * @param {number} params.totalDays - Dataset length in days.
 * @returns {object} Context for `generateUserDay`.
 */
export function createDayContext({ seed, seedData, restaurants, campaigns, policy, totalDays }) {
  const cityPools = new Map();
  const menuCache = new Map();
  const campaignDayCache = new Map();

  // The online simulator keeps the raw V1 templates (parity), but those reference nine
  // states they never define, so journeys truncate silently and no `click_banner` /
  // `cancel` event is ever emitted — the ad funnel would have zero clicks. The offline
  // set defines the complete graph; see `lib/markov.js`.
  const generator = new UserJourneyGenerator(
    {
      templates: OFFLINE_JOURNEY_TEMPLATES.journeys,
      timeDistribution: OFFLINE_JOURNEY_TEMPLATES.event_time_distribution,
      restaurants: [],
      cities: [],
      mealWeights: seedData.mealWeights,
      priceSensitivity: seedData.priceSensitivity,
    },
    { deterministicTime: true, exposeState: true }
  );

  return {
    seed,
    seedData,
    restaurants,
    campaigns,
    policy,
    totalDays,
    generator,
    menuCache,

    /**
     * Restaurants of one city, in pool order.
     *
     * `pickRestaurant` filters the pool it is given by city anyway; handing it a
     * pre-filtered slice keeps the candidate order identical while turning an
     * O(all restaurants) scan per journey into an O(city) one.
     *
     * @param {string} city - City name.
     * @returns {object[]} Restaurant slice.
     */
    cityPool(city) {
      let pool = cityPools.get(city);
      if (!pool) {
        pool = restaurants.filter((r) => r.city === city);
        cityPools.set(city, pool);
      }
      return pool;
    },

    /**
     * A restaurant's menu, memoised with a bounded cache.
     *
     * @param {object} rest - Restaurant.
     * @returns {object[]} Menu items.
     */
    menuFor(rest) {
      let menu = menuCache.get(rest.restaurant_id);
      if (menu) return menu;
      menu = buildMenuForRestaurant(rest, seedData.dishesByCuisine, seed);
      if (menuCache.size >= MENU_CACHE_MAX) {
        menuCache.delete(menuCache.keys().next().value);
      }
      menuCache.set(rest.restaurant_id, menu);
      return menu;
    },

    /**
     * Campaigns live on a day (memoised — only `totalDays` distinct answers).
     *
     * @param {number} dayIdx - Day index.
     * @returns {object[]} Active campaigns.
     */
    campaignsOn(dayIdx) {
      let list = campaignDayCache.get(dayIdx);
      if (!list) {
        list = campaignsOnDay(campaigns, dayIdx);
        campaignDayCache.set(dayIdx, list);
      }
      return list;
    },
  };
}

/**
 * Generate everything one user did on one day, pushing rows into `sink`.
 *
 * @param {object} ctx - Result of `createDayContext`.
 * @param {object} params - Parameters.
 * @param {object} params.user - Result of `deriveUser`.
 * @param {object} params.profile - Result of `journeyProfile`.
 * @param {Date} params.date - UTC midnight of the day.
 * @param {string} params.dt - Day string `YYYY-MM-DD`.
 * @param {number} params.dayIdx - Day index within the dataset.
 * @param {boolean} params.isRecentDay - Within the in-flight order window.
 * @param {object} params.sink - Row sinks: `event`, `order`, `orderItem`, `review`, `impression`, `click`.
 * @returns {{events: number, orders: number, reviews: number, impressions: number, clicks: number, lastEventMs: number}} Counters.
 */
export function generateUserDay(ctx, params) {
  const { user, profile, date, dt, dayIdx, isRecentDay, sink } = params;
  const { seed, policy, generator } = ctx;
  const index = user.user_index;

  const rng = rngFor(seed, 'journey', dt, index);
  const appVersion = pickVersion(rng);
  const dayEndMs = date.getTime() + 86400000 - 1;

  const counters = { events: 0, orders: 0, orderItems: 0, reviews: 0, impressions: 0, clicks: 0, anonymousEvents: 0, lastEventMs: 0 };
  const journeys = journeyCountFor(rng, user.eventsPerDay);

  let orderSeq = 0;
  let reviewSeq = 0;
  let adSeq = 0;

  for (let j = 0; j < journeys; j++) {
    const cityPool = ctx.cityPool(profile.city);
    if (cityPool.length === 0) continue;
    generator.restaurantPool = cityPool;
    generator.rng = rng;

    const mealType = generator.pickMealType(profile);
    const template = generator.pickTemplate(profile);
    const restaurant = generator.pickRestaurant(profile, mealType);
    if (!restaurant) continue;
    const mealHour = generator.getMealHour(mealType);

    const events = generator.walkMarkovChain(template, profile, restaurant, date, mealType, mealHour);
    if (!events || events.length === 0) continue;

    // Per-journey ephemeral state — a separate stream so that adding/removing an
    // order does not shift any other user's events.
    const jrng = rngFor(seed, 'jctx', dt, index, j);
    const anonymous = jrng() < ANONYMOUS_SESSION_RATE;
    const sess = sessionIdFor(index, dayIdx, j);
    const userId = anonymous ? '' : user.user_id;
    const city = maybeAliasCity(user.city, jrng, policy);

    // Order first: its amounts are patched back into the events.
    const orderRng = rngFor(seed, 'order', dt, index, j);
    const menu = ctx.menuFor(restaurant);
    orderSeq++;
    const bundle = buildOrder({
      events,
      restaurant,
      menu,
      rng: orderRng,
      orderSeq,
      userIndex: index,
      dayIdx,
      userId,
      deviceId: user.device_id,
      city,
      district: user.district,
      isRecentDay,
      policy,
    });

    if (bundle) {
      patchOrderEvents(events, bundle);
    } else {
      orderSeq--;
    }

    // Emit the events.
    const utmMissing = jrng() < policy.utmMissing;
    let lastPage = STATE_TO_PAGE_NAME.home;
    for (const e of events) {
      const eventMs = Date.parse(`${e.event_time}Z`);
      if (eventMs > counters.lastEventMs) counters.lastEventMs = eventMs;

      // `scroll`, the three `back`s and `js_error` carry no screen of their own: a
      // scroll or a back press happens on whatever page the session was already on, so
      // they inherit it rather than publishing `page_name = unknown`.
      let pageName = pageNameFor(e);
      if (!pageName || pageName === 'unknown') pageName = lastPage;
      lastPage = pageName;

      sink.event(eventRow(e, {
        index,
        dt,
        sessionId: sess,
        userId,
        deviceId: user.device_id,
        city,
        province: user.province,
        district: user.district,
        deviceType: user.device_type,
        osType: user.os_type,
        appVersion,
        utmMissing,
        pageName,
        // A home or search page view is not *about* a restaurant, so it must not name
        // one — otherwise `events.restaurant_id` is populated on 100% of rows and any
        // per-restaurant funnel over the event log is meaningless.
        restaurantId: RESTAURANT_PAGES.has(pageName) ? (e.restaurant_id || '') : '',
      }));
      counters.events++;
      if (anonymous) counters.anonymousEvents++;
    }

    if (bundle) {
      sink.order(bundle.order);
      for (const line of bundle.items) { sink.orderItem(line); counters.orderItems++; }
      counters.orders++;

      const reviewRng = rngFor(seed, 'review', dt, index, j);
      reviewSeq++;
      const review = buildReview({
        order: bundle.order,
        items: bundle.items,
        restaurant,
        rng: reviewRng,
        userIndex: index,
        dayIdx,
        reviewSeq,
        userId: user.user_id,
        anonymous,
        dayEndMs,
        policy,
      });
      if (review) {
        sink.review(review);
        counters.reviews++;
      } else {
        reviewSeq--;
      }
    }

    const adRng = rngFor(seed, 'ad', dt, index, j);
    const adRows = buildAdRows({
      events,
      activeCampaigns: ctx.campaignsOn(dayIdx),
      rng: adRng,
      userIndex: index,
      dayIdx,
      seqStart: adSeq,
      userId,
      deviceId: user.device_id,
      sessionId: sess,
      city,
      district: user.district,
      deviceType: user.device_type,
    });
    adSeq = adRows.nextSeq;
    for (const row of adRows.impressions) { sink.impression(row); counters.impressions++; }
    for (const row of adRows.clicks) { sink.click(row); counters.clicks++; }
  }

  return counters;
}

/**
 * Write the order's real amounts back into the events that produced it, so the
 * `properties` of `form_submit` / `pay` agree with `orders.total_amount`.
 *
 * @param {object[]} events - Journey events (mutated).
 * @param {{order: object, patch: object}} bundle - Order bundle.
 */
function patchOrderEvents(events, bundle) {
  const { order, patch } = bundle;
  let submitPatched = false;
  for (const e of events) {
    if (e.event_type !== 'form_submit' && e.event_type !== 'pay') continue;
    let props;
    try { props = JSON.parse(e.extra_data || '{}'); } catch { props = {}; }
    if (e.event_type === 'pay') {
      props.order_amount = order.actual_amount;
    } else if (!submitPatched) {
      props.order_amount = order.total_amount;
      props.dish_count = patch.lineCount;
      submitPatched = true;
    }
    e.extra_data = stableJson(props);
  }
}

/**
 * Map a TrackEvent onto the published `events` columns.
 *
 * @param {object} e - Track event.
 * @param {object} meta - Row metadata.
 * @returns {object} CSV row.
 */
/** Pages that genuinely concern one restaurant (everything else must not name one). */
const RESTAURANT_PAGES = new Set(['restaurant_detail', 'menu', 'order_confirm', 'order_success']);

function eventRow(e, meta) {
  const eventMs = Date.parse(`${e.event_time}Z`);
  const eventDate = new Date(eventMs);
  let props = {};
  try { props = JSON.parse(e.extra_data || '{}'); } catch { props = {}; }

  return {
    event_id: e.event_id,
    event_name: e.event_type,
    event_date: dtString(eventDate),
    event_time: eventDate,
    user_id: meta.userId,
    device_id: e.device_id || meta.deviceId,
    session_id: meta.sessionId,
    page_name: meta.pageName,
    page_url: e.page_url || '',
    element_id: e.element_id || '',
    restaurant_id: meta.restaurantId,
    item_id: props.dish_id || '',
    duration_ms: e.duration_ms || 0,
    referrer: e.referrer || '',
    utm_source: meta.utmMissing ? '' : (e.utm_source || ''),
    utm_medium: meta.utmMissing ? '' : (e.utm_medium || ''),
    utm_campaign: meta.utmMissing ? '' : (e.utm_campaign || ''),
    city: meta.city,
    province: meta.province,
    district: meta.district,
    device_type: meta.deviceType,
    os_type: meta.osType,
    app_version: meta.appVersion,
    properties: stableJson(props),
  };
}

function pickVersion(rng) {
  const total = APP_VERSIONS.reduce((s, v) => s + v.weight, 0);
  let r = rng() * total;
  for (const v of APP_VERSIONS) { r -= v.weight; if (r <= 0) return v.value; }
  return APP_VERSIONS[0].value;
}
