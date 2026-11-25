/**
 * @fileoverview UserJourneyGenerator — Markov-chain based behavior sequence generator.
 *
 * Moved out of `user-journey-generator.js` (which is now a re-export shim) so that
 * the online simulators and the offline dataset generator share one implementation.
 *
 * Behaviour-preservation contract (enforced by `tests/parity/`):
 *   1. Every random-consuming helper takes a trailing `rng` defaulting to `Math.random`.
 *   2. On the default path the **number and order** of `Math.random()` calls is
 *      unchanged from the pre-refactor implementation.
 *   3. `Date.now()` is replaced by `this._now()`, which returns `Date.now()` unless
 *      deterministic time was requested (offline generation).
 *
 * Design (see spec §10.5):
 *   - 4 journey templates (search, recommend, reorder, browse)
 *   - Per-user profile (cuisine prefs, price sensitivity, meal-time weights)
 *   - Weighted restaurant scoring: cuisineMatch*0.4 + rating*0.3 + distance*0.2 + history*0.1
 *   - Markov chain walks: start at "home", follow transition probabilities, max 15 steps
 *   - Gaussian-distributed event times around each meal peak hour
 *
 * @example
 * import { UserJourneyGenerator } from './journey.js';
 * const generator = new UserJourneyGenerator(seedData);
 * const events = generator.generateDayJourney(user, new Date('2026-06-05'));
 *
 * @example Offline, deterministic
 * const generator = new UserJourneyGenerator(seedData, {
 *   rng: rngFor(42, 'journey', '2026-06-05', 7),
 *   deterministicTime: true,
 * });
 */

import { clamp, gaussianRandom, randInt, weightedRandomPick } from './rng.js';
import { DEFAULT_JOURNEY_TEMPLATES } from './markov.js';
import {
  DEVICE_TYPES,
  STATE_TO_EVENT_TYPE,
  OS_TYPES,
  getElementId,
  getExtraData,
  getPageUrl,
} from './event-schema.js';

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
   * @param {object} [options] - Generator options.
   * @param {function(): number} [options.rng] - Random source; defaults to Math.random.
   * @param {boolean} [options.deterministicTime] - Derive `Date.now()` replacements
   *   from the simulated event time (offline generation). Default false.
   * @param {number} [options.minEventIntervalSeconds] - Lower bound for the 5–120s
   *   step interval. Raised by the offline generator so a journey does not run past
   *   midnight. Default 5 (unchanged from the original).
   * @param {boolean} [options.exposeState] - Attach the Markov state to each event as
   *   `_state`. Offline only: it lets the dataset publish an accurate `page_name`
   *   (two states can share one URL). Default false, so the online event objects are
   *   unchanged.
   */
  constructor(seedData = {}, options = {}) {
    this.templates = seedData.templates || DEFAULT_JOURNEY_TEMPLATES.journeys;
    this.restaurantPool = seedData.restaurants || [];
    this.cities = seedData.cities || [];
    this.mealWeights = seedData.mealWeights || {};
    this.priceSensitivity = seedData.priceSensitivity || {};

    /** Internal cache for meal-time distribution (built from DEFAULT_TEMPLATES if none provided). */
    this._timeDist = seedData.timeDistribution || DEFAULT_JOURNEY_TEMPLATES.event_time_distribution;

    /** Random source. Default keeps the pre-refactor behaviour exactly. */
    this.rng = options.rng || Math.random;

    /** When true, ids are derived from simulated time instead of wall-clock time. */
    this.deterministicTime = options.deterministicTime === true;
    /** Set by walkMarkovChain when deterministicTime is on. null → use Date.now(). */
    this.nowMs = null;

    this.minEventIntervalSeconds = options.minEventIntervalSeconds ?? 5;
    this.exposeState = options.exposeState === true;
  }

  /**
   * Current time in ms — wall clock by default, simulated time when deterministic.
   *
   * @returns {number} Epoch milliseconds.
   */
  _now() {
    return this.nowMs !== null ? this.nowMs : Date.now();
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
      return weightedRandomPick([1, 2, 3, 4, 5], (v) => weights[v], this.rng);
    }
    // weekday: 1-2 meals
    return weightedRandomPick([1, 2], (v) => v === 1 ? 0.45 : 0.55, this.rng);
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
      return weightedRandomPick(mealKeys, (k) => cityMealWeights[k], this.rng);
    }

    // Fall back to global distribution
    const dist = this._timeDist;
    const mealKeys = Object.keys(dist);
    return weightedRandomPick(mealKeys, (k) => dist[k].weight, this.rng);
  }

  // ─── Template selection ──────────────────────────────────────────────────

  /**
   * Pick a journey template weighted by template weight.
   *
   * @param {object} [user] - User profile (may influence template choice).
   * @returns {object} Selected template.
   */
  pickTemplate(user = null) {
    return weightedRandomPick(this.templates, (t) => t.weight, this.rng);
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
    if (!user || !user.city) return this.restaurantPool[randInt(0, this.restaurantPool.length - 1, this.rng)];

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
      return weightedRandomPick(fallback, () => 1, this.rng);
    }

    return weightedRandomPick(candidates, (r) => r._score, this.rng);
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
    let currentMinute = randInt(0, 59, this.rng);
    let stepCount = 0;

    // Offline mode: anchor simulated "now" to the meal start so generated ids
    // (event_id / session_id) are deterministic. No randomness is consumed here.
    if (this.deterministicTime) {
      const anchor = new Date(date);
      anchor.setHours(clamp(currentHour, 0, 23), currentMinute, 0, 0);
      this.nowMs = anchor.getTime();
    }

    // Session tracking: generate initial session_id, reset if gap > 30 min
    let sessionId = this._generateSessionId();
    let lastEventTime = null;

    // Referrer and UTM simulation for this journey
    const referrer = weightedRandomPick(['', '', '', 'https://m.example.com', 'https://mp.weixin.qq.com', 'https://share.example.com'], () => 1, this.rng);
    const utmSource = weightedRandomPick(['', '', 'wechat', 'douyin', 'alipay'], () => 1, this.rng);
    const utmMedium = weightedRandomPick(['', '', 'social', 'cpc', 'qrcode'], () => 1, this.rng);
    const utmCampaign = weightedRandomPick(['', '', 'summer2026', 'newuser', 'hotpot_fest'], () => 1, this.rng);

    while (currentState && stepCount < maxSteps) {
      stepCount++;

      // Determine event time for this step
      const eventTime = this._nextEventTime(date, currentHour, currentMinute, stepCount);
      if (this.deterministicTime) this.nowMs = eventTime.getTime();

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
        (k) => currentState.next[k],
        this.rng
      );

      if (!nextStateName || nextStateName === 'exit') break;

      currentState = template.states.find((s) => s.state === nextStateName);
      if (!currentState) break;

      // Advance time a bit for the next event (5-120 seconds between steps)
      const intervalSeconds = randInt(this.minEventIntervalSeconds, 120, this.rng);
      const intervalMinutes = Math.ceil(intervalSeconds / 60);
      currentMinute += intervalMinutes;
      if (currentMinute >= 60) {
        currentHour += Math.floor(currentMinute / 60);
        currentMinute = currentMinute % 60;
        if (currentHour >= 24) currentHour = 23;
      }
    }

    // 0.5% probability: emit a js_error event
    if (this.rng() < 0.005) {
      const errorTime = new Date(lastEventTime || date);
      errorTime.setSeconds(errorTime.getSeconds() + randInt(1, 10, this.rng));
      if (this.deterministicTime) {
        // Offline: keep the dt partition pure (a 23:59:5x event + 1..10s would
        // otherwise land on the next day). Two comparisons only — no rng consumed,
        // so the default path stays call-for-call identical.
        const endOfDay = new Date(date);
        endOfDay.setHours(23, 59, 59, 999);
        if (errorTime.getTime() > endOfDay.getTime()) errorTime.setTime(endOfDay.getTime());
        this.nowMs = errorTime.getTime();
      }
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
    const userDeviceType = (user && user.deviceType) || weightedRandomPick(DEVICE_TYPES, (d) => d.weight, this.rng).value;
    const userOsType = (user && user.osType) || weightedRandomPick(OS_TYPES, (o) => o.weight, this.rng).value;

    // Duration: 0 for clicks/submits, 10-120s for page views, 3-30s for scrolls
    let durationMs = 0;
    if (eventType === 'page_view') durationMs = randInt(5000, 120000, this.rng);
    else if (eventType === 'scroll') durationMs = randInt(3000, 30000, this.rng);

    // Generate a dish_id for click_dish and add_to_cart events
    let dishId = '';
    if (state === 'click_dish' || state === 'add_to_cart') {
      dishId = `dish_${randInt(1, 500, this.rng)}`;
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
        orderAmount: restaurant ? randInt(30, 300, this.rng) : 0,
        dishCount: randInt(1, 5, this.rng),
        dishId
      };
      extraData = getExtraData(eventCtx, this.rng);
    }

    const event = {
      event_id: 'evt_' + this._now().toString(36) + '_' + this.rng().toString(36).substr(2, 12),
      device_id: (user && user.device_id) || `d_${this.rng().toString(36).substring(2, 14).toUpperCase()}`,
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

    // Offline only: two Markov states can share one URL, so the dataset's
    // `page_name` needs the state itself. Never set on the online path.
    if (this.exposeState) event._state = state;

    // Clean up empty strings (API may accept empty, but keep schema clean)
    return event;
  }

  /**
   * Generate a session ID in the format 'sess_<timestamp>_<random>'.
   *
   * @returns {string} Session identifier.
   */
  _generateSessionId() {
    return 'sess_' + this._now().toString(36) + '_' + this.rng().toString(36).substr(2, 9);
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

    const rawHour = gaussianRandom(dist.peak_hour, dist.stddev, this.rng);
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
      randInt(0, 59, this.rng),
      randInt(0, 999, this.rng)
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

// ─────────────────────────────────────────────────────────────────────────────
// buildUserProfile
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Build a user profile object for use with UserJourneyGenerator.
 * Creates realistic culinary preferences, price levels, and meal-time distributions
 * based on the user's demographic attributes.
 *
 * @param {object} seedData - Seed data for generation.
 * @param {object} rawUser - Raw user data from CSV/YAML.
 * @param {object} [options] - Generation options.
 * @param {string} [options.city] - Override city.
 * @param {function(): number} [options.rng] - Random source (device_id fallback).
 * @returns {object} User profile suitable for generateDayJourney().
 */
export function buildUserProfile(seedData, rawUser, options = {}) {
  const city = rawUser.city || options.city || '上海';
  const rng = options.rng || Math.random;
  const user = {
    user_id: rawUser.user_id || rawUser.id,
    device_id: rawUser.device_id || `d_${rng().toString(36).substring(2, 14).toUpperCase()}`,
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
