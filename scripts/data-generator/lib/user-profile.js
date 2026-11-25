/**
 * @fileoverview User profiles — O(1) derivation of one user's whole row.
 *
 * The offline generator must never materialise 10M users, so every attribute of
 * user `i` is a pure function of `(seed, i)`. Nothing here depends on how many
 * users exist, which is what lets any shard generate any slice.
 *
 * Activity follows the power law from `master-coordinator.js`
 * (`POWER_LAW_TIERS`): 1% of users generate 85 events/day, 4% → 37, 15% → 8,
 * 80% → 1.4 (mean ≈ 4.65). The online coordinator assigns tiers by sorting all
 * users and taking percentiles, which is impossible at 10M scale and would make
 * sharding user-dependent; here the percentile is a hash of the user index — same
 * distribution, O(1), shardable.
 */

import { randInt, rngFor, weightedRandomPick } from './rng.js';
import { deviceId, userId } from './ids.js';

/**
 * Power-law daily event budgets per user tier (spec §10.6).
 * `tier` is the public label published in `users.activity_tier`.
 */
export const POWER_LAW_TIERS = [
  { pct: 0.01, eventsPerDay: 85, tier: 'very_active' },
  { pct: 0.04, eventsPerDay: 37, tier: 'active' },
  { pct: 0.15, eventsPerDay: 8, tier: 'casual' },
  { pct: 0.80, eventsPerDay: 1.4, tier: 'dormant' },
];

/**
 * Average number of events in one Markov journey.
 *
 * Measured, not guessed — `tests/offline/calibration.test.js` walks real user-days
 * through `generateUserDay` and re-measures it, failing if this constant drifts,
 * because a wrong value shows up directly as a broken power-law share (the daily
 * journey count is `eventsPerDay / JOURNEY_YIELD`).
 *
 * Re-measured at **6.92** (6501 events over 939 journeys). An earlier 6.68 came from a
 * harness that called `walkMarkovChain` with the wrong argument shape and no
 * `generator.rng`, so its draws fell through to `Math.random` and it measured a path
 * the generator never takes. At 6.68 users were quietly handed ~3.5% more events than
 * their tier budget asks for.
 *
 * Sanity check: at ≈6.9 events/journey the chain reaches the order form in ≈34% of
 * journeys and pays in ≈20%, so the mean `POWER_LAW_TIERS` budget (4.65
 * events/user/day) yields ≈4 orders/user/month for an average user.
 * `manifest.json` records the realised rates of each run so the published numbers can
 * be read off rather than assumed.
 */
export const JOURNEY_YIELD = 6.92;

/** Hard cap on journeys per user-day; the `very_active` tier needs ≈34. */
export const MAX_JOURNEYS_PER_DAY = 48;

/** Registration channels with weights. */
export const REGISTER_CHANNELS = [
  { value: 'app_store', weight: 0.34 },
  { value: 'wechat_mini', weight: 0.26 },
  { value: 'h5', weight: 0.18 },
  { value: 'web', weight: 0.14 },
  { value: 'friend_invite', weight: 0.08 },
];

/** Cuisines the platform actually carries (must match the dish/restaurant seeds). */
export const PLATFORM_CUISINES = ['火锅', '川菜', '粤菜', '日料', '西餐', '快餐', '烧烤', '湘菜', '西北菜', '本帮菜', '浙菜', '韩餐', '东南亚'];

/** OS pool per device type — keeps `device_type` and `os_type` consistent. */
const OS_BY_DEVICE = {
  mobile: [{ value: 'android', weight: 0.64 }, { value: 'ios', weight: 0.36 }],
  desktop: [{ value: 'windows', weight: 0.78 }, { value: 'mac', weight: 0.22 }],
  tablet: [{ value: 'android', weight: 0.52 }, { value: 'ios', weight: 0.48 }],
};

const DEVICE_POOL = [
  { value: 'mobile', weight: 0.72 },
  { value: 'desktop', weight: 0.19 },
  { value: 'tablet', weight: 0.09 },
];

/**
 * Activity tier for a user index — uniform rank, O(1).
 *
 * @param {number} seed - Dataset seed.
 * @param {number} index - 0-based user index.
 * @returns {{percentile: number, eventsPerDay: number, tier: string}} Activity info.
 */
export function activityOf(seed, index) {
  const percentile = rngFor(seed, 'rank', index)();
  let cumulative = 0;
  for (const t of POWER_LAW_TIERS) {
    cumulative += t.pct;
    if (percentile <= cumulative) return { percentile, eventsPerDay: t.eventsPerDay, tier: t.tier };
  }
  const last = POWER_LAW_TIERS[POWER_LAW_TIERS.length - 1];
  return { percentile, eventsPerDay: last.eventsPerDay, tier: last.tier };
}

/**
 * How many journeys to run for a user on a given day.
 *
 * Stochastic rounding of `eventsPerDay / JOURNEY_YIELD` gives the intended mean
 * without forcing every user to be active every day: a `dormant` user (1.4
 * events/day) browses once every ~4-5 days, which is what a real app looks like.
 *
 * @param {function(): number} rng - Per-user-per-day random source.
 * @param {number} eventsPerDay - Daily event budget.
 * @param {number} [maxJourneys] - Hard cap.
 * @returns {number} Journey count for the day.
 */
export function journeyCountFor(rng, eventsPerDay, maxJourneys = MAX_JOURNEYS_PER_DAY) {
  const expected = Math.min(maxJourneys, eventsPerDay / JOURNEY_YIELD);
  const n = Math.floor(expected);
  return (rng() < expected - n ? n + 1 : n);
}

/**
 * Build a complete user profile.
 *
 * The returned object carries both the published `users.csv` fields and the extra
 * fields the journey generator needs (`priceLevel`, `cuisinePrefs`, `deviceType`,
 * `osType`, `restaurantHistory`, `device_id`).
 *
 * @param {object} params - Parameters.
 * @param {number} params.seed - Dataset seed.
 * @param {number} params.index - 0-based user index.
 * @param {object} params.seedData - Result of `loadAllSeedData()`.
 * @param {number} params.datasetStartMs - Epoch ms of the first dataset day (UTC midnight).
 * @param {number} params.totalDays - Dataset length in days.
 * @param {number} params.restaurantCount - Size of the restaurant pool.
 * @param {Array<{city: string, weight: number}>} [params.cityWeights] - Cities that
 *   actually have restaurants, weighted. Defaults to every city in `cities.csv`;
 *   the generator passes the covered subset so that no user lands in a city with an
 *   empty restaurant pool (journeys there would produce no events at all).
 * @param {number} [params.totalCityWeight] - Sum of `cityWeights`.
 * @returns {object} User profile.
 */
export function deriveUser({ seed, index, seedData, datasetStartMs, totalDays, restaurantCount, cityWeights, totalCityWeight }) {
  const rng = rngFor(seed, 'user', index);
  const { geo, surnames, givenNames, phonePrefixes, priceSensitivity, cityCuisineAffinity } = seedData;

  // ── City (population-weighted), district, home coordinates ──
  const weights = cityWeights && cityWeights.length > 0 ? cityWeights : geo.cityWeights;
  const weightTotal = totalCityWeight || (weights === geo.cityWeights ? geo.totalWeight : weights.reduce((s, c) => s + c.weight, 0));
  let r = rng() * weightTotal;
  let city = weights[weights.length - 1].city;
  for (const cw of weights) { r -= cw.weight; if (r <= 0) { city = cw.city; break; } }
  const cityInfo = geo.cityByCity.get(city) || { province: '', latitude: 0, longitude: 0, tier: '三线' };
  const districts = geo.districtsByCity.get(city) || ['商圈'];
  const district = districts[Math.floor(rng() * districts.length)];
  const homeLat = cityInfo.latitude ? Math.round((cityInfo.latitude + (rng() - 0.5) * 0.12) * 10000) / 10000 : '';
  const homeLng = cityInfo.longitude ? Math.round((cityInfo.longitude + (rng() - 0.5) * 0.12) * 10000) / 10000 : '';

  // ── Identity ──
  const isAnonymous = rng() < 0.15;
  const gender = rng() < 0.48 ? 'male' : 'female';
  const surname = weightedRandomPick(surnames, (s) => s.weight, rng).name;
  const givenPool = gender === 'male' ? givenNames.male : givenNames.female;
  const nickname = `${surname}${givenPool[Math.floor(rng() * givenPool.length)]}`;
  const prefixRow = phonePrefixes.length > 0 ? phonePrefixes[Math.floor(rng() * phonePrefixes.length)] : null;
  const phone = isAnonymous ? '' : `${prefixRow ? prefixRow.prefix : '138'}${String(Math.floor(rng() * 100000000)).padStart(8, '0')}`;
  const birthYearMissing = rng() < 0.08;
  const birthYear = birthYearMissing ? '' : randInt(1960, 2005, rng);

  // ── Registration ──
  const lookbackMs = 365 * 86400000;
  const spreadMs = Math.round(totalDays * 0.8 * 86400000);
  const registerMs = datasetStartMs - Math.floor(rng() * lookbackMs)
    + (rng() < 0.3 ? Math.floor(rng() * spreadMs) : 0);
  const registerChannel = weightedRandomPick(REGISTER_CHANNELS, (c) => c.weight, rng).value;

  // ── Device ──
  const deviceType = weightedRandomPick(DEVICE_POOL, (d) => d.weight, rng).value;
  const osType = weightedRandomPick(OS_BY_DEVICE[deviceType], (o) => o.weight, rng).value;

  // ── Spend level, weighted by the city's tier (price_sensitivity.csv) ──
  const tierWeights = priceSensitivity.get(cityInfo.tier) || [0.2, 0.25, 0.3, 0.18, 0.07];
  let priceLevel = 3;
  let acc = 0;
  const pv = rng();
  for (let i = 0; i < tierWeights.length; i++) {
    acc += tierWeights[i];
    if (pv <= acc) { priceLevel = i + 1; break; }
    priceLevel = 5;
  }

  // ── Cuisine preferences (city affinity, restricted to what the platform has) ──
  const affinity = cityCuisineAffinity.get(city) || [];
  const preference = {};
  let prefTotal = 0;
  for (const a of affinity) {
    if (!PLATFORM_CUISINES.includes(a.cuisine)) continue;
    // Per-user noise so two users in the same city are not identical.
    const w = a.weight * (0.5 + rng());
    preference[a.cuisine] = w;
    prefTotal += w;
  }
  if (prefTotal === 0) {
    preference['火锅'] = 0.25; preference['川菜'] = 0.2; preference['粤菜'] = 0.15;
    preference['日料'] = 0.1; preference['西餐'] = 0.1; preference['快餐'] = 0.1; preference['烧烤'] = 0.1;
    prefTotal = 1;
  }
  for (const k of Object.keys(preference)) preference[k] = Math.round((preference[k] / prefTotal) * 10000) / 10000;
  const cuisinePrefTop = Object.entries(preference).sort((a, b) => b[1] - a[1])[0][0];

  // ── Order history: ~30% of users have eaten somewhere before ──
  const restaurantHistory = {};
  if (rng() < 0.3 && restaurantCount > 0) {
    const n = randInt(1, 3, rng);
    for (let i = 0; i < n; i++) {
      restaurantHistory[`r_${String(1 + Math.floor(rng() * restaurantCount)).padStart(8, '0')}`] = randInt(1, 4, rng);
    }
  }

  const activity = activityOf(seed, index);

  const row = {
    user_id: userId(index),
    device_id: deviceId(index),
    index,
    phone,
    nickname,
    gender,
    birth_year: birthYear,
    city,
    province: cityInfo.province,
    district,
    latitude: homeLat,
    longitude: homeLng,
    register_time: new Date(registerMs),
    registerMs,
    register_channel: registerChannel,
    device_type: deviceType,
    os_type: osType,
    price_level: priceLevel,
    cuisine_pref_top: cuisinePrefTop,
    activity_tier: activity.tier,
    is_anonymous: isAnonymous,
    last_active_time: null,

    // ── Journey-generator view of the same user ──
    user_index: index,
    priceLevel,
    cuisinePrefs: preference,
    deviceType,
    osType,
    restaurantHistory,
    tasteTags: [],
    eventsPerDay: activity.eventsPerDay,
  };

  return row;
}

/**
 * Project a derived user onto the published `users.csv` columns.
 *
 * @param {object} user - Result of `deriveUser`.
 * @returns {object} CSV row.
 */
export function userRow(user) {
  return {
    user_id: user.user_id,
    phone: user.phone,
    nickname: user.nickname,
    gender: user.gender,
    birth_year: user.birth_year,
    city: user.city,
    province: user.province,
    district: user.district,
    latitude: user.latitude,
    longitude: user.longitude,
    register_time: user.register_time,
    register_channel: user.register_channel,
    device_type: user.device_type,
    os_type: user.os_type,
    price_level: user.price_level,
    cuisine_pref_top: user.cuisine_pref_top,
    activity_tier: user.activity_tier,
    is_anonymous: user.is_anonymous,
    last_active_time: user.last_active_time,
  };
}

/**
 * Build the user profile object the journey generator consumes.
 *
 * @param {object} user - Result of `deriveUser`.
 * @returns {object} Profile for `UserJourneyGenerator`.
 */
export function journeyProfile(user) {
  return {
    user_id: user.user_id,
    device_id: user.device_id,
    nickname: user.nickname,
    city: user.city,
    district: user.district,
    priceLevel: user.priceLevel,
    cuisinePrefs: user.cuisinePrefs,
    tasteTags: user.tasteTags,
    restaurantHistory: user.restaurantHistory,
    deviceType: user.deviceType,
    osType: user.osType,
  };
}
