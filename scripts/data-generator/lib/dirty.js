/**
 * @fileoverview Deliberate imperfections.
 *
 * Real released datasets are messy: missing fields, duplicated rows, inconsistent
 * city spellings, negative refund amounts. A perfectly clean file is itself a tell,
 * and it teaches students nothing about data cleaning. Every rule below is
 * switchable: `--dirty none` produces the tidy variant.
 *
 * All rates are also listed in `DATA_DICTIONARY.md` under "Known data quality
 * issues", so consumers are not surprised.
 */

/**
 * Rules for one dirty profile.
 *
 * @typedef {object} DirtyPolicy
 * @property {number} duplicateEvent - Share of events re-reported (same event_id twice).
 * @property {number} cityAlias - Share of rows whose city is written as an alias.
 * @property {number} birthYearMissing - Share of users with no birth year.
 * @property {number} ratingMissing - Share of restaurants with no average rating.
 * @property {number} reviewReplyMissing - Share of reviews without a merchant reply.
 * @property {number} utmMissing - Share of journeys with all UTM fields blank.
 * @property {number} remarkMissing - Share of orders without a remark.
 * @property {boolean} refundNegativeAmount - Write refunds as a negative actual_amount.
 */

/** @type {Record<string, DirtyPolicy>} */
export const DIRTY_PROFILES = {
  realistic: {
    duplicateEvent: 0.003,
    cityAlias: 0.02,
    birthYearMissing: 0.08,
    ratingMissing: 0.03,
    reviewReplyMissing: 0.60,
    utmMissing: 0.60,
    remarkMissing: 0.80,
    refundNegativeAmount: true,
  },
  none: {
    duplicateEvent: 0,
    cityAlias: 0,
    birthYearMissing: 0,
    ratingMissing: 0,
    reviewReplyMissing: 0,
    utmMissing: 0,
    remarkMissing: 0,
    refundNegativeAmount: false,
  },
};

/**
 * Resolve a profile name to its policy.
 *
 * @param {string} name - `realistic` | `none`.
 * @returns {DirtyPolicy} Policy object.
 */
export function dirtyPolicy(name) {
  const p = DIRTY_PROFILES[name];
  if (!p) throw new Error(`unknown dirty profile: ${name} (expected: ${Object.keys(DIRTY_PROFILES).join(' | ')})`);
  return p;
}

/** Explicit alias table — the kind of drift a real export accumulates. */
const CITY_ALIASES = {
  '北京': '北京市',
  '上海': 'Shanghai',
  '广州': '广州市',
  '深圳': 'SHENZHEN',
  '成都': '成都市',
  '杭州': '杭州市 ',
  '重庆': '重庆',
};

/**
 * Return a spelled-differently version of a city name.
 *
 * @param {string} city - Canonical city.
 * @returns {string} Aliased city.
 */
export function cityAlias(city) {
  return CITY_ALIASES[city] || `${city}市`;
}

/**
 * Apply the city-alias rule.
 *
 * @param {string} city - Canonical city.
 * @param {function(): number} rng - Random source.
 * @param {DirtyPolicy} policy - Active policy.
 * @returns {string} Possibly aliased city.
 */
export function maybeAliasCity(city, rng, policy) {
  if (policy.cityAlias <= 0) return city;
  return rng() < policy.cityAlias ? cityAlias(city) : city;
}

/**
 * Drop a value with the given probability.
 *
 * @param {*} value - Value.
 * @param {number} rate - Missing rate.
 * @param {function(): number} rng - Random source.
 * @returns {*} The value, or '' when dropped.
 */
export function maybeMissing(value, rate, rng) {
  if (rate <= 0) return value;
  return rng() < rate ? '' : value;
}

/**
 * Human-readable list of the active rules, for the manifest and docs.
 *
 * @param {DirtyPolicy} policy - Active policy.
 * @param {string} profileName - Profile name.
 * @returns {object} Description.
 */
export function describeDirtyProfile(policy, profileName) {
  return {
    profile: profileName,
    duplicate_event_rate: policy.duplicateEvent,
    city_alias_rate: policy.cityAlias,
    birth_year_missing_rate: policy.birthYearMissing,
    restaurant_rating_missing_rate: policy.ratingMissing,
    review_reply_missing_rate: policy.reviewReplyMissing,
    utm_missing_rate: policy.utmMissing,
    order_remark_missing_rate: policy.remarkMissing,
    refund_negative_amount: policy.refundNegativeAmount,
  };
}
