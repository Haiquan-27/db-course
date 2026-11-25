/**
 * @fileoverview Identifier factories.
 *
 * Two families, deliberately different:
 *
 *  - **Entity ids** mirror the course schema (`u_00000000002A`, `r_00000001`,
 *    `dish_00000042`, …) — same shape as `inject-data.js` produces, so a student can
 *    join the dataset against the internal schema without translation.
 *
 *  - **Fact ids** are `prefix_` + 11 base36 chars encoding a 52-bit composite of
 *    (userIndex, dayIndex, sequence, subIndex). This makes every fact id
 *    *derivable from its coordinates*, which is what lets N pods shard the work
 *    without coordinating id spaces — and it guarantees no two shards ever emit
 *    the same id.
 *
 * All composites stay below 2^53 so plain arithmetic is exact; never use bitwise
 * operators on them (JS truncates to 32 bits).
 */

/** Zero-pad a non-negative integer. */
export function padId(num, width = 8) {
  return String(num).padStart(width, '0');
}

/**
 * Zero-pad a base36 integer. 11 chars ≈ 56 bits, enough for every fact composite.
 *
 * @param {number} num - Non-negative integer (< 2^53).
 * @param {number} [width] - Total width.
 * @returns {string} Padded base36 string.
 */
export function pad36(num, width = 11) {
  return Math.floor(num).toString(36).padStart(width, '0');
}

/** User entity id, e.g. `u_00000000002A`. `index` is 0-based. */
export function userId(index) {
  return `u_${(index + 1).toString(16).padStart(12, '0').toUpperCase()}`;
}

/** Device entity id, e.g. `d_00000000002A`. `index` is 0-based. */
export function deviceId(index) {
  return `d_${(index + 1).toString(16).padStart(12, '0').toUpperCase()}`;
}

/** Restaurant entity id, e.g. `r_00000042`. */
export function restaurantId(seq) {
  return `r_${padId(seq)}`;
}

/** Menu category entity id, e.g. `cat_00000042`. */
export function categoryId(seq) {
  return `cat_${padId(seq)}`;
}

/** Menu item entity id, e.g. `dish_00000042`. */
export function itemId(seq) {
  return `dish_${padId(seq)}`;
}

/** Menu SKU entity id, e.g. `sku_00000042`. */
export function skuId(seq) {
  return `sku_${padId(seq)}`;
}

/** Advertiser entity id, e.g. `adv_00000001`. */
export function advertiserId(seq) {
  return `adv_${padId(seq)}`;
}

/** Campaign entity id, e.g. `camp_00000001`. */
export function campaignId(seq) {
  return `camp_${padId(seq)}`;
}

/** Ad creative id, e.g. `ad_adv_00000001_camp_00000002`. */
export function adId(advertiserSeq, campaignSeq) {
  return `ad_adv_${padId(advertiserSeq)}_camp_${padId(campaignSeq)}`;
}

// ─────────────────────────────────────────────────────────────────────────────
// Fact id composites
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Composite for a per-user-per-day sequence: userIndex(24) | dayIdx(10) | seq(14).
 * Capacity: 16.7M users, 1024 days, 16384 facts per user-day.
 */
export function factKey(userIndex, dayIdx, seq) {
  return userIndex * 2 ** 24 + dayIdx * 2 ** 14 + seq;
}

/**
 * Composite for a sub-record of a per-user-per-day sequence:
 * userIndex(24) | dayIdx(10) | seq(12) | sub(6).
 */
export function factSubKey(userIndex, dayIdx, seq, sub) {
  return userIndex * 2 ** 28 + dayIdx * 2 ** 18 + seq * 2 ** 6 + sub;
}

/** `o_xxxxxxxxxxx` — order id. */
export function orderId(userIndex, dayIdx, seq) {
  return `o_${pad36(factKey(userIndex, dayIdx, seq))}`;
}

/** `oi_xxxxxxxxxxx` — order item id. */
export function orderItemId(userIndex, dayIdx, orderSeq, itemSeq) {
  return `oi_${pad36(factSubKey(userIndex, dayIdx, orderSeq, itemSeq))}`;
}

/** `rv_xxxxxxxxxxx` — review id. */
export function reviewId(userIndex, dayIdx, seq) {
  return `rv_${pad36(factKey(userIndex, dayIdx, seq))}`;
}

/** `imp_xxxxxxxxxxx` — ad impression id. */
export function impressionId(userIndex, dayIdx, seq) {
  return `imp_${pad36(factKey(userIndex, dayIdx, seq))}`;
}

/** `clk_xxxxxxxxxxx` — ad click id. */
export function clickId(userIndex, dayIdx, seq) {
  return `clk_${pad36(factSubKey(userIndex, dayIdx, seq, 0))}`;
}

/** `ses_xxxxxxxxxxx` — session id. */
export function sessionId(userIndex, dayIdx, seq) {
  return `ses_${pad36(factSubKey(userIndex, dayIdx, seq, 0))}`;
}
