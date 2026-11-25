/**
 * @fileoverview Reviews — written after completed orders, with sentiment that
 * follows the rating (and the rating that follows the restaurant's reputation).
 */

import { randInt } from './rng.js';
import { reviewId } from './ids.js';
import { REPLY_TEMPLATES, REVIEW_TAGS, REVIEW_TEMPLATES, fillTemplate, pickTemplate } from './review-text.js';

/** Share of completed orders that get a review. */
export const REVIEW_RATE = 0.35;

/** Share of reviews that attach images. */
export const IMAGE_RATE = 0.35;

const HOUR_MS = 3600000;

/**
 * Rating distribution (1★ … 5★) for an average restaurant.
 *
 * Real food-platform ratings are heavily skewed towards 5 with a thin harsh tail —
 * not a bell curve around the mean. A Gaussian around the restaurant's own rating
 * produced almost no 1★ or 2★ rows at all, which makes the dataset useless for
 * anything about dissatisfaction.
 */
export const RATING_BASE = [0.06, 0.06, 0.11, 0.28, 0.49];

/**
 * The tilt's zero point: the mean of `RATING_BASE`, which is also the restaurant
 * pool's own mean `avg_rating` (≈4.10). `tests/offline/calibration.test.js` compares
 * the realised review mean against the restaurants' mean and fails if they diverge —
 * a review population centred half a star below the ratings the restaurants display is
 * the kind of internal inconsistency a dataset consumer notices immediately.
 */
const PLATFORM_AVG_RATING = 4.08;

/**
 * Draw a star rating that respects the restaurant's own reputation.
 *
 * Exponential tilting keeps the base shape while shifting mass up or down: a
 * 4.7-rated restaurant still gets the occasional 1★, a 3.5-rated one gets plenty.
 *
 * @param {number} baseRating - The restaurant's `avg_rating`.
 * @param {function(): number} rng - Random source.
 * @returns {number} Integer rating 1-5.
 */
export function pickRating(baseRating, rng) {
  const tilt = (baseRating - PLATFORM_AVG_RATING) * 1.2;
  const weights = RATING_BASE.map((w, i) => w * Math.exp(tilt * (i - 3)));
  const total = weights.reduce((s, w) => s + w, 0);
  let r = rng() * total;
  for (let i = weights.length - 1; i >= 0; i--) {
    r -= weights[i];
    if (r <= 0) return i + 1;
  }
  return RATING_BASE.length;
}

/**
 * Build a review for a completed order.
 *
 * @param {object} params - Parameters.
 * @param {object} params.order - Order row.
 * @param {object[]} params.items - Order lines (used for the dish name in the text).
 * @param {object} params.restaurant - Restaurant.
 * @param {function(): number} params.rng - Random source.
 * @param {number} params.userIndex - User index.
 * @param {number} params.dayIdx - Day index.
 * @param {number} params.reviewSeq - 1-based review index within the user-day.
 * @param {string} params.userId - Published user id ('' when the session was anonymous).
 * @param {boolean} params.anonymous - Whether this review is posted anonymously.
 * @param {number} params.dayEndMs - End of the day (UTC), for clamping.
 * @param {DirtyPolicy} params.policy - Active dirty policy.
 * @returns {object|null} Review row, or null when this order was not reviewed.
 */
export function buildReview(params) {
  const { order, items, restaurant, rng, userIndex, dayIdx, reviewSeq, userId, anonymous, dayEndMs, policy } = params;
  if (order.status !== 'completed') return null;
  if (rng() >= REVIEW_RATE) return null;

  const baseRating = typeof restaurant.avg_rating === 'number' ? restaurant.avg_rating : 4.2;
  const rating = pickRating(baseRating, rng);

  const completeMs = order.complete_time instanceof Date ? order.complete_time.getTime() : Date.parse(order.create_time);
  const reviewMs = Math.min(dayEndMs, completeMs + randInt(5 * 60 * 1000, 3 * HOUR_MS, rng));

  const bucket = rating >= 4 ? 'high' : rating === 3 ? 'mid' : 'low';
  const dish = items.length > 0 ? items[0].item_name : '菜品';
  const text = fillTemplate(pickTemplate(REVIEW_TEMPLATES[rating] || REVIEW_TEMPLATES[3], rng), {
    dish,
    restaurant: restaurant.restaurant_name,
    tag: (restaurant.meal_tags || '').split(',')[0] === 'breakfast' ? '清淡' : '重口',
  });

  const hasReply = rng() >= policy.reviewReplyMissing;
  const replyMs = hasReply ? Math.min(dayEndMs, reviewMs + randInt(5 * 60 * 1000, 4 * HOUR_MS, rng)) : null;

  const tagPool = REVIEW_TAGS[bucket];
  const tagCount = 1 + Math.floor(rng() * 2);
  const tags = [];
  for (let i = 0; i < tagCount; i++) tags.push(tagPool[Math.floor(rng() * tagPool.length)]);

  return {
    review_id: reviewId(userIndex, dayIdx, reviewSeq),
    order_id: order.order_id,
    user_id: anonymous ? '' : userId,
    restaurant_id: restaurant.restaurant_id,
    rating,
    review_text: text,
    review_time: new Date(reviewMs),
    reply_text: hasReply ? fillTemplate(REPLY_TEMPLATES[rating >= 4 ? 'high' : 'low'][Math.floor(rng() * 3)], { dish }) : '',
    reply_time: replyMs !== null ? new Date(replyMs) : '',
    is_anonymous: anonymous,
    image_count: rng() < IMAGE_RATE ? randInt(1, 3, rng) : 0,
    useful_count: rng() < 0.6 ? 0 : randInt(1, 30, rng),
    tags: [...new Set(tags)].join(','),
  };
}
