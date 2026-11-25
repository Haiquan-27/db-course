/**
 * @fileoverview Orders — derived from the journey that produced them.
 *
 * This is the key difference from `inject-data.js`, which draws orders and events
 * from two unrelated streams: here an order only exists because the Markov chain
 * walked `order → form_submit → order_success → pay`, so `orders.create_time`
 * always has a matching `form_submit` event, the restaurant matches, and the
 * status follows what actually happened in the session (cancelled / refunded /
 * completed) instead of an independent draw.
 *
 * `STATUS_WEIGHTS` is still the source for the rare in-flight bucket (an order
 * whose journey was cut short by the 15-step cap) — recent days only, because a
 * 300-day-old order would not still be "cooking".
 */

import { randInt, weightedRandomPick } from './rng.js';
import { orderId, orderItemId } from './ids.js';

/** Order-frequency tiers (verbatim from inject-data.js). Published for reference. */
export const ORDER_TIERS = [
  { pct: 0.01, ordersPerMonth: 45 },
  { pct: 0.04, ordersPerMonth: 18 },
  { pct: 0.15, ordersPerMonth: 5 },
  { pct: 0.80, ordersPerMonth: 0.8 },
];

/** Status mix (verbatim from inject-data.js), used for the in-flight bucket. */
export const STATUS_WEIGHTS = [
  { status: 'completed', weight: 0.72 },
  { status: 'paid', weight: 0.08 },
  { status: 'cooking', weight: 0.03 },
  { status: 'delivering', weight: 0.02 },
  { status: 'pending', weight: 0.05 },
  { status: 'cancelled', weight: 0.07 },
  { status: 'refunded', weight: 0.03 },
];

/** Statuses meaning "paid but not finished" — only credible in the last days. */
export const IN_FLIGHT_STATUSES = ['pending', 'paid', 'cooking', 'delivering'];

export const PAY_METHODS = [
  { value: 'alipay', weight: 0.52 },
  { value: 'wechat', weight: 0.44 },
  { value: 'card', weight: 0.04 },
];

export const CANCEL_REASONS = [
  '用户主动取消', '超时未支付', '商家备货不足', '超出配送范围', '重复下单', '地址填写有误',
];

export const REMARKS = [
  '不要辣', '多加一副餐具', '少放盐', '放门口就行', '请提前电话联系', '不要香菜', '多加一份蘸料', '米饭多一点',
];

export const COUPON_CODES = ['NEW10', 'SUMMER5', 'MEMBER8', 'HOTPOT12', 'NIGHT6', 'WEEKEND7'];

/** Max order lines per order (inject-data uses 1..4). */
const MAX_ITEMS_PER_ORDER = 4;

/** In-flight statuses are only believable for orders created in the last N days. */
export const IN_FLIGHT_WINDOW_DAYS = 2;

/**
 * Pick an in-flight status (pending / paid / cooking / delivering) using the
 * relative weights from STATUS_WEIGHTS.
 *
 * @param {function(): number} rng - Random source.
 * @returns {string} Status.
 */
export function pickInFlightStatus(rng) {
  const pool = STATUS_WEIGHTS.filter((s) => IN_FLIGHT_STATUSES.includes(s.status));
  return weightedRandomPick(pool, (s) => s.weight, rng).status;
}

/**
 * Work out what happened in a journey from its event stream.
 *
 * @param {object[]} events - The journey's track events (already built).
 * @returns {{submit: object|null, pay: object|null, refund: object|null, cancel: object|null}} Timeline.
 */
export function journeyOutcome(events) {
  let submit = null;
  let pay = null;
  let refund = null;
  let cancel = null;
  for (const e of events) {
    // `order` (tapping "place order", element `place-order-btn`) and `form_submit`
    // (confirming the form, `submit-order-btn`) share `event_type = 'form_submit'`.
    // Only the second one creates an order — keying on the event type alone turned
    // every abandoned confirmation page into a "cancelled order" (≈21% of orders).
    if (e.event_type === 'form_submit' && (e._state ? e._state === 'form_submit' : e.element_id === 'submit-order-btn')) submit = e;
    else if (e.event_type === 'pay') pay = e;
    else if (e.event_type === 'refund') refund = e;
    else if (e.event_type === 'click' && e.element_id === 'cancel-order-btn') cancel = e;
  }
  return { submit, pay, refund, cancel };
}

const ms = (e) => (e ? Date.parse(`${e.event_time}Z`) : null);

/**
 * Build an order (and its lines) from one journey.
 *
 * @param {object} params - Parameters.
 * @param {object[]} params.events - The journey's events.
 * @param {object} params.restaurant - Restaurant the journey settled on.
 * @param {object[]} params.menu - That restaurant's menu items.
 * @param {function(): number} params.rng - Per-order random source.
 * @param {number} params.orderSeq - 1-based order index within the user-day.
 * @param {number} params.userIndex - User index.
 * @param {number} params.dayIdx - Day index within the dataset.
 * @param {string} params.userId - Published user id.
 * @param {string} params.deviceId - Device id.
 * @param {string} params.city - Canonical city.
 * @param {string} params.district - District.
 * @param {boolean} params.isRecentDay - Within IN_FLIGHT_WINDOW_DAYS of the dataset end.
 * @param {DirtyPolicy} params.policy - Active dirty policy.
 * @returns {{order: object, items: object[], patch: object}|null} Order bundle, or null
 *   when the journey never reached the order-confirmation step.
 */
export function buildOrder(params) {
  const { events, restaurant, menu, rng, orderSeq, userIndex, dayIdx, userId, deviceId, city, district, isRecentDay, policy } = params;
  if (!restaurant || !menu || menu.length === 0) return null;

  const { submit, pay, refund, cancel } = journeyOutcome(events);
  if (!submit) return null;

  const createMs = ms(submit);
  let status;
  let payMs = ms(pay);
  let refundMs = ms(refund);
  let cancelMs = ms(cancel);

  if (refund) {
    status = 'refunded';
    if (payMs === null) payMs = createMs + randInt(30000, 300000, rng);
    if (refundMs === null) refundMs = payMs + randInt(600000, 7200000, rng);
  } else if (pay) {
    status = 'completed';
  } else if (cancel) {
    status = 'cancelled';
    if (cancelMs === null) cancelMs = createMs + randInt(120000, 600000, rng);
  } else {
    // Journey hit the 15-step cap before settling.
    status = isRecentDay ? pickInFlightStatus(rng) : 'cancelled';
    if (status === 'cancelled' && cancelMs === null) cancelMs = createMs + randInt(120000, 600000, rng);
  }

  const completeMs = status === 'completed'
    ? (payMs === null ? createMs + randInt(1800000, 2700000, rng) : payMs + randInt(600000, 2400000, rng))
    : null;

  // ── Order lines ──
  const lineCount = 1 + Math.floor(rng() * MAX_ITEMS_PER_ORDER);
  const items = [];
  let totalAmount = 0;
  const used = new Set();
  for (let i = 0; i < lineCount; i++) {
    let pickIdx = Math.floor(rng() * menu.length);
    if (used.size < menu.length) {
      let guard = 0;
      while (used.has(pickIdx) && guard++ < menu.length) pickIdx = (pickIdx + 1) % menu.length;
    }
    used.add(pickIdx);
    const item = menu[pickIdx];
    const skuIdx = Math.floor(rng() * item.skus.length);
    const sku = item.skus[skuIdx];
    // 中份 is the default; 小份/大份 are less common.
    const quantity = rng() < 0.65 ? 1 : 2;
    const unitPrice = sku.unit_price;
    const subtotal = unitPrice * quantity;
    totalAmount += subtotal;
    items.push({
      order_item_id: orderItemId(userIndex, dayIdx, orderSeq, i),
      order_id: orderId(userIndex, dayIdx, orderSeq),
      item_id: item.item_id,
      item_name: item.item_name,
      spec_name: sku.spec_name,
      quantity,
      unit_price: unitPrice,
      subtotal,
    });
  }

  const deliveryFee = typeof restaurant.delivery_fee === 'number' ? restaurant.delivery_fee : 0;
  const discountRate = rng() < 0.3 ? (0.05 + rng() * 0.15) : 0;
  const discountAmount = Math.round(totalAmount * discountRate * 100) / 100;
  let actualAmount = Math.round((totalAmount + deliveryFee - discountAmount) * 100) / 100;
  if (status === 'refunded' && policy.refundNegativeAmount) actualAmount = -actualAmount;

  const oid = orderId(userIndex, dayIdx, orderSeq);
  const order = {
    order_id: oid,
    user_id: userId,
    device_id: deviceId,
    restaurant_id: restaurant.restaurant_id,
    city,
    district,
    status,
    item_count: items.length,
    total_amount: totalAmount,
    discount_amount: discountAmount,
    delivery_fee: deliveryFee,
    actual_amount: actualAmount,
    payment_method: payMs !== null ? weightedRandomPick(PAY_METHODS, (p) => p.weight, rng).value : '',
    coupon_code: discountAmount > 0 ? COUPON_CODES[Math.floor(rng() * COUPON_CODES.length)] : '',
    create_time: new Date(createMs),
    pay_time: payMs !== null ? new Date(payMs) : '',
    complete_time: completeMs !== null ? new Date(completeMs) : '',
    cancel_time: cancelMs !== null ? new Date(cancelMs) : '',
    cancel_reason: cancelMs !== null ? CANCEL_REASONS[Math.floor(rng() * CANCEL_REASONS.length)] : '',
    refund_time: refundMs !== null ? new Date(refundMs) : '',
    remark: rng() < policy.remarkMissing ? '' : REMARKS[Math.floor(rng() * REMARKS.length)],
  };

  return { order, items, patch: { totalAmount, actualAmount, lineCount: items.length } };
}
