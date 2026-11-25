/**
 * @fileoverview Circadian (hour-of-day) traffic weights.
 *
 * Verbatim from `realtime-generator.js`. The realtime simulator scales per-hour
 * concurrency by these weights; the offline generator uses the same shape so a
 * synthetic day looks like a real day (lunch + dinner peaks, dead at 3am).
 */

/** Fraction of max concurrency active at each hour (index = hour 0..23). */
export const HOURLY_WEIGHTS = [
  0.02, 0.01, 0.01, 0.01, 0.01, 0.02, // 0-5
  0.08, 0.15, 0.20, 0.15, 0.12, 0.25, // 6-11
  0.40, 0.30, 0.15, 0.12, 0.15, 0.30, // 12-17
  0.50, 0.55, 0.45, 0.30, 0.20, 0.10, // 18-23
];

/**
 * 保底流量：凌晨（0-5 点）原始权重仅 0.01~0.02，几乎是峰值的 1%，导致夜间管道几乎无数据、
 * 监控面板断流。用此下限把有效权重抬高——effectiveWeight = max(weight, MIN)。
 */
export const MIN_HOURLY_WEIGHT_DEFAULT = 0.15;

/**
 * Effective weight for an hour, applying the floor.
 *
 * @param {number} hour - Hour 0..23.
 * @param {number} [minWeight] - Floor (defaults to MIN_HOURLY_WEIGHT_DEFAULT).
 * @returns {number} Effective weight.
 */
export function hourlyWeight(hour, minWeight = MIN_HOURLY_WEIGHT_DEFAULT) {
  return Math.max(HOURLY_WEIGHTS[hour] ?? 0, minWeight);
}
