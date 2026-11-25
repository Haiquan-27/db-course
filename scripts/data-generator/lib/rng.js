/**
 * @fileoverview Deterministic RNG primitives shared by the online simulators and
 * the offline dataset generator.
 *
 * Every helper here takes an **optional trailing `rng`** argument that defaults to
 * `Math.random`. That keeps existing call sites byte-for-byte identical while
 * letting the offline generator inject a seeded stream.
 *
 * ⚠️ If you change the *number or order* of `rng()` calls on a default path you
 * change the online simulators' output. See `tests/parity/` — it asserts the call
 * count matches the frozen legacy implementation.
 */

/**
 * xoshiro-style deterministic PRNG (verbatim from inject-data.js).
 *
 * @param {number} seed - 32-bit integer seed.
 * @returns {function(): number} Function returning floats in [0, 1).
 */
export function makeRng(seed) {
  let s = seed | 0;
  function next() {
    s = (s + 0x9e3779b9) | 0;
    let t = s ^ (s >>> 16);
    t = Math.imul(t, 0x21f0aaad);
    t = t ^ (t >>> 15);
    t = Math.imul(t, 0x735a2d97);
    return ((t = t ^ (t >>> 15)) >>> 0) / 4294967296;
  }
  return next;
}

/**
 * FNV-1a 32-bit string hash. Stable across platforms and Node versions.
 *
 * @param {string} str - Input string.
 * @returns {number} 32-bit signed integer.
 */
export function hashString(str) {
  let h = 0x811c9dc5;
  const s = String(str);
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h | 0;
}

/**
 * Build an independent RNG stream for one purpose/entity.
 *
 * The offline generator's core invariant is *row = f(seed, entity, dt)*, which
 * only holds if each purpose gets its own stream — never share a stream that
 * another consumer advances.
 *
 * @param {number|string} seed - Global dataset seed.
 * @param {...(string|number)} parts - Namespace parts, e.g. ('user', 12345).
 * @returns {function(): number} Seeded RNG.
 * @example const rng = rngFor(42, 'user', 12345);
 */
export function rngFor(seed, ...parts) {
  return makeRng(hashString(`${seed}|${parts.join('|')}`) ^ hashString('db-course'));
}

/**
 * Pick a random element from an array using weighted probabilities.
 *
 * NOTE: the three branches below consume exactly one `rng()` call each (or zero
 * when there is a single item). Preserve that — parity tests count calls.
 *
 * @param {Array<*>} items - Array of items to pick from.
 * @param {Function|null} [weightFn] - Function returning the weight of an item.
 * @param {function(): number} [rng] - Random source.
 * @returns {*} Selected item.
 */
export function weightedRandomPick(items, weightFn = null, rng = Math.random) {
  if (!items || items.length === 0) return null;
  if (items.length === 1) return items[0];

  if (weightFn) {
    const weights = items.map(weightFn);
    const total = weights.reduce((s, w) => s + w, 0);
    if (total <= 0) return items[Math.floor(rng() * items.length)];

    let r = rng() * total;
    for (let i = 0; i < items.length; i++) {
      r -= weights[i];
      if (r <= 0) return items[i];
    }
    return items[items.length - 1];
  }

  return items[Math.floor(rng() * items.length)];
}

/**
 * Sample a random value from a Gaussian (normal) distribution.
 * Uses the Box-Muller transform. Consumes 2 `rng()` calls (more only if a
 * sample lands exactly on 0).
 *
 * @param {number} [mean] - Mean of the distribution.
 * @param {number} [stddev] - Standard deviation.
 * @param {function(): number} [rng] - Random source.
 * @returns {number} Sampled value.
 */
export function gaussianRandom(mean = 0, stddev = 1, rng = Math.random) {
  let u = 0, v = 0;
  while (u === 0) u = rng();
  while (v === 0) v = rng();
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
export function clamp(val, min, max) {
  return Math.max(min, Math.min(max, val));
}

/**
 * Generate a random integer between min and max (inclusive).
 *
 * @param {number} min - Lower bound.
 * @param {number} max - Upper bound.
 * @param {function(): number} [rng] - Random source.
 * @returns {number} Random integer.
 */
export function randInt(min, max, rng = Math.random) {
  return Math.floor(rng() * (max - min + 1)) + min;
}

/**
 * Pick a uniformly random element (0 rng calls for an empty array).
 *
 * @param {Array<*>} arr - Source array.
 * @param {function(): number} [rng] - Random source.
 * @returns {*} Selected element.
 */
export function pick(arr, rng = Math.random) {
  return arr[Math.floor(rng() * arr.length)];
}

/**
 * Pick from a list of `{ value, weight }` (or any weight key) objects.
 *
 * @param {Array<object>} items - Weighted items.
 * @param {function(): number} [rng] - Random source.
 * @param {string} [key] - Weight property name.
 * @returns {*} The `value` of the selected item (or the item itself).
 */
export function pickWeightedValue(items, rng = Math.random, key = 'weight') {
  const chosen = weightedRandomPick(items, (it) => it[key], rng);
  return chosen && Object.prototype.hasOwnProperty.call(chosen, 'value') ? chosen.value : chosen;
}
