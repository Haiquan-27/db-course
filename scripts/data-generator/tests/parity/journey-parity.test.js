/**
 * @fileoverview Parity test — proves the refactor that moved the journey generator
 * into `lib/` did not change the online simulators' behaviour.
 *
 * Method: run the **frozen legacy copy** (`./legacy/user-journey-generator.legacy.js`,
 * a byte-for-byte snapshot taken before the move) and the new `lib/journey.js`
 * against the *same* seeded `Math.random` stream and the *same* fake clock, then
 *
 *   1. deep-equal every generated event, and
 *   2. assert both consumed the **exact same number** of `Math.random()` calls.
 *
 * (2) is the important one: identical output alone can hide a changed sampling
 * order that happens to agree on this fixture. Equal call counts prove the default
 * path was not touched.
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { LEGACY_SHA256 } from './legacy-hash.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const legacyPath = path.join(__dirname, 'legacy', 'user-journey-generator.legacy.js');

const legacyMod = await import('./legacy/user-journey-generator.legacy.js');
const newMod = await import('../../lib/journey.js');
const { makeRng, hashString } = await import('../../lib/rng.js');

// ─────────────────────────────────────────────────────────────────────────────
// Fixture — small but branchy, so both implementations walk the same code paths
// ─────────────────────────────────────────────────────────────────────────────

const CITIES = [
  { city: '上海', province: '上海市' },
  { city: '北京', province: '北京市' },
  { city: '成都', province: '四川省' },
];

/** Some restaurants declare mealTags, some don't (exercises both _supportsMealTime branches). */
function buildRestaurants() {
  const rng = makeRng(20261125);
  const mealTagPool = [
    ['breakfast', 'lunch', 'dinner'],
    ['lunch', 'dinner'],
    ['dinner', 'latenight'],
    null,
  ];
  const cuisines = ['火锅', '川菜', '粤菜', '快餐', '烧烤'];
  const out = [];
  for (let i = 0; i < 30; i++) {
    const city = CITIES[i % CITIES.length].city;
    out.push({
      restaurant_id: `r_${String(i + 1).padStart(8, '0')}`,
      cuisine_type: cuisines[i % cuisines.length],
      priceLevel: 1 + (i % 5),
      city,
      district: i % 2 === 0 ? '浦东新区' : '徐汇区',
      avgRating: Math.round((3.2 + rng() * 1.7) * 10) / 10,
      mealTags: mealTagPool[i % mealTagPool.length],
    });
  }
  return out;
}

function buildSeedData() {
  return {
    restaurants: buildRestaurants(),
    cities: CITIES,
    // Only 上海 has a city-level meal weight map; the others fall back to the global distribution.
    mealWeights: {
      上海: { breakfast: 0.1, lunch: 0.3, afternoon: 0.1, dinner: 0.4, latenight: 0.1 },
    },
    priceSensitivity: {},
  };
}

function buildUsers(n) {
  const rng = makeRng(777);
  const prefsPool = [
    { '火锅': 0.5, '川菜': 0.3, '粤菜': 0.2 },
    { '快餐': 0.6, '烧烤': 0.4 },
    { '火锅': 0.25, '川菜': 0.2, '粤菜': 0.15, '日料': 0.1, '西餐': 0.1, '快餐': 0.1, '烧烤': 0.1 },
  ];
  const users = [];
  for (let i = 0; i < n; i++) {
    const city = CITIES[i % CITIES.length].city;
    const u = {
      user_id: `u_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`,
      device_id: `d_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`,
      city,
      district: '浦东新区',
      priceLevel: 1 + (i % 5),
      cuisinePrefs: prefsPool[i % prefsPool.length],
      deviceType: i % 3 === 0 ? 'mobile' : (i % 3 === 1 ? 'desktop' : 'tablet'),
      osType: i % 2 === 0 ? 'android' : 'ios',
    };
    // Every 7th user carries order history (exercises the history term in _scoreRestaurant).
    if (i % 7 === 0) {
      u.restaurantHistory = { r_00000001: 1, r_00000005: 4 };
    }
    // Every 11th user has no city at all (exercises pickRestaurant's uniform fallback).
    if (i % 11 === 0) delete u.city;
    users.push(u);
  }
  return users;
}

// ─────────────────────────────────────────────────────────────────────────────
// Harness: replace the globals both implementations read by default
// ─────────────────────────────────────────────────────────────────────────────

const DATES = [];
for (let d = 0; d < 30; d++) {
  const dt = new Date(Date.UTC(2026, 5, 1) + d * 86400000);
  DATES.push(dt);
}

/** Run one implementation with a fresh, identical random stream + fake clock. */
function runWithFrozenGlobals(impl, seedData, users) {
  const realRandom = Math.random;
  const realNow = Date.now;

  const stream = makeRng(0x5eed);
  let randomCalls = 0;
  let nowCalls = 0;
  let nowValue = Date.UTC(2026, 5, 1, 0, 0, 0);

  Math.random = () => { randomCalls++; return stream(); };
  Date.now = () => { nowCalls++; return nowValue; };

  try {
    const generator = new impl.UserJourneyGenerator(seedData);
    const events = [];
    for (const date of DATES) {
      for (const user of users) {
        nowValue += 137;
        const day = generator.generateDayJourney(user, date);
        for (const e of day) events.push(e);
      }
    }
    return { events, randomCalls, nowCalls };
  } finally {
    Math.random = realRandom;
    Date.now = realNow;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────────────────────────────────────

test('frozen legacy oracle is untouched', () => {
  const bytes = fs.readFileSync(legacyPath);
  const sha = crypto.createHash('sha256').update(bytes).digest('hex');
  assert.equal(
    sha,
    LEGACY_SHA256,
    'tests/parity/legacy/user-journey-generator.legacy.js was modified. ' +
    'It is a frozen snapshot of the pre-refactor implementation — do not edit it. ' +
    'If you intentionally re-baselined it, update LEGACY_SHA256 in tests/parity/legacy-hash.js.'
  );
});

test('lib/journey.js reproduces the legacy generator event-for-event', () => {
  const seedData = buildSeedData();
  const users = buildUsers(100);

  const legacy = runWithFrozenGlobals(legacyMod, buildSeedData(), buildUsers(100));
  const next = runWithFrozenGlobals(newMod, seedData, users);

  assert.ok(legacy.events.length > 2000, `fixture too small to be meaningful (${legacy.events.length} events)`);

  assert.equal(
    next.randomCalls,
    legacy.randomCalls,
    'Math.random() call count changed — the default path now samples a different ' +
    `number of times (legacy ${legacy.randomCalls}, new ${next.randomCalls})`
  );
  assert.equal(next.nowCalls, legacy.nowCalls, 'Date.now() call count changed');

  assert.equal(next.events.length, legacy.events.length, 'event count differs');
  assert.deepStrictEqual(next.events, legacy.events);
});

test('lib/journey.js default path still uses Math.random and Date.now', () => {
  // Guards against someone "helpfully" defaulting to a global seeded RNG, which
  // would make every online run produce identical data.
  const seedData = buildSeedData();
  const users = buildUsers(5);
  const realRandom = Math.random;
  const realNow = Date.now;
  let randomCalls = 0;
  let nowCalls = 0;
  Math.random = () => { randomCalls++; return realRandom(); };
  Date.now = () => { nowCalls++; return realNow(); };
  try {
    const g = new newMod.UserJourneyGenerator(seedData);
    for (const u of users) g.generateDayJourney(u, DATES[0]);
  } finally {
    Math.random = realRandom;
    Date.now = realNow;
  }
  assert.ok(randomCalls > 0, 'default generator no longer draws from Math.random');
  assert.ok(nowCalls > 0, 'default generator no longer reads Date.now');
});

test('deterministic mode: same seed reproduces identical events', () => {
  const seedData = buildSeedData();
  const users = buildUsers(200);

  // Per-user stream, keyed by user id — exactly how the offline generator derives
  // one user's day.
  const run = () => {
    const out = [];
    for (const user of users) {
      const g = new newMod.UserJourneyGenerator(seedData, {
        rng: makeRng(hashString(`journey|${user.user_id}`)),
        deterministicTime: true,
      });
      out.push(...g.generateDayJourney(user, new Date(2026, 5, 5)));
    }
    return out;
  };

  const a = run();
  const b = run();
  assert.ok(a.length > 500, `fixture too small to be meaningful (${a.length} events)`);
  assert.deepStrictEqual(a, b);
});

test('deterministic mode: ids are derived from event time, not wall clock', () => {
  const seedData = buildSeedData();
  const users = buildUsers(200);
  let checked = 0;
  for (const user of users) {
    const g = new newMod.UserJourneyGenerator(seedData, {
      rng: makeRng(hashString(`journey|${user.user_id}`)),
      deterministicTime: true,
    });
    for (const e of g.generateDayJourney(user, new Date(2026, 5, 5))) {
      // event_time is a UTC wall-clock string with the trailing Z stripped,
      // so parse it as UTC (appending Z), never as local time.
      const eventMs = Date.parse(`${e.event_time}Z`);
      const idMs = parseInt(e.event_id.split('_')[1], 36);
      assert.equal(idMs, eventMs, `event_id timestamp ${idMs} != event_time ${eventMs}`);
      checked++;
    }
  }
  assert.ok(checked > 400, `fixture too small (${checked})`);
});

test('deterministic mode never spills past the end of the requested day', () => {
  const seedData = buildSeedData();
  const users = buildUsers(200);
  // Local midnight of a Saturday → 2-4 meals per user, the worst case for spill.
  const day = new Date(2026, 5, 6);
  const dayStartMs = day.getTime();
  const dayEndMs = dayStartMs + 86400000 - 1;

  let total = 0;
  for (const user of users) {
    const g = new newMod.UserJourneyGenerator(seedData, {
      rng: makeRng(hashString(`journey|${user.user_id}`)),
      deterministicTime: true,
    });
    for (const e of g.generateDayJourney(user, day)) {
      const ms = Date.parse(`${e.event_time}Z`);
      assert.ok(
        ms >= dayStartMs && ms <= dayEndMs,
        `event ${e.event_time} escaped dt=${day.toISOString().slice(0, 10)}`
      );
      total++;
    }
  }
  assert.ok(total > 1000, `fixture too small (${total})`);
});
