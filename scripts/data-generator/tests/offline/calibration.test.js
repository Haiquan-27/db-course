/**
 * @fileoverview Calibration — the constants that shape the dataset must still match
 * what the generator actually produces.
 *
 * `JOURNEY_YIELD` converts a user's daily event budget into a journey count, so if it
 * drifts from the template set's real average, the published power-law share silently
 * breaks (every user gets the wrong number of journeys). The rating distribution and
 * the activity tiers have the same property: they are constants that *describe* the
 * data, and nothing but a measurement can tell you they are still true.
 */

import test from 'node:test';
import assert from 'node:assert/strict';

import { coveredCities, loadAllSeedData } from '../../lib/geo.js';
import { buildRestaurants, buildAds } from '../../lib/catalog.js';
import { createDayContext, generateUserDay } from '../../lib/day.js';
import { OFFLINE_JOURNEY_TEMPLATES } from '../../lib/markov.js';
import { POWER_LAW_TIERS, JOURNEY_YIELD, activityOf, journeyCountFor, deriveUser, journeyProfile } from '../../lib/user-profile.js';
import { RATING_BASE, pickRating } from '../../lib/reviews.js';
import { dirtyPolicy } from '../../lib/dirty.js';
import { makeRng, hashString, rngFor } from '../../lib/rng.js';

const templates = OFFLINE_JOURNEY_TEMPLATES.journeys;
const SEED = 20261125;
const DT = '2026-01-01';

/**
 * `generateUserDay` writes rows through a sink; the counters it returns are what the
 * measurement needs, so the rows themselves go nowhere.
 */
const NULL_SINK = Object.fromEntries(
  ['event', 'order', 'orderItem', 'review', 'impression', 'click'].map((m) => [m, () => {}])
);

/**
 * Walk real user-days and count the events they actually produce.
 *
 * This goes through `generateUserDay` rather than calling `walkMarkovChain` directly.
 * An earlier version of this test called the walk with `(template, user, i, date, rng)`
 * — the real signature is `(template, profile, restaurant, date, mealType, mealHour)`,
 * so it was passing a number where a restaurant belongs and never set `generator.rng`
 * (which is what `day.js` does at line ~172). The draws then fell through to the
 * `Math.random` default: the measurement wandered between runs (6.70 … 6.84) and
 * measured a code path the generator never takes.
 *
 * @param {number} [users] - How many user-days to walk.
 * @returns {{events: number, journeys: number, yield: number, counters: object}} Totals.
 */
function measureYield(users = 1500) {
  const seedData = loadAllSeedData();
  const restaurants = buildRestaurants({ seed: SEED, scale: 1, geo: seedData.geo, seeds: seedData.restaurantSeeds, ratingMissing: 0.035 });
  const { campaigns } = buildAds({ seed: SEED, restaurants, chains: seedData.restaurantSeeds.chains, totalDays: 30 });
  const ctx = createDayContext({ seed: SEED, seedData, restaurants, campaigns, policy: dirtyPolicy('realistic'), totalDays: 30 });
  const date = new Date(Date.UTC(2026, 0, 1));

  // Users must be drawn from cities that actually have restaurants, exactly as the CLI
  // does it: a user in a city with an empty pool produces no journeys at all. Skipping
  // this drops ~40% of users and makes the measured yield look far too low.
  const { cityWeights, totalCityWeight } = coveredCities(restaurants, seedData.geo);

  let events = 0;
  let journeys = 0;
  const counters = { orders: 0, reviews: 0, impressions: 0, clicks: 0 };
  for (let i = 0; i < users; i++) {
    const user = deriveUser({ seed: SEED, index: i, seedData, datasetStartMs: date.getTime(), totalDays: 30, restaurantCount: restaurants.length, cityWeights, totalCityWeight });
    journeys += journeyCountFor(rngFor(SEED, 'journey', DT, i), user.eventsPerDay);
    const out = generateUserDay(ctx, { user, profile: journeyProfile(user), date, dt: DT, dayIdx: 0, isRecentDay: false, sink: NULL_SINK });
    events += out.events;
    for (const k of Object.keys(counters)) counters[k] += out[k];
  }
  return { events, journeys, yield: events / journeys, counters, users };
}

test('JOURNEY_YIELD matches the template set', () => {
  const { yield: measured, events, journeys } = measureYield();
  assert.ok(
    Math.abs(measured - JOURNEY_YIELD) < 0.15,
    `JOURNEY_YIELD is ${JOURNEY_YIELD} but ${events} events over ${journeys} journeys average ${measured.toFixed(3)} events/journey`
  );
});

test('a journey averages fewer events than the 15-step cap', () => {
  // The cap is what silently truncates long journeys; if the mean creeps towards it the
  // template set has grown too many detours.
  const { yield: measured } = measureYield(400);
  assert.ok(measured < 10, `mean journey length ${measured.toFixed(2)} is close to the 15-step cap`);
});

test('activity tiers follow the power law and are hash-assigned', () => {
  const counts = new Map(POWER_LAW_TIERS.map((t) => [t.tier, 0]));
  const n = 200000;
  for (let i = 0; i < n; i++) {
    const { tier } = activityOf(SEED, i);
    counts.set(tier, counts.get(tier) + 1);
  }
  for (const t of POWER_LAW_TIERS) {
    const share = counts.get(t.tier) / n;
    assert.ok(
      Math.abs(share - t.pct) < Math.max(0.005, t.pct * 0.1),
      `${t.tier}: ${(share * 100).toFixed(2)}% of users, expected ${(t.pct * 100).toFixed(2)}%`
    );
  }
});

test('the top 5% of users generate 30-50% of events', () => {
  // The same threshold `validate-data.js` applies to a running system's data.
  const n = 200000;
  let total = 0;
  let top = 0;
  const budgets = [];
  for (let i = 0; i < n; i++) {
    const { eventsPerDay } = activityOf(SEED, i);
    budgets.push(eventsPerDay);
    total += eventsPerDay * JOURNEY_YIELD; // events actually produced, via journey count
  }
  budgets.sort((a, b) => b - a);
  for (let i = 0; i < Math.floor(n * 0.05); i++) top += budgets[i] * JOURNEY_YIELD;
  const share = top / total;
  assert.ok(share > 0.30 && share < 0.50, `top 5% share is ${(share * 100).toFixed(1)}%`);
});

test('journeyCountFor reproduces the intended daily budget', () => {
  const rng = makeRng(hashString('calib|counts'));
  const n = 100000;
  for (const tier of POWER_LAW_TIERS) {
    let journeys = 0;
    for (let i = 0; i < n; i++) journeys += journeyCountFor(rng, tier.eventsPerDay);
    const produced = (journeys / n) * JOURNEY_YIELD;
    assert.ok(
      Math.abs(produced - tier.eventsPerDay) / tier.eventsPerDay < 0.02,
      `${tier.tier}: ${produced.toFixed(3)} events/day, expected ${tier.eventsPerDay}`
    );
  }
});

test('pickRating reproduces its own base distribution at the reference rating', () => {
  const rng = makeRng(hashString('calib|rating'));
  const baseMean = RATING_BASE.reduce((a, w, i) => a + w * (i + 1), 0) / RATING_BASE.reduce((a, b) => a + b, 0);
  const n = 200000;
  let sum = 0;
  const seen = new Set();
  for (let i = 0; i < n; i++) {
    const r = pickRating(4.08, rng);
    seen.add(r);
    sum += r;
  }
  assert.deepEqual([...seen].sort(), [1, 2, 3, 4, 5], 'every star level should be reachable');
  assert.ok(Math.abs(sum / n - baseMean) < 0.05, `mean ${(sum / n).toFixed(3)} vs base ${baseMean.toFixed(3)}`);
});

test('a harsher rating tail exists for dissatisfied customers', () => {
  // A Gaussian around the restaurant's rating produced essentially no 1★/2★ rows, which
  // is the reason `pickRating` uses an explicit distribution.
  const rng = makeRng(hashString('calib|tail'));
  let low = 0;
  const n = 200000;
  for (let i = 0; i < n; i++) if (pickRating(4.08, rng) <= 2) low++;
  const share = low / n;
  assert.ok(share > 0.05 && share < 0.20, `1-2★ share is ${(share * 100).toFixed(1)}%, expected 5-20%`);
});
