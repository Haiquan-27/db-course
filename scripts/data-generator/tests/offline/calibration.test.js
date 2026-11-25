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

import { UserJourneyGenerator } from '../../lib/journey.js';
import { OFFLINE_JOURNEY_TEMPLATES } from '../../lib/markov.js';
import { POWER_LAW_TIERS, JOURNEY_YIELD, activityOf, journeyCountFor } from '../../lib/user-profile.js';
import { RATING_BASE, pickRating } from '../../lib/reviews.js';
import { makeRng, hashString, rngFor } from '../../lib/rng.js';

const templates = OFFLINE_JOURNEY_TEMPLATES.journeys;
const SEED = 20261125;

/** Walk one journey per sample with the real generator and return the event counts. */
function measureYield(samples = 4000) {
  const gen = new UserJourneyGenerator(
    { templates, restaurants: [], cities: [], mealWeights: [], priceSensitivity: new Map() },
    { deterministicTime: true, exposeState: true }
  );
  const user = { city: '上海', cuisinePrefs: { 火锅: 0.4, 川菜: 0.3 }, priceLevel: 3 };
  const per = new Map();
  let total = 0;
  for (let i = 0; i < samples; i++) {
    const t = templates[i % templates.length];
    const events = gen.walkMarkovChain(t, user, i, new Date(Date.UTC(2026, 0, 1)), rngFor(SEED, 'calib', i));
    total += events.length;
    per.set(t.name, (per.get(t.name) || 0) + events.length);
  }
  return { mean: total / samples, per, samples };
}

test('JOURNEY_YIELD matches the template set', () => {
  const { mean, per, samples } = measureYield();
  const detail = [...per].map(([n, s]) => `${n}=${(s / (samples / templates.length)).toFixed(2)}`).join(' ');
  assert.ok(
    Math.abs(mean - JOURNEY_YIELD) < 0.15,
    `JOURNEY_YIELD is ${JOURNEY_YIELD} but the templates average ${mean.toFixed(3)} events/journey (${detail})`
  );
});

test('a journey averages fewer events than the 15-step cap', () => {
  // The cap is what silently truncates long journeys; if the mean creeps towards it the
  // template set has grown too many detours.
  const { mean } = measureYield();
  assert.ok(mean < 10, `mean journey length ${mean.toFixed(2)} is close to the 15-step cap`);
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
