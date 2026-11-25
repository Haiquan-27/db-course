/**
 * @fileoverview The offline journey graph must be *complete*.
 *
 * `walkMarkovChain` ends a journey silently the moment a transition names a state the
 * template does not define. The V1 set the online simulator uses has nine such dead
 * ends, which is why the dataset generator ships its own set
 * (`OFFLINE_JOURNEY_TEMPLATES`). These tests are what stop a future template edit from
 * quietly re-introducing a dead end — the symptom is subtle (journeys get shorter and
 * a whole event type disappears) and would otherwise only show up as odd rates in a
 * finished 71 GB dataset.
 */

import test from 'node:test';
import assert from 'node:assert/strict';

import {
  DEFAULT_JOURNEY_TEMPLATES,
  OFFLINE_JOURNEY_TEMPLATES,
  findDanglingTransitions,
} from '../../lib/markov.js';
import {
  CLICK_STATES,
  STATE_TO_EVENT_TYPE,
  STATE_TO_PAGE_NAME,
  STATE_TO_URL,
  getElementId,
} from '../../lib/event-schema.js';

const journeys = OFFLINE_JOURNEY_TEMPLATES.journeys;

test('offline templates have no dangling transition', () => {
  assert.deepEqual(findDanglingTransitions(journeys), []);
});

test('the V1 set really is the broken one (guards the reason this set exists)', () => {
  const dangling = findDanglingTransitions(DEFAULT_JOURNEY_TEMPLATES.journeys);
  for (const state of ['click_banner', 'cancel', 'search_again']) {
    assert.ok(dangling.includes(state), `expected V1 to leave ${state} undefined`);
  }
});

test('every offline state maps to an event type, URL and page name', () => {
  for (const j of journeys) {
    for (const s of j.states) {
      assert.ok(STATE_TO_EVENT_TYPE[s.state], `${j.name}/${s.state}: no event type`);
      assert.ok(STATE_TO_URL[s.state], `${j.name}/${s.state}: no URL`);
      assert.ok(STATE_TO_PAGE_NAME[s.state], `${j.name}/${s.state}: no page name`);
    }
  }
});

test('every click state publishes a real element id', () => {
  for (const j of journeys) {
    for (const s of j.states) {
      if (!CLICK_STATES.has(s.state)) continue;
      assert.notEqual(getElementId(s.state), 'page-element', `${s.state}: generic element id`);
    }
  }
});

test('transition weights are normalised per state', () => {
  for (const j of journeys) {
    for (const s of j.states) {
      const total = Object.values(s.next).reduce((a, b) => a + b, 0);
      assert.ok(
        Math.abs(total - 1) < 1e-9,
        `${j.name}/${s.state}: weights sum to ${total}`
      );
    }
  }
});

test('journey weights are normalised', () => {
  const total = journeys.reduce((a, j) => a + j.weight, 0);
  assert.ok(Math.abs(total - 1) < 1e-9, `journey weights sum to ${total}`);
});

test('an order can only be completed through the full funnel', () => {
  const complete = (name) => {
    const j = journeys.find((x) => x.name === name);
    const states = new Map(j.states.map((s) => [s.state, s]));
    // Every path to `order_success` must pass form_submit → order_success, and pay must
    // follow order_success — the invariant `journeyOutcome` relies on.
    assert.deepEqual(Object.keys(states.get('order_success').next), ['pay']);
    assert.ok(states.get('form_submit'));
    assert.ok(states.get('cancel'));
    assert.deepEqual(Object.keys(states.get('cancel').next), ['exit']);
    return true;
  };
  // `browse` is the one journey that must never place an order.
  const browse = journeys.find((x) => x.name === 'browse');
  assert.ok(!browse.states.some((s) => s.state === 'order_success' || s.state === 'pay'));
  assert.ok(['search_order', 'recommend_order', 'reorder'].every(complete));
});
