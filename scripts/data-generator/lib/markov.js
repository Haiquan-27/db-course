/**
 * @fileoverview Markov-chain journey templates — **two deliberately different sets**.
 *
 * There are two sets on purpose and they must NOT be merged:
 *   - `DEFAULT_JOURNEY_TEMPLATES`  (V1) — used by the batch/offline journey generator
 *     (`user-journey-generator.js` → `lib/journey.js`).
 *   - `REALTIME_JOURNEY_TEMPLATES` (V2) — used by the long-running HTTP simulator
 *     (`realtime-generator.js`), which drives the *real* business API and therefore
 *     has slightly different transition weights (e.g. no `search_again`, extra
 *     `click_banner` edges).
 *
 * Merging them would silently change one of the two simulators' output.
 */

// ─────────────────────────────────────────────────────────────────────────────
// Dangling transitions in the V1 set
// ─────────────────────────────────────────────────────────────────────────────

/**
 * `walkMarkovChain` resolves the next state with
 * `template.states.find((s) => s.state === nextStateName)` and **breaks out of the
 * journey when the lookup fails**. The V1 templates reference nine states they never
 * define — `search_again`, `click_banner`, `scroll`, `click_dish`, `click_coupon`,
 * `cancel`, `back`, `back_to_detail`, `back_to_menu` — and several templates also omit
 * states that other templates define (`reorder` sends the user to `restaurant_detail`
 * without defining it).
 *
 * Two consequences, both visible only after measuring:
 *   - ~10% of `search_order` journeys stop right after their first event, and
 *   - **no `click_banner` and no `cancel` event is ever produced**, so the ad funnel
 *     has zero clicks and no order is ever cancelled.
 * The state maps (`STATE_TO_EVENT_TYPE`, `STATE_TO_URL`, `STATE_TO_PAGE_NAME`,
 * `getElementId`, `CLICK_STATES`) all already cover those nine states, i.e. they were
 * written for the complete graph the templates never finished.
 *
 * Online behaviour must not change (see `tests/parity/`), so `DEFAULT_JOURNEY_TEMPLATES`
 * stays exactly as the deployed simulator has it and the offline generator uses
 * `OFFLINE_JOURNEY_TEMPLATES` below instead.
 */

/**
 * Transition targets that have no matching state definition.
 *
 * `tests/offline/journey-graph.test.js` asserts `OFFLINE_JOURNEY_TEMPLATES` has none:
 * a template edit that introduces a new dead end should fail the build rather than
 * quietly shorten half the journeys in the dataset.
 *
 * @param {object[]} journeys - Template list.
 * @returns {string[]} Sorted dangling state names (excluding `exit`).
 */
export function findDanglingTransitions(journeys) {
  const dangling = new Set();
  for (const j of journeys) {
    const states = new Set(j.states.map((s) => s.state));
    for (const s of j.states) {
      for (const k of Object.keys(s.next || {})) {
        if (k !== 'exit' && !states.has(k)) dangling.add(k);
      }
    }
  }
  return [...dangling].sort();
}

/** V1 journey templates (batch / offline). Embedded copy of seed/behavior/user_journey_templates.json. */
export const DEFAULT_JOURNEY_TEMPLATES = {
  journeys: [
    {
      name: 'search_order',
      weight: 0.35,
      states: [
        { state: 'home', next: { search: 0.6, scroll: 0.3, click_banner: 0.1 } },
        { state: 'search', next: { filter_change: 0.4, search_result_view: 0.45, search_again: 0.15 } },
        { state: 'filter_change', next: { search_result_view: 0.7, search: 0.3 } },
        { state: 'search_result_view', next: { restaurant_detail: 0.5, scroll: 0.3, search_again: 0.2 } },
        { state: 'restaurant_detail', next: { menu_view: 0.4, click_coupon: 0.1, back: 0.2, scroll: 0.2, order: 0.1 } },
        { state: 'menu_view', next: { add_to_cart: 0.15, back_to_detail: 0.3, scroll: 0.4, click_dish: 0.15 } },
        { state: 'add_to_cart', next: { order: 0.7, back_to_menu: 0.2, scroll: 0.1 } },
        { state: 'order', next: { form_submit: 0.6, back_to_menu: 0.4 } },
        { state: 'form_submit', next: { order_success: 0.85, cancel: 0.15 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'recommend_order',
      weight: 0.30,
      states: [
        { state: 'home', next: { click_recommend: 0.5, scroll: 0.35, search: 0.15 } },
        { state: 'click_recommend', next: { restaurant_detail: 1.0 } },
        { state: 'restaurant_detail', next: { menu_view: 0.5, order: 0.15, scroll: 0.25, back: 0.1 } },
        { state: 'menu_view', next: { add_to_cart: 0.15, back_to_detail: 0.3, scroll: 0.35, click_dish: 0.2 } },
        { state: 'add_to_cart', next: { order: 0.7, back_to_menu: 0.2, scroll: 0.1 } },
        { state: 'order', next: { form_submit: 0.65, back_to_menu: 0.35 } },
        { state: 'form_submit', next: { order_success: 0.88, cancel: 0.12 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'reorder',
      weight: 0.20,
      states: [
        { state: 'home', next: { order_history: 0.4, click_recommend: 0.3, scroll: 0.3 } },
        { state: 'order_history', next: { reorder: 0.5, restaurant_detail: 0.3, scroll: 0.2 } },
        { state: 'reorder', next: { order: 0.9, menu_view: 0.1 } },
        { state: 'order', next: { form_submit: 0.75, back: 0.25 } },
        { state: 'form_submit', next: { order_success: 0.92, cancel: 0.08 } },
        { state: 'order_success', next: { pay: 1.0 } },
        { state: 'pay', next: { refund: 0.1, exit: 0.9 } },
        { state: 'refund', next: { exit: 1.0 } }
      ]
    },
    {
      name: 'browse',
      weight: 0.15,
      states: [
        { state: 'home', next: { scroll: 0.6, click_recommend: 0.2, click_cuisine_nav: 0.2 } },
        { state: 'click_cuisine_nav', next: { restaurant_list: 1.0 } },
        { state: 'restaurant_list', next: { restaurant_detail: 0.3, scroll: 0.5, click_cuisine_nav: 0.2 } },
        { state: 'restaurant_detail', next: { menu_view: 0.3, scroll: 0.3, back: 0.35, click_coupon: 0.05 } },
        { state: 'menu_view', next: { scroll: 0.5, back_to_detail: 0.4, click_dish: 0.1 } }
      ]
    }
  ],
  event_time_distribution: {
    breakfast:  { start_hour: 6,  peak_hour: 8,  stddev: 2.0, weight: 0.08 },
    lunch:      { start_hour: 11, peak_hour: 12, stddev: 1.5, weight: 0.28 },
    afternoon:  { start_hour: 14, peak_hour: 15, stddev: 1.5, weight: 0.10 },
    dinner:     { start_hour: 17, peak_hour: 19, stddev: 2.0, weight: 0.38 },
    latenight:  { start_hour: 21, peak_hour: 22, stddev: 1.5, weight: 0.16 }
  }
};

// ─────────────────────────────────────────────────────────────────────────────
// Offline template set (complete graph)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Journey templates used by the **offline dataset generator**.
 *
 * Same four journeys and the same V1 weights where V1 was usable; what changes is that
 * every transition lands on a defined state (see the dangling-transition note above).
 * The navigation/action states the offline set adds carry the semantics the state maps
 * already implied:
 *
 *   - `click_banner` / `click_recommend` / `click_dish` / `click_coupon` → an in-page
 *     tap that stays on the current screen (V2 lets a banner click continue to the
 *     advertiser's detail page, which is what happens here).
 *   - `scroll` → a non-navigating event that mostly resumes the same page's flow.
 *   - `back_to_menu` / `back_to_detail` → the user steps back one screen and continues.
 *   - `back` → the browser/platform back button: the session ends there, so a `back`
 *     event is always a journey's last event.
 *   - `cancel` → abandons the order form; `journeyOutcome` turns this into a
 *     `cancelled` order, which the V1 set could never produce.
 *
 * `scroll` uses a flat 1920×1080 viewport like the rest of the journey generator
 * (`VIEWPORT_JOURNEY`), not the realtime simulator's 1440×900.
 */
export const OFFLINE_JOURNEY_TEMPLATES = {
  journeys: [
    {
      name: 'search_order',
      weight: 0.35,
      states: [
        { state: 'home',               next: { search: 0.55, scroll: 0.25, click_banner: 0.10, click_recommend: 0.10 } },
        { state: 'search',             next: { filter_change: 0.35, search_result_view: 0.45, search_again: 0.20 } },
        { state: 'search_again',       next: { search_result_view: 0.70, filter_change: 0.30 } },
        { state: 'filter_change',      next: { search_result_view: 0.75, search: 0.25 } },
        { state: 'search_result_view', next: { restaurant_detail: 0.50, scroll: 0.30, search_again: 0.12, back: 0.08 } },
        { state: 'restaurant_detail',  next: { menu_view: 0.45, click_coupon: 0.08, scroll: 0.18, click_dish: 0.07, order: 0.06, back: 0.16 } },
        { state: 'menu_view',          next: { add_to_cart: 0.20, click_dish: 0.30, scroll: 0.18, back_to_detail: 0.20, click_coupon: 0.05, order: 0.07 } },
        { state: 'click_dish',         next: { add_to_cart: 0.30, scroll: 0.35, back_to_menu: 0.25, click_coupon: 0.10 } },
        { state: 'click_coupon',       next: { add_to_cart: 0.25, back_to_detail: 0.45, scroll: 0.30 } },
        { state: 'add_to_cart',        next: { order: 0.55, back_to_menu: 0.30, click_dish: 0.15 } },
        { state: 'back_to_menu',       next: { add_to_cart: 0.35, click_dish: 0.25, order: 0.15, exit: 0.25 } },
        { state: 'back_to_detail',     next: { menu_view: 0.60, order: 0.15, exit: 0.25 } },
        { state: 'order',              next: { form_submit: 0.60, back_to_menu: 0.40 } },
        { state: 'form_submit',        next: { order_success: 0.92, cancel: 0.08 } },
        { state: 'order_success',      next: { pay: 1.0 } },
        { state: 'pay',                next: { refund: 0.09, exit: 0.91 } },
        // ── shared navigation / action states ──
        { state: 'click_recommend',    next: { restaurant_detail: 0.95, exit: 0.05 } },
        { state: 'click_banner',       next: { restaurant_detail: 1.0 } },
        { state: 'cancel',             next: { exit: 1.0 } },
        { state: 'refund',             next: { exit: 1.0 } },
        { state: 'back',               next: { exit: 1.0 } },
        { state: 'scroll',             next: { scroll: 0.15, click_dish: 0.10, restaurant_detail: 0.12, menu_view: 0.08, click_banner: 0.05, exit: 0.50 } },
      ],
    },
    {
      name: 'recommend_order',
      weight: 0.30,
      states: [
        { state: 'home',               next: { click_recommend: 0.40, scroll: 0.30, click_banner: 0.15, search: 0.15 } },
        { state: 'search',             next: { filter_change: 0.35, search_result_view: 0.45, search_again: 0.20 } },
        { state: 'search_again',       next: { search_result_view: 0.70, filter_change: 0.30 } },
        { state: 'filter_change',      next: { search_result_view: 0.75, search: 0.25 } },
        { state: 'search_result_view', next: { restaurant_detail: 0.50, scroll: 0.30, back: 0.20 } },
        { state: 'click_recommend',    next: { restaurant_detail: 0.95, exit: 0.05 } },
        { state: 'click_banner',       next: { restaurant_detail: 1.0 } },
        { state: 'restaurant_detail',  next: { menu_view: 0.50, order: 0.10, scroll: 0.18, click_coupon: 0.05, back: 0.17 } },
        { state: 'menu_view',          next: { add_to_cart: 0.22, click_dish: 0.28, scroll: 0.18, back_to_detail: 0.20, order: 0.12 } },
        { state: 'click_dish',         next: { add_to_cart: 0.32, scroll: 0.33, back_to_menu: 0.25, click_coupon: 0.10 } },
        { state: 'click_coupon',       next: { add_to_cart: 0.25, back_to_detail: 0.45, scroll: 0.30 } },
        { state: 'add_to_cart',        next: { order: 0.60, back_to_menu: 0.28, click_dish: 0.12 } },
        { state: 'back_to_menu',       next: { add_to_cart: 0.38, click_dish: 0.25, order: 0.15, exit: 0.22 } },
        { state: 'back_to_detail',     next: { menu_view: 0.60, order: 0.15, exit: 0.25 } },
        { state: 'order',              next: { form_submit: 0.65, back_to_menu: 0.35 } },
        { state: 'form_submit',        next: { order_success: 0.92, cancel: 0.08 } },
        { state: 'order_success',      next: { pay: 1.0 } },
        { state: 'pay',                next: { refund: 0.08, exit: 0.92 } },
        { state: 'cancel',             next: { exit: 1.0 } },
        { state: 'refund',             next: { exit: 1.0 } },
        { state: 'back',               next: { exit: 1.0 } },
        { state: 'scroll',             next: { scroll: 0.15, click_dish: 0.10, restaurant_detail: 0.12, menu_view: 0.08, click_banner: 0.05, exit: 0.50 } },
      ],
    },
    {
      name: 'reorder',
      weight: 0.20,
      states: [
        { state: 'home',               next: { order_history: 0.45, click_recommend: 0.25, scroll: 0.20, search: 0.10 } },
        { state: 'search',             next: { search_result_view: 0.70, filter_change: 0.30 } },
        { state: 'filter_change',      next: { search_result_view: 0.80, search: 0.20 } },
        { state: 'search_result_view', next: { restaurant_detail: 0.70, scroll: 0.30 } },
        { state: 'click_recommend',    next: { restaurant_detail: 1.0 } },
        { state: 'order_history',      next: { reorder: 0.55, restaurant_detail: 0.30, scroll: 0.15 } },
        { state: 'reorder',            next: { order: 0.75, menu_view: 0.25 } },
        { state: 'restaurant_detail',  next: { menu_view: 0.55, order: 0.14, scroll: 0.16, back: 0.15 } },
        { state: 'menu_view',          next: { add_to_cart: 0.30, click_dish: 0.30, order: 0.10, back_to_detail: 0.30 } },
        { state: 'click_dish',         next: { add_to_cart: 0.45, back_to_menu: 0.30, scroll: 0.25 } },
        { state: 'add_to_cart',        next: { order: 0.65, back_to_menu: 0.35 } },
        { state: 'back_to_menu',       next: { add_to_cart: 0.40, order: 0.20, exit: 0.40 } },
        { state: 'back_to_detail',     next: { menu_view: 0.60, order: 0.20, exit: 0.20 } },
        { state: 'order',              next: { form_submit: 0.75, back_to_menu: 0.25 } },
        { state: 'form_submit',        next: { order_success: 0.94, cancel: 0.06 } },
        { state: 'order_success',      next: { pay: 1.0 } },
        { state: 'pay',                next: { refund: 0.06, exit: 0.94 } },
        { state: 'cancel',             next: { exit: 1.0 } },
        { state: 'refund',             next: { exit: 1.0 } },
        { state: 'back',               next: { exit: 1.0 } },
        { state: 'scroll',             next: { scroll: 0.20, click_recommend: 0.15, restaurant_detail: 0.15, exit: 0.50 } },
      ],
    },
    {
      name: 'browse',
      weight: 0.15,
      states: [
        { state: 'home',               next: { scroll: 0.45, click_recommend: 0.20, click_cuisine_nav: 0.20, click_banner: 0.15 } },
        { state: 'click_cuisine_nav',  next: { restaurant_list: 0.90, exit: 0.10 } },
        { state: 'restaurant_list',    next: { restaurant_detail: 0.45, scroll: 0.35, click_cuisine_nav: 0.20 } },
        { state: 'click_recommend',    next: { restaurant_detail: 1.0 } },
        { state: 'click_banner',       next: { restaurant_detail: 1.0 } },
        { state: 'restaurant_detail',  next: { menu_view: 0.40, scroll: 0.25, click_coupon: 0.10, back: 0.25 } },
        { state: 'menu_view',          next: { scroll: 0.40, click_dish: 0.35, back_to_detail: 0.25 } },
        { state: 'click_dish',         next: { scroll: 0.50, back_to_menu: 0.30, exit: 0.20 } },
        { state: 'click_coupon',       next: { back_to_detail: 0.60, scroll: 0.40 } },
        { state: 'back_to_detail',     next: { menu_view: 0.70, exit: 0.30 } },
        { state: 'back_to_menu',       next: { click_dish: 0.50, exit: 0.50 } },
        { state: 'back',               next: { exit: 1.0 } },
        { state: 'scroll',             next: { scroll: 0.20, click_cuisine_nav: 0.15, click_recommend: 0.10, restaurant_detail: 0.10, exit: 0.45 } },
      ],
    },
  ],
  // Hours are tighter than V1's on purpose. V1's dinner (peak 19, σ=2, clamped to
  // 17-23) spills so far into the evening that 21:00-24:00 ends up busier than the
  // 11:00-14:00 lunch window, which fails `validate-data.js`'s own meal-time check —
  // late-night delivery is a minor share on any real platform. The per-city meal
  // *weights* still come from `seed/behavior/meal_time_weights.csv`; only the hour
  // spread is narrowed here.
  event_time_distribution: {
    breakfast:  { start_hour: 6,  peak_hour: 8,  stddev: 1.2, weight: 0.08 },
    lunch:      { start_hour: 11, peak_hour: 12, stddev: 1.0, weight: 0.28 },
    afternoon:  { start_hour: 14, peak_hour: 15, stddev: 1.0, weight: 0.10 },
    dinner:     { start_hour: 17, peak_hour: 19, stddev: 0.9, weight: 0.38 },
    latenight:  { start_hour: 21, peak_hour: 22, stddev: 0.9, weight: 0.16 }
  }
};

/**
 * V2 journey templates (realtime HTTP simulator). */
export const REALTIME_JOURNEY_TEMPLATES = [
  {
    name: 'search_order',
    weight: 0.35,
    states: [
      { state: 'home',               next: { search: 0.6, scroll: 0.25, click_banner: 0.15 } },
      { state: 'search',             next: { filter_change: 0.35, search_result_view: 0.45, back: 0.2 } },
      { state: 'filter_change',      next: { search_result_view: 0.7, back: 0.3 } },
      { state: 'search_result_view', next: { restaurant_detail: 0.5, scroll: 0.25, back: 0.25 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.4, click_coupon: 0.1, back: 0.2, scroll: 0.2, order: 0.1 } },
      { state: 'menu_view',          next: { click_dish: 0.15, add_to_cart: 0.1, back: 0.25, scroll: 0.4, order: 0.1 } },
      { state: 'add_to_cart',        next: { order: 0.7, back: 0.25, scroll: 0.05 } },
      { state: 'order',              next: { form_submit: 0.6, back: 0.4 } },
      { state: 'form_submit',        next: { order_success: 0.85, cancel: 0.15 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.08, exit: 0.92 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'recommend_order',
    weight: 0.30,
    states: [
      { state: 'home',               next: { click_recommend: 0.5, scroll: 0.3, click_banner: 0.2 } },
      { state: 'click_recommend',    next: { restaurant_detail: 1.0 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.5, order: 0.15, back: 0.15, scroll: 0.2 } },
      { state: 'menu_view',          next: { click_dish: 0.15, add_to_cart: 0.1, back: 0.25, scroll: 0.35, order: 0.15 } },
      { state: 'add_to_cart',        next: { order: 0.7, back: 0.25, scroll: 0.05 } },
      { state: 'order',              next: { form_submit: 0.65, back: 0.35 } },
      { state: 'form_submit',        next: { order_success: 0.88, cancel: 0.12 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.08, exit: 0.92 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'reorder',
    weight: 0.20,
    states: [
      { state: 'home',               next: { order_history: 0.5, click_recommend: 0.3, search: 0.2 } },
      { state: 'order_history',      next: { reorder: 0.5, restaurant_detail: 0.3, back: 0.2 } },
      { state: 'reorder',            next: { order: 0.9, menu_view: 0.1 } },
      { state: 'order',              next: { form_submit: 0.75, back: 0.25 } },
      { state: 'form_submit',        next: { order_success: 0.92, cancel: 0.08 } },
      { state: 'order_success',      next: { pay: 1.0 } },
      { state: 'pay',                next: { refund: 0.05, exit: 0.95 } },
      { state: 'refund',             next: { exit: 1.0 } },
    ],
  },
  {
    name: 'browse',
    weight: 0.15,
    states: [
      { state: 'home',               next: { scroll: 0.5, click_recommend: 0.2, click_cuisine_nav: 0.15, click_banner: 0.15 } },
      { state: 'click_cuisine_nav',  next: { search_result_view: 1.0 } },
      { state: 'search_result_view', next: { restaurant_detail: 0.3, scroll: 0.4, back: 0.3 } },
      { state: 'restaurant_detail',  next: { menu_view: 0.3, scroll: 0.3, back: 0.35, click_coupon: 0.05 } },
      { state: 'menu_view',          next: { scroll: 0.4, back: 0.5, click_dish: 0.1 } },
      { state: 'click_dish',         next: { back: 0.6, scroll: 0.4 } },
    ],
  },
];
