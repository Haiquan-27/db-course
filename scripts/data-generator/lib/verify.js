/**
 * @fileoverview Realism + integrity checks on a *published* dataset.
 *
 * `tests/offline/*` protects what the generator produces; this protects what ended up
 * on disk after a multi-hour, multi-pod run — a truncated shard, a shard that was
 * overwritten with a gap fill, or a table that came out empty all look fine to a
 * checksum check.
 *
 * The thresholds are the ones `validate-data.js` already applies to a live system's
 * MySQL tables (top-5% share 30-50%, lunch orders > late-night, top cities in tier-1,
 * 火锅 priced above 快餐), so the CSV dataset is held to the same bar as the running
 * platform.
 *
 * Everything is computed on a bounded sample: `standard` is 2.15 B event rows and the
 * point of `verify` is to be cheap enough to run after every generation.
 */

import fs from 'node:fs';
import path from 'node:path';
import { createGunzip } from 'node:zlib';
import { parse } from 'csv-parse';

/** Default cap on rows read per table. */
export const SAMPLE_ROWS = 200000;

/** Cap on the id sets used for referential integrity. */
export const ID_CAP = 2000000;

/**
 * How many clicks to resolve against the impression table.
 *
 * Each click lands roughly `1/CTR` impressions into the file, so resolving N clicks
 * means reading ~N/CTR impression rows. At the dataset's ~2.7% CTR that makes 20k
 * clicks a ~750k-row read — enough to catch a broken id mapping (which shows up as
 * ~100% unresolved) without pulling hundreds of MB off disk on every run.
 */
export const AD_CLICK_SAMPLE = 20000;

const pct = (x) => `${(x * 100).toFixed(1)}%`;

/**
 * Stream one CSV file, stopping after `limit` rows.
 *
 * Streaming (rather than `readFileSync` + `parse`) is what keeps `verify` usable
 * against the `standard` profile: a single `menu_items` shard decompresses to hundreds
 * of MB, and `csv-parse`'s `to_line` lets us stop reading early instead of holding all
 * of it.
 *
 * @param {string} file - Path to a `.csv` or `.csv.gz`.
 * @param {object} [opts] - Options.
 * @param {number} [opts.limit] - Maximum data rows to read.
 * @param {string[]} [opts.columns] - Columns to keep per row (default: all).
 * @returns {Promise<{rows: object[], truncated: boolean}>} Rows and whether the cap hit.
 */
function streamCsv(file, { limit = SAMPLE_ROWS, columns = null } = {}) {
  return new Promise((resolve, reject) => {
    const rows = [];
    let truncated = false;
    const raw = fs.createReadStream(file);
    const src = file.endsWith('.gz') ? raw.pipe(createGunzip()) : raw;
    const parser = parse({ columns: true, skip_empty_lines: true, to_line: limit + 1 });
    parser.on('data', (row) => {
      if (rows.length >= limit) { truncated = true; return; }
      if (columns) {
        const picked = {};
        for (const c of columns) picked[c] = row[c];
        rows.push(picked);
      } else {
        rows.push(row);
      }
    });
    parser.on('end', () => resolve({ rows, truncated }));
    parser.on('error', reject);
    src.on('error', reject);
    src.pipe(parser);
  });
}

/**
 * Read a table: every shard writes at most one file per table, so the first file is
 * the whole table for that shard.
 *
 * @param {string} root - Dataset root.
 * @param {object[]} files - Manifest file entries for the table.
 * @param {object} [opts] - `{ limit, columns }`.
 * @returns {Promise<{rows: object[], truncated: boolean}>} Rows and truncation flag.
 */
async function readTable(root, files, opts = {}) {
  if (!files || files.length === 0) return { rows: [], truncated: false };
  return streamCsv(path.join(root, files[0].path), opts);
}

/** Exact row count of a table, from the manifest (not from a truncated sample). */
function tableRows(manifest, table) {
  const t = manifest.tables && manifest.tables[table];
  return t && typeof t.rows === 'number' ? t.rows : 0;
}

/** Collect one column into a set, streaming the whole file up to `cap` rows. */
async function collectIds(root, files, column, { cap = ID_CAP } = {}) {
  const { rows, truncated } = await readTable(root, files, { limit: cap, columns: [column] });
  const set = new Set();
  for (const r of rows) set.add(r[column]);
  return { ids: set, truncated };
}

/** Menu items are numbered `dish_(restSeq * 64 + k)`, k < 64 — see `buildMenuForRestaurant`. */
const ITEMS_PER_RESTAURANT_CAPACITY = 64;

/**
 * The whole dimension catalogue, rebuilt from the generator's own inputs.
 *
 * A shard writes only its own slice of `restaurants` and `menu_items` — `cmdGenerate`
 * slices them with the same `sliceRange` it uses for users — but the *facts* reference
 * the entire catalogue: `createDayContext` is handed every restaurant, so a shard's
 * orders name dishes belonging to the other seven. Every join from a fact to a
 * dimension therefore loses 7/8 of its rows on a shard. Measured on an 8-shard run:
 * 92% of order lines "referenced an unknown menu item", 53% of sampled events "named an
 * unknown restaurant", and the 火锅/快餐 price check read 快餐 as ¥0 merely because no
 * 快餐 restaurant fell inside that slice. `verify` can never exit 0 on a shard — which
 * means the 8-shard `standard` job, the one that produces the published dataset, could
 * never pass its own gate and would upload nothing.
 *
 * The alternative — skip the cross-shard checks — would leave the one dataset that
 * matters unchecked. The catalogue is a pure function of (seed, restaurant scale, geo,
 * dish seeds), all recorded in the manifest, so rebuilding it is a few seconds and the
 * checks keep their teeth.
 *
 * Item ids are `dish_(restSeq * 64 + k)`, so membership needs the menu *size* of each
 * restaurant, not a set of a million id strings: one pass, one `Uint16Array`.
 *
 * @param {object} manifest - Parsed manifest of a shard.
 * @returns {Promise<object>} `{ restaurants, itemsPerRestaurant, cuisinePrice, cityCount }`.
 */
async function fullCatalog(manifest) {
  const [{ loadAllSeedData }, { buildRestaurants, buildMenuForRestaurant }, { dirtyPolicy }] = await Promise.all([
    import('./geo.js'),
    import('./catalog.js'),
    import('./dirty.js'),
  ]);
  const seedData = loadAllSeedData();
  const seed = manifest.seed;
  const scale = (manifest.restaurants && manifest.restaurants.scale) || 1;
  const policy = dirtyPolicy(manifest.dirty_profile);
  const restaurants = buildRestaurants({
    seed,
    scale,
    geo: seedData.geo,
    seeds: seedData.restaurantSeeds,
    ratingMissing: policy.ratingMissing,
  });

  const expected = manifest.restaurants && manifest.restaurants.count;
  if (expected && restaurants.length !== expected) {
    // If this fires, the inputs no longer reproduce the dataset and every check below
    // would be measuring a catalogue the run never wrote — so fail loudly instead.
    throw new Error(`catalogue rebuild does not match the manifest: ${restaurants.length} restaurants, manifest says ${expected}`);
  }

  const itemsPerRestaurant = new Uint16Array(restaurants.length + 1);
  const cuisinePrice = new Map();
  const cityCount = new Map();
  for (const rest of restaurants) {
    cityCount.set(rest.city, (cityCount.get(rest.city) || 0) + 1);
    const menu = buildMenuForRestaurant(rest, seedData.dishesByCuisine, seed);
    itemsPerRestaurant[rest.seq] = menu.length;
    const acc = cuisinePrice.get(rest.cuisine) || { n: 0, sum: 0 };
    for (const m of menu) {
      acc.n++;
      acc.sum += Number(m.price);
    }
    cuisinePrice.set(rest.cuisine, acc);
  }
  return { restaurants, itemsPerRestaurant, cuisinePrice, cityCount };
}

/** Does the rebuilt catalogue contain this `restaurant_id`? */
function catalogHasRestaurant(catalog, id) {
  const m = /^r_(\d+)$/.exec(id || '');
  if (!m) return false;
  const seq = Number(m[1]);
  return seq >= 1 && seq <= catalog.restaurants.length;
}

/** Does the rebuilt catalogue contain this `item_id`? */
function catalogHasItem(catalog, id) {
  const m = /^dish_(\d+)$/.exec(id || '');
  if (!m) return false;
  const seq = Number(m[1]) - 1;
  const restSeq = Math.floor(seq / ITEMS_PER_RESTAURANT_CAPACITY);
  if (restSeq < 1 || restSeq >= catalog.itemsPerRestaurant.length) return false;
  return seq - restSeq * ITEMS_PER_RESTAURANT_CAPACITY < catalog.itemsPerRestaurant[restSeq];
}

/**
 * Run every check against a dataset root.
 *
 * Call this **per shard**, on the directory a single pod wrote. The dimension tables are
 * sharded alongside the facts, so anything that joins a fact to `restaurants` or
 * `menu_items` has to use the rebuilt catalogue (`fullCatalog`) rather than the shard's
 * own 1/8 of those files — otherwise every cross-shard reference reads as an orphan.
 * The relations that are shard-local by construction (`orders→users`,
 * `order_items→orders`, `reviews→orders`, `clicks→impressions`) are still checked
 * against what is actually on disk, which is where a truncated file shows up.
 *
 * @param {string} root - Dataset root directory.
 * @param {object} manifest - Parsed `manifest.json`.
 * @param {object} [opts] - Options.
 * @param {number} [opts.rows] - Row cap per table.
 * @param {number} [opts.eventDts] - How many dt partitions to read (default 3).
 * @returns {Promise<{results: Array<{name: string, passed: boolean, details: string}>}>} Findings.
 */
export async function verifyRealism(root, manifest, opts = {}) {
  const results = [];
  const add = (name, passed, details) => results.push({ name, passed, details });
  const filesOf = (table) => (manifest.tables[table] ? manifest.tables[table].files : []);
  const limit = opts.rows ?? SAMPLE_ROWS;

  // A shard holds 1/8 of the catalogue but its facts reference all of it; see fullCatalog.
  const sharded = Boolean(manifest.shard && manifest.shard.count > 1);
  const catalog = sharded ? await fullCatalog(manifest) : null;

  // Events are day-partitioned, so sample the first few days rather than the whole
  // range: the shape of the day is the same on every one of them.
  const perDay = Math.ceil(limit / Math.max(1, opts.eventDts || 3));
  const eventFiles = filesOf('events').slice(0, opts.eventDts || 3);
  const eventChunks = await Promise.all(eventFiles.map((f) => streamCsv(path.join(root, f.path), { limit: perDay })));
  const events = eventChunks.flatMap((c) => c.rows);

  const orders = (await readTable(root, filesOf('orders'), { limit })).rows;
  const orderItems = (await readTable(root, filesOf('order_items'), { limit })).rows;
  const reviews = (await readTable(root, filesOf('reviews'), { limit })).rows;
  // Only the file-based joins need these (the single-shard case); on a shard both come
  // from the rebuilt catalogue, and reading 1/8 of a table would just waste the cap.
  const menuItems = catalog ? [] : (await readTable(root, filesOf('menu_items'), { limit })).rows;
  const restaurants = catalog ? [] : (await readTable(root, filesOf('restaurants'), { limit })).rows;

  // NOTE: the ad tables are deliberately *not* read here at the sample cap — check 5
  // needs the whole-table counts from the manifest and its own sized read.

    // ── 1. Power law (validate-data.js: top 5% of users own 30-50% of events) ──
  {
    const perUser = new Map();
    for (const e of events) perUser.set(e.user_id, (perUser.get(e.user_id) || 0) + 1);
    const counts = [...perUser.values()].sort((a, b) => b - a);
    const total = counts.reduce((a, b) => a + b, 0);
    const top = counts.slice(0, Math.max(1, Math.ceil(counts.length * 0.05))).reduce((a, b) => a + b, 0);
    const share = total > 0 ? top / total : 0;
    add(
      'Power-law activity',
      counts.length > 100 && share > 0.3 && share < 0.5,
      `top 5% of ${counts.length} users own ${pct(share)} of sampled events (target 30-50%)`
    );
  }

  // ── 2. Meal-time shape (validate-data.js: lunch > late night) ──
  {
    const hourOf = (e) => Number(e.event_time.slice(11, 13));
    const submits = events.filter((e) => e.element_id === 'submit-order-btn');
    const lunch = submits.filter((e) => hourOf(e) >= 11 && hourOf(e) < 14).length;
    const late = submits.filter((e) => hourOf(e) >= 21).length;
    add('Lunch orders outnumber late-night', submits.length > 0 && lunch > late, `lunch ${lunch} vs late-night ${late} (of ${submits.length} submits)`);
  }

  // ── 3. City density (top cities must be tier-1/tier-2) ──
  {
    const byCity = catalog ? catalog.cityCount : new Map();
    if (!catalog) for (const r of restaurants) byCity.set(r.city, (byCity.get(r.city) || 0) + 1);
    const top = [...byCity.entries()].sort((a, b) => b[1] - a[1]).slice(0, 10).map(([c]) => c);
    const tier1 = new Set(['北京', '上海', '广州', '深圳', '成都', '杭州', '重庆', '武汉', '西安', '南京', '天津', '苏州', '长沙', '郑州']);
    const hits = top.filter((c) => tier1.has(c)).length;
    add('Top cities are first-tier', top.length >= 5 && hits >= 5, `${hits}/${top.length} of the busiest cities are tier-1: ${top.slice(0, 5).join(' ')}`);
  }

  // ── 4. Price by cuisine (validate-data.js: 火锅 priced above 快餐) ──
  {
    // On a shard the local `menu_items` file is 1/8 of the catalogue, so a cuisine can
    // read as ¥0 purely for having no restaurant inside this slice (measured: 快餐).
    // The rebuilt catalogue answers the same question over the whole of it.
    let sums = catalog ? catalog.cuisinePrice : null;
    if (!sums) {
      sums = new Map();
      const cuisineOf = new Map(restaurants.map((r) => [r.restaurant_id, r.cuisine]));
      for (const m of menuItems) {
        const cuisine = cuisineOf.get(m.restaurant_id);
        if (!cuisine) continue;
        const acc = sums.get(cuisine) || { n: 0, sum: 0 };
        acc.n++; acc.sum += Number(m.price);
        sums.set(cuisine, acc);
      }
    }
    const avg = (c) => (sums.has(c) ? sums.get(c).sum / sums.get(c).n : 0);
    add('火锅 priced above 快餐', avg('火锅') > avg('快餐') && avg('快餐') > 0, `火锅 ${avg('火锅').toFixed(1)} vs 快餐 ${avg('快餐').toFixed(1)}`);
  }

  // ── 5. The ad funnel is coherent ──
  // Both the rate and the resolution are computed against the *whole* table, not the
  // sampled rows: `impressions` above is capped at 200k rows, so dividing the full
  // click file by it reported a CTR ~10x too high and left nine clicks in ten pointing
  // at an impression that was simply never read.
  {
    const impressionsTotal = tableRows(manifest, 'ad_impressions');
    const clicksTotal = tableRows(manifest, 'ad_clicks');
    const ctr = impressionsTotal > 0 ? clicksTotal / impressionsTotal : 0;

    const sampled = (await readTable(root, filesOf('ad_clicks'), { limit: AD_CLICK_SAMPLE })).rows;
    // Read far enough into the impressions to cover the clicks we sampled (the two
    // files are written in the same traversal, so click n sits near impression n/CTR).
    const need = ctr > 0 ? Math.ceil((sampled.length / ctr) * 1.05) + 1000 : impressionsTotal;
    const shown = await readTable(root, filesOf('ad_impressions'), { limit: Math.min(need, ID_CAP), columns: ['impression_id'] });
    const coveredAll = shown.rows.length >= impressionsTotal;
    const seen = new Set(shown.rows.map((r) => r.impression_id));
    const unresolved = sampled.filter((c) => !seen.has(c.impression_id)).length;

    // Every click must resolve when the whole table was read; when the read stopped
    // short of the end, a handful of late clicks legitimately fall past it — a broken
    // id mapping reads as ~100% unresolved instead, so the bar still has teeth.
    const tolerance = coveredAll ? 0 : Math.max(1, Math.floor(sampled.length * 0.01));
    add(
      'Ad clicks resolve to an impression',
      sampled.length > 0 && unresolved <= tolerance,
      `${clicksTotal.toLocaleString()} clicks on ${impressionsTotal.toLocaleString()} impressions (CTR ${pct(ctr)}); ` +
        `${unresolved}/${sampled.length} sampled clicks unresolved` +
        (coveredAll ? '' : ` (impressions read: ${pct(shown.rows.length / Math.max(1, impressionsTotal))})`)
    );
  }

  // ── 6. Clicks carry heat-map coordinates ──
  {
    const clicksInEvents = events.filter((e) => e.event_name === 'click');
    let ok = 0;
    for (const e of clicksInEvents) {
      const p = JSON.parse(e.properties || '{}');
      if (p.click_x !== undefined && p.click_y !== undefined && p.viewport_width > 0) ok++;
    }
    add('Click events carry coordinates', clicksInEvents.length > 0 && ok === clicksInEvents.length, `${ok}/${clicksInEvents.length} click events have click_x/click_y + viewport`);
  }

  // ── 7. Referential integrity ──
  // The referenced ids are collected with a much larger cap than the sampled rows:
  // a 200k row sample of orders can easily point at a user that appears late in the
  // users file, which would read as a false orphan.
  {
    const [usersIds, orderIds] = await Promise.all([
      collectIds(root, filesOf('users'), 'user_id'),
      collectIds(root, filesOf('orders'), 'order_id'),
    ]);
    // `restaurants` and `menu_items` are the two cross-shard relations: on a shard the
    // referenced entity belongs to another pod's slice, so both the id sets and the
    // reads that build them are replaced by the rebuilt catalogue.
    const [restaurantIds, menuIds] = catalog
      ? [null, null]
      : await Promise.all([
          collectIds(root, filesOf('restaurants'), 'restaurant_id'),
          collectIds(root, filesOf('menu_items'), 'item_id'),
        ]);
    const joinedItems = catalog ? catalog.restaurants.length : menuIds.ids.size;

    const problems = [];
    const truncated = [usersIds, orderIds, restaurantIds, menuIds].some((s) => s && s.truncated);
    const orphanOrders = orders.filter((o) => o.user_id && !usersIds.ids.has(o.user_id)).length;
    if (orphanOrders) problems.push(`${orphanOrders}/${orders.length} sampled orders with an unknown user`);
    const orphanLines = orderItems.filter((l) => !orderIds.ids.has(l.order_id)).length;
    if (orphanLines) problems.push(`${orphanLines}/${orderItems.length} order lines without an order`);
    const orphanReviews = reviews.filter((r) => !orderIds.ids.has(r.order_id)).length;
    if (orphanReviews) problems.push(`${orphanReviews}/${reviews.length} reviews without an order`);
    const orphanItemLines = orderItems.filter((l) => (catalog ? !catalogHasItem(catalog, l.item_id) : !menuIds.ids.has(l.item_id))).length;
    if (orphanItemLines) problems.push(`${orphanItemLines}/${orderItems.length} order lines referencing an unknown menu item`);
    const orphanEventRest = events.filter((e) => e.restaurant_id && (catalog ? !catalogHasRestaurant(catalog, e.restaurant_id) : !restaurantIds.ids.has(e.restaurant_id))).length;
    if (orphanEventRest) problems.push(`${orphanEventRest}/${events.length} sampled events naming an unknown restaurant`);

    add(
      'Referential integrity',
      problems.length === 0,
      problems.length === 0
        ? `orders→users (${usersIds.ids.size}), order_items→orders/menu_items (${joinedItems}${catalog ? ' in the rebuilt catalogue' : ''}), reviews→orders, events→restaurants all resolve${truncated ? ' within the id cap' : ''}`
        : problems.join('; ')
    );
  }

  // ── 8. The dirty-data patterns are present but not dominant ──
  {
    const anon = events.filter((e) => e.user_id === '').length / Math.max(1, events.length);
    const refunded = orders.filter((o) => o.status === 'refunded');
    const negative = refunded.filter((o) => Number(o.actual_amount) <= 0).length;
    add('Anonymous sessions are a minority', anon > 0.05 && anon < 0.3, `${pct(anon)} of sampled events have no user_id`);
    add(
      'Refunded orders carry a credit',
      refunded.length === 0 || negative / refunded.length > 0.9,
      `${negative}/${refunded.length} refunded orders have a non-positive amount`
    );
  }

  return { results };
}

/** Render findings as a PASS/FAIL table. */
export function formatFindings(results) {
  return results.map((r) => `  ${r.passed ? 'PASS' : 'FAIL'}  ${r.name.padEnd(38)} ${r.details}`).join('\n');
}
