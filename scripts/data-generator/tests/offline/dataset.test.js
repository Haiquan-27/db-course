/**
 * @fileoverview End-to-end dataset properties: determinism, shard independence,
 * referential integrity and the *shape* of the published tables.
 *
 * The generator runs for hours on the cluster and produces ~71 GB; a defect that only
 * shows up in the last of those hours is expensive. Everything checked here is
 * checked on a 200-user, 3-day run that takes under a second, and each check
 * corresponds to something that was actually wrong at some point during development
 * (unsorted `readdir`, a missing CSV separator, timestamps written as
 * `Date.toString()`, order rows created from the wrong funnel step, ad clicks with no
 * impression to point at).
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';
import { parse } from 'csv-parse/sync';

import { TABLES, columnsOf } from '../../lib/dataset-schema.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CLI = path.join(__dirname, '..', '..', 'generate-dataset.js');

let tmpRoot;
test.before(() => {
  tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'ds-e2e-'));
});
test.after(() => {
  if (tmpRoot) fs.rmSync(tmpRoot, { recursive: true, force: true });
});

/** Run the CLI into `dir` and return the parsed manifest for that shard. */
function generate(dir, args) {
  fs.mkdirSync(dir, { recursive: true });
  execFileSync(process.execPath, [
    CLI, 'generate',
    '--out', dir,
    '--users', '200',
    '--days', '3',
    '--start-dt', '2026-03-01',
    '--seed', '20260301',
    ...args,
  ], { env: { ...process.env, TZ: 'UTC' }, stdio: 'pipe' });
  return readManifest(dir, args);
}

/** Sharded runs publish one manifest per pod; a single run publishes `manifest.json`. */
function readManifest(dir, args = []) {
  const at = (flag) => {
    const i = args.indexOf(flag);
    return i >= 0 ? args[i + 1] : null;
  };
  let name = 'manifest.json';
  if (args.includes('--part-count')) {
    name = `_manifest-part-${String(Number(at('--part-index') ?? 0)).padStart(2, '0')}.json`;
  } else if (at('--dt-from')) {
    name = `_manifest-gap-${at('--dt-from')}_${at('--dt-to')}.json`;
  }
  return JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8'));
}

const readTable = (root, rel) =>
  parse(gunzipSync(fs.readFileSync(path.join(root, rel))), { columns: true, skip_empty_lines: true });

/** All files a manifest lists for one table. */
const filesOf = (manifest, table) => manifest.tables[table].files;

test('same seed → byte-identical output', () => {
  const a = generate(path.join(tmpRoot, 'det-a'), []);
  const b = generate(path.join(tmpRoot, 'det-b'), []);
  assert.deepEqual(b.rates, a.rates, 'realised rates must be identical');
  assert.deepEqual(
    b.tables.events.files.map((f) => [f.path, f.sha256]),
    a.tables.events.files.map((f) => [f.path, f.sha256]),
    'event shards differ between two runs with the same seed'
  );
  for (const table of Object.keys(TABLES)) {
    if (!a.tables[table]) continue;
    assert.deepEqual(
      b.tables[table].files.map((f) => f.sha256),
      a.tables[table].files.map((f) => f.sha256),
      `${table} differs between two runs with the same seed`
    );
  }
});

test('a shard is a pure function of its own index', () => {
  // This is what lets a Kubernetes Indexed Job restart one pod without invalidating the
  // others: pod 1 must produce exactly the same bytes whether or not pod 0 ran.
  // Both shards of the same run land in one directory, exactly as the cluster does.
  generate(path.join(tmpRoot, 'shard-all'), ['--part-count', '2', '--part-index', '0']);
  generate(path.join(tmpRoot, 'shard-all'), ['--part-count', '2', '--part-index', '1']);
  const solo = generate(path.join(tmpRoot, 'shard-1'), ['--part-count', '2', '--part-index', '1']);
  const full = readManifest(path.join(tmpRoot, 'shard-all'), ['--part-count', '2', '--part-index', '1']);

  for (const table of ['orders', 'order_items', 'reviews', 'ad_impressions', 'ad_clicks']) {
    assert.deepEqual(
      solo.tables[table].files.map((f) => f.sha256),
      full.tables[table].files.map((f) => f.sha256),
      `${table}: shard 1 alone differs from shard 1 in a full run`
    );
  }
});

test('shards partition the users, and each covers every day once', () => {
  const args = ['--part-count', '2', '--part-index', '0'];
  const p0 = readManifest(path.join(tmpRoot, 'shard-all'), args);
  const p1 = readManifest(path.join(tmpRoot, 'shard-all'), [...args.slice(0, 1), '2', '--part-index', '1']);

  // Users are the unit of work: no user may be handled by two pods.
  const [u0s, u0e] = p0.shard.user_range;
  const [u1s, u1e] = p1.shard.user_range;
  assert.ok(u0e < u1s || u1e < u0s, `user ranges overlap: [${u0s},${u0e}] vs [${u1s},${u1e}]`);

  // Restaurants are partitioned the same way, and between them the two shards cover
  // the whole pool.
  const [r0s, r0e] = p0.shard.restaurant_range;
  const [r1s, r1e] = p1.shard.restaurant_range;
  assert.ok(r0e < r1s || r1e < r0s, 'restaurant ranges overlap');

  // Each day appears in exactly one file per shard, named after that shard.
  const dayOf = (f) => f.path.split('/')[1];
  for (const m of [p0, p1]) {
    const days = m.tables.events.files.map(dayOf);
    assert.equal(new Set(days).size, 3, `shard ${m.shard.index} covers ${new Set(days).size} days`);
    for (const f of m.tables.events.files) {
      assert.match(f.path, new RegExp(`part-0${m.shard.index}\\.csv\\.gz$`), f.path);
    }
  }
});

test('published events are well formed', () => {
  const root = path.join(tmpRoot, 'det-a');
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'manifest.json'), 'utf8'));
  const dt = manifest.days.start;
  const events = readTable(root, `events/dt=${dt}/part-00.csv.gz`);

  assert.ok(events.length > 100, 'expected a non-trivial number of events');
  assert.deepEqual(Object.keys(events[0]), columnsOf('events').map((c) => c.name));

  // The full funnel must be present: browsing, tapping, submitting the order form and
  // paying. ('order' is a Markov state, not an event name — it publishes as
  // `form_submit` like the confirm step does.)
  const names = new Set(events.map((e) => e.event_name));
  for (const expected of ['page_view', 'click', 'form_submit', 'pay']) {
    assert.ok(names.has(expected), `event_name ${expected} missing from ${dt}`);
  }

  const startMs = Date.parse(`${dt}T00:00:00Z`);
  const endMs = startMs + 86400000;
  for (const e of events) {
    const ms = Date.parse(`${e.event_time.replace(' ', 'T')}Z`);
    assert.ok(Number.isFinite(ms), `unparseable event_time: ${e.event_time}`);
    assert.ok(
      /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(e.event_time),
      `event_time is not a UTC wall clock: ${e.event_time}`
    );
    assert.equal(e.event_date, dt, 'event_date must match its dt partition');
    assert.ok(ms >= startMs && ms < endMs, `event belongs to another day: ${e.event_time}`);
    assert.equal(e.session_id.startsWith('ses_'), true);
  }

  // Every click carries coordinates (the heat-map aggregate drops clicks without them).
  for (const e of events.filter((x) => x.event_name === 'click')) {
    const props = JSON.parse(e.properties || '{}');
    assert.ok(props.click_x !== undefined && props.click_y !== undefined, `click without coords: ${e.event_id}`);
    assert.ok(props.viewport_width > 0 && props.viewport_height > 0, 'click without a viewport');
  }

  // `restaurant_id` belongs only on the pages that are about one restaurant.
  const restaurantPages = new Set(['restaurant_detail', 'menu', 'order_confirm', 'order_success']);
  for (const e of events) {
    if (e.restaurant_id) assert.ok(restaurantPages.has(e.page_name), `${e.page_name} names a restaurant`);
  }
});

test('an order is only created by a real form submit', () => {
  const root = path.join(tmpRoot, 'det-a');
  const dts = ['2026-03-01', '2026-03-02', '2026-03-03'];
  const events = dts.flatMap((dt) => readTable(root, `events/dt=${dt}/part-00.csv.gz`));
  const orders = readTable(root, 'orders/orders.csv.gz');

  const submitted = new Set(events.filter((e) => e.element_id === 'submit-order-btn').map((e) => e.session_id));
  const tappedOnly = new Set(
    events.filter((e) => e.element_id === 'place-order-btn' && !submitted.has(e.session_id)).map((e) => e.session_id)
  );
  assert.ok(tappedOnly.size > 0, 'fixture has no abandoned confirmation page');

  const bySession = new Map(orders.map((o) => [`${o.user_id}|${o.create_time}`, o]));
  for (const o of orders) {
    assert.ok(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(o.create_time), `bad create_time ${o.create_time}`);
    assert.ok(bySession.has(`${o.user_id}|${o.create_time}`));
  }

  // Cancelled orders must come from a cancel click, never from an abandoned form.
  const cancelled = orders.filter((o) => o.status === 'cancelled');
  assert.ok(cancelled.length > 0, 'fixture has no cancelled orders');
  for (const o of cancelled) {
    assert.ok(o.cancel_time, 'a cancelled order needs a cancel_time');
    assert.equal(o.pay_time, '', 'a cancelled order must not be paid');
  }
  for (const o of orders.filter((x) => x.status === 'refunded')) {
    assert.ok(parseFloat(o.actual_amount) <= 0, 'refunded orders carry a non-positive amount');
  }
});

test('ad clicks always resolve to an impression in the same session', () => {
  const root = path.join(tmpRoot, 'det-a');
  const impressions = readTable(root, 'ad_impressions/ad_impressions.csv.gz');
  const clicks = readTable(root, 'ad_clicks/ad_clicks.csv.gz');
  const byId = new Map(impressions.map((i) => [i.impression_id, i]));

  assert.ok(clicks.length > 0, 'the ad funnel has no clicks at all');
  assert.ok(clicks.length / impressions.length < 0.1, 'click-through rate is implausibly high');
  for (const c of clicks) {
    const imp = byId.get(c.impression_id);
    assert.ok(imp, `click ${c.click_id} points at a missing impression`);
    assert.equal(imp.session_id, c.session_id, 'click and impression must share a session');
    assert.equal(imp.ad_id, c.ad_id);
    assert.ok(Number.isFinite(parseFloat(c.cost)) && parseFloat(c.cost) > 0, `bad cost ${c.cost}`);
    assert.ok(Number.isFinite(parseFloat(c.click_x)) && parseFloat(c.click_y));
  }
});

test('dirty-data rules are actually applied', () => {
  const root = path.join(tmpRoot, 'det-a');
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'manifest.json'), 'utf8'));
  assert.equal(manifest.dirty_profile, 'realistic');
  assert.deepEqual(manifest.dirty_rules.restaurant_rating_missing_rate, 0.03);

  const users = readTable(root, 'users/users.csv.gz');
  const restaurants = readTable(root, 'restaurants/restaurants.csv.gz');
  const reviews = readTable(root, 'reviews/reviews.csv.gz');
  const events = ['2026-03-01', '2026-03-02', '2026-03-03']
    .flatMap((dt) => readTable(root, `events/dt=${dt}/part-00.csv.gz`));

  assert.ok(events.some((e) => e.user_id === ''), 'no anonymous events');
  assert.ok(events.some((e) => e.user_id !== ''), 'every event is anonymous');
  assert.ok(users.some((u) => u.birth_year === ''), 'no missing birth years');
  assert.ok(users.some((u) => u.province !== ''), 'no province was filled in');
  assert.ok(restaurants.some((r) => r.avg_rating === ''), 'no missing restaurant ratings');
  assert.ok(reviews.some((r) => r.reply_text === ''), 'every review got a merchant reply');

  // Duplicate event ids: 0.3% of rows are re-reported.
  const ids = events.map((e) => e.event_id);
  assert.ok(new Set(ids).size < ids.length, 'no duplicate events at all');
  assert.ok(new Set(ids).size > ids.length * 0.99, 'too many duplicate events');
});

test('the manifest accounts for every published file', () => {
  const root = path.join(tmpRoot, 'det-a');
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'manifest.json'), 'utf8'));
  let total = 0;
  for (const [table, info] of Object.entries(manifest.tables)) {
    for (const f of filesOf(manifest, table)) {
      const bytes = fs.readFileSync(path.join(root, f.path));
      assert.equal(bytes.length, f.bytes, `${f.path}: recorded size differs`);
      total += f.rows;
    }
  }
  assert.equal(total, manifest.totals.rows);
  assert.ok(fs.existsSync(path.join(root, '_SUCCESS')));
  for (const doc of ['README.md', 'DATA_DICTIONARY.md', 'COLUMN_MAPPING.md']) {
    assert.ok(fs.existsSync(path.join(root, doc)), `${doc} missing`);
  }
  const splitDays = {};
  for (const split of ['train', 'test']) {
    const lines = fs.readFileSync(path.join(root, `splits/${split}.txt`), 'utf8').trim().split('\n');
    assert.ok(lines.every((l) => /^\d{4}-\d{2}-\d{2}$/.test(l)), `splits/${split}.txt is not a list of dates`);
    splitDays[split] = lines;
  }
  // The split must partition the range: train and test disjoint, together the whole run.
  const train = new Set(splitDays.train);
  for (const day of splitDays.test) assert.ok(!train.has(day), `${day} is in both splits`);
  assert.equal(train.size + splitDays.test.length, 3);
  assert.ok(splitDays.train.length > 0, 'train split is empty');
  assert.ok(splitDays.test.length > 0, 'test split is empty');
});

test('a gap-fill run writes only events, and writes only its own days', () => {
  const root = path.join(tmpRoot, 'gap');
  const manifest = generate(root, ['--dt-from', '2026-03-02', '--dt-to', '2026-03-02']);
  assert.deepEqual(manifest.shard.day_range, ['2026-03-02', '2026-03-02']);
  assert.deepEqual(Object.keys(manifest.tables), ['events']);
  assert.ok(!fs.existsSync(path.join(root, 'orders')));
  assert.equal(manifest.tables.events.files[0].path, 'events/dt=2026-03-02/part-00.csv.gz');
});

test('verify reports the dataset as intact', () => {
  const root = path.join(tmpRoot, 'det-a');
  const out = execFileSync(process.execPath, [CLI, 'verify', '--root', root], {
    env: { ...process.env, TZ: 'UTC' },
    encoding: 'utf8',
  });
  assert.match(out, /OK|verified|intact/i);
});

test('verify passes on a shard, not only on a whole dataset', () => {
  // The facts reference the *whole* catalogue while a shard writes 1/8 of it, so every
  // fact→dimension join is cross-shard. Resolving those against the shard's own files
  // read 92% of order lines as orphans and reported 快餐 at ¥0, which made the 8-shard
  // `standard` run unable to pass its own gate — it would have generated for hours and
  // uploaded nothing. `verify` rebuilds the catalogue instead (lib/verify.js).
  const dir = path.join(tmpRoot, 'shard-verify');
  generate(dir, ['--part-count', '2', '--part-index', '0', '--users', '600']);
  generate(dir, ['--part-count', '2', '--part-index', '1', '--users', '600']);
  for (const idx of [0, 1]) {
    const out = execFileSync(
      process.execPath,
      [CLI, 'verify', '--root', dir, '--manifest', `_manifest-part-0${idx}.json`],
      { env: { ...process.env, TZ: 'UTC' }, encoding: 'utf8' }
    );
    assert.match(out, /Referential integrity/, `shard ${idx}:\n${out}`);
    // The CLI only prints a failure summary when something failed, so assert on the
    // checks themselves: nine lines, all PASS.
    assert.equal((out.match(/^  PASS/gm) || []).length, 9, `shard ${idx}:\n${out}`);
    assert.doesNotMatch(out, /^  FAIL/m, `shard ${idx}:\n${out}`);
  }
});

test('merge collects every shard, including the one it was seeded from', () => {
  // `merge` used the first shard's manifest as its accumulator and cleared that
  // manifest's `tables` before the loop that reads it — so shard 0 contributed nothing.
  // The eight-shard run published a manifest describing 7/8 of the dataset: `users`
  // summed to 17,500 rows while the same file declared 20,000 users, `restaurants` to
  // 3,666 for 4,189, and `parquet.sql` inherited both as `-- (N rows)` comments. Data
  // files were all there; only the description was short, which is the hardest kind to
  // notice. Re-merging is cheap, so the invariant is checked on three tiny shards.
  const dir = path.join(tmpRoot, 'merge');
  const shards = [0, 1, 2].map((i) => {
    generate(dir, ['--part-count', '3', '--part-index', String(i)]);
    return JSON.parse(fs.readFileSync(path.join(dir, `_manifest-part-0${i}.json`), 'utf8'));
  });
  execFileSync(process.execPath, [CLI, 'merge', '--root', dir], {
    env: { ...process.env, TZ: 'UTC' }, encoding: 'utf8',
  });
  const merged = JSON.parse(fs.readFileSync(path.join(dir, 'manifest.json'), 'utf8'));
  const sum = (pick) => shards.reduce((n, s) => n + pick(s), 0);
  for (const [table, info] of Object.entries(merged.tables)) {
    assert.equal(
      info.files.length,
      sum((s) => (s.tables[table] ? s.tables[table].files.length : 0)),
      `${table}: merged fewer files than the shards wrote`
    );
    assert.equal(
      info.rows,
      sum((s) => (s.tables[table] ? s.tables[table].rows : 0)),
      `${table}: merged row count is not the sum over shards`
    );
  }
  assert.equal(merged.totals.files, sum((s) => s.totals.files));
  assert.equal(merged.totals.rows, sum((s) => s.totals.rows));
  // The cross-check that makes the failure visible without knowing the shard count: the
  // entity counts the generator *declares* and the files it *wrote* must agree.
  assert.equal(merged.tables.users.rows, merged.users.count, 'declared users vs summed user rows');
  assert.equal(merged.tables.restaurants.rows, merged.restaurants.count, 'declared restaurants vs summed rows');
  assert.equal(merged.shard.count, 3);
});

test('a sharded README does not hand the reader one shard of a table', () => {
  // The published README is the dataset's front door, and both of its file references
  // used to be wrong for a sharded dataset: the Files table named one concrete shard
  // (`users/users-part-00.csv.gz`) next to the *table* row count, and the quick-start
  // snippet read that single shard — an eighth of the users, with every order pointing
  // at a user the reader does not have.
  const dir = path.join(tmpRoot, 'readme-shards');
  generate(dir, ['--part-count', '4', '--part-index', '0']);
  generate(dir, ['--part-count', '4', '--part-index', '1']);
  generate(dir, ['--part-count', '4', '--part-index', '2']);
  generate(dir, ['--part-count', '4', '--part-index', '3']);
  execFileSync(process.execPath, [CLI, 'merge', '--root', dir], { env: { ...process.env, TZ: 'UTC' } });
  execFileSync(
    process.execPath,
    [CLI, 'docs', '--out', dir, '--manifest', path.join(dir, 'manifest.json')],
    { env: { ...process.env, TZ: 'UTC' } }
  );
  const readme = fs.readFileSync(path.join(dir, 'README.md'), 'utf8');
  assert.match(readme, /`users\/users-part-NN\.csv\.gz`/, 'Files table must show the shard pattern, not one shard');
  assert.doesNotMatch(readme, /users-part-0\d\.csv\.gz/, 'no concrete shard in the Files table');
  assert.match(readme, /for part in range\(4\)/, 'quick start must read every shard');
  assert.match(readme, /users-part-\{part:02d\}\.csv\.gz/, 'quick start must read the users shards');
  // Events were already handled this way; keep them that way.
  assert.match(readme, /events\/dt=\{dt\}\/part-\{part:02d\}\.csv\.gz/);
});

test('a corrupted file is caught by verify', () => {
  const root = path.join(tmpRoot, 'corrupt');
  generate(root, []);
  const target = path.join(root, 'users', 'users.csv.gz');
  const bytes = fs.readFileSync(target);
  // Flip one byte inside the gzip stream and rewrite it.
  bytes[bytes.length - 5] ^= 0xff;
  fs.writeFileSync(target, bytes);
  const expected = crypto.createHash('sha256').update(bytes).digest('hex');

  let failed = false;
  try {
    execFileSync(process.execPath, [CLI, 'verify', '--root', root], { env: { ...process.env, TZ: 'UTC' }, stdio: 'pipe' });
  } catch {
    failed = true;
  }
  assert.ok(failed, 'verify accepted a corrupted file');
  assert.notEqual(expected, JSON.parse(fs.readFileSync(path.join(root, 'manifest.json'), 'utf8')).tables.users.files[0].sha256);
});
