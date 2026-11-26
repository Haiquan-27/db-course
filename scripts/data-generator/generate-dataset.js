#!/usr/bin/env node
/**
 * @fileoverview Offline dataset generator — writes the `dining-user-behavior`
 * CSV dataset.
 *
 *   node generate-dataset.js generate --profile smoke
 *   node generate-dataset.js generate --profile standard --part-index 0 --part-count 8
 *   node generate-dataset.js verify --root /work/out
 *   node generate-dataset.js docs --out /work/docs
 *   node generate-dataset.js merge --root /work/out
 *
 * Sharding: shard `k` of `n` owns
 *   - the user range   [k·U/n, (k+1)·U/n)      → users.csv rows + their events/orders/…
 *   - the restaurant range [k·R/n, (k+1)·R/n)  → restaurants.csv + menu_items.csv rows
 * and always covers the whole date range. Rows depend only on `(seed, entity, day)`,
 * so shards never collide, never need to talk to each other, and a re-run of one
 * shard reproduces its slice byte for byte.
 *
 * Everything runs in UTC: the day boundary of `events/dt=` is the UTC day, and the
 * cluster pods are UTC. The process refuses to run in another timezone.
 */

import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { Command } from 'commander';

import { coveredCities, loadAllSeedData } from './lib/geo.js';
import { buildAds, buildMenuForRestaurant, buildRestaurants, menuItemRow, SIZE_VARIANTS } from './lib/catalog.js';
import { POWER_LAW_TIERS, deriveUser, journeyProfile, userRow } from './lib/user-profile.js';
import { createDayContext, generateUserDay } from './lib/day.js';
import { CsvWriter, dtString } from './lib/stream-csv.js';
import { hashString } from './lib/rng.js';
import { DATASET, TABLES, columnsOf, tablePath } from './lib/dataset-schema.js';
import { dirtyPolicy, describeDirtyProfile } from './lib/dirty.js';
import { GENERATOR_VERSION, addFile, createManifest, readManifest, timeSplit, writeManifest } from './lib/manifest.js';
import { formatFindings, verifyRealism } from './lib/verify.js';
import { renderParquetSql, s3RootOf } from './lib/parquet.js';
import { renderKaggleMetadata } from './lib/kaggle.js';
import {
  extractSample,
  renderColumnMapping,
  renderDataDictionary,
  renderReadme,
  writeSplits,
  writeSuccessMarker,
} from './lib/docs.js';

const DAY_MS = 86400000;

/** Named scale presets. `full` is a separate decision — see the plan/README. */
export const PROFILES = {
  smoke: { users: 20000, days: 30, partCount: 1, restaurantScale: null },
  standard: { users: 1000000, days: 365, partCount: 8, restaurantScale: null },
  full: { users: 10000000, days: 720, partCount: 16, restaurantScale: null },
};

/** Target users per restaurant, used to derive the restaurant scale. */
export const USERS_PER_RESTAURANT = 50;

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

function requireUtc() {
  if (new Date().getTimezoneOffset() !== 0) {
    const offset = -new Date().getTimezoneOffset() / 60;
    throw new Error(
      `this generator must run in UTC (current offset: UTC+${offset}). ` +
      'Start it with TZ=UTC (and set TZ=UTC in the pod spec), otherwise the events/dt= ' +
      'partition would not match the UTC timestamps written into the file.'
    );
  }
}

function parseDt(s) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(s)) throw new Error(`bad date: ${s} (expected YYYY-MM-DD)`);
  return new Date(`${s}T00:00:00Z`);
}

function todayUtc() {
  const now = new Date();
  return new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
}


/** First existing ancestor of a path (so `--dry-run` can report free disk before mkdir). */function nearestExisting(dir) {
  let p = path.resolve(dir);
  while (!fs.existsSync(p)) {
    const parent = path.dirname(p);
    if (parent === p) return p;
    p = parent;
  }
  return p;
}

/** Free bytes on the filesystem holding `dir`. */
function diskFreeBytes(dir) {
  const st = fs.statfsSync(nearestExisting(dir));
  return st.bavail * st.bsize;
}

/** Inclusive-start, exclusive-end slice of [0, n) for shard k of p. */
function sliceRange(n, k, p) {
  const start = Math.floor((n * k) / p);
  const end = Math.floor((n * (k + 1)) / p);
  return [start, end];
}

/** Mean daily events per user implied by POWER_LAW_TIERS. */
function meanEventsPerUserPerDay() {
  return POWER_LAW_TIERS.reduce((s, t) => s + t.pct * t.eventsPerDay, 0);
}

// ─────────────────────────────────────────────────────────────────────────────
// generate
// ─────────────────────────────────────────────────────────────────────────────

async function cmdGenerate(opts) {
  requireUtc();

  const profile = PROFILES[opts.profile];
  if (!profile) throw new Error(`unknown profile: ${opts.profile}`);

  const totalUsers = opts.users ? parseInt(opts.users, 10) : profile.users;
  const totalDays = opts.days ? parseInt(opts.days, 10) : profile.days;
  const partCount = opts.partCount ? parseInt(opts.partCount, 10) : profile.partCount;
  const partIndex = opts.partIndex ? parseInt(opts.partIndex, 10) : 0;
  const seed = parseInt(opts.seed, 10);
  const outRoot = path.resolve(opts.out);
  const gzipLevel = parseInt(opts.gzipLevel, 10);
  const policy = dirtyPolicy(opts.dirty);
  // Where this dataset will live once uploaded. The generated `parquet.sql` names the
  // source paths, so it has to know the S3 root, not the local /work/out.
  const s3Root = opts.s3Root || s3RootOf(seed);

  if (partCount < 1 || partIndex < 0 || partIndex >= partCount) {
    throw new Error(`bad shard: index ${partIndex} of ${partCount}`);
  }
  if (opts.dtFrom || opts.dtTo) {
    if (!opts.dtFrom || !opts.dtTo) throw new Error('--dt-from and --dt-to must be given together');
  }

  const startDt = opts.startDt
    ? opts.startDt
    : dtString(new Date(todayUtc().getTime() - totalDays * DAY_MS));
  const startMs = parseDt(startDt).getTime();

  const allDts = [];
  for (let i = 0; i < totalDays; i++) allDts.push(dtString(new Date(startMs + i * DAY_MS)));

  // ── Seed data + catalog ──
  const t0 = Date.now();
  const seedData = loadAllSeedData();
  const baseScale = opts.restaurantScale ? parseFloat(opts.restaurantScale) : null;
  const ratingMissing = policy.ratingMissing;
  const probe = buildRestaurants({ seed, scale: 1, geo: seedData.geo, seeds: seedData.restaurantSeeds, ratingMissing });
  const restaurantScale = baseScale !== null
    ? baseScale
    : Math.max(1, Math.round(totalUsers / USERS_PER_RESTAURANT / Math.max(1, probe.length)));
  const restaurants = restaurantScale === 1
    ? probe
    : buildRestaurants({ seed, scale: restaurantScale, geo: seedData.geo, seeds: seedData.restaurantSeeds, ratingMissing });
  const { advertisers, campaigns } = buildAds({
    seed,
    restaurants,
    chains: seedData.restaurantSeeds.chains,
    totalDays,
  });

  // Users must only land in cities that actually have restaurants: a user in a city
  // with an empty pool produces no journeys at all, which would silently cut the
  // event volume (measured: 38% of users before this restriction).
  const { cityWeights: coveredCityWeights, totalCityWeight } = coveredCities(restaurants, seedData.geo);

  // ── Shard slices ──
  const [userStart, userEnd] = sliceRange(totalUsers, partIndex, partCount);
  const [restStart, restEnd] = sliceRange(restaurants.length, partIndex, partCount);
  const shardUserCount = userEnd - userStart;

  const myDts = opts.dtFrom
    ? allDts.filter((d) => d >= opts.dtFrom && d <= opts.dtTo)
    : allDts;

  const ctx = createDayContext({ seed, seedData, restaurants, campaigns, policy, totalDays });

  const info = {
    profile: opts.profile,
    users: totalUsers,
    days: totalDays,
    dts: allDts.length,
    restaurants: restaurants.length,
    restaurantScale,
    advertisers: advertisers.length,
    campaigns: campaigns.length,
    shard: `${partIndex}/${partCount}`,
    userRange: `${userStart}..${userEnd - 1}`,
    restaurantRange: `${restStart}..${restEnd - 1}`,
    dayRange: `${myDts[0]}..${myDts[myDts.length - 1]}`,
    out: outRoot,
  };
  console.log(`${'─'.repeat(72)}`);
  console.log(`  offline dataset generator · ${DATASET.name} ${DATASET.version} · ${GENERATOR_VERSION}`);
  console.log(`${'─'.repeat(72)}`);
  for (const [k, v] of Object.entries(info)) console.log(`  ${k.padEnd(18)} ${v}`);
  console.log(`  seed               ${seed}   dirty=${opts.dirty}`);
  console.log(`${'─'.repeat(72)}`);

  if (opts.dryRun) {
    const mean = meanEventsPerUserPerDay();
    const events = Math.round(shardUserCount * myDts.length * mean);
    const est = planEstimates({ shardUserCount, days: myDts.length, restaurants, restStart, restEnd, events, policy });
    console.log('\n  --dry-run: nothing written. Estimates for this shard:\n');
    for (const [k, v] of Object.entries(est)) console.log(`    ${k.padEnd(24)} ${v}`);
    const freeGb = diskFreeBytes(outRoot) / 1e9;
    console.log(`\n    ${'free disk'.padEnd(24)} ${freeGb.toFixed(1)} GB at ${nearestExisting(outRoot)}`);
    console.log(`    ${'estimated gzip'.padEnd(24)} ~${est['estimated total gzip']}`);
    const estGb = parseFloat(est['estimated total gzip']) * 1.2;
    if (freeGb < estGb) {
      throw new Error(`not enough disk: need ~${estGb.toFixed(1)} GB, have ${freeGb.toFixed(1)} GB`);
    }
    return;
  }

  console.log(`  seed data loaded in ${((Date.now() - t0) / 1000).toFixed(1)}s\n`);

  // ── Writers ──
  const writers = {};
  const manifest = createManifest({
    dataset: DATASET,
    seed,
    profile: opts.profile,
    users: totalUsers,
    days: totalDays,
    startDt: allDts[0],
    endDt: allDts[allDts.length - 1],
    partIndex,
    partCount,
    dirty: opts.dirty,
    restaurantScale,
    restaurantCount: restaurants.length,
    advertiserCount: advertisers.length,
    campaignCount: campaigns.length,
    menuItemsPerRestaurant: `15-25`,
  });
  manifest.dirty_rules = describeDirtyProfile(policy, opts.dirty);
  manifest.restaurant_scale = restaurantScale;
  manifest.shard.user_range = [userStart, userEnd - 1];
  manifest.shard.restaurant_range = [restStart, restEnd - 1];
  manifest.shard.day_range = [myDts[0], myDts[myDts.length - 1]];

  const writerOpts = { gzipLevel, bom: opts.bom === true, quoteAll: opts.quoteAll === true };
  const openWriter = (key, relPath) => {
    const w = new CsvWriter(path.join(outRoot, relPath), columnsOf(key), writerOpts);
    writers[key] = w;
    return w;
  };

  // A `--dt-from/--dt-to` run is a gap fill: it repairs the *day-partitioned*
  // event stream for a few days. The fact tables are not day-partitioned (one file
  // per shard), so writing them here would truncate them to the gap — they are
  // skipped, and the proper repair for a broken shard is to re-run that shard.
  // The dimension tables are skipped too, even though they look day-independent:
  // `users.last_active_time` is derived from the days generated, so a gap fill would
  // rewrite it from a truncated window.
  const gapFill = Boolean(opts.dtFrom);
  const writeDim = opts.skipDim !== true && !gapFill;
  if (gapFill) {
    console.log('  gap-fill mode: events only (orders/reviews/ad rows are per-shard files and are left alone)\n');
  }
  const factKeys = gapFill ? [] : ['orders', 'order_items', 'reviews', 'ad_impressions', 'ad_clicks'];
  for (const key of factKeys) {
    openWriter(key, tablePath(key, { partIndex, partCount }));
  }
  if (writeDim) {
    for (const key of ['users', 'restaurants', 'menu_items']) {
      openWriter(key, tablePath(key, { partIndex, partCount }));
    }
  }

  // ── Dim: restaurants + menu items (independent of the day loop) ──
  if (writeDim) {
    for (let i = restStart; i < restEnd; i++) {
      const rest = restaurants[i];
      await writers.restaurants.write(restaurantRow(rest));
      for (const item of ctx.menuFor(rest)) {
        await writers.menu_items.write(menuItemRow(item));
      }
    }
  }

  // ── Day loop ──
  const lastActiveMs = new Float64Array(shardUserCount);
  const totals = { events: 0, orders: 0, orderItems: 0, reviews: 0, impressions: 0, clicks: 0, anonymousEvents: 0 };
  const runStart = Date.now();

  for (let di = 0; di < myDts.length; di++) {
    const dt = myDts[di];
    const dayIdx = allDts.indexOf(dt);
    const date = new Date(startMs + dayIdx * DAY_MS);
    const isRecentDay = totalDays - 1 - dayIdx < 2;

    const eventsWriter = new CsvWriter(
      path.join(outRoot, tablePath('events', { dt, partIndex, partCount })),
      columnsOf('events'),
      writerOpts
    );

    const sink = makeSink(writers, eventsWriter, policy);
    for (let u = 0; u < shardUserCount; u++) {
      const index = userStart + u;
      const user = deriveUser({ seed, index, seedData, datasetStartMs: startMs, totalDays, restaurantCount: restaurants.length, cityWeights: coveredCityWeights, totalCityWeight });
      const counters = generateUserDay(ctx, {
        user,
        profile: journeyProfile(user),
        date,
        dt,
        dayIdx,
        isRecentDay,
        sink,
      });
      totals.events += counters.events;
      totals.orders += counters.orders;
      totals.orderItems += counters.orderItems;
      totals.reviews += counters.reviews;
      totals.impressions += counters.impressions;
      totals.clicks += counters.clicks;
      totals.anonymousEvents += counters.anonymousEvents;
      if (counters.lastEventMs > lastActiveMs[u]) lastActiveMs[u] = counters.lastEventMs;
      await sink.backpressure();
    }

    const evInfo = await eventsWriter.close();
    addFile(manifest, 'events', evInfo, tablePath('events', { dt, partIndex, partCount }));

    const pct = (((di + 1) / myDts.length) * 100).toFixed(1);
    const elapsed = (Date.now() - runStart) / 1000;
    console.log(
      `  [${dt}] ${String(di + 1).padStart(3)}/${myDts.length} (${pct}%) ` +
      `events=${totals.events.toLocaleString()} orders=${totals.orders.toLocaleString()} ` +
      `${(totals.events / Math.max(1, elapsed)).toFixed(0)} ev/s`
    );
  }

  // ── Dim: users (needs `last_active_time`, so it runs after the day loop) ──
  if (writeDim) {
    for (let u = 0; u < shardUserCount; u++) {
      const index = userStart + u;
      const user = deriveUser({ seed, index, seedData, datasetStartMs: startMs, totalDays, restaurantCount: restaurants.length, cityWeights: coveredCityWeights, totalCityWeight });
      const lastMs = lastActiveMs[u];
      user.last_active_time = lastMs > 0 ? new Date(lastMs) : '';
      await writers.users.write(userRow(user));
    }
  }

  // Realised rates for this shard. These are the numbers a consumer of the dataset
  // would otherwise have to derive themselves, and the ones `tests/offline` checks
  // against the generator's own expectations — a drift here means the templates or the
  // power law moved.
  const dayCount = myDts.length;
  const userDays = shardUserCount * dayCount;
  manifest.rates = {
    events_per_user_day: round3(totals.events / userDays),
    orders_per_user_day: round3(totals.orders / userDays),
    orders_per_user_month: round3((totals.orders / userDays) * 30),
    reviews_per_order: round3(totals.reviews / Math.max(1, totals.orders)),
    order_items_per_order: round3(totals.orderItems / Math.max(1, totals.orders)),
    impressions_per_user_day: round3(totals.impressions / userDays),
    ctr: round3(totals.clicks / Math.max(1, totals.impressions)),
    anonymous_event_share: round3(totals.anonymousEvents / Math.max(1, totals.events)),
  };

  // ── Close, manifest, docs, splits, samples ──
  const relPaths = {};
  for (const [key, w] of Object.entries(writers)) {
    relPaths[key] = tablePath(key, { partIndex, partCount });
    const wInfo = await w.close();
    addFile(manifest, key, wInfo, relPaths[key]);
  }

  // Default: the last sixth of the range, at least a week — but never so much that the
  // training split disappears on a short run.
  const defaultTestDays = Math.min(
    Math.max(7, Math.round(totalDays / 6)),
    Math.max(1, totalDays - 1 - parseInt(opts.validDays || '0', 10))
  );
  const splits = timeSplit(
    allDts,
    opts.testDays === undefined ? defaultTestDays : parseInt(opts.testDays, 10),
    parseInt(opts.validDays || '0', 10)
  );
  manifest.splits = splits;
  if (!opts.dtFrom) {
    writeSplits(outRoot, splits);
    writeManifest(
      path.join(outRoot, partCount === 1 ? 'manifest.json' : `_manifest-part-${String(partIndex).padStart(2, '0')}.json`),
      manifest
    );
  } else {
    writeManifest(path.join(outRoot, `_manifest-gap-${myDts[0]}_${myDts[myDts.length - 1]}.json`), manifest);
  }

  writeDocs(outRoot, manifest, opts);

  // The Spark SQL that rebuilds this dataset as Parquet. Written by every shard, so
  // per-shard row counts are only quoted in the single-shard case — otherwise the
  // comments would differ between shards and the last upload would win arbitrarily.
  // `docs --manifest` re-renders it from the merged manifest with the real totals.
  fs.writeFileSync(
    path.join(outRoot, 'dataset-metadata.json'),
    JSON.stringify(renderKaggleMetadata(manifest), null, 2) + '\n',
    'utf-8'
  );
  fs.writeFileSync(
    path.join(outRoot, 'parquet.sql'),
    renderParquetSql({
      root: s3Root,
      dts: allDts,
      rowsOf: partCount === 1 && !gapFill ? tableRowCounts(manifest) : null,
      bytesOf: partCount === 1 && !gapFill ? tableByteCounts(manifest) : null,
      shards: partCount,
    }),
    'utf-8'
  );

  if (partIndex === 0 && !gapFill) {
    await writeSamples(outRoot, {
      keys: Object.keys(relPaths),
      partCount,
      firstDt: myDts[0] || null,
      n: parseInt(opts.sampleRows || '1000', 10),
      eventPath: (dt, i) => tablePath('events', { dt, partIndex: i, partCount }),
    });
  }

  if (partIndex === 0 && !gapFill) writeSuccessMarker(outRoot);

  const elapsed = ((Date.now() - runStart) / 1000).toFixed(1);
  console.log(`\n${'─'.repeat(72)}`);
  console.log(`  done in ${elapsed}s`);
  console.log(`  events ${totals.events.toLocaleString()} · orders ${totals.orders.toLocaleString()} · ` +
    `reviews ${totals.reviews.toLocaleString()} · impressions ${totals.impressions.toLocaleString()} · ` +
    `clicks ${totals.clicks.toLocaleString()}`);
  console.log(`  raw ${(manifest.totals.raw_bytes / 1e9).toFixed(2)} GB → gzip ${(manifest.totals.bytes / 1e9).toFixed(2)} GB`);
  console.log(`${'─'.repeat(72)}`);
}

/** Round to 3 decimals for manifest rates. */
const round3 = (v) => Math.round(v * 1000) / 1000;

/** Table key → row count, for the comments in the generated `parquet.sql`. */
function tableRowCounts(manifest) {
  const out = {};
  for (const [key, info] of Object.entries(manifest.tables || {})) out[key] = info.rows;
  return out;
}

/**
 * Table key → gzip bytes, which is what sizes the output partitions in `parquet.sql`.
 *
 * Gzip rather than raw bytes: the estimate in `lib/parquet.js` is calibrated against the
 * compressed form, and `bytes` is the compressed one.
 */
function tableByteCounts(manifest) {
  const out = {};
  for (const [key, info] of Object.entries(manifest.tables || {})) out[key] = info.bytes;
  return out;
}

/** Every `YYYY-MM-DD` in a manifest's (contiguous) day range. */
function dtsOf(manifest) {
  const days = manifest.days || {};
  if (!days.start || !days.count) throw new Error('manifest has no day range');
  const startMs = parseDt(days.start).getTime();
  const out = [];
  for (let i = 0; i < days.count; i++) out.push(dtString(new Date(startMs + i * DAY_MS)));
  return out;
}

/** Row sinks shared by the day loop; tracks backpressure from the writers. */
function makeSink(writers, eventsWriter, policy) {
  let pending = null;
  // Duplicate rows are decided by a hash of the row's own id, so the rule needs no
  // RNG state and stays identical no matter how the work is sharded.
  const dupMod = policy.duplicateEvent > 0 ? Math.round(1 / policy.duplicateEvent) : 0;
  const push = (writer, row) => {
    if (!writer) return; // gap-fill runs have no fact writers; the day loop is untouched
    const p = writer.write(row);
    if (p) pending = p;
  };
  return {
    event(row) {
      push(eventsWriter, row);
      if (dupMod > 0 && hashString(row.event_id) % dupMod === 0) push(eventsWriter, row);
    },
    order(row) { push(writers.orders, row); },
    orderItem(row) { push(writers.order_items, row); },
    review(row) { push(writers.reviews, row); },
    impression(row) { push(writers.ad_impressions, row); },
    click(row) { push(writers.ad_clicks, row); },
    async backpressure() {
      if (pending) {
        const p = pending;
        pending = null;
        await p;
      }
    },
  };
}

function restaurantRow(rest) {
  return {
    restaurant_id: rest.restaurant_id,
    restaurant_name: rest.restaurant_name,
    brand_name: rest.brand_name,
    is_chain: rest.is_chain,
    cuisine: rest.cuisine,
    price_level: rest.price_level,
    city: rest.city,
    province: rest.province,
    district: rest.district,
    address: rest.address,
    latitude: rest.latitude,
    longitude: rest.longitude,
    avg_rating: rest.avg_rating,
    rating_count: rest.rating_count,
    monthly_sales: rest.monthly_sales,
    delivery_fee: rest.delivery_fee,
    min_order_amount: rest.min_order_amount,
    avg_delivery_minutes: rest.avg_delivery_minutes,
    open_date: rest.open_date,
    business_hours: rest.business_hours,
    meal_tags: rest.meal_tags,
    scene_tags: rest.scene_tags,
    status: rest.status,
  };
}

function planEstimates({ shardUserCount, days, restaurants, restStart, restEnd, events, policy }) {
  const userDays = shardUserCount * days;
  const orders = Math.round(events * 0.06);
  const orderItems = Math.round(orders * 2.3);
  const reviews = Math.round(orders * 0.72 * 0.35);
  const impressions = Math.round(events * 0.09);
  const clicks = Math.round(impressions * 0.05);
  const menuItems = Math.round(((restEnd - restStart) * 20));
  const rows = events + orders + orderItems + reviews + impressions + clicks + shardUserCount + (restEnd - restStart) + menuItems;
  const rawBytes = rows * 190;
  const gz = rawBytes * 0.11;
  return {
    'user-days': userDays.toLocaleString(),
    'users': shardUserCount.toLocaleString(),
    'restaurants': (restEnd - restStart).toLocaleString(),
    'menu items': menuItems.toLocaleString(),
    'events': events.toLocaleString(),
    'orders': orders.toLocaleString(),
    'order items': orderItems.toLocaleString(),
    'reviews': reviews.toLocaleString(),
    'ad impressions': impressions.toLocaleString(),
    'ad clicks': clicks.toLocaleString(),
    'estimated raw': `${(rawBytes / 1e9).toFixed(2)} GB`,
    'estimated total gzip': `${(gz / 1e9).toFixed(2)} GB`,
  };
}

/** Write README / data dictionary / column mapping into `root`. */
function writeDocs(root, manifest, opts) {
  const reproduce = `node generate-dataset.js generate --profile ${manifest.profile} --seed ${manifest.seed} ` +
    `--start-dt ${manifest.days.start} --dirty ${manifest.dirty_profile} --part-count ${manifest.shard.count}`;
  fs.writeFileSync(path.join(root, 'README.md'), renderReadme(manifest, { reproduceCommand: reproduce }), 'utf-8');
  fs.writeFileSync(path.join(root, 'DATA_DICTIONARY.md'), renderDataDictionary(), 'utf-8');
  fs.writeFileSync(path.join(root, 'COLUMN_MAPPING.md'), renderColumnMapping(), 'utf-8');
  void opts;
}

/**
 * Head sample per table, gathered **across all shards** in shard order.
 *
 * 只读分片 0 是不够的：分派给分片 0 的行数可能不到 `n`（restaurants 是 20,945 家 ÷ 64 片
 * ≈ 327 行/片），于是写出一个 327 行的 `restaurants_head1000.csv`，而这个文件名、README
 * 那张表（`| sample/*_head1000.csv | 1,000 |`）与 Kaggle 描述都写着 1,000 —— 产物跟自己的
 * 文档对不上。分片按 id 连续递增切分，所以"按分片号接起来"就等于"表的前 n 行"。
 * events 同理：样本取第一个 dt，该 dt 的行也散在 partCount 个文件里。
 *
 * @param {string} root - Dataset root.
 * @param {{keys: string[], partCount: number, firstDt: string|null, n: number, eventPath: Function}} o
 */
async function writeSamples(root, { keys, partCount, firstDt, n, eventPath }) {
  const outDir = path.join(root, 'sample');
  for (const key of keys) {
    if (key === 'events') continue;
    const parts = [];
    for (let i = 0; i < partCount; i++) parts.push(path.join(root, tablePath(key, { partIndex: i, partCount })));
    const written = await extractSample(parts, path.join(outDir, `${key}_head${n}.csv`), n);
    // 表本身比样本还小是唯一"合理"的不足情形；否则就是拼分片没拼全，别让它静静过去。
    if (written < n) console.warn(`  ! sample/${key}_head${n}.csv 只有 ${written} 行（表本身不足 ${n} 行）`);
  }
  if (firstDt) {
    const parts = [];
    for (let i = 0; i < partCount; i++) parts.push(path.join(root, eventPath(firstDt, i)));
    await extractSample(parts, path.join(outDir, `events_head${n}.csv`), n);
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// docs / merge / verify
// ─────────────────────────────────────────────────────────────────────────────

function cmdDocs(opts) {
  const out = path.resolve(opts.out);
  fs.mkdirSync(out, { recursive: true });
  // With `--manifest`, the README is rendered from that manifest. The finalizer of a
  // sharded run needs this: every pod writes a README from *its own* shard counts, so
  // without a re-render the published README would describe 1/8 of the dataset.
  if (opts.manifest) {
    const manifest = readManifest(path.resolve(opts.manifest));
    const reproduce = `node generate-dataset.js generate --profile ${manifest.profile} --seed ${manifest.seed} ` +
      `--start-dt ${manifest.days.start} --dirty ${manifest.dirty_profile} --part-count ${manifest.shard.count}`;
    fs.writeFileSync(path.join(out, 'README.md'), renderReadme(manifest, { reproduceCommand: reproduce }), 'utf-8');
    // Same manifest → the authoritative `parquet.sql`: whole-dataset row counts and a
    // day list that covers every shard, not just the one this pod happened to write.
    fs.writeFileSync(
      path.join(out, 'parquet.sql'),
      renderParquetSql({
        // The dataset root **as built**. Defaults to the published S3 location, but a run
        // that lives on a mounted volume passes its own (`--s3-root file:///data`): the SQL
        // has to name paths the converting job can actually open, or Spark fails on a prefix
        // nobody wrote. `cmdGenerate` has the same knob, so both renders agree when both are
        // given one — and when only this one is, this is the copy that survives (it is the
        // authoritative one: merged row counts, every shard's days).
        root: opts.s3Root || s3RootOf(manifest.seed),
        dts: dtsOf(manifest),
        rowsOf: tableRowCounts(manifest),
        bytesOf: tableByteCounts(manifest),
        shards: manifest.shard ? manifest.shard.count : 1,
      }),
      'utf-8'
    );
    // Same reason as the README: each shard only knows its own row counts, so the
    // published description must be re-rendered once the manifests are merged.
    fs.writeFileSync(
      path.join(out, 'dataset-metadata.json'),
      JSON.stringify(renderKaggleMetadata(manifest), null, 2) + '\n',
      'utf-8'
    );
    if (manifest.splits) writeSplits(out, manifest.splits);
  }
  fs.writeFileSync(path.join(out, 'DATA_DICTIONARY.md'), renderDataDictionary(), 'utf-8');
  fs.writeFileSync(path.join(out, 'COLUMN_MAPPING.md'), renderColumnMapping(), 'utf-8');
  console.log(`wrote README/DATA_DICTIONARY/COLUMN_MAPPING${opts.manifest ? ' (+ splits)' : ''} to ${out}`);
}

/** Merge per-shard manifests into one `manifest.json`. */
function cmdMerge(opts) {
  const root = path.resolve(opts.root);
  const files = fs.readdirSync(root).filter((f) => /^_manifest-part-\d+\.json$/.test(f)).sort();
  if (files.length === 0) throw new Error(`no _manifest-part-*.json under ${root}`);
  const manifests = files.map((f) => readManifest(path.join(root, f)));
  // A *copy* of the first manifest carries the dataset-level fields (seed, days, profile,
  // dirty rules, the declared entity counts) into the merged one. It must be a copy:
  // the first version used `manifests[0]` itself as the accumulator and reset its
  // `tables` to `{}` before the loop below — which wiped shard 0's files out of the very
  // object the loop then read. The merge silently published 7/8 of the dataset: `users`
  // came out as 17,500 rows for 20,000 users declared two lines above it, `restaurants`
  // as 3,666 for 4,189, and parquet.sql's `-- (N rows)` comments inherited both.
  const merged = {
    ...manifests[0],
    shard: { index: 0, count: manifests.length, note: 'merged from per-shard manifests' },
    tables: {},
    splits: {},
    totals: { files: 0, rows: 0, raw_bytes: 0, bytes: 0 },
  };
  for (const m of manifests) {
    for (const [table, info] of Object.entries(m.tables || {})) {
      for (const file of info.files) {
        addFile(merged, table, {
          path: file.path, rows: file.rows, rawBytes: file.raw_bytes, bytes: file.bytes, sha256: file.sha256,
        }, file.path);
      }
    }
    // First shard wins. That is not a merge but a copy, and it is correct only because
    // the split day list is derived from `allDts` (the whole range) in every shard, so
    // the per-shard `splits` objects are identical. Take them from `myDts` (a pod's own
    // slice) and this line silently publishes a fraction of the days.
    for (const [k, v] of Object.entries(m.splits || {})) if (!merged.splits[k]) merged.splits[k] = v;
  }
  writeManifest(path.join(root, 'manifest.json'), merged);
  console.log(`merged ${files.length} shard manifests → manifest.json (${merged.totals.files} files, ${merged.totals.rows.toLocaleString()} rows)`);
}

/** Re-verify a published dataset against its manifest. */
async function cmdVerify(opts) {
  const root = path.resolve(opts.root);
  const manifestPath = path.join(root, opts.manifest || 'manifest.json');
  const manifest = readManifest(manifestPath);
  let checked = 0;
  let bad = 0;
  for (const [table, info] of Object.entries(manifest.tables)) {
    for (const file of info.files) {
      const full = path.join(root, file.path);
      if (!fs.existsSync(full)) { console.error(`  MISSING ${file.path}`); bad++; continue; }
      const { sha256, rows } = await hashFile(full);
      if (sha256 !== file.sha256) { console.error(`  CHECKSUM MISMATCH ${file.path}`); bad++; continue; }
      if (rows !== file.rows) { console.error(`  ROW COUNT MISMATCH ${file.path}: ${rows} != ${file.rows}`); bad++; continue; }
      checked++;
    }
  }
  console.log(`${'─'.repeat(72)}`);
  console.log(`  verified ${checked} files, ${bad} problems`);
  console.log(`  rows ${manifest.totals.rows.toLocaleString()} · gzip ${(manifest.totals.bytes / 1e9).toFixed(3)} GB · raw ${(manifest.totals.raw_bytes / 1e9).toFixed(3)} GB`);

  // Checksums prove the bytes match the manifest; the realism pass proves the manifest
  // describes a dataset someone can actually analyse (see `lib/verify.js`).
  if (opts.realism !== false) {
    const { results } = await verifyRealism(root, manifest, {
      rows: opts.sampleRows ? parseInt(opts.sampleRows, 10) : undefined,
    });
    console.log(`${'─'.repeat(72)}`);
    console.log('  realism & integrity (sampled)');
    console.log(formatFindings(results));
    const failed = results.filter((r) => !r.passed).length;
    if (failed > 0) {
      console.log(`  ${failed} realism check(s) failed`);
      bad += failed;
    }
  }
  console.log(`${'─'.repeat(72)}`);
  if (bad > 0) process.exitCode = 1;
}

/** sha256 + row count of a (possibly gzipped) CSV, over decompressed bytes. */
async function hashFile(filePath) {
  const { createGunzip } = await import('node:zlib');
  const stream = fs.createReadStream(filePath);
  const input = filePath.endsWith('.gz') ? stream.pipe(createGunzip()) : stream;
  const hash = crypto.createHash('sha256');
  let rows = 0;
  const { Transform } = await import('node:stream');
  const counter = new Transform({
    transform(chunk, _enc, cb) {
      hash.update(chunk);
      for (let i = 0; i < chunk.length; i++) if (chunk[i] === 10) rows++;
      cb();
    },
  });
  await new Promise((resolve, reject) => {
    input.pipe(counter).on('finish', resolve).on('error', reject);
    input.on('error', reject);
  });
  return { sha256: hash.digest('hex'), rows: Math.max(0, rows - 1) }; // minus header
}

// ─────────────────────────────────────────────────────────────────────────────
// CLI
// ─────────────────────────────────────────────────────────────────────────────

const program = new Command();
program.name('generate-dataset').description('Offline CSV dataset generator');

program
  .command('generate', { isDefault: true })
  .description('generate the dataset (one shard)')
  .option('--profile <name>', `scale preset: ${Object.keys(PROFILES).join(' | ')}`, 'smoke')
  .option('--users <n>', 'override user count')
  .option('--days <n>', 'override day count')
  .option('--start-dt <date>', 'first day, YYYY-MM-DD (default: today - days, UTC)')
  .option('--seed <n>', 'dataset seed', '42')
  .option('--part-index <n>', 'shard index', '0')
  .option('--part-count <n>', 'number of shards')
  .option('--dt-from <date>', 'only generate days >= this (implies a gap-fill run)')
  .option('--dt-to <date>', 'only generate days <= this')
  .option('--restaurant-scale <n>', 'restaurant multiplier (default: derived from --users)')
  .option('--dirty <profile>', 'realistic | none', 'realistic')
  .option('--out <dir>', 'output directory', './out')
  .option('--s3-root <uri>', 'where this dataset will live (names the paths in parquet.sql)')
  .option('--gzip-level <n>', '0 disables compression', '6')
  .option('--test-days <n>', 'trailing days in the test split')
  .option('--valid-days <n>', 'days before test used as validation (default 0)', '0')
  .option('--sample-rows <n>', 'rows per sample file', '1000')
  .option('--skip-dim', 'skip users/restaurants/menu_items (gap-fill runs)')
  .option('--bom', 'prefix a UTF-8 BOM (Excel-friendly)')
  .option('--quote-all', 'quote every CSV cell')
  .option('--dry-run', 'print estimates without writing anything')
  .action((opts) => cmdGenerate(opts));

program.command('docs').description('render README/DATA_DICTIONARY/COLUMN_MAPPING (+ splits with --manifest)')
  .option('--out <dir>', 'output directory', './docs-out')
  .option('--manifest <file>', 'manifest to render the README from (merged manifest.json)')
  .option('--s3-root <uri>', 'dataset root as built (names the paths in parquet.sql; default: the S3 location)')
  .action(cmdDocs);

program.command('merge').description('merge per-shard manifests into manifest.json')
  .option('--root <dir>', 'dataset root', './out')
  .action(cmdMerge);

program.command('verify').description('verify checksums, row counts and dataset realism against the manifest')
  .option('--root <dir>', 'dataset root', './out')
  .option('--manifest <file>', 'manifest file name', 'manifest.json')
  .option('--no-realism', 'skip the sampled realism/integrity checks')
  .option('--sample-rows <n>', 'rows to sample per table (default: 200000)')
  .action(cmdVerify);

program.parseAsync().catch((err) => {
  console.error(`FATAL: ${err.message}`);
  if (process.env.DEBUG) console.error(err.stack);
  process.exit(1);
});

export { TABLES };
