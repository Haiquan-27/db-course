/**
 * @fileoverview manifest.json — the machine-readable description of a generated run.
 *
 * Row counts, byte sizes and sha256 digests (over **decompressed** bytes, so the
 * digest describes the data rather than the zlib version) go here, plus the
 * sharding plan, the train/test split and the active dirty profile. `verify`
 * checks a published dataset against its own manifest.
 */

import fs from 'node:fs';
import path from 'node:path';

/** Generator version, surfaced in the manifest for reproducibility. */
export const GENERATOR_VERSION = '1.0.0';

/**
 * Create an empty manifest.
 *
 * @param {object} params - Parameters.
 * @returns {object} Manifest skeleton.
 */
export function createManifest(params) {
  const {
    dataset, seed, profile, users, days, startDt, endDt, partIndex, partCount,
    dirty, restaurantScale, restaurantCount, advertiserCount, campaignCount,
    menuItemsPerRestaurant, apiVersion,
  } = params;

  return {
    dataset: dataset.name,
    version: dataset.version,
    title: dataset.title,
    license: dataset.license,
    api_version: apiVersion || 'v1',
    generator_version: GENERATOR_VERSION,
    generated_at: new Date().toISOString(),

    seed,
    profile,
    dirty_profile: dirty,
    days: { count: days, start: startDt, end: endDt },
    users: { count: users },
    restaurants: { count: restaurantCount, scale: restaurantScale, menu_items_per_restaurant: menuItemsPerRestaurant },
    ads: { advertisers: advertiserCount, campaigns: campaignCount },

    shard: { index: partIndex, count: partCount },

    tables: {},
    splits: {},
    totals: { files: 0, rows: 0, raw_bytes: 0, bytes: 0 },
  };
}

/**
 * Record one written file.
 *
 * @param {object} manifest - Manifest (mutated).
 * @param {string} table - Table key.
 * @param {{path: string, rows: number, rawBytes: number, bytes: number, sha256: string}} info - Writer result.
 * @param {string} [relPath] - Path relative to the dataset root.
 * @returns {void}
 */
export function addFile(manifest, table, info, relPath) {
  if (!manifest.tables[table]) manifest.tables[table] = { files: [], rows: 0, raw_bytes: 0, bytes: 0 };
  const entry = {
    path: relPath || path.basename(info.path),
    rows: info.rows,
    raw_bytes: info.rawBytes,
    bytes: info.bytes,
    sha256: info.sha256,
  };
  manifest.tables[table].files.push(entry);
  manifest.tables[table].rows += info.rows;
  manifest.tables[table].raw_bytes += info.rawBytes;
  manifest.tables[table].bytes += info.bytes;

  manifest.totals.files += 1;
  manifest.totals.rows += info.rows;
  manifest.totals.raw_bytes += info.rawBytes;
  manifest.totals.bytes += info.bytes;
}

/**
 * Merge another shard's manifest into this one (used when collecting manifests
 * back from the cluster).
 *
 * @param {object} target - Manifest to merge into (mutated).
 * @param {object} other - Manifest read from another shard.
 * @returns {object} The target manifest.
 */
export function mergeManifest(target, other) {
  for (const [table, info] of Object.entries(other.tables || {})) {
    for (const file of info.files) addFile(target, table, {
      path: file.path, rows: file.rows, rawBytes: file.raw_bytes, bytes: file.bytes, sha256: file.sha256,
    }, file.path);
  }
  for (const [k, v] of Object.entries(other.splits || {})) {
    if (!target.splits[k]) target.splits[k] = v;
  }
  return target;
}

/**
 * Write the manifest as pretty JSON.
 *
 * @param {string} filePath - Destination path.
 * @param {object} manifest - Manifest.
 * @returns {void}
 */
export function writeManifest(filePath, manifest) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf-8');
}

/**
 * Read a manifest.
 *
 * @param {string} filePath - Path.
 * @returns {object} Manifest.
 */
export function readManifest(filePath) {
  return JSON.parse(fs.readFileSync(filePath, 'utf-8'));
}

/**
 * Split the dataset's days into train / optional validation / test, by time.
 *
 * Splitting by time rather than at random is the only way to avoid leaking a
 * future purchase into the training window.
 *
 * @param {string[]} dts - All day strings, ascending.
 * @param {number} testDays - Number of trailing days for test.
 * @param {number} [validDays] - Number of days before test for validation.
 * @returns {{train: string[], valid: string[], test: string[]}} Split day lists.
 */
export function timeSplit(dts, testDays, validDays = 0) {
  const n = dts.length;
  // Fail loudly rather than publishing a dataset with an empty train split: with the
  // default `testDays` (a sixth of the range, at least a week) a short run would
  // otherwise hand every day to test and silently drop `splits/train.txt`.
  if (testDays + validDays >= n) {
    throw new Error(
      `test split (${testDays} days) + validation (${validDays} days) leaves no training ` +
      `days out of ${n}; lower --test-days/--valid-days or generate a longer range`
    );
  }
  const test = dts.slice(Math.max(0, n - testDays));
  const valid = validDays > 0 ? dts.slice(Math.max(0, n - testDays - validDays), Math.max(0, n - testDays)) : [];
  const train = dts.slice(0, Math.max(0, n - testDays - validDays));
  return { train, valid, test };
}
