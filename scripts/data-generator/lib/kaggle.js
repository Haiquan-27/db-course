/**
 * @fileoverview Renders `dataset-metadata.json` — the file Kaggle's CLI reads when
 * publishing (`kaggle datasets create|version -p <dir>`).
 *
 * Generated rather than hand-written so the published description cannot disagree with
 * the data: the row counts, the user/day scale and the licence all come from the
 * manifest of the very dataset being uploaded. Items that only appear in a hand-edited
 * metadata file go stale the first time the dataset is regenerated.
 *
 * Kaggle enforces a few lengths client-side and rejects the upload otherwise (title
 * 6–50 chars, slug 6–50, subtitle 20–80), so the strings here are assembled and then
 * asserted rather than left to chance.
 */

import { DATASET, TABLES } from './dataset-schema.js';

/** Kaggle account that owns the published dataset. */
export const KAGGLE_OWNER = 'jacksonxiu';

/**
 * No `keywords`, deliberately.
 *
 * Kaggle matches tags against a controlled vocabulary and does not fail the upload when
 * one misses — it prints `The following are not valid tags…` at the very end, after the
 * multi-hour upload, and publishes the dataset without them. Seven conventional tags
 * (`food-delivery`, `time-series`, …) were tried and all seven were dropped, including
 * ones that are demonstrably in the vocabulary. Shipping a field that never lands is worse
 * than not shipping it: it reads as "tagged" in the metadata file while the published
 * dataset has no tags at all.
 */

/** `1,234,567` — Kaggle renders markdown, thousands separators read better. */
const n = (v) => Number(v).toLocaleString('en-US');

/**
 * Render the metadata object.
 *
 * @param {object} manifest - Dataset manifest (merged, for a sharded run).
 * @param {object} [opts] - Options.
 * @param {string} [opts.owner] - Kaggle account (default `KAGGLE_OWNER`).
 * @returns {object} Metadata, ready to `JSON.stringify`.
 */
export function renderKaggleMetadata(manifest, { owner = KAGGLE_OWNER } = {}) {
  const users = manifest.users ? manifest.users.count : 0;
  const days = manifest.days ? manifest.days.count : 0;
  const rows = manifest.tables || {};
  const rowsOf = (k) => (rows[k] ? n(rows[k].rows) : '0');
  // Two sizes, because they differ by an order of magnitude and the page is read by people
  // deciding whether they can download it: the CSV form is published gzipped on S3, and what
  // ships to Kaggle is the Parquet form (a third number, only known after the conversion).
  // "700 GB of CSV" alone reads as a 700 GB download, which it is not.
  const totals = manifest.totals || {};
  const gzGb = ((totals.bytes || 0) / 1e9).toFixed(1);
  const rawGb = ((totals.raw_bytes || 0) / 1e9).toFixed(1);

  const subtitle = `${n(users)} users · ${days} days of orders, reviews and ad events`;

  const table = Object.keys(TABLES)
    .map((k) => `| \`${k}\` | ${rowsOf(k)} | ${TABLES[k].desc} |`)
    .join('\n');

  const description = [
    `Event-level data from an online food-delivery platform: ${n(users)} users over ${days} days`,
    `(${manifest.days ? `${manifest.days.start} … ${manifest.days.end}` : '—'}), ${gzGb} GB of gzipped CSV`,
    `(${rawGb} GB uncompressed). The copy published here is Parquet (see below).`,
    '',
    '### Tables',
    '',
    '| Table | Rows | Description |',
    '|---|---:|---|',
    table,
    '',
    '### Files',
    '',
    '- `parquet/` — the same tables as Parquet (`event_date`-partitioned, zstd), plus the',
    '  other tables as single directories.',
    '- `parquet.sql` — the Spark SQL that builds the Parquet form from the CSVs, so the',
    '  conversion can be re-run or audited.',
    '- `DATA_DICTIONARY.md` — every column, its type and its meaning.',
    '- `COLUMN_MAPPING.md` — mapping to the platform\'s internal storage schema.',
    '- `manifest.json` — row count, byte size and sha256 for every file (hashed over',
    '  decompressed bytes).',
    '- `splits/` — `train.txt` / `test.txt`, one `YYYY-MM-DD` per line. The split is',
    '  temporal, never random: a user appears in both halves, which is what makes',
    '  next-order prediction a meaningful task.',
    '- `sample/` — 1,000 uncompressed rows of every table, for a quick look without',
    '  downloading the Parquet.',
    '',
    '### Timestamps and identifiers',
    '',
    'All timestamps are UTC in `YYYY-MM-DD HH:MM:SS`. Every `*_id` is an opaque string —',
    'read them as strings, or a reader will silently turn `u_00000000002A` into a number.',
    '',
    '### Licence',
    '',
    `${DATASET.license}. You are free to share and adapt the material with attribution.`,
  ].join('\n');

  const meta = {
    title: DATASET.title,
    id: `${owner}/${DATASET.name}`,
    subtitle,
    description,
    licenses: [{ name: DATASET.license }],
  };

  // Fail here rather than after a multi-hour upload: the CLI checks these server-side.
  if (meta.title.length < 6 || meta.title.length > 50) throw new Error(`kaggle title length ${meta.title.length}`);
  if (DATASET.name.length < 6 || DATASET.name.length > 50) throw new Error(`kaggle slug length ${DATASET.name.length}`);
  if (subtitle.length < 20 || subtitle.length > 80) throw new Error(`kaggle subtitle length ${subtitle.length}: ${subtitle}`);
  return meta;
}
