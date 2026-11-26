/**
 * @fileoverview Dataset artifacts: README.md, DATA_DICTIONARY.md,
 * COLUMN_MAPPING.md, the train/test split lists and the small CSV samples.
 *
 * Everything is rendered from `dataset-schema.js`, so a new column shows up in all
 * four places at once.
 */

import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';
import zlib from 'node:zlib';
import { DATASET, TABLES } from './dataset-schema.js';
import { DIRTY_PROFILES } from './dirty.js';

const fmt = (n) => Number(n || 0).toLocaleString('en-US');

/**
 * Render README.md.
 *
 * @param {object} manifest - Completed manifest.
 * @param {object} [opts] - `{ reproduceCommand }`.
 * @returns {string} Markdown.
 */
export function renderReadme(manifest, opts = {}) {
  const t = manifest.tables;
  const lines = [];
  lines.push(`# ${DATASET.title} (\`${DATASET.name}\` ${DATASET.version})`);
  lines.push('');
  lines.push('A large-scale event-level dataset for online food-delivery research: user activity,');
  lines.push('orders and their line items, reviews, advertising exposure and clicks, plus a restaurant');
  lines.push('and menu catalogue.');
  lines.push('');
  lines.push('## At a glance');
  lines.push('');
  lines.push('| | |');
  lines.push('|---|---|');
  lines.push(`| Users | ${fmt(manifest.users.count)} |`);
  lines.push(`| Restaurants | ${fmt(manifest.restaurants.count)} |`);
  lines.push(`| Menu items | ${fmt(t.menu_items ? t.menu_items.rows : 0)} |`);
  lines.push(`| Orders | ${fmt(t.orders ? t.orders.rows : 0)} |`);
  lines.push(`| Order lines | ${fmt(t.order_items ? t.order_items.rows : 0)} |`);
  lines.push(`| Reviews | ${fmt(t.reviews ? t.reviews.rows : 0)} |`);
  lines.push(`| Ad impressions | ${fmt(t.ad_impressions ? t.ad_impressions.rows : 0)} |`);
  lines.push(`| Ad clicks | ${fmt(t.ad_clicks ? t.ad_clicks.rows : 0)} |`);
  lines.push(`| Events | ${fmt(t.events ? t.events.rows : 0)} |`);
  lines.push(`| Period | ${manifest.days.start} … ${manifest.days.end} (${manifest.days.count} days) |`);
  lines.push(`| Compression | gzip (one file per table, or one per shard) |`);
  lines.push('');
  lines.push('## Files');
  lines.push('');
  lines.push('| Path | Rows | Description |');
  lines.push('|---|---:|---|');
  for (const [key, table] of Object.entries(TABLES)) {
    const info = t[key];
    if (!info) continue;
    // The Rows column is the table total, so the path has to be the *pattern*, not one
    // concrete shard: printing `users/users-part-00.csv.gz | 20,000` tells a reader that
    // file holds 20,000 rows when it holds 2,500 of them.
    const file = key === 'events'
      ? 'events/dt=YYYY-MM-DD/part-NN.csv.gz'
      : `${key}/${path.basename(info.files[0].path).replace(/part-\d+/, 'part-NN')}`;
    lines.push(`| \`${file}\` | ${fmt(info.rows)} | ${table.desc} |`);
  }
  lines.push('| `splits/train.txt`, `splits/test.txt` | — | One `YYYY-MM-DD` per line. Split by time, never at random. |');
  lines.push('| `sample/*_head1000.csv` | 1,000 | Uncompressed first rows of each table, for a quick look. |');
  lines.push('| `manifest.json` | — | Row counts, sizes and sha256 of every file (over uncompressed bytes). |');
  lines.push('');
  lines.push('Tables with more than one shard are named `<table>-part-NN.csv.gz`; concatenating the');
  lines.push('shards in part order reproduces the table. Event files are partitioned by day, so a');
  lines.push('range scan only touches the days it needs.');
  lines.push('');
  lines.push('## Parquet form');
  lines.push('');
  lines.push('Every table above also exists as zstd Parquet under `parquet/`, and that is the copy');
  lines.push('published to Kaggle — the paths in the quick start below are the CSV ones, so on Kaggle');
  lines.push('read `parquet/<table>` instead. `parquet/events` is Hive-partitioned by `event_date`,');
  lines.push('one directory per day, the same days as the CSV `dt=` partitions, and it prunes on them');
  lines.push('the same way. `parquet.sql` (shipped alongside) rebuilds the whole Parquet form from the');
  lines.push('CSVs: `spark-sql -f parquet.sql`.');
  lines.push('');
  // The example uses the manifest's own paths: a single-shard run publishes
  // `users/users.csv.gz`, a sharded one `users/users-part-NN.csv.gz`, and an example
  // that hardcodes the wrong one wastes the reader's first five minutes.
  const usersPath = (t.users && t.users.files.length ? t.users.files[0].path : 'users/users.csv.gz');
  const eventsPath = (t.events && t.events.files.length ? t.events.files[0].path : 'events/dt=YYYY-MM-DD/part-00.csv.gz');
  const eventsTemplate = eventsPath.replace(/dt=[^/]+/, 'dt={dt}').replace(/part-\d+/, 'part-{part:02d}');
  const shards = Math.max(1, manifest.shard ? manifest.shard.count : 1);
  // Every shard of a dimension table reads as *the* table only if all of them are read:
  // `read_csv("users/users-part-00.csv.gz")` silently hands back an eighth of the users,
  // and every order in the file then points at a user the reader does not have.
  const usersSharded = shards > 1 && /part-\d+/.test(usersPath);
  lines.push('## Quick start');
  lines.push('');
  lines.push('```python');
  lines.push('import pandas as pd');
  lines.push('');
  if (usersSharded) {
    lines.push('users = pd.concat([');
    lines.push(`    pd.read_csv(f"${usersPath.replace(/part-\d+/, 'part-{part:02d}')}", dtype={"user_id": "string", "phone": "string"})`);
    lines.push(`    for part in range(${shards})`);
    lines.push('], ignore_index=True)');
  } else {
    lines.push(`users = pd.read_csv("${usersPath}", dtype={"user_id": "string", "phone": "string"})`);
  }
  lines.push('');
  lines.push('train_days = set(open("splits/train.txt").read().split())');
  lines.push('events = pd.concat([');
  lines.push(`    pd.read_csv(f"${eventsTemplate}")`);
  lines.push(`    for dt in sorted(train_days) for part in range(${shards})`);
  lines.push('], ignore_index=True)');
  lines.push('```');
  lines.push('');
  lines.push('> `user_id`, `phone` and every `*_id` are opaque strings — read them with an explicit');
  lines.push('> string dtype, otherwise pandas will turn `u_00000000002A`-style values into lossy numbers.');
  lines.push('');
  lines.push('```python');
  lines.push('# Parquet form — same tables, no shard/part bookkeeping');
  lines.push('users = pd.read_parquet("parquet/users")');
  lines.push('events = pd.read_parquet("parquet/events")  # every day; pass filters=[...] to prune');
  lines.push('```');
  lines.push('');
  lines.push('## Splits');
  lines.push('');
  lines.push('| Split | Days | Window |');
  lines.push('|---|---:|---|');
  for (const [name, days] of Object.entries(manifest.splits)) {
    if (!days || days.length === 0) continue;
    lines.push(`| ${name} | ${days.length} | ${days[0]} … ${days[days.length - 1]} |`);
  }
  lines.push('');
  lines.push('Splits are contiguous in time. A user may appear in both train and test — the split is');
  lines.push('temporal, not user-based, which is what makes next-order prediction a meaningful task.');
  lines.push('');
  lines.push('## Schema');
  lines.push('');
  lines.push('Column-level documentation is in [`DATA_DICTIONARY.md`](DATA_DICTIONARY.md); the mapping to');
  lines.push('the platform\'s internal storage schema is in [`COLUMN_MAPPING.md`](COLUMN_MAPPING.md).');
  lines.push('');
  lines.push('All timestamps are **UTC**, formatted `YYYY-MM-DD HH:MM:SS`.');
  lines.push('');
  lines.push('## Known data quality issues');
  lines.push('');
  lines.push('These are present on purpose — cleaning them up is part of working with the data.');
  lines.push('');
  const policy = DIRTY_PROFILES[manifest.dirty_profile] || DIRTY_PROFILES.realistic;
  lines.push(`- ${(policy.duplicateEvent * 100).toFixed(1)}% of events are re-reported: the same \`event_id\` appears twice.`);
  lines.push(`- ${(policy.cityAlias * 100).toFixed(0)}% of city values use an alias or a different case (\`北京市\`, \`Shanghai\`, \`SHENZHEN\`).`);
  lines.push(`- ${(policy.birthYearMissing * 100).toFixed(0)}% of users have no \`birth_year\`; ${(policy.ratingMissing * 100).toFixed(0)}% of restaurants have no \`avg_rating\`.`);
  lines.push(`- ${(policy.utmMissing * 100).toFixed(0)}% of sessions carry no UTM parameters; ${(policy.reviewReplyMissing * 100).toFixed(0)}% of reviews have no merchant reply; ${(policy.remarkMissing * 100).toFixed(0)}% of orders have no remark.`);
  lines.push('- ~15% of sessions are anonymous: `user_id` is empty while `device_id` is present.');
  lines.push('- Refunded orders have a **negative** `actual_amount` (the refunded amount).');
  lines.push('- Cancelled orders have `cancel_time` but no `pay_time`; refunded orders have `refund_time`.');
  lines.push('- Several events can share a timestamp: times are recorded at second granularity.');
  lines.push('');
  lines.push('## License');
  lines.push('');
  lines.push(`${DATASET.license}. You are free to share and adapt the material with attribution.`);
  lines.push('');
  lines.push('## Citation');
  lines.push('');
  lines.push('```');
  lines.push(DATASET.citation);
  lines.push('```');
  lines.push('');
  lines.push('## Provenance');
  lines.push('');
  lines.push('| | |');
  lines.push('|---|---|');
  lines.push(`| Dataset | \`${manifest.dataset}\` ${manifest.version} |`);
  lines.push(`| Generator version | \`${manifest.generator_version}\` |`);
  lines.push(`| Seed | \`${manifest.seed}\` |`);
  lines.push(`| Profile | \`${manifest.profile}\` |`);
  lines.push(`| Built | ${manifest.generated_at} |`);
  if (opts.reproduceCommand) {
    lines.push(`| Rebuild | \`${opts.reproduceCommand}\` |`);
  }
  lines.push('');
  lines.push('The dataset is a deterministic function of the seed: regenerating with the same seed,');
  lines.push('profile and shard layout reproduces every file byte for byte, and `manifest.json` records');
  lines.push('the sha256 of each file so the claim can be checked.');
  lines.push('');
  return lines.join('\n');
}

/**
 * Render DATA_DICTIONARY.md.
 *
 * @returns {string} Markdown.
 */
export function renderDataDictionary() {
  const lines = [];
  lines.push(`# Data dictionary — \`${DATASET.name}\` ${DATASET.version}`);
  lines.push('');
  lines.push('All timestamps are UTC. Amounts are in CNY (¥). Booleans are written as `true` / `false`.');
  lines.push('Empty means the value is absent, not zero.');
  lines.push('');
  for (const [key, table] of Object.entries(TABLES)) {
    lines.push(`## \`${key}\``);
    lines.push('');
    lines.push(table.desc);
    lines.push('');
    lines.push('| Column | Type | Description |');
    lines.push('|---|---|---|');
    for (const col of table.columns) {
      lines.push(`| \`${col.name}\` | ${col.type} | ${col.desc} |`);
    }
    lines.push('');
  }
  return lines.join('\n');
}

/**
 * Render COLUMN_MAPPING.md (published column → platform-internal column).
 *
 * @returns {string} Markdown.
 */
export function renderColumnMapping() {
  const lines = [];
  lines.push(`# Column mapping — \`${DATASET.name}\` ↔ platform schema`);
  lines.push('');
  lines.push('The published dataset uses public-dataset naming. The table below maps each column to the');
  lines.push('platform\'s internal storage schema, so the dataset can be joined against a running instance.');
  lines.push('');
  lines.push('| Published table | Published column | Internal table.column |');
  lines.push('|---|---|---|');
  for (const [key, table] of Object.entries(TABLES)) {
    for (const col of table.columns) {
      lines.push(`| \`${key}\` | \`${col.name}\` | ${col.internal ? `\`${col.internal}\`` : '— (derived)'} |`);
    }
  }
  lines.push('');
  lines.push('## Name changes worth calling out');
  lines.push('');
  lines.push('| Published | Internal |');
  lines.push('|---|---|');
  lines.push('| `event_name` | `t_track_event.event_type` |');
  lines.push('| `properties` | `t_track_event.extra_data` |');
  lines.push('| `item_id` | `t_menu_item.dish_id` / `t_order_item.dish_id` |');
  lines.push('| `spec_name` | `t_order_item.spec_desc` |');
  lines.push('| `ad_impressions.placement` | `t_ad_campaign` placement (denormalised) |');
  lines.push('');
  return lines.join('\n');
}

/**
 * Write the split day lists.
 *
 * @param {string} root - Dataset root.
 * @param {object} splits - `{ train: string[], valid: string[], test: string[] }`.
 * @returns {string[]} Written paths.
 */
export function writeSplits(root, splits) {
  const dir = path.join(root, 'splits');
  fs.mkdirSync(dir, { recursive: true });
  const written = [];
  for (const [name, days] of Object.entries(splits)) {
    if (!days || days.length === 0) continue;
    const file = path.join(dir, `${name}.txt`);
    fs.writeFileSync(file, `${days.join('\n')}\n`, 'utf-8');
    written.push(file);
  }
  return written;
}

/**
 * Copy the first `n` data rows of a CSV (optionally gzipped) into an uncompressed
 * sample file, keeping exactly one header line.
 *
 * `srcPaths` is a **list**: with a sharded run the rows of one table are spread over
 * `partCount` files, and shard 0 alone may hold fewer than `n` of them (`restaurants` is
 * 20,945 rows ÷ 64 shards ≈ 327/shard). Reading only shard 0 produced a 327-row
 * `restaurants_head1000.csv` while the file name, the README's table
 * (`| sample/*_head1000.csv | 1,000 |`) and the Kaggle description all say 1,000 — the
 * published artifact contradicting its own documentation. Shards are cut as contiguous
 * ascending id ranges, so concatenating them in shard order *is* "the table's first n
 * rows". A single path is still accepted and behaves as before.
 *
 * @param {string|string[]} srcPaths - Source file(s), in row order.
 * @param {string} destPath - Destination file.
 * @param {number} [n] - Data rows wanted (header excluded).
 * @returns {Promise<number>} Data rows written.
 */
export async function extractSample(srcPaths, destPath, n = 1000) {
  const sources = Array.isArray(srcPaths) ? srcPaths : [srcPaths];
  fs.mkdirSync(path.dirname(destPath), { recursive: true });
  const out = fs.createWriteStream(destPath);
  let dataRows = 0;
  let header = null;
  for (const src of sources) {
    if (!fs.existsSync(src)) continue;
    const raw = fs.createReadStream(src);
    const input = src.endsWith('.gz') ? raw.pipe(zlib.createGunzip()) : raw;
    const rl = readline.createInterface({ input, crlfDelay: Infinity });
    let first = true;
    for await (const line of rl) {
      if (first) {
        first = false;
        // 每个分片文件**自己都带表头**。只有第一个分片的表头进样本，后面的丢掉 ——
        // 否则表头会变成样本正中间的一行"数据"，字段数还跟别行对不上。
        if (header === null) {
          header = line;
          out.write(`${line}\n`);
        }
        continue;
      }
      if (dataRows >= n) break;
      out.write(`${line}\n`);
      dataRows++;
    }
    rl.close();
    raw.destroy();
    input.destroy();
    if (dataRows >= n) break;
  }
  await new Promise((resolve) => out.end(resolve));
  return dataRows;
}

/**
 * Write a `_SUCCESS` marker (the cluster convention downstream jobs wait on).
 *
 * @param {string} root - Dataset root.
 * @returns {string} Marker path.
 */
export function writeSuccessMarker(root) {
  const file = path.join(root, '_SUCCESS');
  fs.writeFileSync(file, `${new Date().toISOString()}\n`, 'utf-8');
  return file;
}
