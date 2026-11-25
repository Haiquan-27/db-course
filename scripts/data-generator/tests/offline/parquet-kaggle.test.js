/**
 * @fileoverview The Parquet conversion script and the Kaggle publication metadata.
 *
 * These two artifacts are rendered from `dataset-schema.js` and the manifest rather
 * than hand-written, and both are consumed *outside* this repo — the SQL by a Spark
 * cluster, the metadata by Kaggle's upload API, which validates lengths server-side
 * and rejects the upload. So the tests pin the parts that would otherwise only fail
 * after a multi-hour run: that the DDL covers the schema, that the CSV reader options
 * match how `stream-csv.js` actually writes (RFC 4180 quoting), and that the metadata
 * satisfies Kaggle's own limits.
 */

import test from 'node:test';
import assert from 'node:assert/strict';

import { renderParquetSql, sparkType, s3RootOf, PARQUET_CODEC } from '../../lib/parquet.js';
import { renderKaggleMetadata } from '../../lib/kaggle.js';
import { TABLES, columnsOf, DATASET } from '../../lib/dataset-schema.js';

const ROOT = 's3a://db-course/datasets/dining-user-behavior/v1/seed=42';
const DTS = ['2026-01-01', '2026-01-02'];
const sql = renderParquetSql({ root: ROOT, dts: DTS });

/** Minimal manifest shaped like `readManifest` output. */
const manifest = {
  seed: 42,
  profile: 'smoke',
  days: { count: 2, start: '2026-01-01', end: '2026-01-02' },
  users: { count: 20000 },
  tables: Object.fromEntries(Object.keys(TABLES).map((k) => [k, { rows: 1000, files: [] }])),
  totals: { files: 30, rows: 9000, raw_bytes: 1.19e9, bytes: 1.6e8 },
};

test('every column of every table reaches the DDL', () => {
  const esc = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  for (const key of Object.keys(TABLES)) {
    const table = key === 'events' ? 'parquet_events' : `parquet_${key}`;
    for (const col of columnsOf(key)) {
      // The partition column stays in the view (the CSV has it) but must not be a data
      // column of a partitioned table — Spark rejects a duplicated column otherwise.
      if (key === 'events' && col.name === 'event_date') continue;
      const decl = new RegExp(`${esc(col.name)} ${esc(sparkType(col))}(?=[,\\n])`);
      assert.ok(decl.test(sql), `${table}.${col.name} missing from DDL as ${sparkType(col)}`);
    }
  }
});

test('the CSV reader matches how the writer escapes', () => {
  // stream-csv.js doubles inner quotes (RFC 4180). Spark's defaults (`\` escape,
  // single-line) mis-parse exactly those rows, so both must be set explicitly.
  assert.match(sql, /quote '"'/);
  assert.match(sql, /escape '"'/);
  assert.match(sql, /multiLine 'true'/);
  assert.match(sql, /mode 'FAILFAST'/, 'a malformed row must fail the run, not become NULLs');
});

test('one INSERT per day, into a static partition', () => {
  for (const dt of DTS) {
    assert.match(sql, new RegExp(`INSERT OVERWRITE TABLE parquet_events PARTITION \\(event_date = '${dt}'\\)`));
  }
  assert.equal((sql.match(/INSERT OVERWRITE TABLE parquet_events/g) || []).length, DTS.length);
  // The partition column is in the partition spec, so it must not also be selected.
  assert.match(sql, /SELECT \/\*\+ REPARTITION\(\d+\) \*\/ event_id, event_name, event_time, /);
  assert.doesNotMatch(sql, /SELECT \/\*\+ REPARTITION\(\d+\) \*\/[^\n]*event_date/);
});

test('source paths cover every shard and the whole day range', () => {
  // A directory path, not a single part file: a sharded dataset writes
  // users-part-00.csv.gz … — naming one part would silently drop seven eighths.
  assert.match(sql, new RegExp(`path '${ROOT}/users'`));
  assert.match(sql, new RegExp(`path '${ROOT}/events/dt=2026-01-02'`));
  assert.doesNotMatch(sql, /part-\d+\.csv/);
});

test('the output file count is decided by a size target, not by the reader', () => {
  assert.match(sql, /SET spark\.sql\.parquet\.compression\.codec=zstd/);
  assert.match(sql, /SET spark\.sql\.session\.timeZone=UTC/, 'the dataset is UTC; the JVM default must not leak in');
  assert.match(sql, /SET spark\.sql\.adaptive\.advisoryPartitionSizeInBytes=\d+m/);

  // The target is inert without both of these: parallelismFirst=true coalesces towards
  // 1 MB and ignores it, and minPartitionNum defaults to the cluster's parallelism, which
  // refuses to merge below the executor core count.
  assert.match(sql, /SET spark\.sql\.adaptive\.coalescePartitions\.parallelismFirst=false/);
  assert.match(sql, /SET spark\.sql\.adaptive\.coalescePartitions\.minPartitionNum=1/);

  // A `SELECT … FROM csv_view` has no exchange, so the write stage would inherit the
  // reader's partitioning — one output file per input file, and nothing for AQE to merge.
  const inserts = (sql.match(/INSERT OVERWRITE TABLE parquet_/g) || []).length;
  const hinted = (sql.match(/SELECT \/\*\+ REPARTITION\(\d+\) \*\//g) || []).length;
  assert.equal(hinted, inserts, `${inserts} INSERTs but ${hinted} with a REPARTITION hint`);

  // AQE only merges, so the hint caps the file count: 365 days × a runaway hint is the
  // ~73k-file dataset nobody wants to download.
  const eventParts = Number(sql.match(/INSERT OVERWRITE TABLE parquet_events PARTITION \(event_date = '[^']+'\)\n  SELECT \/\*\+ REPARTITION\((\d+)\) \*\//)[1]);
  assert.ok(eventParts > 0 && eventParts <= 32, `event partitions ${eventParts} would explode the file count`);
  assert.ok(PARQUET_CODEC);
});

test('the SQL is a function of the day list, not of the machine', () => {
  assert.equal(renderParquetSql({ root: ROOT, dts: DTS }), sql);
  assert.notEqual(renderParquetSql({ root: ROOT, dts: [...DTS, '2026-01-03'] }), sql);
});

test('a dataset with no days is refused rather than producing empty tables', () => {
  assert.throws(() => renderParquetSql({ root: ROOT, dts: [] }), /no days/);
});

test('s3RootOf is the path the deploy jobs upload to', () => {
  // deploy/k8s/offline-dataset-*.yaml DEST must stay in step with this.
  assert.equal(s3RootOf(42), ROOT);
});

test('kaggle metadata satisfies the limits the CLI enforces', () => {
  const meta = renderKaggleMetadata(manifest);
  assert.equal(meta.id, 'jacksonxiu/dining-user-behavior');
  assert.equal(meta.licenses.length, 1, 'the CLI requires exactly one licence');
  assert.ok(meta.title.length >= 6 && meta.title.length <= 50);
  assert.ok(meta.subtitle.length >= 20 && meta.subtitle.length <= 80, `subtitle ${meta.subtitle.length} chars`);
  const slug = meta.id.split('/')[1];
  assert.ok(slug.length >= 6 && slug.length <= 50);
});

test('the metadata carries no keywords', () => {
  // Kaggle validates tags against a controlled vocabulary and drops the ones that miss —
  // reporting it only *after* the upload, so the field would silently publish nothing.
  const meta = renderKaggleMetadata(manifest);
  assert.equal(meta.keywords, undefined);
  assert.equal(Object.keys(meta).includes('keywords'), false);
});

test('kaggle metadata describes the dataset it ships with', () => {
  const meta = renderKaggleMetadata(manifest);
  // Scale comes from the manifest, so a regenerated dataset cannot keep an old blurb.
  assert.match(meta.subtitle, /20,000 users · 2 days/);
  assert.match(meta.description, /20,000 users over 2 days/);
  assert.match(meta.description, /2026-01-01 … 2026-01-02/);
  assert.match(meta.description, new RegExp(DATASET.license));
  for (const key of Object.keys(TABLES)) assert.match(meta.description, new RegExp(`\`${key}\``));
});

test('a subtitle that would be rejected is caught here, not by Kaggle', () => {
  // 6 days of smoke-scale data used to be the shortest subtitle we could render; make
  // sure the guard exists rather than trusting every future phrasing to fit.
  const bad = renderKaggleMetadata({ ...manifest, users: { count: 1 } });
  assert.ok(bad.subtitle.length >= 20);
});
