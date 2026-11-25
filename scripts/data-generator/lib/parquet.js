/**
 * @fileoverview Renders the Spark SQL that converts the published CSV dataset into
 * its Parquet form.
 *
 * Why generate the SQL instead of hand-writing it into a ConfigMap: the column lists
 * must match `dataset-schema.js` exactly, and a job holding 200 hand-copied column
 * names drifts the first time a column is added. Here the DDL is rendered from the
 * same schema the CSV writer uses, so the two forms cannot disagree.
 *
 * The script ships next to the dataset (`parquet.sql`) and is what makes the Parquet
 * form reproducible by anyone holding the CSVs: `spark-sql -f parquet.sql`.
 *
 * Three details the CSV writer forces on the reader:
 *   - quoting is RFC 4180 (a field containing `"`, `,` or a newline is quoted, inner
 *     quotes doubled), so Spark needs `quote '"' escape '"' multiLine 'true'`; Spark's
 *     defaults (`\` escapes, single-line) silently mis-parse exactly those rows.
 *   - an empty field means "absent", not zero, so `nullValue` is left alone — a missing
 *     `birth_year` becomes NULL only because INT cannot hold the empty string.
 *   - `mode FAILFAST`: one malformed row must fail the conversion, not quietly become a
 *     row of NULLs in a published Parquet file.
 */

import { TABLES, columnsOf, DATASET } from './dataset-schema.js';

/** dataset-schema.js type → Spark SQL type. */
const SPARK_TYPES = {
  text: 'STRING',
  int: 'INT',
  money: 'DECIMAL(10,2)',
  float: 'DOUBLE',
  datetime: 'TIMESTAMP',
  date: 'DATE',
  bool: 'BOOLEAN',
  json: 'STRING',
};

/**
 * Parquet compression codec.
 *
 * zstd rather than Spark's snappy default: on this data it is ~25% smaller, and both
 * pandas/pyarrow and every Spark 3.x read it. The dataset is 700 GB raw, so the codec
 * is worth a deliberate choice rather than a default.
 */
export const PARQUET_CODEC = 'zstd';

/** Spark type for a column definition. */
export function sparkType(column) {
  const t = SPARK_TYPES[column.type];
  if (!t) throw new Error(`no Spark type for column type ${column.type} (${column.name})`);
  return t;
}

/** Default S3 location of a published dataset (must match the K8s jobs' DEST). */
export function s3RootOf(seed, name = DATASET.name, version = DATASET.version) {
  return `s3a://db-course/datasets/${name}/${version}/seed=${seed}`;
}

/** `col TYPE,` per line — the body of a `CREATE ... ( ... )`. */
function columnList(columns, indent = '  ') {
  return columns
    .map((c, i) => `${indent}${c.name} ${sparkType(c)}${i === columns.length - 1 ? '' : ','}`)
    .join('\n');
}

/** `col, col, col` — a SELECT list. */
const nameList = (columns) => columns.map((c) => c.name).join(', ');

/** CSV reader options; see the header note on quoting and FAILFAST. */
function csvOptions(path) {
  return [
    `path '${path}'`,
    "header 'true'",
    "quote '\"'",
    "escape '\"'",
    "multiLine 'true'",
    "mode 'FAILFAST'",
    "encoding 'UTF-8'",
  ].join(', ');
}

/** The `YYYY-MM-DD` of a day, as a SQL identifier suffix (`20261026`). */
const dtDigits = (dt) => dt.replace(/-/g, '');

/** Row count of a table in the manifest, for the `-- rows:` comments. */
function rowsComment(rowsOf, key) {
  // Loose null check on purpose: with no `rowsOf` at all this is `null && …` = null,
  // and `undefined` is what a manifest missing that table yields. Both mean "no comment".
  const n = rowsOf ? rowsOf[key] : undefined;
  return n == null ? '' : `  (${n.toLocaleString()} rows)`;
}

/** Target size of one output Parquet file. */
export const FILE_TARGET_BYTES = 256 * 1024 * 1024;

/**
 * Parquet(zstd) bytes per gzip-CSV byte, measured on this dataset (the manifest carries
 * both, so the estimate below is derived from the data being converted, not guessed).
 */
const PARQUET_PER_GZIP = 0.8;

/** Output partitions for `gzipBytes`, at the file-size target. */
function partsFor(gzipBytes) {
  if (!(gzipBytes > 0)) return 1;
  return Math.min(MAX_PARTS, Math.max(1, Math.round((gzipBytes * PARQUET_PER_GZIP) / FILE_TARGET_BYTES)));
}

/** Cap on partitions per statement — beyond this a statement is a shuffle, not a win. */
const MAX_PARTS = 64;

/**
 * How many Parquet bytes one events statement should cover.
 *
 * Every statement is a Spark job, and a job costs ~40–70 s here no matter how much data
 * it moves: measured on this cluster, the 4,189-row `restaurants` INSERT and the
 * 20,000-row `users` INSERT both took ~66 s (S3 listings against rustfs, task launch on
 * freshly scheduled executor pods, and the magic committer's rename). One statement per
 * day is therefore ~6 h of pure overhead for the `standard` profile's 365 days — more
 * than the generation itself. Batching days into one statement amortises that away.
 */
const EVENT_BATCH_BYTES = 8 * 1024 ** 3;

/**
 * Partition hint for a stage that reads `readParts` partitions and should write `parts`.
 *
 * `COALESCE` merges without a shuffle, which is what we want whenever the reader already
 * has more partitions than the target file count; it cannot *increase* the count, so a
 * table whose reader has fewer partitions than it needs (one gzip file per shard is
 * unsplittable, so n shards read as n tasks) gets a `REPARTITION` instead.
 */
function hintFor(parts, readParts) {
  return parts > readParts ? `REPARTITION(${parts})` : `COALESCE(${parts})`;
}

/** Split a list into chunks of at most `size`. */
function chunk(list, size) {
  const out = [];
  for (let i = 0; i < list.length; i += size) out.push(list.slice(i, i + size));
  return out;
}

/**
 * Render the full conversion script.
 *
 * The number of output files is decided here, from the manifest's own byte counts, rather
 * than left to the reader or to AQE:
 *   - a bare `SELECT … FROM csv_view` has no exchange, so the write stage inherits the
 *     reader's partitioning — one output file per *input* file (8 CSV shards per day).
 *   - asking AQE to fix that does not work here. With `advisoryPartitionSizeInBytes=256m`,
 *     `parallelismFirst=false` and `minPartitionNum=1` — all set, all verified in the
 *     driver's `SET` echo — an `INSERT … SELECT /*+ REPARTITION(32) *\/` of the 20,000-row
 *     `users` table still produced 32 files of 30 KB each. The knobs are inert for this
 *     plan, so the hint below carries the decision instead, and the SET block is gone.
 *   - a hint alone cannot pick a good number either, because the right number depends on
 *     the data. So it is computed: partitions ≈ parquet bytes / 256 MB, from the gzip
 *     byte counts in the manifest (`PARQUET_PER_GZIP` converts).
 *
 * @param {object} opts - Options.
 * @param {string} opts.root - S3 root of the CSV dataset (`s3a://…`).
 * @param {string[]} opts.dts - The `YYYY-MM-DD` days present in the dataset.
 * @param {string} [opts.parquetDir] - Subdirectory for the Parquet form (default `parquet`).
 * @param {object} [opts.rowsOf] - Table key → row count, only used for comments.
 * @param {object} [opts.bytesOf] - Table key → gzip bytes, used to size the output.
 * @param {number} [opts.shards] - CSV shards per table (the reader's partition count).
 * @param {string[]} [opts.only] - Restrict to these table keys (default: all).
 * @returns {string} SQL script.
 */
export function renderParquetSql({
  root, dts, parquetDir = 'parquet', rowsOf = null, bytesOf = null, shards = 1, only = null,
}) {
  if (!dts || dts.length === 0) throw new Error('renderParquetSql: no days given');
  const src = root.replace(/\/+$/, '');
  const dst = `${src}/${parquetDir}`;
  const wanted = (key) => !only || only.includes(key);
  const gzipBytes = (key) => (bytesOf ? bytesOf[key] : undefined);
  // Tables are written by every shard, so the reader sees one file per shard.
  const readParts = Math.max(1, shards);
  const L = [];

  L.push(
    `-- Parquet form of the ${DATASET.name} ${DATASET.version} dataset.`,
    '--',
    `-- Source: ${src}`,
    `-- Target: ${dst}`,
    `-- Days:   ${dts[0]} .. ${dts[dts.length - 1]} (${dts.length})`,
    '--',
    '-- Reproduce with the S3A jars on the classpath:',
    '--   spark-sql -f parquet.sql',
    '--',
    `-- Parquet is written with ${PARQUET_CODEC}. The tables live in the in-memory session`,
    '-- catalog — the data files go to an explicit LOCATION and nothing is registered in',
    '-- the shared Hive metastore.',
    '',
    '-- The dataset is UTC end to end; this must not depend on the driver JVM default.',
    'SET spark.sql.session.timeZone=UTC;',
    `SET spark.sql.parquet.compression.codec=${PARQUET_CODEC};`,
    ''
  );

  // ── Output shape: how big the files are, and how many ──
  //
  // The count comes from `bytesOf` (see the doc comment above); with no byte counts to
  // work from — a bare render in a test, or a manifest written by an older version — fall
  // back to one partition per shard, which is the reader's own partitioning and therefore
  // never wrong, only possibly small.
  L.push(
    '-- Output file count and size are decided per table, from the byte counts in',
    `-- manifest.json: files target ${Math.round(FILE_TARGET_BYTES / 1024 / 1024)} MB. The hint on each INSERT is`,
    '-- what caps it — AQE coalescing does not apply to these write plans (measured: a',
    '-- 256 MB advisory target plus parallelismFirst=false still wrote 32 files of 30 KB).',
    ''
  );

  // ── Dimension and fact tables: one view + one table each ──
  for (const key of Object.keys(TABLES)) {
    if (key === 'events' || !wanted(key)) continue;
    const cols = columnsOf(key);
    const bytes = gzipBytes(key);
    const parts = bytes > 0 ? partsFor(bytes) : readParts;
    L.push(
      `-- ══ ${key} ══${rowsComment(rowsOf, key)}`,
      `CREATE OR REPLACE TEMPORARY VIEW csv_${key} (`,
      columnList(cols),
      `) USING csv OPTIONS (${csvOptions(`${src}/${key}`)});`,
      '',
      `CREATE TABLE parquet_${key} (`,
      columnList(cols),
      `) USING parquet LOCATION '${dst}/${key}';`,
      '',
      `INSERT OVERWRITE TABLE parquet_${key}`,
      `  SELECT /*+ ${hintFor(parts, readParts)} */ ${nameList(cols)} FROM csv_${key};`,
      ''
    );
  }

  // ── events: partitioned by event_date, written a batch of days at a time ──
  if (wanted('events')) {
    const cols = columnsOf('events');
    const partCol = cols.find((c) => c.name === 'event_date');
    if (!partCol) throw new Error('events table has no event_date column');
    const dataCols = cols.filter((c) => c.name !== 'event_date');
    const evBytes = gzipBytes('events');
    // Days per statement: as many as fit in EVENT_BATCH_BYTES, i.e. all of them for a
    // small dataset (one statement, one commit) and ~a fortnight for `standard`.
    const perDay = evBytes > 0 ? evBytes / dts.length : 0;
    const perBatch = perDay > 0 ? Math.max(1, Math.floor(EVENT_BATCH_BYTES / perDay)) : 1;
    const batches = chunk(dts, Math.min(dts.length, perBatch));
    const batchParts = partsFor(perDay * Math.min(dts.length, perBatch));

    L.push(
      `-- ══ events ══${rowsComment(rowsOf, 'events')}`,
      '-- Partitioned by event_date; each day mirrors the CSV `dt=` partition of the same',
      '-- name, so a reader can prune to a day on both forms identically.',
      `CREATE TABLE parquet_events (`,
      columnList(dataCols),
      `) USING parquet PARTITIONED BY (event_date DATE) LOCATION '${dst}/events';`,
      '',
      '-- Dynamic, because each statement below covers a batch of days: the default (static)',
      '-- mode needs a partition spec naming one day, and one statement per day is ~40-70 s',
      '-- of overhead each (see the note at the top of this script). Dynamic mode overwrites',
      '-- exactly the partitions the statement\'s own data contains, so a batch stays',
      '-- re-runnable on its own.',
      'SET spark.sql.sources.partitionOverwriteMode=dynamic;',
      ''
    );

    // One view per day: the reader must see a single day's directory, or the batch's
    // filter would have to scan every day of the dataset (`dt` is the directory name, not
    // a column of the CSV).
    for (const dt of dts) {
      L.push(
        `CREATE OR REPLACE TEMPORARY VIEW csv_events_${dtDigits(dt)} (`,
        columnList(cols),
        `) USING csv OPTIONS (${csvOptions(`${src}/events/dt=${dt}`)});`
      );
    }
    L.push('');

    for (const [i, batch] of batches.entries()) {
      const view = `csv_events_batch_${String(i).padStart(2, '0')}`;
      L.push(
        `-- ${batch[0]} … ${batch[batch.length - 1]} (${batch.length} day${batch.length === 1 ? '' : 's'}, ` +
        `~${Math.round((perDay * batch.length * PARQUET_PER_GZIP) / 1024 / 1024)} MB as Parquet)`,
        `CREATE OR REPLACE TEMPORARY VIEW ${view} AS`,
        batch
          .map((dt, j) => `  ${j === 0 ? 'SELECT' : 'UNION ALL SELECT'} * FROM csv_events_${dtDigits(dt)}`)
          .join('\n') + ';',
        `INSERT OVERWRITE TABLE parquet_events PARTITION (event_date)`,
        `  SELECT /*+ ${hintFor(batchParts, batch.length * readParts)} */ ` +
        `${nameList(dataCols)}, event_date FROM ${view};`,
        ''
      );
    }
  }

  L.push(
    '-- Done. Row counts should match manifest.json table for table (events are split',
    '-- across partitions, so compare the sum).',
    ''
  );

  return L.join('\n');
}
