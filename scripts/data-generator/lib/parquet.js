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

/**
 * Render the full conversion script.
 *
 * Events are written one partition per statement rather than with a single dynamic
 * partition INSERT: at the `standard` profile that would be one 2.15 B row shuffle
 * producing an unbounded number of files, and a failure anywhere would mean redoing
 * all of it. Per-day statements keep each at ~6 M rows and can be re-run individually.
 *
 * @param {object} opts - Options.
 * @param {string} opts.root - S3 root of the CSV dataset (`s3a://…`).
 * @param {string[]} opts.dts - The `YYYY-MM-DD` days present in the dataset.
 * @param {string} [opts.parquetDir] - Subdirectory for the Parquet form (default `parquet`).
 * @param {object} [opts.rowsOf] - Table key → row count, only used for comments.
 * @param {string[]} [opts.only] - Restrict to these table keys (default: all).
 * @returns {string} SQL script.
 */
export function renderParquetSql({ root, dts, parquetDir = 'parquet', rowsOf = null, only = null }) {
  if (!dts || dts.length === 0) throw new Error('renderParquetSql: no days given');
  const src = root.replace(/\/+$/, '');
  const dst = `${src}/${parquetDir}`;
  const wanted = (key) => !only || only.includes(key);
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
  // A bare `SELECT … FROM csv_view` has no exchange, so the write stage inherits the
  // *reader's* partitioning: one output file per input file. That is where the file count
  // actually comes from — with 8 CSV shards per day it is 8 files/day, ~2.9k files for the
  // standard profile at ~25 MB each, and `spark.sql.shuffle.partitions` does not enter into
  // it at all. The REPARTITION hint on every INSERT below puts an exchange back, which is
  // the only thing AQE is able to merge; the *size* of the files is then decided by the
  // advisory target rather than by the partition count.
  //
  // Three of these are not defaults, and each is load-bearing:
  //   - `parallelismFirst` defaults to true, and then Spark ignores the advisory target
  //     entirely and coalesces towards 1 MB — i.e. it maximises task count, which is the
  //     opposite of what a published dataset wants.
  //   - `minPartitionNum` defaults to the cluster's default parallelism (here: executor
  //     cores). Left alone it refuses to merge below ~64 partitions and quietly undoes the
  //     target for everything smaller than 64 × 256 MB.
  //   - AQE only ever merges, never splits, so the pre-shuffle partition count is an upper
  //     bound on the file count. That is what the two constants below are for.
  const FILE_TARGET = '256m';
  const FACT_PARTS = 32; // dimension + fact tables: fine enough for AQE to trim to target
  const EVENT_PARTS = 8; // one day of events, read from that day's 8 CSV shards

  L.push(
    '-- Output files are coalesced to ~256 MB: few enough for rustfs (NFS-backed, and slow',
    '-- on small files), large enough that a reader still gets parallelism out of one file.',
    `SET spark.sql.adaptive.advisoryPartitionSizeInBytes=${FILE_TARGET};`,
    'SET spark.sql.adaptive.enabled=true;',
    'SET spark.sql.adaptive.coalescePartitions.enabled=true;',
    'SET spark.sql.adaptive.coalescePartitions.parallelismFirst=false;',
    'SET spark.sql.adaptive.coalescePartitions.minPartitionNum=1;',
    ''
  );

  // ── Dimension and fact tables: one view + one table each ──
  for (const key of Object.keys(TABLES)) {
    if (key === 'events' || !wanted(key)) continue;
    const cols = columnsOf(key);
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
      `  SELECT /*+ REPARTITION(${FACT_PARTS}) */ ${nameList(cols)} FROM csv_${key};`,
      ''
    );
  }

  // ── events: partitioned by event_date, one statement per day ──
  if (wanted('events')) {
    const cols = columnsOf('events');
    const partCol = cols.find((c) => c.name === 'event_date');
    if (!partCol) throw new Error('events table has no event_date column');
    const dataCols = cols.filter((c) => c.name !== 'event_date');

    L.push(
      `-- ══ events ══${rowsComment(rowsOf, 'events')}`,
      '-- Partitioned by event_date; each day mirrors the CSV `dt=` partition of the same',
      '-- name, so a reader can prune to a day on both forms identically.',
      `CREATE TABLE parquet_events (`,
      columnList(dataCols),
      `) USING parquet PARTITIONED BY (event_date DATE) LOCATION '${dst}/events';`,
      ''
    );

    for (const dt of dts) {
      const view = `csv_events_${dtDigits(dt)}`;
      L.push(
        `CREATE OR REPLACE TEMPORARY VIEW ${view} (`,
        columnList(cols),
        `) USING csv OPTIONS (${csvOptions(`${src}/events/dt=${dt}`)});`,
        `INSERT OVERWRITE TABLE parquet_events PARTITION (event_date = '${dt}')`,
        `  SELECT /*+ REPARTITION(${EVENT_PARTS}) */ ${nameList(dataCols)} FROM ${view};`,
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
