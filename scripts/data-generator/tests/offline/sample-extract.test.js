/**
 * @fileoverview `sample/*_head<n>.csv` must actually contain `n` data rows.
 *
 * The samples are the one part of the dataset a reader looks at before downloading
 * anything, and both the README's Files table (`| sample/*_head1000.csv | 1,000 |`) and
 * the Kaggle description promise 1,000 rows per table. `extractSample` used to read a
 * **single** file, and with a sharded run that file was shard 0 — which for `restaurants`
 * holds 20,945 ÷ 64 ≈ 327 rows, so a run published `restaurants_head1000.csv` with 327
 * rows in it while its own documentation said 1,000.
 *
 * Shards are cut as contiguous ascending id ranges, so reading them in shard order is
 * exactly "the table's first n rows" — these tests pin that, including that only one
 * header survives and that the rows keep shard order.
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import zlib from 'node:zlib';

import { extractSample } from '../../lib/docs.js';

function tmpdir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'sample-extract-'));
}

/** Write a part file: header `id,val` then `rows` rows whose id encodes part & index. */
function part(dir, name, tag, rows, { gzip = true } = {}) {
  const body = ['id,val', ...Array.from({ length: rows }, (_, i) => `${tag}${String(i).padStart(4, '0')},v${i}`)]
    .join('\n') + '\n';
  const p = path.join(dir, name);
  fs.writeFileSync(p, gzip ? zlib.gzipSync(body) : body);
  return p;
}

function readRows(file) {
  const lines = fs.readFileSync(file, 'utf8').split('\n').filter((l) => l !== '');
  return { header: lines[0], rows: lines.slice(1) };
}

test('a single source keeps its old behaviour: header + n rows', async () => {
  const dir = tmpdir();
  const src = part(dir, 'users.csv.gz', 'u', 50);
  const dest = path.join(dir, 'sample', 'users_head10.csv');
  const written = await extractSample(src, dest, 10);
  assert.equal(written, 10);
  const { header, rows } = readRows(dest);
  assert.equal(header, 'id,val');
  assert.equal(rows.length, 10);
  assert.equal(rows[0], 'u0000,v0');
  assert.equal(rows[9], 'u0009,v9');
});

test('sources are concatenated in order until n rows are reached', async () => {
  // The published bug in miniature: part 0 alone has only 3 of the 10 requested rows.
  const dir = tmpdir();
  const p0 = part(dir, 'restaurants-part-00.csv.gz', 'a', 3);
  const p1 = part(dir, 'restaurants-part-01.csv.gz', 'b', 4);
  const p2 = part(dir, 'restaurants-part-02.csv.gz', 'c', 9);
  const dest = path.join(dir, 'sample', 'restaurants_head10.csv');
  const written = await extractSample([p0, p1, p2], dest, 10);
  assert.equal(written, 10, 'should have kept reading past part 0');
  const { header, rows } = readRows(dest);
  assert.equal(header, 'id,val', 'exactly one header line');
  assert.equal(rows.filter((r) => r === 'id,val').length, 0, 'no repeated header mid-file');
  assert.deepEqual(
    rows,
    ['a0000,v0', 'a0001,v1', 'a0002,v2',
     'b0000,v0', 'b0001,v1', 'b0002,v2', 'b0003,v3',
     'c0000,v0', 'c0001,v1', 'c0002,v2'],
    'rows must keep shard order and stop exactly at n'
  );
});

test('stops early instead of reading every part once n is satisfied', async () => {
  const dir = tmpdir();
  const p0 = part(dir, 'orders-part-00.csv.gz', 'x', 10);
  const p1 = part(dir, 'orders-part-01.csv.gz', 'y', 10);
  // part-01 is unreadable: reaching it would throw. Passing proves the loop broke at p0.
  fs.chmodSync(p1, 0o000);
  try {
    const dest = path.join(dir, 'sample', 'orders_head5.csv');
    assert.equal(await extractSample([p0, p1], dest, 5), 5);
    assert.equal(readRows(dest).rows.length, 5);
  } finally {
    fs.chmodSync(p1, 0o644);
  }
});

test('a table smaller than n yields what there is, and says so by its return value', async () => {
  const dir = tmpdir();
  const p0 = part(dir, 'restaurants-part-00.csv.gz', 'a', 2);
  const p1 = part(dir, 'restaurants-part-01.csv.gz', 'b', 3);
  const dest = path.join(dir, 'sample', 'restaurants_head1000.csv');
  const written = await extractSample([p0, p1], dest, 1000);
  assert.equal(written, 5);
  const { header, rows } = readRows(dest);
  assert.equal(header, 'id,val');
  assert.equal(rows.length, 5);
});

test('missing parts are skipped like before', async () => {
  const dir = tmpdir();
  const p0 = part(dir, 'users-part-00.csv.gz', 'a', 8);
  const missing = path.join(dir, 'users-part-01.csv.gz');
  const p1 = part(dir, 'users-part-02.csv.gz', 'c', 8);
  const dest = path.join(dir, 'sample', 'users_head10.csv');
  assert.equal(await extractSample([p0, missing, p1], dest, 10), 10);
  assert.equal(readRows(dest).rows[8], 'c0000,v0');
});

test('uncompressed parts work too', async () => {
  const dir = tmpdir();
  const p0 = part(dir, 'a.csv', 'a', 2, { gzip: false });
  const p1 = part(dir, 'b.csv', 'b', 2, { gzip: false });
  const dest = path.join(dir, 'sample', 'x_head3.csv');
  assert.equal(await extractSample([p0, p1], dest, 3), 3);
  assert.deepEqual(readRows(dest).rows, ['a0000,v0', 'a0001,v1', 'b0000,v0']);
});
