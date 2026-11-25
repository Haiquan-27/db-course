/**
 * @fileoverview CSV round-trip — what the writer emits must parse back to the same
 * values, field for field.
 *
 * This is not hypothetical: the writer's row buffer is shared with already-serialized
 * chunks (the header), so an earlier version `join('')`-ed the buffer and wrote every
 * row with **no separators at all**. Row counts, sha256s and the manifest all looked
 * perfectly healthy; only a read-back caught it. Hence the explicit column-count
 * assertion below.
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { parse } from 'csv-parse/sync';

import { CsvWriter, escapeCell, money, ts } from '../../lib/stream-csv.js';

const COLUMNS = [
  { name: 'id', type: 'text' },
  { name: 'name', type: 'text' },
  { name: 'amount', type: 'money' },
  { name: 'count', type: 'int' },
  { name: 'ratio', type: 'float' },
  { name: 'ok', type: 'bool' },
  { name: 'created_at', type: 'datetime' },
  { name: 'day', type: 'date' },
  { name: 'payload', type: 'json' },
];

/** Awkward values: separators, quotes, newlines, CJK, emoji, numeric-looking text. */
const ROWS = [
  {
    id: '0012345',
    name: '老王火锅, 旗舰店',
    amount: 128.5,
    count: 3,
    ratio: 0.333333,
    ok: true,
    created_at: new Date('2026-11-24T17:07:08Z'),
    day: new Date('2026-11-24T00:00:00Z'),
    payload: { keyword: '火锅', tags: ['辣', '夜宵'], n: 2 },
  },
  {
    id: 'u_000000000001',
    name: '他说"下次还来"\n真的吗',
    amount: -88,
    count: 0,
    ratio: 1,
    ok: false,
    created_at: '2026-11-24 23:59:59',
    day: '2026-11-24',
    payload: {},
  },
  {
    id: '13800138000',
    name: '  前后有空格  ',
    amount: 0,
    count: 999999999,
    ratio: -0.5,
    ok: false,
    created_at: '',
    day: '',
    payload: { emoji: '🍜' },
  },
  { id: '', name: '', amount: '', count: '', ratio: '', ok: false, created_at: null, day: null, payload: null },
];

async function writeAndRead(rows, opts = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'csv-rt-'));
  const file = path.join(dir, 'out.csv');
  const w = new CsvWriter(file, COLUMNS, opts);
  for (const r of rows) await w.write(r);
  await w.close();
  const text = fs.readFileSync(file, 'utf8');
  fs.rmSync(dir, { recursive: true, force: true });
  return { text, rows: parse(text, { columns: true, skip_empty_lines: false }) };
}

test('every record has exactly one field per column', async () => {
  const { text, rows } = await writeAndRead(ROWS);
  const headerFields = text.split('\n')[0].split(',');
  assert.equal(headerFields.length, COLUMNS.length, 'header field count');

  // Parsing as arrays (not objects) is the real check: a row written without
  // separators collapses into a single field, which is exactly the regression this
  // guards. Doing it through the parser rather than by splitting lines keeps
  // embedded newlines from masquerading as extra records.
  const records = parse(text, { columns: false, skip_empty_lines: true });
  assert.equal(records.length, ROWS.length + 1, 'header + one record per row');
  for (const [i, rec] of records.entries()) {
    assert.equal(rec.length, COLUMNS.length, `record ${i} has ${rec.length} fields`);
  }
  assert.equal(rows.length, ROWS.length);
});

test('values survive the round trip', async () => {
  const { rows } = await writeAndRead(ROWS);
  assert.equal(rows[0].name, '老王火锅, 旗舰店');
  assert.equal(rows[0].amount, '128.50');
  assert.equal(rows[0].ratio, '0.33');
  assert.equal(rows[0].ok, 'true');
  assert.equal(rows[0].created_at, '2026-11-24 17:07:08');
  assert.equal(rows[0].day, '2026-11-24');
  assert.deepEqual(JSON.parse(rows[0].payload), { keyword: '火锅', tags: ['辣', '夜宵'], n: 2 });

  // Embedded quote + newline.
  assert.equal(rows[1].name, '他说"下次还来"\n真的吗');
  assert.equal(rows[1].amount, '-88.00');
  assert.equal(rows[1].created_at, '2026-11-24 23:59:59');

  // Leading zeros and phone numbers must stay text.
  assert.equal(rows[0].id, '0012345');
  assert.equal(rows[2].id, '13800138000');
  assert.equal(rows[2].name, '  前后有空格  ');

  // Emoji and empty cells.
  assert.equal(JSON.parse(rows[2].payload).emoji, '🍜');
  assert.equal(rows[3].amount, '');
  assert.equal(rows[3].created_at, '');
  assert.equal(rows[3].id, '');
});

test('header is never quoted away', async () => {
  const { rows } = await writeAndRead([ROWS[0]]);
  assert.deepEqual(Object.keys(rows[0]), COLUMNS.map((c) => c.name));
});

test('quoteAll quotes every cell', async () => {
  const { text, rows } = await writeAndRead([ROWS[0]], { quoteAll: true });
  assert.ok(text.split('\n')[0].startsWith('"id","name"'));
  assert.equal(rows[0].name, '老王火锅, 旗舰店');
});

test('gzip output holds the same bytes as the plain file', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'csv-gz-'));
  const plain = path.join(dir, 'a.csv');
  const gz = path.join(dir, 'b.csv.gz');
  for (const [file, opts] of [[plain, {}], [gz, { gzipLevel: 6 }]]) {
    const w = new CsvWriter(file, COLUMNS, opts);
    for (const r of ROWS) await w.write(r);
    await w.close();
  }
  const { gunzipSync } = await import('node:zlib');
  assert.equal(gunzipSync(fs.readFileSync(gz)).toString('utf8'), fs.readFileSync(plain, 'utf8'));
  fs.rmSync(dir, { recursive: true, force: true });
});

test('close() publishes atomically and never leaves a .tmp file', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'csv-atomic-'));
  const file = path.join(dir, 'out.csv');
  const w = new CsvWriter(file, COLUMNS, {});
  await w.write(ROWS[0]);
  assert.equal(fs.existsSync(file), false, 'final file must not exist before close()');
  await w.close();
  assert.equal(fs.existsSync(file), true);
  assert.deepEqual(fs.readdirSync(dir), ['out.csv'], 'no temporary file left behind');
  fs.rmSync(dir, { recursive: true, force: true });
});

test('sha256 and raw byte count cover the decompressed content', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'csv-hash-'));
  const file = path.join(dir, 'out.csv.gz');
  const w = new CsvWriter(file, COLUMNS, { gzipLevel: 6 });
  for (const r of ROWS) await w.write(r);
  const info = await w.close();
  const { gunzipSync } = await import('node:zlib');
  const raw = gunzipSync(fs.readFileSync(file));
  const crypto = await import('node:crypto');
  assert.equal(info.sha256, crypto.createHash('sha256').update(raw).digest('hex'));
  assert.equal(info.rawBytes, raw.length);
  fs.rmSync(dir, { recursive: true, force: true });
});

test('escapeCell only quotes what it must', () => {
  assert.equal(escapeCell('plain', 'text'), 'plain');
  assert.equal(escapeCell('a,b', 'text'), '"a,b"');
  assert.equal(escapeCell('say "hi"', 'text'), '"say ""hi"""');
  assert.equal(escapeCell('12345', 'text'), '"12345"');
  assert.equal(escapeCell(12345, 'int'), '12345');
  assert.equal(escapeCell(12.345, 'money'), '12.35');
  assert.equal(escapeCell(true, 'bool'), 'true');
  assert.equal(escapeCell(null, 'text'), '');
  assert.equal(escapeCell(undefined, 'text'), '');
  assert.equal(escapeCell('  pad  ', 'text'), '"  pad  "');
});

test('formatting helpers stay UTC and lossless', () => {
  assert.equal(ts(new Date('2026-11-24T17:07:08.999Z')), '2026-11-24 17:07:08');
  assert.equal(ts('2026-11-24 17:07:08'), '2026-11-24 17:07:08');
  assert.equal(ts(''), '');
  assert.equal(ts(null), '');
  assert.equal(money(128.5), '128.50');
  assert.equal(money(Number.NaN), '');
});
