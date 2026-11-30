'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { Readable } = require('node:stream');

const { CsvParser, readCsvRows } = require('../src/csv');

async function collect(text, chunkSize) {
  const stream = Readable.from(splitChunks(text, chunkSize));
  const rows = [];
  for await (const row of readCsvRows(stream)) rows.push(row);
  return rows;
}

function splitChunks(text, size) {
  const out = [];
  for (let i = 0; i < text.length; i += size) out.push(text.slice(i, i + size));
  return out;
}

test('基本字段与表头', async () => {
  const rows = await collect('a,b,c\n1,2,3\n', 1024);
  assert.deepStrictEqual(rows, [
    ['a', 'b', 'c'],
    ['1', '2', '3'],
  ]);
});

test('空字段保留成空串，不做 trim', async () => {
  const rows = await collect('a,b,c\n1,,3\n', 1024);
  assert.deepStrictEqual(rows[1], ['1', '', '3']);
});

test('引号内的逗号不是分隔符', async () => {
  const rows = await collect('a,b\n"x,y",z\n', 1024);
  assert.deepStrictEqual(rows[1], ['x,y', 'z']);
});

test('引号内的换行不是换行', async () => {
  const rows = await collect('a,b\n"line1\nline2",z\n', 1024);
  assert.strictEqual(rows.length, 2);
  assert.deepStrictEqual(rows[1], ['line1\nline2', 'z']);
});

test('双写引号是转义', async () => {
  const rows = await collect('a\n"he said ""hi"""\n', 1024);
  assert.deepStrictEqual(rows[1], ['he said "hi"']);
});

test('CRLF 行尾不会把 \\r 带进最后一个字段', async () => {
  const rows = await collect('a,b\r\n1,2\r\n', 1024);
  assert.deepStrictEqual(rows[1], ['1', '2']);
});

test('引号字段里保留 \\r（CRLF 只在未加引号的字段尾部剥掉）', async () => {
  const rows = await collect('a\r\n"x\r\ny"\r\n', 1024);
  assert.deepStrictEqual(rows[1], ['x\r\ny']);
});

test('chunk 边界落在引号中间也不影响解析', async () => {
  const text = 'a,b,c\n"x,y",2,3\n"p",q,r\n';
  for (const size of [1, 2, 3, 5, 7]) {
    const rows = await collect(text, size);
    assert.strictEqual(rows.length, 3, `chunkSize=${size}`);
    assert.deepStrictEqual(rows[1], ['x,y', '2', '3'], `chunkSize=${size}`);
  }
});

test('chunk 边界切断多字节中文时按字符处理', async () => {
  const text = 'a\n北京\n';
  const bytes = Buffer.from(text, 'utf8');
  const chunks = [];
  for (let i = 0; i < bytes.length; i += 1) chunks.push(bytes.subarray(i, i + 1));
  const rows = [];
  for await (const row of readCsvRows(Readable.from(chunks))) rows.push(row);
  assert.deepStrictEqual(rows[1], ['北京']);
});

test('末尾没有换行也能吐出最后一行', async () => {
  const rows = await collect('a,b\n1,2', 1024);
  assert.deepStrictEqual(rows[1], ['1', '2']);
});

test('空行被忽略', async () => {
  const rows = await collect('a,b\n\n1,2\n\n', 1024);
  assert.strictEqual(rows.length, 2);
});

test('引号未闭合直接报错（截断的文件不能静默通过）', () => {
  const p = new CsvParser();
  p.push('a,b\n"未闭合');
  assert.throws(() => p.end(), /引号字段内意外结束/);
});

test('push+take 与回调两条路都能拿到行', () => {
  const seen = [];
  const p = new CsvParser((row) => seen.push(row));
  p.push('a,b\n1,2\n');
  const viaTake = p.take();
  assert.deepStrictEqual(seen, [['a', 'b'], ['1', '2']]);
  assert.deepStrictEqual(viaTake, seen);
  assert.deepStrictEqual(p.take(), []);
});
