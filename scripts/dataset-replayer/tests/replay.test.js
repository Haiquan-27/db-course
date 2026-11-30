'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const zlib = require('node:zlib');

const { listDays, listParts, mergeDayRows, MinHeap } = require('../src/replay');

const HEADER =
  'event_id,event_name,event_date,event_time,user_id,device_id,session_id,page_name,' +
  'page_url,element_id,restaurant_id,item_id,duration_ms,referrer,utm_source,utm_medium,' +
  'utm_campaign,city,province,district,device_type,os_type,app_version,properties';

function eventRow(id, time) {
  return [
    `evt_${id}`, 'page_view', time.slice(0, 10), time, '', `d_${id}`, `ses_${id}`,
    'home', '/', '', '', '', '100', '', '', '', '', '哈尔滨', '黑龙江省', '平房区',
    'mobile', 'ios', '5.3.9', '{}',
  ].join(',');
}

/** 造一个最小的数据集：/data/events/dt=<day>/part-NN.csv.gz */
function makeDataset(days) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'replayer-test-'));
  const eventsRoot = path.join(root, 'events');
  for (const [day, parts] of Object.entries(days)) {
    const dir = path.join(eventsRoot, `dt=${day}`);
    fs.mkdirSync(dir, { recursive: true });
    parts.forEach((rows, i) => {
      const csv = [HEADER, ...rows].join('\n') + '\n';
      fs.writeFileSync(
        path.join(dir, `part-${String(i).padStart(2, '0')}.csv.gz`),
        zlib.gzipSync(Buffer.from(csv, 'utf8'))
      );
    });
  }
  return { root, eventsRoot };
}

async function drain(day, parts, opts) {
  const out = [];
  const it = mergeDayRows(day, parts, opts);
  for (;;) {
    const r = await it.next();
    if (r.done) return { events: out, stats: r.value };
    out.push(r.value.event);
  }
}

test('listDays 按日期排序并可裁剪窗口', () => {
  const { eventsRoot } = makeDataset({
    '2025-11-28': [[]],
    '2025-11-26': [[]],
    '2025-11-27': [[]],
  });
  assert.deepStrictEqual(listDays(eventsRoot), ['2025-11-26', '2025-11-27', '2025-11-28']);
  assert.deepStrictEqual(listDays(eventsRoot, '2025-11-27'), ['2025-11-27', '2025-11-28']);
  assert.deepStrictEqual(listDays(eventsRoot, null, '2025-11-26'), ['2025-11-26']);
  assert.deepStrictEqual(listDays(eventsRoot, '2025-11-28', '2025-11-28'), ['2025-11-28']);
});

test('listDays 在目录不存在时给出可诊断的错误', () => {
  assert.throws(() => listDays('/nonexistent/events'), /offline-dataset-nfs/);
});

test('listParts 按 part 序号排序', () => {
  const { eventsRoot } = makeDataset({ '2025-11-26': [[], [], []] });
  const parts = listParts(eventsRoot, '2025-11-26');
  assert.strictEqual(parts.length, 3);
  assert.ok(parts[0].endsWith('part-00.csv.gz'));
  assert.ok(parts[2].endsWith('part-02.csv.gz'));
});

test('多个 part 合并后按 event_time 有序（缓冲足够大时严格有序）', async () => {
  // part-00：12:00、12:04   part-01：12:01、12:03   part-02：12:02
  const { eventsRoot } = makeDataset({
    '2025-11-26': [
      [eventRow('a1', '2025-11-26 12:00:00'), eventRow('a2', '2025-11-26 12:04:00')],
      [eventRow('b1', '2025-11-26 12:01:00'), eventRow('b2', '2025-11-26 12:03:00')],
      [eventRow('c1', '2025-11-26 12:02:00')],
    ],
  });
  const { events, stats } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 1000,
  });
  assert.deepStrictEqual(
    events.map((e) => e.event_id),
    ['evt_a1', 'evt_b1', 'evt_c1', 'evt_b2', 'evt_a2']
  );
  assert.strictEqual(stats.orderInversions, 0);
});

test('同一时刻的事件按读入顺序稳定输出', async () => {
  const t = '2025-11-26 12:00:00';
  const { eventsRoot } = makeDataset({
    '2025-11-26': [[eventRow('p0', t)], [eventRow('p1', t)], [eventRow('p2', t)]],
  });
  const { events } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 100,
  });
  assert.deepStrictEqual(events.map((e) => e.event_id), ['evt_p0', 'evt_p1', 'evt_p2']);
});

test('bufferSize=0 时也一条不丢，乱序如实计数', async () => {
  // part-00 内部倒挂：第二行比 part-01 的那行更早。buffer=0 时每一路只拿一行，
  // 相当于纯 k 路归并 —— 单个 part 内部的倒挂会被吐出来，并被计入 orderInversions。
  const { eventsRoot } = makeDataset({
    '2025-11-26': [
      [eventRow('a1', '2025-11-26 12:00:00'), eventRow('a2', '2025-11-26 09:00:00')],
      [eventRow('b', '2025-11-26 10:00:00')],
    ],
  });
  const { events, stats } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 0,
  });
  assert.strictEqual(events.length, 3);
  assert.deepStrictEqual(
    events.map((e) => e.event_id),
    ['evt_b', 'evt_a1', 'evt_a2']
  );
  assert.strictEqual(stats.orderInversions, 1);
});

test('同样的数据，缓冲够大就恢复成严格有序', async () => {
  const { eventsRoot } = makeDataset({
    '2025-11-26': [
      [eventRow('a1', '2025-11-26 12:00:00'), eventRow('a2', '2025-11-26 09:00:00')],
      [eventRow('b', '2025-11-26 10:00:00')],
    ],
  });
  const { events, stats } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 100,
  });
  assert.deepStrictEqual(
    events.map((e) => e.event_id),
    ['evt_a2', 'evt_b', 'evt_a1']
  );
  assert.strictEqual(stats.orderInversions, 0);
});

test('分区日期和 event_time 不一致会被计数（不丢数据、不静默）', async () => {
  const { eventsRoot } = makeDataset({ '2025-11-26': [[]] });
  // 目录是 dt=2025-11-26，行里的 event_date 却写成 2025-11-25 —— 真实数据里
  // 跨零点的会话就可能这样，回放器不丢这条，但要数出来让人知道。
  const dir = path.join(eventsRoot, 'dt=2025-11-26');
  const bad = HEADER + '\n' + eventRow('x', '2025-11-26 00:00:03').replace(
    /,2025-11-26,/,
    ',2025-11-25,'
  ) + '\n';
  fs.writeFileSync(path.join(dir, 'part-00.csv.gz'), zlib.gzipSync(Buffer.from(bad, 'utf8')));
  const { events, stats } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 10,
  });
  assert.strictEqual(events.length, 1);
  assert.strictEqual(stats.dateMismatch, 1);
});

test('part 之间表头不一致时硬失败（宁停不要错位解释数据）', async () => {
  const { root, eventsRoot } = makeDataset({ '2025-11-26': [[eventRow('a', '2025-11-26 12:00:00')], []] });
  const dir = path.join(eventsRoot, 'dt=2025-11-26');
  const other = HEADER.replace('page_name', 'page');
  fs.writeFileSync(
    path.join(dir, 'part-01.csv.gz'),
    zlib.gzipSync(Buffer.from(other + '\n' + eventRow('b', '2025-11-26 12:01:00') + '\n', 'utf8'))
  );
  await assert.rejects(
    () => drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), { bufferSize: 10 }),
    /表头不一致/
  );
  fs.rmSync(root, { recursive: true, force: true });
});

test('空 part 文件不会卡住合并', async () => {
  const { root, eventsRoot } = makeDataset({ '2025-11-26': [[]] });
  const dir = path.join(eventsRoot, 'dt=2025-11-26');
  // 只有表头、一行数据都没有
  fs.writeFileSync(path.join(dir, 'part-00.csv.gz'), zlib.gzipSync(Buffer.from(HEADER + '\n')));
  fs.writeFileSync(
    path.join(dir, 'part-01.csv.gz'),
    zlib.gzipSync(Buffer.from(HEADER + '\n' + eventRow('z', '2025-11-26 09:00:00') + '\n'))
  );
  const { events } = await drain('2025-11-26', listParts(eventsRoot, '2025-11-26'), {
    bufferSize: 10,
  });
  assert.deepStrictEqual(events.map((e) => e.event_id), ['evt_z']);
  fs.rmSync(root, { recursive: true, force: true });
});

test('MinHeap 是稳定最小堆', () => {
  const h = new MinHeap((a, b) => a.k - b.k || a.s - b.s);
  for (const [k, s] of [[5, 0], [1, 1], [3, 2], [1, 3], [4, 4]]) h.push({ k, s });
  const out = [];
  while (h.size) out.push(h.pop());
  assert.deepStrictEqual(out, [
    { k: 1, s: 1 },
    { k: 1, s: 3 },
    { k: 3, s: 2 },
    { k: 4, s: 4 },
    { k: 5, s: 0 },
  ]);
});
