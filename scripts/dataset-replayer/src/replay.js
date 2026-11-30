'use strict';

const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const { readCsvRows } = require('./csv');
const {
  buildIndex,
  buildOrderIndex,
  mapRow,
  mapOrderRow,
  eventTimeMillis,
  rowEventDate,
} = require('./mapping');

const DAY_RE = /^dt=(\d{4}-\d{2}-\d{2})$/;
/** orders 表不分日期，只有 orders-part-NN.csv.gz（单分片时也可能叫 orders.csv.gz）。 */
const ORDER_FILE_RE = /^orders(-part-\d+)?\.csv\.gz$/;

/** 列出 /data/events 下的 dt=YYYY-MM-DD 目录，按日期升序，可按窗口裁剪。 */
function listDays(eventsRoot, from, to) {
  if (!fs.existsSync(eventsRoot)) {
    throw new Error(
      `找不到 ${eventsRoot} —— 数据集 PVC（offline-dataset-nfs）挂上了吗？` +
        `路径应为 /data/events/dt=YYYY-MM-DD/part-NN.csv.gz`
    );
  }
  const days = fs
    .readdirSync(eventsRoot)
    .filter((n) => DAY_RE.test(n))
    .map((n) => n.slice(3))
    .sort();
  return days.filter((d) => (!from || d >= from) && (!to || d <= to));
}

function listParts(eventsRoot, day) {
  const dir = path.join(eventsRoot, `dt=${day}`);
  return fs
    .readdirSync(dir)
    .filter((n) => /^part-\d+\.csv\.gz$/.test(n))
    .sort()
    .map((n) => path.join(dir, n));
}

/**
 * 有界最小堆：按 event_time 排序，时间相同按读入顺序（保持稳定）。
 * 手写是因为 node 没有内置堆，而 20 万条的数组排序只想做一次。
 */
class MinHeap {
  constructor(cmp) {
    this.a = [];
    this.cmp = cmp;
  }
  get size() {
    return this.a.length;
  }
  push(x) {
    const a = this.a;
    a.push(x);
    let i = a.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (this.cmp(a[i], a[p]) >= 0) break;
      [a[i], a[p]] = [a[p], a[i]];
      i = p;
    }
  }
  pop() {
    const a = this.a;
    const top = a[0];
    const last = a.pop();
    if (a.length > 0) {
      a[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < a.length && this.cmp(a[l], a[m]) < 0) m = l;
        if (r < a.length && this.cmp(a[r], a[m]) < 0) m = r;
        if (m === i) break;
        [a[i], a[m]] = [a[m], a[i]];
        i = m;
      }
    }
    return top;
  }
}

/**
 * 一天的事件流，按 event_time 近似有序。
 *
 * 为什么要"近似"：数据集的 64 个 part 是**哈希分片**，不是时间分片 ——
 * 实测 part-00 的 73,327 行里有 5,534 处时间倒挂，part-30 的跨度是
 * 19:41 → 13:12（跨了大半天）。所以 k 路归并（每路取一行比大小）得不到有序输出。
 *
 * 这里的做法是"读进一个有界的最小堆，堆满了才吐最小值"：
 *   bufferSize 条事件之内严格有序，超出这个窗口的次序不做保证。
 *   代价恒定（bufferSize 条事件占内存），而 --buffer 调大就把窗口调大。
 *
 * 这个保证对下游够用：Flink 侧的水位线是 forBoundedOutOfOrderness(5 秒)，
 * 而且三条 MySQL 看板 sink 用的是处理时间窗口（见 TrackEventEtlJob 的注释）——
 * 也就是说实时腿本来就不依赖事件时间的严格有序。回放器保持大致有序，
 * 是为了让"看板跟着回放进度走"这件事在语义上说得通，而不是为了满足窗口。
 */
async function* mergeDayRows(day, parts, { bufferSize = 200000 } = {}) {
  const streams = parts.map((p) => {
    // 同时留着两个流：destroy gunzip 不会销毁它上游的 file stream，
    // 只销毁 gunzip 会漏 fd（一年 365 天 × 64 个 part 就是 23,000 个）。
    const src = fs.createReadStream(p);
    const gunzip = zlib.createGunzip();
    src.pipe(gunzip);
    return { path: p, src, gunzip, iter: readCsvRows(gunzip) };
  });

  const closeStream = (s) => {
    try { s.gunzip.destroy(); } catch (_) { /* 已关 */ }
    try { s.src.destroy(); } catch (_) { /* 已关 */ }
  };

  const stats = { orderInversions: 0, dateMismatch: 0 };

  // 每个 part 的第一行是表头：用它建列索引，并校验所有 part 的表头一致
  // （表头不一致说明数据集被打补丁改过列，这时候宁可停也不要按错位解释数据）。
  let index = null;
  let warnings = [];
  let headerKey = null;
  const exhausted = new Set();
  for (let i = 0; i < streams.length; i++) {
    const s = streams[i];
    const first = await s.iter.next();
    if (first.done) {
      exhausted.add(i);
      closeStream(s);
      continue;
    }
    const key = first.value.map((h) => h.trim()).join(',');
    if (headerKey === null) {
      headerKey = key;
      const built = buildIndex(first.value);
      index = built.index;
      warnings = built.warnings;
    } else if (key !== headerKey) {
      for (const t of streams) closeStream(t);
      throw new Error(
        `${day} 的 part 表头不一致：\n  第一个: ${headerKey}\n  ${s.path}: ${key}`
      );
    }
    s.head = await s.iter.next();
    if (s.head.done) {
      exhausted.add(i);
      closeStream(s);
    }
  }

  if (index === null) {
    throw new Error(`${day} 没有任何 part 文件`);
  }

  const header = { index, warnings };

  const heap = new MinHeap((x, y) => (x.t - y.t) || (x.seq - y.seq));
  let seq = 0;
  let lastEmittedMs = -Infinity;

  const alive = new Set(streams.map((_, i) => i).filter((i) => !exhausted.has(i)));

  const pushRow = (row, partIdx) => {
    const event = mapRow(row, index);
    const t = eventTimeMillis(event.event_time);
    const partitionDate = rowEventDate(row, index);
    if (
      partitionDate !== null &&
      event.event_time !== null &&
      partitionDate !== event.event_time.slice(0, 10)
    ) {
      stats.dateMismatch += 1;
    }
    heap.push({
      event,
      t: Number.isFinite(t) ? t : Number.MAX_SAFE_INTEGER,
      seq: seq++,
      part: partIdx,
    });
  };

  const pump = async (i) => {
    const s = streams[i];
    const n = await s.iter.next();
    if (n.done) {
      alive.delete(i);
      closeStream(s);
      return;
    }
    pushRow(n.value, i);
  };

  // 先把手上的第一行推进去，再按 buffer 轮转灌满
  for (const i of alive) pushRow(streams[i].head.value, i);
  let cursor = 0;
  while (heap.size < bufferSize && alive.size > 0) {
    const list = [...alive];
    const i = list[cursor % list.length];
    cursor += 1;
    await pump(i);
  }

  while (heap.size > 0) {
    const item = heap.pop();
    if (item.t < lastEmittedMs) stats.orderInversions += 1;
    lastEmittedMs = item.t;
    yield { event: item.event, ...header, day };
    if (alive.has(item.part)) await pump(item.part);
  }

  for (const s of streams) closeStream(s);
  return stats;
}

/**
 * 列出 /data/orders 下的分片文件。
 *
 * 注意：orders **不按日期分区** —— 事件在 /data/events/dt=* 下一目了然，而
 * 5,940 万条订单全挤在 64 个分片里。所以"回放某一天的订单"只能整表扫一遍、
 * 按 create_time 过滤。这是这张表的结构决定的，不是实现偷懒：单日演示没问题，
 * 多日窗口会按天数重复扫（index.js 启动时会提示这件事）。
 */
function listOrderParts(dataRoot) {
  const dir = path.join(dataRoot, 'orders');
  if (!fs.existsSync(dir)) {
    throw new Error(
      `找不到 ${dir} —— 数据集里应该有 orders/orders-part-NN.csv.gz；` +
        `不想回放下单就用 --tables events`
    );
  }
  const files = fs
    .readdirSync(dir)
    .filter((n) => ORDER_FILE_RE.test(n))
    .sort();
  if (files.length === 0) throw new Error(`${dir} 下没有 orders-part-NN.csv.gz`);
  return files.map((n) => path.join(dir, n));
}

/**
 * 一条一条吐出订单派生出的 order 事件，附带它属于哪一天（day = event_time 的日期）。
 * 调用方按天过滤：`if (day !== 想看的那天) continue`。
 */
async function* iterateOrderRows(parts) {
  let index = null;
  let headerKey = null;
  for (const p of parts) {
    const src = fs.createReadStream(p);
    const gunzip = zlib.createGunzip();
    src.pipe(gunzip);
    let first = true;
    try {
      for await (const row of readCsvRows(gunzip)) {
        if (first) {
          first = false;
          const key = row.map((h) => h.trim()).join(',');
          if (headerKey === null) {
            headerKey = key;
            index = buildOrderIndex(row).index;
          } else if (key !== headerKey) {
            throw new Error(
              `orders 分片表头不一致：\n  第一个: ${headerKey}\n  ${p}: ${key}`
            );
          }
          continue;
        }
        const event = mapOrderRow(row, index);
        // 缺 order_id / create_time 的行派生不出确定性事件，直接跳过
        if (event.event_id === null || event.event_time === null) continue;
        yield { event, day: event.event_time.slice(0, 10) };
      }
    } finally {
      // 两个流都要销毁：只关 gunzip 会漏掉上游文件流的 fd
      try { gunzip.destroy(); } catch (_) { /* 已关 */ }
      try { src.destroy(); } catch (_) { /* 已关 */ }
    }
  }
}

module.exports = {
  listDays,
  listParts,
  listOrderParts,
  mergeDayRows,
  iterateOrderRows,
  MinHeap,
  DAY_RE,
  ORDER_FILE_RE,
};
