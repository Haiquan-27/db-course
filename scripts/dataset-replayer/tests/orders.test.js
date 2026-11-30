'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const zlib = require('node:zlib');

const { listOrderParts, iterateOrderRows, ORDER_FILE_RE } = require('../src/replay');
const { mapOrderRow, buildOrderIndex } = require('../src/mapping');

const HEADER =
  'order_id,user_id,device_id,restaurant_id,city,district,status,item_count,' +
  'total_amount,discount_amount,delivery_fee,actual_amount,payment_method,coupon_code,' +
  'create_time,pay_time,complete_time,cancel_time,cancel_reason,refund_time,remark';

/** 一行订单：只填我们关心的列，其余留空（数据集里也大量是空值）。 */
function orderRow(orderId, createTime, extra = {}) {
  const cols = {
    order_id: orderId,
    user_id: extra.userId === undefined ? 'u_1' : extra.userId,
    device_id: 'd_1',
    restaurant_id: 'r_1',
    city: '哈尔滨',
    district: '平房区',
    status: extra.status || 'completed',
    item_count: '2',
    total_amount: '88.00',
    discount_amount: '12.00',
    delivery_fee: '5.00',
    actual_amount: '81.00',
    payment_method: 'wechat',
    coupon_code: '',
    create_time: createTime,
    pay_time: extra.payTime || '',
    complete_time: '',
    cancel_time: '',
    cancel_reason: '',
    refund_time: '',
    remark: '',
  };
  return HEADER.split(',')
    .map((c) => cols[c])
    .join(',');
}

/** 造一个最小的 orders 目录：/data/orders/orders-part-NN.csv.gz（不分日期）。 */
function makeOrders(parts) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'replayer-orders-'));
  const dir = path.join(root, 'orders');
  fs.mkdirSync(dir, { recursive: true });
  parts.forEach((rows, i) => {
    const csv = [HEADER, ...rows].join('\n') + '\n';
    fs.writeFileSync(
      path.join(dir, `orders-part-${String(i).padStart(2, '0')}.csv.gz`),
      zlib.gzipSync(Buffer.from(csv, 'utf8'))
    );
  });
  return { root, dir };
}

async function drain(parts) {
  const out = [];
  for await (const r of iterateOrderRows(parts)) out.push(r);
  return out;
}

test('ORDER_FILE_RE 只认 orders 分片（events 的 part-NN 不会误匹配）', () => {
  assert.ok(ORDER_FILE_RE.test('orders-part-00.csv.gz'));
  assert.ok(ORDER_FILE_RE.test('orders.csv.gz'));
  assert.ok(!ORDER_FILE_RE.test('part-00.csv.gz'));
  assert.ok(!ORDER_FILE_RE.test('orders-part-00.parquet'));
});

test('listOrderParts 按分片序号排序，目录缺失时给出可诊断的错误', () => {
  const { root } = makeOrders([[], [], []]);
  assert.strictEqual(listOrderParts(root).length, 3);
  assert.throws(() => listOrderParts('/nonexistent'), /orders/);
  fs.rmSync(root, { recursive: true, force: true });
});

test('orders 行派生成 order 事件：确定性 id、事件时间、载荷', () => {
  const { root } = makeOrders([[
    orderRow('o_0001', '2026-11-25 12:30:00'),
  ]]);
  const index = buildOrderIndex(HEADER.split(',')).index;
  const ev = mapOrderRow(orderRow('o_0001', '2026-11-25 12:30:00').split(','), index);

  assert.strictEqual(ev.event_id, 'order:o_0001');
  assert.strictEqual(ev.event_type, 'order');
  assert.strictEqual(ev.event_time, '2026-11-25T12:30:00.000');
  assert.strictEqual(ev.user_id, 'u_1');
  assert.strictEqual(ev.device_id, 'd_1');
  assert.strictEqual(ev.active, undefined); // 不是事件表的字段，别混进来

  const props = JSON.parse(ev.extra_data);
  assert.strictEqual(props.order_id, 'o_0001');
  assert.strictEqual(props.status, 'completed');
  assert.strictEqual(props.actual_amount, '81.00');
  // 数值一律保留原始字符串：金额走浮点会在两腿之间产生 88.0000001 这种噪声
  assert.strictEqual(typeof props.total_amount, 'string');

  fs.rmSync(root, { recursive: true, force: true });
});

test('多个分片一起读，按 create_time 的日期过滤当天', async () => {
  const { root } = makeOrders([
    [
      orderRow('o_1', '2026-11-24 08:00:00'),
      orderRow('o_2', '2026-11-25 09:00:00'),
    ],
    [
      orderRow('o_3', '2026-11-25 20:00:00'),
      orderRow('o_4', '2026-11-26 01:00:00'),
    ],
  ]);
  const all = await drain(listOrderParts(root));
  assert.strictEqual(all.length, 4);
  assert.deepStrictEqual(
    all.map((r) => r.day),
    ['2026-11-24', '2026-11-25', '2026-11-25', '2026-11-26']
  );

  const day25 = all.filter((r) => r.day === '2026-11-25').map((r) => r.event.event_id);
  assert.deepStrictEqual(day25, ['order:o_2', 'order:o_3']);
  fs.rmSync(root, { recursive: true, force: true });
});

test('缺 order_id / create_time 的行被跳过（不吐半条事件）', async () => {
  const { root } = makeOrders([[
    orderRow('o_1', '2026-11-25 09:00:00'),
    orderRow('', '2026-11-25 10:00:00'),
    orderRow('o_3', ''),
  ]]);
  const all = await drain(listOrderParts(root));
  assert.deepStrictEqual(all.map((r) => r.event.event_id), ['order:o_1']);
  fs.rmSync(root, { recursive: true, force: true });
});

test('分片之间表头不一致时硬失败（宁停不要错位解释数据）', () => {
  const { root, dir } = makeOrders([[orderRow('o_1', '2026-11-25 09:00:00')], []]);
  const bad = HEADER.replace('item_count', 'items') + '\n' + orderRow('o_2', '2026-11-25 10:00:00') + '\n';
  fs.writeFileSync(
    path.join(dir, 'orders-part-01.csv.gz'),
    zlib.gzipSync(Buffer.from(bad, 'utf8'))
  );
  return assert.rejects(() => drain(listOrderParts(root)), /表头不一致/).finally(() => {
    fs.rmSync(root, { recursive: true, force: true });
  });
});
