'use strict';

const test = require('node:test');
const assert = require('node:assert');

const {
  buildIndex,
  mapRow,
  normalizeEventTime,
  eventTimeMillis,
  rowEventDate,
} = require('../src/mapping');

// 表头照抄数据集真实文件的第一行（/data/events/dt=2025-11-26/part-00.csv.gz），
// 不是照文档抄的 —— 回放器按名字取列，表头就是它唯一的契约。
const HEADER = [
  'event_id', 'event_name', 'event_date', 'event_time', 'user_id', 'device_id',
  'session_id', 'page_name', 'page_url', 'element_id', 'restaurant_id', 'item_id',
  'duration_ms', 'referrer', 'utm_source', 'utm_medium', 'utm_campaign', 'city',
  'province', 'district', 'device_type', 'os_type', 'app_version', 'properties',
];

// 同样照抄真实数据的第一条（带一个空 user_id 的匿名会话）
const ROW = [
  'evt_mifzlo42_q6qkr1wc6ai', 'page_view', '2025-11-26', '2025-11-26 12:34:42', '',
  'd_000000000001', 'ses_00000000000', 'home', '/', 'page-element', '', '', '47675',
  'https://mp.weixin.qq.com', 'douyin', '', 'summer2026', '哈尔滨', '黑龙江省',
  '平房区', 'mobile', 'ios', '5.3.9', '{}',
];

test('改名只发生在 event_name→event_type 与 properties→extra_data', () => {
  const { index } = buildIndex(HEADER);
  const e = mapRow(ROW, index);
  assert.strictEqual(e.event_type, 'page_view');
  assert.strictEqual(e.extra_data, '{}');
  assert.strictEqual(e.event_name, undefined);
  assert.strictEqual(e.properties, undefined);
  assert.strictEqual(e.event_date, undefined);
});

test('空串变 null（匿名会话的 user_id）', () => {
  const { index } = buildIndex(HEADER);
  const e = mapRow(ROW, index);
  assert.strictEqual(e.user_id, null);
  assert.strictEqual(e.restaurant_id, null);
  assert.strictEqual(e.item_id, null);
  assert.strictEqual(e.element_id, 'page-element');
  assert.notStrictEqual(e.user_id, '');
});

test('duration_ms 是整数', () => {
  const { index } = buildIndex(HEADER);
  const e = mapRow(ROW, index);
  assert.strictEqual(e.duration_ms, 47675);
  assert.strictEqual(typeof e.duration_ms, 'number');
});

test('event_time 补 T 和毫秒（Flink 的 LocalDateTime 按这个模式反序列化）', () => {
  const { index } = buildIndex(HEADER);
  const e = mapRow(ROW, index);
  assert.strictEqual(e.event_time, '2025-11-26T12:34:42.000');
});

test('normalizeEventTime 覆盖各种输入', () => {
  assert.strictEqual(normalizeEventTime('2025-11-26 12:34:42'), '2025-11-26T12:34:42.000');
  assert.strictEqual(normalizeEventTime('2025-11-26T12:34:42'), '2025-11-26T12:34:42.000');
  assert.strictEqual(normalizeEventTime('2025-11-26 12:34:42.5'), '2025-11-26T12:34:42.500');
  assert.strictEqual(normalizeEventTime('2025-11-26 12:34:42.123456'), '2025-11-26T12:34:42.123');
  assert.strictEqual(normalizeEventTime('2025-11-26T12:34:42Z'), '2025-11-26T12:34:42.000');
  assert.strictEqual(normalizeEventTime(''), null);
  assert.strictEqual(normalizeEventTime(null), null);
});

test('eventTimeMillis 按 UTC 解释（差 8 小时就会让水位线整体偏）', () => {
  assert.strictEqual(
    eventTimeMillis('2025-11-26T12:34:42.000'),
    Date.UTC(2025, 10, 26, 12, 34, 42)
  );
  assert.ok(Number.isNaN(eventTimeMillis(null)));
});

test('分区日期能被读出来（用于和 event_time 交叉校验）', () => {
  const { index } = buildIndex(HEADER);
  assert.strictEqual(rowEventDate(ROW, index), '2025-11-26');
});

test('缺必需列直接报错，并在消息里带上真实表头', () => {
  assert.throws(
    () => buildIndex(['event_id', 'event_time', 'page_name']),
    /缺少必需列 event_name/
  );
});

test('缺非必需列只警告', () => {
  const { warnings } = buildIndex(['event_id', 'event_name', 'event_time', 'page_name']);
  assert.ok(warnings.includes('app_version'));
  assert.ok(warnings.includes('duration_ms'));
});

test('列顺序变化不影响结果（按名字取，不按位置）', () => {
  const header = ['event_time', 'properties', 'event_name', 'event_id'];
  const { index } = buildIndex(header);
  const e = mapRow(['2025-11-26 00:00:01', '{"a":1}', 'click', 'evt_1'], index);
  assert.strictEqual(e.event_time, '2025-11-26T00:00:01.000');
  assert.strictEqual(e.extra_data, '{"a":1}');
  assert.strictEqual(e.event_type, 'click');
  assert.strictEqual(e.event_id, 'evt_1');
});

test('产出对象带全 TrackEvent 的字段（Flink 侧缺字段会静默变 null）', () => {
  const { index } = buildIndex(HEADER);
  const e = mapRow(ROW, index);
  for (const f of [
    'event_id', 'event_type', 'event_time', 'user_id', 'device_id', 'session_id',
    'page_name', 'page_url', 'element_id', 'restaurant_id', 'item_id', 'duration_ms',
    'referrer', 'utm_source', 'utm_medium', 'utm_campaign', 'city', 'province',
    'district', 'device_type', 'os_type', 'app_version', 'extra_data',
  ]) {
    assert.ok(f in e, `缺字段 ${f}`);
  }
});
