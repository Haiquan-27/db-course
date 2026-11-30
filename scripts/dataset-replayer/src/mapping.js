'use strict';

/**
 * 数据集的公开列名 → 埋点事件字段（TrackEvent）的映射。
 *
 * 这是**唯一**做改名的地方。ODS 层（Hive 外表 ods.events）用的是数据集的公开列名，
 * 只有实时腿要过 Flink，而 Flink 的事件模型（com.db.course.common.entity.TrackEvent）
 * 是平台自己的字段名，所以改名只能发生在这里 —— 回放器是数据集进入实时链路的第一站。
 *
 * 三处改名（其余同名直传）：
 *   event_name  → event_type    平台的历史字段名，Flink 的分支/统计都按它走
 *   properties  → extra_data    同上
 *   event_date  → （丢弃）      分区列，event_time 里已经含日期；两边不一致会被计数
 *
 * 时间：数据集是 UTC 的 'YYYY-MM-DD HH:MM:SS'，TrackEvent 用
 *   @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")，所以补 T 和毫秒。
 *   不补的话 Flink 侧 readValue 直接抛异常 → 被当成畸形记录静默丢掉，
 *   表现为"Kafka 在进、Flink 一条不出"，极难查。
 */

/** 数据集列名 → 输出字段名。没有列在这里的列一律丢弃。 */
const RENAME = {
  event_name: 'event_type',
  properties: 'extra_data',
};

/** 丢弃但**不忽略**的一列：event_date 是分区列，拿它和 event_time 互相校验。 */
const CHECK_DROPPED = ['event_date'];

const STRING_FIELDS = [
  'event_id',
  'user_id',
  'device_id',
  'session_id',
  'page_name',
  'page_url',
  'element_id',
  'restaurant_id',
  'item_id',
  'referrer',
  'utm_source',
  'utm_medium',
  'utm_campaign',
  'city',
  'province',
  'district',
  'device_type',
  'os_type',
  'app_version',
];

const INT_FIELDS = ['duration_ms'];

/** 少了这些列就没法回放 —— 与其吐一堆 null 不如直接报错。 */
const REQUIRED = ['event_id', 'event_name', 'event_time'];

/**
 * orders 表的必需列。
 *
 * 订单不是埋点，数据集里没有它的"事件"身份 —— 平台把它**派生**成一个 order 事件：
 *   event_id   = 'order:' + order_id     （确定性 id，批腿从 dwd_order 派生时用同一套，
 *                                          DWD 的 event_id 去重因此能把两腿收敛成一条）
 *   event_time = create_time
 * 所以这两列缺一个就没法派生，直接报错。
 */
const ORDER_REQUIRED = ['order_id', 'create_time'];

/**
 * 建表头索引。返回 { index, warnings }：
 *   index[datasetColumn] = 位置
 * 缺列只警告不报错（除了 REQUIRED）：数据集版本迭代时多一列少一列不应该让回放器起不来，
 * 但缺 event_id 就没法去重、缺 event_time 就没法定分区，那种必须硬失败。
 */
function buildIndex(header) {
  const index = {};
  header.forEach((name, i) => {
    index[name.trim()] = i;
  });

  const missing = REQUIRED.filter((c) => index[c] === undefined);
  if (missing.length > 0) {
    throw new Error(
      `events CSV 缺少必需列 ${missing.join(', ')}；实际表头: ${header.join(', ')}`
    );
  }

  const warnings = [];
  const known = [...STRING_FIELDS, ...INT_FIELDS, ...Object.keys(RENAME), ...CHECK_DROPPED];
  for (const c of known) {
    if (index[c] === undefined) warnings.push(c);
  }
  return { index, warnings };
}

/**
 * '2025-11-26 12:34:42' → '2025-11-26T12:34:42.000'
 * 已经是 ISO 形式或缺毫秒的，也一并规整。
 */
function normalizeEventTime(raw) {
  if (raw === undefined || raw === null) return null;
  const s = String(raw).trim();
  if (s === '') return null;
  let out = s.replace(' ', 'T');
  // 去掉可能存在的 Z / 时区后缀：数据集全部是 UTC，带后缀反而让 Flink 的
  // LocalDateTime 反序列化失败（它会拿到一个带偏移的量去塞 LocalDateTime）。
  out = out.replace(/(Z|[+-]\d{2}:?\d{2})$/, '');
  const dot = out.indexOf('.');
  if (dot < 0) return out + '.000';
  const frac = out.slice(dot + 1);
  return out.slice(0, dot + 1) + (frac + '000').slice(0, 3);
}

/** 时间字符串 → 毫秒（排序用）。解析不了返回 NaN。 */
function eventTimeMillis(normalized) {
  if (!normalized) return NaN;
  return Date.parse(normalized + 'Z');
}

function asString(v) {
  if (v === undefined || v === null) return null;
  const s = String(v).trim();
  return s === '' ? null : s;
}

function asInt(v) {
  if (v === undefined || v === null) return null;
  const s = String(v).trim();
  if (s === '') return null;
  const n = Number(s);
  return Number.isFinite(n) ? Math.trunc(n) : null;
}

/**
 * 一行 CSV → 埋点事件对象（可直接 JSON.stringify）。
 * 空串一律变 null：数据集用空串表示"这个字段没有值"，而 JSON 里 null 才是不存在；
 * Flink 侧两者虽然都进不了分支，但 null 在 Hive 里是 NULL、空串是 ''，
 * 到 DWS 做 count(distinct) 时口径就分了叉。
 */
function mapRow(row, index) {
  const out = {};
  for (const f of STRING_FIELDS) {
    const i = index[f];
    out[f] = i === undefined ? null : asString(row[i]);
  }
  for (const f of INT_FIELDS) {
    const i = index[f];
    out[f] = i === undefined ? null : asInt(row[i]);
  }
  // event_name / properties 改名
  out.event_type = index.event_name === undefined ? null : asString(row[index.event_name]);
  out.extra_data = index.properties === undefined ? null : asString(row[index.properties]);
  out.event_time = normalizeEventTime(index.event_time === undefined ? null : row[index.event_time]);
  return out;
}

/** 分区列的日期（'2025-11-26'），用来和 event_time 互相校验。 */
function rowEventDate(row, index) {
  const i = index.event_date;
  return i === undefined ? null : asString(row[i]);
}

/**
 * orders 的表头索引。和 buildIndex 分开写是因为必需的列不一样
 * （orders 没有 event_id / event_name，硬套 events 的校验会直接报错）。
 */
function buildOrderIndex(header) {
  const index = {};
  header.forEach((name, i) => {
    index[name.trim()] = i;
  });
  const missing = ORDER_REQUIRED.filter((c) => index[c] === undefined);
  if (missing.length > 0) {
    throw new Error(
      `orders CSV 缺少必需列 ${missing.join(', ')}；实际表头: ${header.join(', ')}`
    );
  }
  return { index, warnings: [] };
}

/**
 * orders 一行 → 埋点事件对象。字段集合与 mapRow 完全同形（Flink 侧只认一套模型），
 * 只是填充规则不同：
 *   - event_type 固定 'order'，event_id 用 'order:<order_id>'
 *   - 订单表没有 session / 页面 / 埋点载荷，这些列留 null
 *   - 订单自己的信息（金额、状态、件数）塞进 extra_data（= 平台的 properties）
 *
 * extra_data 的键和类型必须与 DWD 批腿从 dwd_order 派生时一致（那边用
 * to_json(named_struct(...))，数值一律先 CAST 成 STRING）—— 不是为了去重
 * （去重按 event_id，批腿优先），而是为了让"同一条订单事件"在两腿里长得一样，
 * 教学时对比两份数据才不会莫名其妙。
 */
function mapOrderRow(row, index) {
  const pick = (c) => {
    const i = index[c];
    return i === undefined ? null : asString(row[i]);
  };
  const orderId = pick('order_id');
  const extra = {};
  extra.order_id = orderId;
  extra.status = pick('status');
  extra.item_count = pick('item_count');
  extra.total_amount = pick('total_amount');
  extra.actual_amount = pick('actual_amount');
  extra.payment_method = pick('payment_method');
  extra.pay_time = pick('pay_time');

  return {
    event_id: orderId === null ? null : `order:${orderId}`,
    event_type: 'order',
    event_time: normalizeEventTime(index.create_time === undefined ? null : row[index.create_time]),
    user_id: pick('user_id'),
    device_id: pick('device_id'),
    session_id: null,
    page_name: null,
    page_url: null,
    element_id: null,
    restaurant_id: pick('restaurant_id'),
    item_id: null,
    duration_ms: null,
    referrer: null,
    utm_source: null,
    utm_medium: null,
    utm_campaign: null,
    city: pick('city'),
    province: null,
    district: pick('district'),
    device_type: null,
    os_type: null,
    app_version: null,
    extra_data: JSON.stringify(extra),
  };
}

module.exports = {
  RENAME,
  CHECK_DROPPED,
  STRING_FIELDS,
  INT_FIELDS,
  REQUIRED,
  ORDER_REQUIRED,
  buildIndex,
  buildOrderIndex,
  mapRow,
  mapOrderRow,
  normalizeEventTime,
  eventTimeMillis,
  rowEventDate,
};
