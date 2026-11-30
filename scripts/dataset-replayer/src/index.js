#!/usr/bin/env node
'use strict';

/**
 * 数据集回放器 —— 实时腿的数据源。
 *
 * 它读数据集里的 events CSV.gz，映射成平台的埋点事件 JSON，一行一条追加到
 * 滚动日志里；Flume 的 TAILDIR 盯着那个目录，把新行推进 Kafka track-raw，
 * 后面就是 Flink + HBase id-mapping 那条链路。
 *
 * 为什么要有个"回放器"：数据集是离线文件，而实时链路的意义在于**正在发生的事**。
 * 回放器把 365 天的历史事件按时间轴重新"发生"一遍 —— Flink 的窗口、Redis 的在线
 * 计数、看板上的实时曲线才有东西可算。它是这条链路上唯一一个"造流量"的组件，
 * 而且造的不是假数据：每一条都是数据集里的真实事件。
 *
 * 用法：
 *   node src/index.js --data-root /data --out /var/log/db-course/track \
 *     --dt-from 2026-11-25 --dt-to 2026-11-25 --speed 3600
 *   node src/index.js --dry-run --dt-from 2026-11-25 --dt-to 2026-11-25   # 只解析不写
 */

const fs = require('fs');
const path = require('path');

const { listDays, listParts, mergeDayRows } = require('./replay');
const { eventTimeMillis } = require('./mapping');
const { Pacer } = require('./pacer');
const { RollingNdjsonWriter } = require('./sink');

const USAGE = `
数据集回放器：把 dining-user-behavior 的 events 回放成埋点日志

选项:
  --data-root DIR    数据集根目录（默认 /data）
  --out DIR          输出目录（默认 /var/log/db-course/track）
  --dt-from DATE     起始日期 YYYY-MM-DD（含）
  --dt-to DATE       结束日期 YYYY-MM-DD（含）
  --speed N          加速倍数，3600 = 1 秒回放 1 小时事件时间（可写 "3600x"）；0 = 尽快（默认）
                     注意这是**上限不是下限**：读盘和解析跟不上时不会额外拖慢，跑满为止
  --rate N           每秒最多吐 N 条（默认 0 = 不限）
  --buffer N         排序缓冲条数（默认 200000，0 = 不缓冲，原样吐出）
  --roll-mb N        单个日志文件滚动阈值 MB（默认 64）
  --max-events N     吐出 N 条后停止（冒烟测试用）
  --loop             放完一轮回到起始日期继续
  --dry-run          只解析、只统计，不写文件
  --progress-sec N   进度打印间隔秒数（默认 10，0 = 不打印）
  --help
`;

function parseArgs(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith('--')) {
      out._.push(a);
      continue;
    }
    const key = a.slice(2);
    const next = argv[i + 1];
    if (next === undefined || next.startsWith('--')) {
      out[key] = true;
    } else {
      out[key] = next;
      i += 1;
    }
  }
  return out;
}

function num(v, dflt) {
  if (v === undefined || v === true) return dflt;
  // 允许 "3600x" 这种写法（values.yaml / 文档里就是这么写的）。
  // 不剥掉这个后缀的话 Number("3600x") = NaN，会**静默**退回默认值 ——
  // 一个拼错的节奏参数表现成"参数没生效"，比直接报错难查得多。
  const n = Number(String(v).trim().replace(/x$/i, ''));
  return Number.isFinite(n) ? n : dflt;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) {
    process.stdout.write(USAGE);
    return 0;
  }

  const dataRoot = args['data-root'] || process.env.DATA_ROOT || '/data';
  const outDir = args.out || process.env.REPLAY_OUT || '/var/log/db-course/track';
  const dtFrom = typeof args['dt-from'] === 'string' ? args['dt-from'] : '';
  const dtTo = typeof args['dt-to'] === 'string' ? args['dt-to'] : '';
  const speed = num(args.speed, 0);
  const rate = num(args.rate, 0);
  const bufferSize = num(args.buffer, 200000);
  const rollMb = num(args['roll-mb'], 64);
  const maxEvents = num(args['max-events'], 0);
  const progressSec = num(args['progress-sec'], 10);
  const loop = args.loop === true;
  const dryRun = args['dry-run'] === true;

  const eventsRoot = path.join(dataRoot, 'events');
  const days = listDays(eventsRoot, dtFrom, dtTo);
  if (days.length === 0) {
    throw new Error(
      `在 ${dtFrom || '(最早)'} .. ${dtTo || '(最新)'} 之间没有可回放的日期`
    );
  }

  const pacer = new Pacer({ speed, rate });

  console.log('[replayer] ================ 数据集回放 ================');
  console.log(`[replayer] 数据集     ${eventsRoot}`);
  console.log(`[replayer] 日期范围   ${days[0]} .. ${days[days.length - 1]}（${days.length} 天）`);
  console.log(`[replayer] 节奏       ${pacer.describe()}`);
  console.log(`[replayer] 排序缓冲   ${bufferSize} 条`);
  console.log(`[replayer] 输出       ${dryRun ? '(dry-run，不写文件)' : outDir}`);
  console.log('[replayer] ============================================');

  const writer = dryRun
    ? null
    : new RollingNdjsonWriter({
        dir: outDir,
        prefix: 'replay',
        rollBytes: Math.max(1, rollMb) * 1024 * 1024,
      });
  if (writer) writer.open();

  const totals = {
    events: 0,
    days: 0,
    orderInversions: 0,
    dateMismatch: 0,
    invalidTime: 0,
    anonymous: 0,
    noUserId: 0,
  };
  const started = Date.now();

  let stopping = false;
  const stop = (sig) => {
    if (stopping) return;
    stopping = true;
    console.log(`\n[replayer] 收到 ${sig}，收尾中……`);
  };
  process.on('SIGINT', () => stop('SIGINT'));
  process.on('SIGTERM', () => stop('SIGTERM'));

  let nextProgress = Date.now() + Math.max(1, progressSec) * 1000;

  const reportProgress = (label) => {
    const secs = (Date.now() - started) / 1000;
    const eps = totals.events / Math.max(0.001, secs);
    const mb = writer ? writer.bytesWritten / (1024 * 1024) : 0;
    console.log(
      `[replayer] ${label} 事件 ${totals.events}（${eps.toFixed(0)} 条/秒），` +
        `${mb.toFixed(1)} MB，滚动 ${writer ? writer.filesRolled : 0} 个文件`
    );
  };

  try {
    let round = 0;
    do {
      round += 1;
      for (const day of days) {
        if (stopping) break;
        const parts = listParts(eventsRoot, day);
        const it = mergeDayRows(day, parts, { bufferSize });
        let dayCount = 0;
        let dayStats = { orderInversions: 0, dateMismatch: 0 };

        for (;;) {
          const r = await it.next();
          if (r.done) {
            dayStats = r.value || dayStats;
            break;
          }
          const { event } = r.value;

          totals.events += 1;
          dayCount += 1;
          if (event.event_time === null) totals.invalidTime += 1;
          if (event.user_id === null) totals.anonymous += 1;

          if (writer) {
            writer.writeLine(JSON.stringify(event));
          }

          await pacer.tick(eventTimeMillis(event.event_time));

          if (maxEvents > 0 && totals.events >= maxEvents) {
            stopping = true;
            break;
          }
          if (progressSec > 0 && Date.now() >= nextProgress) {
            reportProgress(`[${day}]`);
            nextProgress = Date.now() + progressSec * 1000;
          }
        }

        totals.days += 1;
        totals.orderInversions += dayStats.orderInversions || 0;
        totals.dateMismatch += dayStats.dateMismatch || 0;
        console.log(
          `[replayer] ${day} 完成：${dayCount} 条，` +
            `乱序 ${dayStats.orderInversions}，分区日期不一致 ${dayStats.dateMismatch}`
        );
        if (stopping) break;
      }
    } while (loop && !stopping);
  } finally {
    if (writer) writer.close();
  }

  const secs = (Date.now() - started) / 1000;
  console.log();
  console.log('[replayer] ================= 回放报告 =================');
  console.log(`[replayer] 事件总数      ${totals.events}`);
  console.log(`[replayer] 天数          ${totals.days}`);
  console.log(`[replayer] 乱序条数      ${totals.orderInversions}（排序窗口外）`);
  console.log(`[replayer] 分区日期不一致 ${totals.dateMismatch}`);
  console.log(`[replayer] 缺失 event_time ${totals.invalidTime}`);
  console.log(`[replayer] 匿名事件       ${totals.anonymous}（user_id 为空，device_id 一定有）`);
  if (writer) {
    console.log(
      `[replayer] 写出          ${(writer.bytesWritten / (1024 * 1024)).toFixed(1)} MB，` +
        `${writer.filesRolled} 个日志文件 → ${outDir}`
    );
  }
  console.log(
    `[replayer] 耗时          ${secs.toFixed(1)}s（${(totals.events / Math.max(0.001, secs)).toFixed(0)} 条/秒）`
  );
  console.log('[replayer] ============================================');
  return 0;
}

if (require.main === module) {
  main()
    .then((code) => process.exit(code || 0))
    .catch((err) => {
      console.error(`[replayer] 失败: ${err && err.stack ? err.stack : err}`);
      process.exit(1);
    });
}

module.exports = { main, parseArgs };
