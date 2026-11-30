// 回放器日志卷的回收器 —— 防止 emptyDir 涨满把整个 pod 驱逐。
//
// 这条链路上日志是"回放器写 → Flume TAILDIR 读 → Flume 删"：
// 正常情况下 deletePolicy=immediate 会在文件读完时删掉，目录占用被钳在
// "一个在途 .log + 一个正在写的 .tmp" 的量级（≤128MB）。但有两条漏网路：
//
//   1) 正在写的文件是 .replay-<stamp>-<seq>.tmp（点开头，TAILDIR 不跟）。
//      容器被 SIGKILL（驱逐 / OOM / 节点重启）时它不会被 rename，也不会被删，
//      每次重放都会留下一个最多 64MB 的孤儿 —— 重放是循环的，越积越多。
//   2) 下游（Kafka sink）卡住时 Flume 读得慢，.log 堆在目录里；
//      内存 channel 满了以后 source 也停，堆得更多。
//
// 这个进程只做两件事，都不猜内容，只看得到的事实：
//   - .tmp：mtime 超过 STALE_TMP_MS（默认 15 分钟）说明没有写者在动它，删。
//   - replay-*.log：对照 Flume 的 positionFile（inode + offset），pos >= size
//     且 mtime 超过 LOG_MIN_AGE_MS（默认 60 秒）说明已经读完且不是刚滚出来的，删。
//     读不到的位点条目（例如 Flume 刚重启、还没写过位点）一律不删 —— 宁留勿错。
//
// 与 Flume 的 deletePolicy 重叠是刻意的：两个机制都失效时这里还能兜底，
// 而重复删除同一个已不存在的文件在 Node 里只是 ENOENT，忽略即可。
'use strict';

const fs = require('fs');
const path = require('path');

const LOG_DIR = process.env.LOG_DIR || '/var/log/db-course/track';
const POS_FILE = process.env.POS_FILE || '/opt/flume/checkpoint/taildir_position.json';
const INTERVAL_MS = Number(process.env.INTERVAL_MS || 10000);
const STALE_TMP_MS = Number(process.env.STALE_TMP_MS || 15 * 60 * 1000);
const LOG_MIN_AGE_MS = Number(process.env.LOG_MIN_AGE_MS || 60 * 1000);

const LOG_RE = /^replay-.*\.log$/;
const TMP_RE = /^\.replay-.*\.tmp$/;

function log(msg) {
  console.log(`[log-gc] ${new Date().toISOString()} ${msg}`);
}

/**
 * 读 Flume 的位点文件；读不到（不存在/半写）就返回 null，本轮只做 .tmp 回收。
 *
 * Flume 1.11 实际写出来的是一个**数组**（不是按路径索引的 map）：
 *   [{"inode":1884341634,"pos":67127611,"file":"/var/log/.../replay-...-000.log"}, ...]
 * 所以先按数组解析，再降级兼容 map（有的版本/工具会写成 {"路径":{"inode":…,"pos":…}}）。
 * 统一成 Map<路径, pos>；同一 inode 有多条（文件滚过）时取最大 pos。
 */
function readPositions() {
  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(POS_FILE, 'utf8'));
  } catch (e) {
    return null;
  }

  const byPath = new Map();
  const put = (file, pos) => {
    if (typeof file !== 'string' || typeof pos !== 'number') return;
    const prev = byPath.get(file);
    if (prev === undefined || pos > prev) byPath.set(file, pos);
  };

  if (Array.isArray(raw)) {
    for (const e of raw) {
      if (e && typeof e === 'object') put(e.file, e.pos);
    }
  } else if (raw && typeof raw === 'object') {
    for (const [file, e] of Object.entries(raw)) {
      if (e && typeof e === 'object') put(file, e.pos);
    }
  }
  return byPath;
}

function sweep() {
  let names;
  try {
    names = fs.readdirSync(LOG_DIR);
  } catch (e) {
    log(`读目录失败 ${LOG_DIR}: ${e.message}`);
    return;
  }

  const positions = readPositions();
  const now = Date.now();
  let removed = 0;
  let freed = 0;

  for (const name of names) {
    const full = path.join(LOG_DIR, name);
    let st;
    try {
      st = fs.statSync(full);
    } catch (e) {
      continue; // 上一轮刚删掉
    }

    const ageMs = now - st.mtimeMs;
    let reason = null;

    if (TMP_RE.test(name)) {
      if (ageMs >= STALE_TMP_MS) {
        reason = `孤儿 .tmp（${Math.round(ageMs / 1000)}s 未写入）`;
      }
    } else if (LOG_RE.test(name)) {
      const pos = positions ? positions.get(full) : undefined;
      if (pos !== undefined && pos >= st.size && ageMs >= LOG_MIN_AGE_MS) {
        reason = `已读完（pos=${pos} size=${st.size}）`;
      }
    }

    if (!reason) {
      continue;
    }
    try {
      fs.unlinkSync(full);
      removed += 1;
      freed += st.size;
      log(`删除 ${name}（${reason}，${(st.size / 1048576).toFixed(1)}MB）`);
    } catch (e) {
      if (e.code !== 'ENOENT') {
        log(`删除失败 ${name}: ${e.message}`);
      }
    }
  }

  if (removed > 0) {
    log(`本轮删除 ${removed} 个文件，释放 ${(freed / 1048576).toFixed(1)}MB`);
  }
}

log(`启动：dir=${LOG_DIR} pos=${POS_FILE} interval=${INTERVAL_MS}ms ` +
    `staleTmp=${STALE_TMP_MS}ms logMinAge=${LOG_MIN_AGE_MS}ms`);
sweep();
setInterval(sweep, INTERVAL_MS);
