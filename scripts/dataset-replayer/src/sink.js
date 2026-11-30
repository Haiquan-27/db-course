'use strict';

const fs = require('fs');
const path = require('path');

/**
 * 滚动 NDJSON 日志 —— 回放器的"出海口"，也是 Flume 的采集目标。
 *
 * 为什么是**先写 .tmp 再 rename**：
 *   Flume 的 TAILDIR source 盯着 `.*\.log$`。如果直接往 .log 里写，Flume 会在
 *   文件刚建、内容还只有半行的时候就开始追，并且按 idleTimeout 判定"这条文件
 *   写完了"然后关掉它 —— 之后再往同一个文件追加，那部分数据就永远丢了。
 *   滚动 + rename 让每个 .log 都是**完整且终态**的：Flume 追上就追上了。
 *
 * 为什么在内存里攒够一批再 writeSync：
 *   4.6M 条事件每条一次 write(2) 系统调用，光系统调用就够慢一截。
 *   攒到 1MB 或 200ms 落一次盘，写入吞吐提升一个数量级，而这点延迟对看板无影响。
 */
class RollingNdjsonWriter {
  constructor({ dir, prefix = 'replay', rollBytes = 64 * 1024 * 1024, flushBytes = 1 << 20 }) {
    this.dir = dir;
    this.prefix = prefix;
    this.rollBytes = rollBytes;
    this.flushBytes = flushBytes;
    this.seq = 0;
    this.fd = null;
    this.tmpPath = null;
    this.buf = [];
    this.bufBytes = 0;
    this.bytesWritten = 0;
    this.filesRolled = 0;
    this.lines = 0;
    this._lastFlush = 0;
  }

  open() {
    fs.mkdirSync(this.dir, { recursive: true });
    this._openNext();
  }

  _openNext() {
    const stamp = new Date().toISOString().replace(/[-:]/g, '').replace(/\..*/, 'Z');
    const seq = String(this.seq).padStart(3, '0');
    const base = `${this.prefix}-${stamp}-${seq}`;
    this.tmpPath = path.join(this.dir, `.${base}.tmp`);
    this.finalPath = path.join(this.dir, `${base}.log`);
    this.fd = fs.openSync(this.tmpPath, 'w');
    this.fileBytes = 0;
  }

  writeLine(line) {
    // +1 是换行符
    this.buf.push(line, '\n');
    this.bufBytes += Buffer.byteLength(line) + 1;
    this.lines += 1;
    if (this.bufBytes >= this.flushBytes) this.flush();
  }

  flush() {
    this.flush0();
    if (this.fileBytes >= this.rollBytes) this.roll();
  }

  /** 关掉当前文件并 rename 成 .log —— 从这一刻起它才是"可被 Flume 采的完整文件"。 */
  roll() {
    this.flush0();
    fs.closeSync(this.fd);
    fs.renameSync(this.tmpPath, this.finalPath);
    this.filesRolled += 1;
    this.seq += 1;
    this._openNext();
  }

  /** 只把内存缓冲落到当前 fd 上，不判断滚动。 */
  flush0() {
    if (this.bufBytes === 0) return;
    const chunk = this.buf.length === 1 ? this.buf[0] : this.buf.join('');
    const bytes = fs.writeSync(this.fd, chunk);
    this.buf = [];
    this.bufBytes = 0;
    this.bytesWritten += bytes;
    this.fileBytes += bytes;
    this._lastFlush = Date.now();
  }

  /** 收尾：flush + rename。收到 SIGTERM 也要走到这里，否则最后一段数据留在 .tmp 里。 */
  close() {
    if (this.fd === null) return;
    this.flush0();
    fs.closeSync(this.fd);
    this.fd = null;
    if (this.fileBytes > 0) {
      fs.renameSync(this.tmpPath, this.finalPath);
      this.filesRolled += 1;
    } else {
      fs.unlinkSync(this.tmpPath);
    }
  }
}

module.exports = { RollingNdjsonWriter };
