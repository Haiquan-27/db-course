'use strict';

/**
 * 手写 CSV 解析 —— 为什么不用现成库：
 *   数据集里的 events 是 RFC4180 风格的 CSV（字段用 " 包起来，内部 " 写成 ""，
 *   允许字段内有逗号和换行），需要的功能只有这一件事。引一个通用 CSV 库
 *   （csv-parse / papaparse）要多带一份依赖进镜像，而这里 60 行就够了 ——
 *   而且状态机是自己写的，遇到解析异常能直接定位到是哪个状态挂的。
 *
 * 关键约定：**按状态机逐字符走，不 split**。
 *   split(',') 在 properties 这类字段上必然出错（它是 JSON，里面有逗号），
 *   split('\n') 在带引号换行的字段上必然出错。这两种"看起来能跑"的写法
 *   就是回放器吐出的数据对不上的经典原因。
 */

const CH_QUOTE = 34; // "
const CH_COMMA = 44; // ,
const CH_LF = 10; // \n
const CH_CR = 13; // \r

const START = 0; // 字段开头
const UNQUOTED = 1; // 非引号字段进行中
const QUOTED = 2; // 引号字段进行中
const QUOTE_END = 3; // 引号字段里刚读到一个 "，等下一个字符判断是转义还是结束

class CsvParser {
  /** @param {(row: string[]) => void} [onRow] 给了回调就同时回调，没给就用 take() 取 */
  constructor(onRow) {
    this.onRow = onRow || null;
    this.state = START;
    this.field = '';
    this.row = [];
    this._rows = [];
  }

  /** 取出解析出来的完整行，并清空内部队列。 */
  take() {
    if (this._rows.length === 0) return EMPTY;
    const rows = this._rows;
    this._rows = [];
    return rows;
  }

  push(chunk) {
    const n = chunk.length;
    for (let i = 0; i < n; i++) {
      const c = chunk.charCodeAt(i);
      const s = this.state;
      if (s === START) {
        if (c === CH_QUOTE) this.state = QUOTED;
        else if (c === CH_COMMA) this.row.push('');
        else if (c === CH_LF) this._endRow();
        else {
          this.field = chunk[i];
          this.state = UNQUOTED;
        }
      } else if (s === UNQUOTED) {
        if (c === CH_COMMA) {
          this._endField();
          this.state = START;
        } else if (c === CH_LF) {
          this._endRow();
        } else {
          this.field += chunk[i];
        }
      } else if (s === QUOTED) {
        if (c === CH_QUOTE) this.state = QUOTE_END;
        else this.field += chunk[i];
      } else {
        // QUOTE_END
        if (c === CH_QUOTE) {
          this.field += '"';
          this.state = QUOTED;
        } else if (c === CH_COMMA) {
          this._endField();
          this.state = START;
        } else if (c === CH_LF) {
          this._endRow();
        } else if (c === CH_CR) {
          // 引号字段后的 CRLF，吃掉 \r
        } else {
          // 引号闭合后面还跟着字符（数据脏），宽容处理：当成非引号字段续上
          this.field += chunk[i];
          this.state = UNQUOTED;
        }
      }
    }
  }

  /** 文件结束。返回还没吐出的行由 take() 取。 */
  end() {
    if (this.state === QUOTED) {
      throw new Error('CSV 在引号字段内意外结束 —— 文件被截断了？');
    }
    if (this.row.length > 0 || this.field !== '' || this.state !== START) {
      this._endRow();
    }
  }

  _endField() {
    this.row.push(this.field);
    this.field = '';
  }

  _endRow() {
    // CRLF：\r 只会出现在最后一个非引号字段的尾部
    if (this.state !== QUOTE_END && this.field.length > 0 &&
        this.field.charCodeAt(this.field.length - 1) === CH_CR) {
      this.field = this.field.slice(0, -1);
    }
    this._endField();
    const row = this.row;
    this.row = [];
    this.state = START;
    // 完全空的行（文件末尾的换行、或空行）不当成一条数据
    if (row.length === 1 && row[0] === '') return;
    this._rows.push(row);
    if (this.onRow) this.onRow(row);
  }
}

const EMPTY = [];

/** 逐行读一个 CSV 流；chunk 边界（含多字节中文被切开）由 setEncoding 处理。 */
async function* readCsvRows(stream) {
  stream.setEncoding('utf8');
  const parser = new CsvParser();
  const it = stream[Symbol.asyncIterator]();
  for (;;) {
    const { value, done } = await it.next();
    if (done) {
      parser.end();
      const rest = parser.take();
      for (let i = 0; i < rest.length; i++) yield rest[i];
      return;
    }
    parser.push(value);
    const rows = parser.take();
    for (let i = 0; i < rows.length; i++) yield rows[i];
  }
}

module.exports = { CsvParser, readCsvRows };
