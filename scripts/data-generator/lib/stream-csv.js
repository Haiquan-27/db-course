/**
 * @fileoverview Streaming CSV writer with atomic publish.
 *
 * Why not just join an array and `writeFileSync`: the `standard` profile produces
 * ~1.7B rows / hundreds of GB. Everything here is constant-memory.
 *
 * Guarantees:
 *   - rows are flushed every `flushRows` rows, honouring backpressure (`drain`);
 *   - the file is written to `<final>.tmp-<pid>` and **renamed** on close, so a
 *     killed pod never leaves a truncated file that downstream tooling would
 *     happily read;
 *   - `sha256` is computed over the **uncompressed** bytes, otherwise the digest
 *     would depend on the zlib version rather than on the data;
 *   - one escaping function, so Excel/pandas/Spark all read the same values.
 */

import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import crypto from 'node:crypto';
import { once } from 'node:events';

/**
 * Format a decimal column to 2 places without float noise.
 *
 * @param {number|null|undefined} n - Value.
 * @returns {string} e.g. `12.50`.
 */
export function money(n) {
  const v = Number(n);
  if (!Number.isFinite(v)) return '';
  return v.toFixed(2);
}

/**
 * Format a Date as `YYYY-MM-DD HH:MM:SS` in UTC.
 *
 * The whole pipeline runs UTC (cluster pods are UTC, MySQL `now()` is UTC), so the
 * dataset timestamps are UTC wall clock — stated in the data dictionary.
 *
 * @param {Date|string|null|undefined} d - Value.
 * @returns {string} Formatted timestamp, or '' for null.
 */
export function ts(d) {
  if (d === null || d === undefined || d === '') return '';
  // Already-formatted values pass through: `new Date('2026-11-24 17:07:08')` would be
  // parsed as *local* time, which only round-trips while TZ=UTC.
  if (typeof d === 'string' && /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(d)) return d;
  const date = d instanceof Date ? d : new Date(d);
  if (Number.isNaN(date.getTime())) return '';
  return date.toISOString().slice(0, 19).replace('T', ' ');
}

/**
 * Format a Date as `YYYY-MM-DD` in UTC.
 *
 * @param {Date|string} d - Value.
 * @returns {string} Formatted date.
 */
export function dtString(d) {
  // Must tolerate the same inputs as `ts()`: the dirty-data rules deliberately blank
  // fields, and `new Date('')` is an Invalid Date that throws inside toISOString.
  if (d === null || d === undefined || d === '') return '';
  if (typeof d === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(d)) return d;
  const date = d instanceof Date ? d : new Date(d);
  return Number.isNaN(date.getTime()) ? '' : date.toISOString().slice(0, 10);
}

/**
 * Escape one cell according to its declared column type.
 *
 * @param {*} raw - Cell value.
 * @param {string} type - Column type (text|int|money|float|datetime|date|bool|json).
 * @param {boolean} quoteAll - Quote every cell.
 * @returns {string} CSV-ready cell.
 */
export function escapeCell(raw, type, quoteAll = false) {
  if (raw === null || raw === undefined) return '';
  let s;
  if (type === 'bool') s = raw ? 'true' : 'false';
  // Timestamps are formatted here rather than by the row builders, so a Date that
  // slips into a datetime column cannot reach the file as `Tue Nov 24 2026 ...`.
  else if (type === 'datetime') s = ts(raw);
  else if (type === 'date') s = dtString(raw);
  // A `json` column must not fall through to `String(raw)` — that writes
  // "[object Object]" and the column silently becomes useless.
  else if (type === 'json') s = typeof raw === 'object' ? stableJson(raw) : String(raw);
  else if (typeof raw === 'number') s = (type === 'money' || type === 'float') ? raw.toFixed(2) : String(raw);
  else s = String(raw);

  const quote = quoteAll
    || /[",\n\r]/.test(s)
    || s !== s.trim()
    // Text columns that happen to look numeric must stay text: phone numbers,
    // zero-padded ids and codes lose their leading zeros in Excel/pandas otherwise.
    || (type === 'text' && /^[+-]?[\d.]+$/.test(s));

  return quote ? `"${s.replace(/"/g, '""')}"` : s;
}

/**
 * Append-only CSV writer.
 */
export class CsvWriter {
  /**
   * @param {string} filePath - Final path (a `.gz` suffix enables gzip).
   * @param {Array<{name: string, type: string}>} columns - Column definitions, in order.
   * @param {object} [opts] - Options.
   * @param {boolean} [opts.header] - Write a header row (default true).
   * @param {number} [opts.gzipLevel] - 0 disables compression; 1-9 otherwise.
   * @param {boolean} [opts.bom] - Prefix a UTF-8 BOM (Excel-friendly).
   * @param {boolean} [opts.quoteAll] - Quote every cell.
   * @param {number} [opts.flushRows] - Rows per flush.
   */
  constructor(filePath, columns, opts = {}) {
    this.filePath = filePath;
    this.columns = columns;
    this.columnNames = columns.map((c) => c.name);
    this.opts = opts;
    this.gzipLevel = opts.gzipLevel ?? 0;
    this.bom = opts.bom === true;
    this.quoteAll = opts.quoteAll === true;
    this.flushRows = opts.flushRows ?? 1000;

    this.rows = 0;
    this.rawBytes = 0;
    this.sha256 = '';
    this.closed = false;

    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    this.tmpPath = `${filePath}.tmp-${process.pid}`;
    this._hash = crypto.createHash('sha256');
    this._buf = [];
    this._pending = null;

    this._file = fs.createWriteStream(this.tmpPath, { highWaterMark: 1 << 20 });
    if (this.gzipLevel > 0) {
      this._gzip = zlib.createGzip({ level: this.gzipLevel });
      this._gzip.pipe(this._file);
      this._sink = this._gzip;
    } else {
      this._gzip = null;
      this._sink = this._file;
    }

    if (opts.header !== false) {
      const head = this.columnNames.map((n) => escapeCell(n, 'text', this.quoteAll)).join(',');
      this._pushRaw(`${head}\n`);
    }
  }

  /** Write already-serialized CSV text (used for the header and for bulk rows). */
  _pushRaw(text) {
    const buf = Buffer.from(text, 'utf8');
    this._hash.update(buf);
    this.rawBytes += buf.length;
    if (!this._sink.write(buf)) this._pending = once(this._sink, 'drain');
  }

  /**
   * Append a row.
   *
   * @param {object} row - Object keyed by column name (missing keys become empty).
   * @returns {Promise<void>|void} Resolves when a backpressure pause ended.
   */
  write(row) {
    for (let i = 0; i < this.columns.length; i++) {
      // The separator must be pushed explicitly: `flush()` joins the buffer with ''
      // because the same buffer also carries already-serialized chunks (the header).
      if (i > 0) this._buf.push(',');
      const col = this.columns[i];
      this._buf.push(escapeCell(row[col.name], col.type, this.quoteAll));
    }
    this._buf.push('\n');
    this.rows++;
    if (this.rows % this.flushRows === 0) return this.flush();
    return undefined;
  }

  /** Flush the pending row buffer, awaiting backpressure if needed. */
  async flush() {
    if (this._pending) {
      await this._pending;
      this._pending = null;
    }
    if (this._buf.length === 0) return;
    this._pushRaw(this._buf.join(''));
    this._buf.length = 0;
    if (this._pending) {
      await this._pending;
      this._pending = null;
    }
  }

  /**
   * Flush, close, checksum and atomically publish the file.
   *
   * @returns {Promise<{path: string, rows: number, rawBytes: number, bytes: number, sha256: string}>}
   */
  async close() {
    if (this.closed) throw new Error(`CsvWriter already closed: ${this.filePath}`);
    this.closed = true;
    await this.flush();
    this._sha = this._hash.digest('hex');
    this.sha256 = this._sha;

    if (this._gzip) this._gzip.end();
    else this._file.end();
    await once(this._file, 'close');

    fs.renameSync(this.tmpPath, this.filePath);
    const bytes = fs.statSync(this.filePath).size;
    return {
      path: this.filePath,
      rows: this.rows,
      rawBytes: this.rawBytes,
      bytes,
      sha256: this._sha,
    };
  }

  /**
   * Abandon the file without publishing it (used when a pod aborts mid-run).
   */
  abort() {
    if (this.closed) return;
    this.closed = true;
    try { this._sink.destroy(); } catch { /* ignore */ }
    try { fs.unlinkSync(this.tmpPath); } catch { /* ignore */ }
  }
}

/**
 * Serialize a `properties` object with a stable key order.
 *
 * @param {object|string} obj - Object or pre-serialized JSON string.
 * @returns {string} JSON string.
 */
export function stableJson(obj) {
  if (typeof obj === 'string') return obj;
  if (!obj || typeof obj !== 'object') return '';
  const keys = Object.keys(obj).sort();
  const out = {};
  for (const k of keys) out[k] = obj[k];
  return JSON.stringify(out);
}
