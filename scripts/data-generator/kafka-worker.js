/**
 * @fileoverview Kafka Worker — produces track events directly to Kafka topic.
 *
 * Bypasses the Flume→Kafka chain for high-throughput historical data injection.
 * Uses kafkajs for efficient batch production with compression.
 *
 * Also writes events to MySQL t_track_event in parallel for batch pipeline consumption.
 *
 * @example
 * import { KafkaWorker } from './kafka-worker.js';
 * const worker = new KafkaWorker({ kafkaBrokers: 'kafka-svc:9092', topic: 'track-raw', workerId: 1 });
 * await worker.init();
 * const result = await worker.processBatch(events);
 * await worker.close();
 */

import { Kafka, CompressionTypes } from 'kafkajs';
import mysql from 'mysql2/promise';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

const KAFKA_BATCH_SIZE = 500;       // Messages per produce call
const KAFKA_MAX_QUEUE = 10000;      // Max messages buffered before flushing
const MYSQL_BATCH_SIZE = 2000;      // Rows per INSERT

// ─────────────────────────────────────────────────────────────────────────────
// Kafka Worker
// ─────────────────────────────────────────────────────────────────────────────

export class KafkaWorker {

  /**
   * @param {object} options
   * @param {string} options.kafkaBrokers - Comma-separated Kafka bootstrap servers.
   * @param {string} [options.topic='track-raw'] - Target Kafka topic.
   * @param {number} [options.workerId=0] - Worker index for logging.
   * @param {string} [options.city] - City shard label.
   * @param {number} [options.batchSize=500] - Kafka produce batch size.
   * @param {boolean} [options.writeMysql=true] - Also write to MySQL t_track_event.
   * @param {string} [options.mysqlHost='mysql-svc'] - MySQL host.
   * @param {number} [options.mysqlPort=3306] - MySQL port.
   * @param {string} [options.mysqlUser='dbcourse'] - MySQL user.
   * @param {string} [options.mysqlPassword='dbcourse123'] - MySQL password.
   * @param {string} [options.mysqlDatabase='db_course_dining'] - MySQL database.
   * @param {object} [options.logger] - Logger.
   */
  constructor(options = {}) {
    this.brokers = (options.kafkaBrokers || 'kafka-svc:9092').split(',');
    this.topic = options.topic || 'track-raw';
    this.workerId = options.workerId || 0;
    this.city = options.city || null;
    this.batchSize = options.batchSize || KAFKA_BATCH_SIZE;
    this.writeMysql = options.writeMysql !== false;
    this.mysqlHost = options.mysqlHost || 'mysql-svc';
    this.mysqlPort = options.mysqlPort || 3306;
    this.mysqlUser = options.mysqlUser || 'dbcourse';
    this.mysqlPassword = options.mysqlPassword || 'dbcourse123';
    this.mysqlDatabase = options.mysqlDatabase || 'db_course_dining';
    this.logger = options.logger || console;

    /** @type {import('kafkajs').Producer|null} */
    this.producer = null;

    /** @type {import('mysql2/promise').Pool|null} MySQL connection pool */
    this.mysqlPool = null;

    /** Buffered Kafka messages */
    this.kafkaBuffer = [];

    /** Buffered MySQL rows */
    this.mysqlBuffer = [];

    /** Cumulative counters */
    this.totalSent = 0;
    this.totalSuccess = 0;
    this.totalFailed = 0;
  }

  // ─── Lifecycle ───────────────────────────────────────────────────────────

  /**
   * Initialize Kafka producer and optional MySQL connection.
   */
  async init() {
    const kafka = new Kafka({
      brokers: this.brokers,
      clientId: `data-gen-worker-${this.workerId}`,
    });

    this.producer = kafka.producer({
      maxBatchSize: 1024 * 1024,
      lingerMs: 50,
      // GZip is built into kafkajs; Snappy needs a native module that is not
      // installed here ("Snappy compression not implemented").
      compression: CompressionTypes.GZIP,
    });

    await this.producer.connect();
    this.logger.info(`[Worker ${this.workerId}] Kafka producer connected to ${this.brokers.join(',')}, topic=${this.topic}`);

    if (this.writeMysql) {
      await this._initMysql();
    }
  }

  /**
   * Close Kafka producer and MySQL connection.
   */
  async close() {
    await this.flush();
    if (this.producer) {
      await this.producer.disconnect();
      this.logger.info(`[Worker ${this.workerId}] Kafka producer disconnected`);
    }
    if (this.mysqlPool) {
      await this.mysqlPool.end();
      this.logger.info(`[Worker ${this.workerId}] MySQL pool closed`);
    }
  }

  // ─── Public API ──────────────────────────────────────────────────────────

  /**
   * Worker progress counters.
   *
   * master-coordinator.js calls getStats() on every worker; without this the
   * shared HTTP Worker's interface was assumed but never implemented here, so
   * status reporting threw for Kafka-mode runs.
   *
   * @returns {{workerId: number, city: string|null, sent: number, success: number, failed: number, retries: number}}
   */
  getStats() {
    return {
      workerId: this.workerId,
      city: this.city,
      sent: this.totalSent,
      success: this.totalSuccess,
      failed: this.totalFailed,
      retries: 0,
    };
  }

  /**
   * Process a batch of events — produce to Kafka and optionally insert to MySQL.
   *
   * @param {object[]} events - Array of TrackEvent objects.
   * @returns {Promise<{sent: number, success: number, failed: number, errors: string[]}>}
   */
  async processBatch(events) {
    if (!events || events.length === 0) {
      return { sent: 0, success: 0, failed: 0, errors: [] };
    }

    const errors = [];
    let success = 0;
    let failed = 0;

    try {
      // Buffer events for Kafka
      for (const event of events) {
        const value = JSON.stringify(event);
        const key = event.device_id || event.user_id || `w${this.workerId}`;
        this.kafkaBuffer.push({ key, value });
      }

      // Flush Kafka buffer if full
      if (this.kafkaBuffer.length >= this.batchSize) {
        await this._flushKafka();
      }

      // Buffer events for MySQL
      if (this.writeMysql) {
        for (const event of events) {
          this.mysqlBuffer.push(this._eventToSqlRow(event));
        }
        if (this.mysqlBuffer.length >= MYSQL_BATCH_SIZE) {
          await this._flushMysql();
        }
      }

      success = events.length;
      this.totalSent += events.length;
      this.totalSuccess += success;
    } catch (err) {
      failed = events.length;
      this.totalFailed += failed;
      errors.push(err.message);
      this.logger.error(`[Worker ${this.workerId}] Batch failed: ${err.message}`);
    }

    return { sent: events.length, success, failed, errors };
  }

  /**
   * Flush any remaining buffered messages.
   */
  async flush() {
    if (this.kafkaBuffer.length > 0) {
      await this._flushKafka();
    }
    if (this.writeMysql && this.mysqlBuffer.length > 0) {
      await this._flushMysql();
    }
  }

  // ─── Kafka ───────────────────────────────────────────────────────────────

  async _flushKafka() {
    if (this.kafkaBuffer.length === 0) return;

    const messages = this.kafkaBuffer.splice(0);
    try {
      await this.producer.send({
        topic: this.topic,
        messages,
        compression: CompressionTypes.GZIP,
      });
    } catch (err) {
      this.logger.error(`[Worker ${this.workerId}] Kafka produce failed (${messages.length} msgs): ${err.message}`);
      // Re-queue first batch on failure
      if (this.kafkaBuffer.length < KAFKA_MAX_QUEUE) {
        this.kafkaBuffer.unshift(...messages.slice(0, Math.min(messages.length, KAFKA_MAX_QUEUE - this.kafkaBuffer.length)));
      }
      throw err;
    }
  }

  // ─── MySQL ───────────────────────────────────────────────────────────────

  async _initMysql() {
    // mysql2 已是 data generator 的依赖（inject-data.js 也在用）。
    // 事件要真正插进 t_track_event，实时事件趋势看板才有数据源；
    // Kafka 仍是批处理链路的主路径。
    this.mysqlPool = mysql.createPool({
      host: this.mysqlHost,
      port: Number(this.mysqlPort) || 3306,
      user: this.mysqlUser,
      password: this.mysqlPassword,
      database: this.mysqlDatabase,
      waitForConnections: true,
      connectionLimit: 3,
      queueLimit: 0,
    });
    await this.mysqlPool.query('SELECT 1');
    this._mysqlReady = true;
  }

  _eventToSqlRow(event) {
    const escape = (v) => {
      if (v === null || v === undefined) return 'NULL';
      return `'${String(v).replace(/'/g, "\\'").replace(/\\/g, '\\\\')}'`;
    };
    return `(${escape(event.event_id)},${escape(event.device_id)},${escape(event.user_id)},` +
      `${escape(event.event_type)},${escape(event.page_url)},${escape(event.element_id)},` +
      `${escape(event.restaurant_id)},${event.duration_ms || 0},${escape(event.city)},` +
      `${escape(event.district)},${escape(event.device_type)},${escape(event.os_type)},` +
      `${escape(event.extra_data)},${escape(event.event_time)})`;
  }

  async _flushMysql() {
    if (!this.mysqlBuffer.length || !this.writeMysql || !this.mysqlPool) return;

    // 原来只把 SQL 文本攒在 _mysqlSqlChunks 里，从不执行 —— 事件实际上从没进过
    // MySQL，实时事件趋势因此没有数据源。现在直接走连接池执行。
    const rows = this.mysqlBuffer.splice(0);
    const sql =
      'INSERT IGNORE INTO t_track_event (event_id,device_id,user_id,event_type,page_url,element_id,restaurant_id,duration_ms,city,district,device_type,os_type,extra_data,event_time) VALUES\n' +
      rows.join(',\n');
    try {
      await this.mysqlPool.query(sql);
    } catch (err) {
      this.logger.error(`[Worker ${this.workerId}] MySQL insert failed (${rows.length} rows): ${err.message}`);
      throw err;
    }
  }

  /**
   * Write all accumulated MySQL SQL to a file for later loading.
   *
   * NOTE: superseded — events are now inserted directly through the mysql2 pool
   * in _flushMysql(), so nothing accumulates into _mysqlSqlChunks any more and
   * this is a no-op. Kept because master-coordinator.js still calls it.
   *
   * @param {string} filePath - Path to write the SQL file.
   */
  async writeMysqlFile(filePath) {
    if (!this._mysqlSqlChunks || this._mysqlSqlChunks.length === 0) return;

    const fs = await import('node:fs');
    const stream = fs.createWriteStream(filePath, { highWaterMark: 1024 * 1024 });
    for (const chunk of this._mysqlSqlChunks) {
      stream.write(chunk);
    }
    stream.end();
    await new Promise((resolve) => stream.on('finish', resolve));
    this.logger.info(`[Worker ${this.workerId}] Wrote MySQL SQL to ${filePath} (${this._mysqlSqlChunks.length} chunks)`);
  }
}
