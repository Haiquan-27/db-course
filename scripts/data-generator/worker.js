/**
 * @fileoverview Worker — runs event playback against the target API.
 *
 * Two modes:
 *   - http (default): Uses axios to POST event batches to the track/batch endpoint.
 *   - playwright: Opens a headless browser and navigates pages to simulate real users.
 *
 * Retry logic: 3 attempts with exponential backoff (1s, 2s, 4s).
 * Reports success/failure counts back to the coordinator.
 *
 * @example
 * import { Worker } from './worker.js';
 * const worker = new Worker({ mode: 'http', apiBase: 'http://localhost:8080', workerId: 1 });
 * const result = await worker.processBatch(events);
 * console.log(result); // { sent: 50, success: 48, failed: 2 }
 */

import axios from 'axios';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

/** Maximum number of retry attempts for a failed batch. */
const MAX_RETRIES = 3;

/** Base delay (ms) for exponential backoff: delay = BASE_DELAY * 2^(attempt-1). */
const BASE_DELAY_MS = 1000;

/** Timeout for a single HTTP request (ms). */
const REQUEST_TIMEOUT_MS = 30000;

// ─────────────────────────────────────────────────────────────────────────────
// Worker
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Processes event batches by sending them to the target API.
 * Each Worker instance handles events for a single city shard.
 */
export class Worker {

  /**
   * @param {object} options
   * @param {string} [options.mode='http'] - 'http' or 'playwright'.
   * @param {string} [options.apiBase='http://localhost:8080'] - Base URL of the dining API.
   * @param {number} [options.workerId=0] - Worker index for logging.
   * @param {string} [options.city] - City shard this worker is responsible for.
   * @param {number} [options.batchSize=50] - Number of events per batch request.
   * @param {string} [options.studentId=''] - X-Student-Id header value (which student's traffic to attribute batch replay to).
   * @param {object} [options.logger] - Optional logger object with .info/.warn/.error methods.
   */
  constructor(options = {}) {
    this.mode = options.mode || 'http';
    this.apiBase = options.apiBase || 'http://localhost:8080';
    this.workerId = options.workerId || 0;
    this.city = options.city || null;
    this.batchSize = options.batchSize || 50;
    this.studentId = options.studentId || '';
    this.logger = options.logger || console;

    /** @type {import('playwright').Browser|null} Initialized lazily in playwright mode. */
    this._browser = null;

    /** @type {import('playwright').BrowserContext|null} */
    this._context = null;

    /** Cumulative counters. */
    this.totalSent = 0;
    this.totalSuccess = 0;
    this.totalFailed = 0;
    this.totalRetries = 0;
  }

  // ─── Public API ──────────────────────────────────────────────────────────

  /**
   * Process a batch of events.
   *
   * @param {object[]} events - Array of TrackEvent objects.
   * @returns {Promise<{sent: number, success: number, failed: number, errors: string[]}>}
   */
  async processBatch(events) {
    if (!events || events.length === 0) {
      return { sent: 0, success: 0, failed: 0, errors: [] };
    }

    this.totalSent += events.length;

    if (this.mode === 'playwright') {
      return this._processBatchPlaywright(events);
    }
    return this._processBatchHttp(events);
  }

  /**
   * Initialize resources (e.g., Playwright browser).
   * Must be called before processing events in playwright mode.
   *
   * @returns {Promise<void>}
   */
  async initialize() {
    if (this.mode === 'playwright') {
      const { chromium } = await import('playwright');
      this._browser = await chromium.launch({ headless: true });
      this._context = await this._browser.newContext({
        viewport: { width: 375, height: 812 },
        userAgent: 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15'
      });
      this.logger.info(`[Worker ${this.workerId}] Playwright browser launched`);
    }
  }

  /**
   * Clean up resources. Call after all batches are done.
   *
   * @returns {Promise<void>}
   */
  async shutdown() {
    if (this._browser) {
      await this._browser.close();
      this._browser = null;
      this._context = null;
      this.logger.info(`[Worker ${this.workerId}] Playwright browser closed`);
    }
  }

  /**
   * Get cumulative statistics for this worker.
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
      retries: this.totalRetries
    };
  }

  // ─── HTTP mode ───────────────────────────────────────────────────────────

  /**
   * Send events via HTTP POST (axios) to the track/batch endpoint.
   *
   * @param {object[]} events - Array of TrackEvent objects.
   * @returns {Promise<{sent: number, success: number, failed: number, errors: string[]}>}
   */
  async _processBatchHttp(events) {
    const errors = [];
    let successCount = 0;
    let failCount = 0;

    // Split large event arrays into chunks matching batchSize
    const chunks = this._chunkArray(events, this.batchSize);

    for (const chunk of chunks) {
      try {
        await this._sendWithRetry(chunk);
        successCount += chunk.length;
        this.totalSuccess += chunk.length;
      } catch (err) {
        const msg = err.message || String(err);
        errors.push(msg);
        failCount += chunk.length;
        this.totalFailed += chunk.length;
        this.logger.warn(`[Worker ${this.workerId}] Batch failed: ${msg}`);
      }
    }

    return { sent: events.length, success: successCount, failed: failCount, errors };
  }

  /**
   * Send a chunk of events via POST /api/v1/track/batch with retry logic.
   *
   * @param {object[]} chunk - Subset of events to send.
   * @returns {Promise<void>}
   */
  async _sendWithRetry(chunk) {
    let lastError = null;

    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
      try {
        const url = `${this.apiBase}/api/v1/track/batch`;
        await axios.post(url, chunk, {
          timeout: REQUEST_TIMEOUT_MS,
          headers: { 'Content-Type': 'application/json', 'X-Student-Id': this.studentId }
        });
        return; // success
      } catch (err) {
        lastError = err;
        this.totalRetries++;

        if (attempt < MAX_RETRIES) {
          const delayMs = BASE_DELAY_MS * Math.pow(2, attempt - 1);
          this.logger.debug(`[Worker ${this.workerId}] Retry ${attempt}/${MAX_RETRIES} in ${delayMs}ms...`);
          await this._sleep(delayMs);
        }
      }
    }

    throw lastError || new Error('Max retries exceeded');
  }

  // ─── Playwright mode ─────────────────────────────────────────────────────

  /**
   * Process events using Playwright — opens pages and interacts with elements
   * to simulate real user browsing behavior.
   *
   * @param {object[]} events - Array of TrackEvent objects.
   * @returns {Promise<{sent: number, success: number, failed: number, errors: string[]}>}
   */
  async _processBatchPlaywright(events) {
    const errors = [];
    let successCount = 0;
    let failCount = 0;

    if (!this._browser || !this._context) {
      errors.push('Browser not initialized. Call worker.initialize() first.');
      return { sent: events.length, success: 0, failed: events.length, errors };
    }

    for (const event of events) {
      try {
        await this._navigateWithPlaywright(event);
        successCount++;
        this.totalSuccess++;
      } catch (err) {
        const msg = `Event ${event.event_type} @ ${event.page_url}: ${err.message || err}`;
        errors.push(msg);
        failCount++;
        this.totalFailed++;
        this.logger.warn(`[Worker ${this.workerId}] Playwright error: ${msg}`);
      }
    }

    return { sent: events.length, success: successCount, failed: failCount, errors };
  }

  /**
   * Use Playwright to simulate a single user action.
   * Opens a new page, navigates to the page_url, performs the event action,
   * then closes the page.
   *
   * @param {object} event - TrackEvent to simulate.
   * @returns {Promise<void>}
   */
  async _navigateWithPlaywright(event) {
    const page = await this._context.newPage();

    try {
      // Construct full URL from page_url
      const fullUrl = `${this.apiBase}${event.page_url}`;

      // Set shorter timeout for faster execution
      await page.goto(fullUrl, {
        waitUntil: 'domcontentloaded',
        timeout: 15000
      });

      // Simulate the specific event action
      switch (event.event_type) {
        case 'click':
          if (event.element_id) {
            try {
              await page.click(`[data-track-id="${event.element_id}"], #${event.element_id}`);
            } catch {
              // Element may not exist on the page; that's acceptable
            }
          }
          break;

        case 'scroll':
          await page.evaluate(() => {
            window.scrollBy(0, 500);
          });
          await this._sleep(300);
          break;

        case 'search':
          if (event.extra_data) {
            try {
              const extra = JSON.parse(event.extra_data);
              const keyword = extra.keyword || '火锅';
              const input = await page.$('input[type="text"], input[placeholder*="搜索"]');
              if (input) {
                await input.fill(keyword);
                await page.keyboard.press('Enter');
              }
            } catch {
              // Ignore parse errors
            }
          }
          break;

        case 'form_submit':
          // Attempt to click a submit button
          try {
            await page.click('button[type="submit"], .submit-btn, [data-track-id="submit-order-btn"]');
          } catch {
            // Page may not have submit button visible
          }
          break;

        default:
          // page_view: page is already loaded, just wait briefly
          await this._sleep(200);
          break;
      }

      // Brief wait to simulate human reading time
      await this._sleep(100);

    } finally {
      await page.close();
    }
  }

  // ─── Utilities ───────────────────────────────────────────────────────────

  /**
   * Split an array into smaller chunks.
   *
   * @param {Array} arr - Array to split.
   * @param {number} size - Max chunk size.
   * @returns {Array[]} Array of chunks.
   */
  _chunkArray(arr, size) {
    const chunks = [];
    for (let i = 0; i < arr.length; i += size) {
      chunks.push(arr.slice(i, i + size));
    }
    return chunks;
  }

  /**
   * Sleep for a given duration.
   *
   * @param {number} ms - Milliseconds to sleep.
   * @returns {Promise<void>}
   */
  _sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}
