/**
 * @fileoverview Browser Simulator — Playwright-based real browser user simulation.
 *
 * Launches headless Chromium browsers that navigate the actual dining-frontend,
 * triggering the dine-tracker SDK for auto-tracking. Produces real HTTP traffic
 * to nginx → frontend → API → events.log → Flume → Kafka → Flink.
 *
 * Usage:
 *   node browser-simulator.js --frontend http://dine.cdp.bbt.sspu.edu.cn
 *   node browser-simulator.js --frontend http://dining-frontend-svc --api http://dining-api-svc:8080 \
 *       --browsers 10 --qps 50 --sim-users 200
 */

import { chromium } from 'playwright';
import axios from 'axios';
import mysql from 'mysql2/promise';
import { Command } from 'commander';
import chalk from 'chalk';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

const SIM_PASSWORD = 'Sim@2026!';
const SIM_PHONE_PREFIX = '300';

const HOURLY_WEIGHTS = [
  0.02, 0.01, 0.01, 0.01, 0.01, 0.02,
  0.08, 0.15, 0.20, 0.15, 0.12, 0.25,
  0.40, 0.30, 0.15, 0.12, 0.15, 0.30,
  0.50, 0.55, 0.45, 0.30, 0.20, 0.10,
];

const CUISINES = ['火锅', '川菜', '粤菜', '日料', '西餐', '快餐', '烧烤', '湘菜', '本帮菜', '韩餐'];
const SEARCH_KEYWORDS = ['火锅', '烧烤', '日料', '川菜', '奶茶', '咖啡', '披萨', '寿司', '小龙虾', '麻辣烫'];
const DISTRICTS = ['浦东新区', '黄浦区', '徐汇区', '长宁区', '静安区', '朝阳区', '天河区', '武侯区'];

const JOURNEY_TEMPLATES = [
  { name: 'search_order', weight: 0.35 },
  { name: 'recommend_order', weight: 0.30 },
  { name: 'reorder', weight: 0.20 },
  { name: 'browse', weight: 0.15 },
];

// ─────────────────────────────────────────────────────────────────────────────
// Utilities
// ─────────────────────────────────────────────────────────────────────────────

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];
const randInt = (min, max) => Math.floor(Math.random() * (max - min + 1)) + min;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function weightedPick(items, weightFn) {
  const total = items.reduce((s, i) => s + weightFn(i), 0);
  let r = Math.random() * total;
  for (const item of items) { r -= weightFn(item); if (r <= 0) return item; }
  return items[items.length - 1];
}

// ─────────────────────────────────────────────────────────────────────────────
// Browser Pool
// ─────────────────────────────────────────────────────────────────────────────

class BrowserPool {
  constructor(opts) {
    this.browserCount = opts.browserCount || 2;
    this.contextsPerBrowser = opts.contextsPerBrowser || 25;
    this.frontendURL = opts.frontendURL;
    this.apiBase = opts.apiBase || opts.frontendURL;
    this.browsers = [];
    this.contexts = [];
    this.nextCtx = 0;
  }

  async launch() {
    for (let i = 0; i < this.browserCount; i++) {
      const browser = await chromium.launch({
        headless: true,
        args: [
          '--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage',
          '--disable-gpu', '--disable-extensions', '--disable-web-security',
          '--mute-audio', '--window-size=375,812',
        ],
      });
      this.browsers.push(browser);
      console.log(chalk.gray(`  Browser ${i + 1} launched`));
    }
  }

  async createContext(session) {
    const browserIdx = this.nextCtx % this.browsers.length;
    const browser = this.browsers[browserIdx];
    this.nextCtx++;

    const context = await browser.newContext({
      viewport: { width: 375, height: 812 },
      userAgent: pick([
        'Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 Mobile',
        'Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/126.0 Mobile',
      ]),
      locale: 'zh-CN',
      storageState: session.storageState || undefined,
    });

    // Inject auth token if available
    if (session.token) {
      await context.addCookies([{
        name: 'token', value: session.token,
        domain: new URL(this.frontendURL).hostname, path: '/',
      }]);
    }

    const page = await context.newPage();

    // Set localStorage token for API calls
    if (session.token) {
      await page.addInitScript((token, userId, nickname) => {
        localStorage.setItem('token', token);
        localStorage.setItem('userId', userId);
        localStorage.setItem('nickname', nickname);
      }, session.token, session.userId, session.nickname);
    }

    return { context, page };
  }

  async close() {
    for (const browser of this.browsers) {
      await browser.close().catch(() => {});
    }
    this.browsers = [];
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Session Manager — register/login users via API
// ─────────────────────────────────────────────────────────────────────────────

class SessionManager {
  constructor(apiBase, mysqlOpts) {
    this.apiBase = apiBase;
    this.http = axios.create({ baseURL: apiBase, timeout: 15000 });
    this.mysqlOpts = mysqlOpts;
    this.sessions = [];
  }

  async init(count, registeredRatio = 0.01) {
    const registeredCount = Math.ceil(count * registeredRatio);
    const anonymousCount = count - registeredCount;
    let authed = 0;

    // Load cities from MySQL for distribution
    const cities = await this._loadCities();

    // Register authenticated users (small batch, with retry)
    console.log(chalk.gray(`  Registering ${registeredCount} authenticated users...`));
    const batchSize = 3;
    for (let i = 0; i < registeredCount; i += batchSize) {
      const batch = Math.min(batchSize, registeredCount - i);
      const promises = [];
      for (let j = 0; j < batch; j++) {
        const idx = i + j;
        const phone = `${SIM_PHONE_PREFIX}${String(idx + 1).padStart(9, '0')}`;
        const city = pick(cities);
        const district = pick(DISTRICTS);
        promises.push(this._registerOrLogin(phone, city, district, idx));
      }
      const results = await Promise.allSettled(promises);
      for (const r of results) {
        if (r.status === 'fulfilled' && r.value) {
          this.sessions.push(r.value);
          if (!r.value.anonymous) authed++;
        }
      }
      if ((i + batch) % 100 === 0 || (i + batch) >= registeredCount) {
        process.stdout.write(`\r    Registered: ${i + batch}/${registeredCount} (auth: ${authed})  `);
      }
      await sleep(100);
    }
    console.log('');

    // Anonymous sessions (no API calls needed)
    for (let i = 0; i < anonymousCount; i++) {
      const city = pick(cities);
      const district = pick(DISTRICTS);
      this.sessions.push({
        userId: '', token: null, nickname: '',
        phone: '', city, district, anonymous: true,
        storageState: null,
      });
    }
    console.log(chalk.green(`  Sessions ready: ${authed} authenticated, ${anonymousCount} anonymous`));
  }

  async _registerOrLogin(phone, city, district, idx) {
    const deviceId = `d_bsim_${(idx + 1).toString(16).padStart(8, '0').toUpperCase()}`;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const regRes = await this.http.post('/api/v1/auth/register', {
          phone, password: SIM_PASSWORD, nickname: `用户${idx + 1}`, city, district,
        }, { headers: { 'X-Device-Id': deviceId } });
        if (regRes.data?.data?.token) {
          return { userId: regRes.data.data.user_id, token: regRes.data.data.token,
            nickname: regRes.data.data.nickname || `用户${idx + 1}`,
            phone, city, district, anonymous: false, storageState: null };
        }
        // Try login if register fails
        const loginRes = await this.http.post('/api/v1/auth/login', { phone, password: SIM_PASSWORD },
          { headers: { 'X-Device-Id': deviceId } });
        if (loginRes.data?.data?.token) {
          return { userId: loginRes.data.data.user_id, token: loginRes.data.data.token,
            nickname: loginRes.data.data.nickname || `用户${idx + 1}`,
            phone, city, district, anonymous: false, storageState: null };
        }
      } catch (e) {
        if (attempt < 2) await sleep(500 * (attempt + 1));
      }
    }
    return { userId: '', token: null, nickname: '', phone, city, district, anonymous: true, storageState: null };
  }

  async _loadCities() {
    try {
      const pool = mysql.createPool({ ...this.mysqlOpts, connectionLimit: 3 });
      const conn = await pool.getConnection();
      await conn.changeUser({ database: 'db_course_dining' });
      const [rows] = await conn.query('SELECT DISTINCT city FROM t_restaurant LIMIT 20');
      conn.release();
      await pool.end();
      if (rows.length > 0) return rows.map(r => r.city);
    } catch (e) { /* fall through */ }
    return ['上海', '北京', '深圳', '广州', '成都', '杭州', '武汉', '南京', '重庆', '西安'];
  }

  pickSession() { return pick(this.sessions); }
}

// ─────────────────────────────────────────────────────────────────────────────
// Journey Runner — executes user journey in a real browser
// ─────────────────────────────────────────────────────────────────────────────

class JourneyRunner {
  constructor(pool, frontendURL, apiBase) {
    this.pool = pool;
    this.frontendURL = frontendURL;
    this.apiBase = apiBase;
    this.http = axios.create({ baseURL: apiBase, timeout: 15000 });
    this.stats = { journeys: 0, pageViews: 0, searches: 0, orders: 0, payments: 0, errors: 0 };
  }

  async runJourney(session) {
    let context, page;
    try {
      ({ context, page } = await this.pool.createContext(session));

      // Set default timeout
      page.setDefaultTimeout(10000);
      page.setDefaultNavigationTimeout(15000);

      const template = weightedPick(JOURNEY_TEMPLATES, t => t.weight);
      const keyword = pick(SEARCH_KEYWORDS);
      const city = session.city || '上海';

      switch (template.name) {
        case 'search_order':
          await this._searchOrder(page, session, keyword, city);
          break;
        case 'recommend_order':
          await this._recommendOrder(page, session, keyword, city);
          break;
        case 'reorder':
          await this._reorder(page, session, city);
          break;
        case 'browse':
          await this._browse(page, session, keyword, city);
          break;
      }

      this.stats.journeys++;
    } catch (err) {
      this.stats.errors++;
      // Silently ignore — browser errors are expected (timeouts, missing elements)
    } finally {
      if (page) await page.close().catch(() => {});
      if (context) await context.close().catch(() => {});
    }
  }

  // ─── Journey: Search & Order ────────────────────────────────────────────

  async _searchOrder(page, session, keyword, city) {
    // Home
    await page.goto(this.frontendURL, { waitUntil: 'domcontentloaded' });
    this.stats.pageViews++;
    await sleep(randInt(1500, 4000));

    // Search
    try {
      const searchInput = page.locator('.hero-search-input input').first();
      await searchInput.fill(keyword);
      await sleep(300);
      await page.keyboard.press('Enter');
      await page.waitForLoadState('domcontentloaded');
      this.stats.searches++;
      await sleep(randInt(1000, 3000));
    } catch { /* search input might not be found */ }

    // Click a restaurant card
    try {
      const card = page.locator('.restaurant-card').first();
      await card.click();
      await page.waitForLoadState('domcontentloaded');
      this.stats.pageViews++;
      await sleep(randInt(2000, 5000));
    } catch { /* no results */ }

    // Switch to menu tab and add item
    await this._addToCart(page);

    // Go to cart and checkout
    await this._checkout(page, session);
  }

  // ─── Journey: Recommend & Order ────────────────────────────────────────

  async _recommendOrder(page, session, keyword, city) {
    await page.goto(this.frontendURL, { waitUntil: 'domcontentloaded' });
    this.stats.pageViews++;
    await sleep(randInt(1500, 4000));

    // Click a recommended restaurant card
    try {
      const card = page.locator('.restaurant-card').first();
      await card.click();
      await page.waitForLoadState('domcontentloaded');
      this.stats.pageViews++;
      await sleep(randInt(2000, 5000));
    } catch { /* no cards */ }

    await this._addToCart(page);
    await this._checkout(page, session);
  }

  // ─── Journey: Reorder ──────────────────────────────────────────────────

  async _reorder(page, session, city) {
    if (!session.token) {
      // Anonymous can't reorder, browse instead
      await this._browse(page, session, pick(SEARCH_KEYWORDS), city);
      return;
    }

    await page.goto(this.frontendURL, { waitUntil: 'domcontentloaded' });
    this.stats.pageViews++;
    await sleep(randInt(1000, 3000));

    // Navigate to order history
    try {
      // Click profile/orders in nav or via URL
      await page.goto(`${this.frontendURL}/profile/orders`, { waitUntil: 'domcontentloaded' });
      this.stats.pageViews++;
      await sleep(randInt(1500, 3000));

      // Click first reorder button if exists
      const reorderBtn = page.locator('button:has-text("再来一单"), button:has-text("复购")').first();
      if (await reorderBtn.isVisible({ timeout: 3000 }).catch(() => false)) {
        await reorderBtn.click();
        await page.waitForLoadState('domcontentloaded');
        await sleep(randInt(1000, 2000));
        await this._checkout(page, session);
        return;
      }
    } catch { /* no orders or button */ }

    // Fallback: normal browse + order
    await this._browse(page, session, pick(SEARCH_KEYWORDS), city);
  }

  // ─── Journey: Browse ────────────────────────────────────────────────────

  async _browse(page, session, keyword, city) {
    await page.goto(this.frontendURL, { waitUntil: 'domcontentloaded' });
    this.stats.pageViews++;
    await sleep(randInt(1500, 4000));

    // Scroll homepage
    await page.evaluate(() => window.scrollBy(0, 500 + Math.random() * 1000));
    await sleep(randInt(500, 2000));

    // Maybe click cuisine nav
    if (Math.random() < 0.5) {
      try {
        const cuisineItem = page.locator('.cuisine-item').nth(randInt(0, 5));
        await cuisineItem.click();
        await page.waitForLoadState('domcontentloaded');
        this.stats.searches++;
        await sleep(randInt(1500, 4000));
      } catch { /* no cuisine nav */ }
    }

    // Maybe click hot keyword
    if (Math.random() < 0.4) {
      try {
        const kw = page.locator('.hot-keyword').first();
        await kw.click();
        await page.waitForLoadState('domcontentloaded');
        this.stats.searches++;
        await sleep(randInt(1500, 4000));
      } catch { /* no hot keywords */ }
    }

    // Maybe click a restaurant for details
    if (Math.random() < 0.5) {
      try {
        const card = page.locator('.restaurant-card').first();
        await card.click();
        await page.waitForLoadState('domcontentloaded');
        this.stats.pageViews++;
        await sleep(randInt(2000, 6000));

        // Scroll on detail page
        await page.evaluate(() => window.scrollBy(0, 300 + Math.random() * 800));
        await sleep(randInt(500, 1500));

        // Maybe add to cart (30% chance)
        if (Math.random() < 0.3) {
          await this._addToCart(page);
        }
      } catch { /* no card */ }
    }
  }

  // ─── Common actions ─────────────────────────────────────────────────────

  async _addToCart(page) {
    try {
      // Switch to menu tab if available
      const menuTab = page.getByRole('tab', { name: '点餐' });
      if (await menuTab.isVisible({ timeout: 2000 }).catch(() => false)) {
        await menuTab.click();
        await sleep(500);
      }

      // Wait for menu items to load
      await page.waitForSelector('.menu-item-card', { timeout: 5000 }).catch(() => {});

      // Add 1-3 items to cart
      const items = page.locator('.menu-item-card');
      const count = Math.min(randInt(1, 3), await items.count());
      for (let i = 0; i < count; i++) {
        try {
          const item = items.nth(i);
          // Click the add button (plus icon)
          const addBtn = item.locator('button').last();
          await addBtn.click({ timeout: 3000 });
          await sleep(randInt(200, 600));
        } catch { /* item not interactable */ }
      }
    } catch { /* menu not available */ }
  }

  async _checkout(page, session) {
    try {
      // Click cart bar checkout button
      const checkoutBtn = page.locator('.cart-bar button:has-text("去结算")').first();
      if (!await checkoutBtn.isVisible({ timeout: 2000 }).catch(() => false)) {
        // Try opening cart drawer first
        const cartBtn = page.locator('.cart-bar .cart-badge button').first();
        await cartBtn.click({ timeout: 2000 }).catch(() => {});
        await sleep(500);
      }

      // Try clicking checkout again
      await checkoutBtn.click({ timeout: 3000 }).catch(async () => {
        // Try cart drawer checkout
        const drawerBtn = page.locator('.cart-drawer-footer button:has-text("去结算")').first();
        await drawerBtn.click({ timeout: 3000 }).catch(() => {});
      });

      await page.waitForLoadState('domcontentloaded');
      this.stats.pageViews++;
      await sleep(randInt(1000, 3000));

      // Submit order on confirmation page
      const submitBtn = page.getByRole('button', { name: '提交订单' });
      if (await submitBtn.isVisible({ timeout: 3000 }).catch(() => false)) {
        await submitBtn.click();
        await sleep(randInt(500, 1500));
        this.stats.orders++;

        // Maybe pay — after submit, page navigates to /order/:id with "立即支付" button
        if (Math.random() < 0.85) {
          await page.waitForLoadState('domcontentloaded').catch(() => {});
          await sleep(randInt(1000, 2000));
          const payBtn = page.locator('button:has-text("立即支付")').first()
            .or(page.getByRole('button', { name: '去支付' })).first();
          if (await payBtn.isVisible({ timeout: 3000 }).catch(() => false)) {
            await payBtn.click().catch(() => {});
            this.stats.payments++;
          }
        }
      }
    } catch { /* checkout flow failed */ }
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main Simulator
// ─────────────────────────────────────────────────────────────────────────────

class BrowserSimulator {
  constructor(opts) {
    this.frontendURL = opts.frontendURL || 'http://dining-frontend-svc';
    this.apiBase = opts.apiBase || this.frontendURL;
    this.browserCount = opts.browsers || 2;
    this.contextsPerBrowser = opts.contextsPerBrowser || 25;
    this.qps = opts.qps || 100;
    this.simUsers = opts.simUsers || 500;
    this.registeredRatio = opts.registeredRatio ?? 0.01;
    this.mysqlHost = opts.mysqlHost || 'n1';
    this.mysqlPort = opts.mysqlPort || 3306;
    this.mysqlUser = opts.mysqlUser || 'root';
    this.mysqlPassword = opts.mysqlPassword || process.env.MYSQL_PASSWORD || '';

    this.pool = null;
    this.sessions = null;
    this.runner = null;
    this.running = false;
    this.activeJourneys = 0;
  }

  async start() {
    console.log(chalk.bold(`\n  ═════════════════════════════════════════════════`));
    console.log(chalk.bold(`  Browser User Simulator (Playwright)`));
    console.log(chalk.bold(`  ═════════════════════════════════════════════════\n`));
    console.log(`  Frontend:       ${chalk.cyan(this.frontendURL)}`);
    console.log(`  Browsers:       ${chalk.cyan(this.browserCount)} (${this.contextsPerBrowser} contexts each)`);
    console.log(`  Max QPS:        ${chalk.cyan(this.qps)}`);
    console.log(`  Sim users:      ${chalk.cyan(this.simUsers)}`);
    console.log(`  Registered:     ${chalk.cyan(`${(this.registeredRatio * 100).toFixed(0)}%`)}\n`);

    // 1. Init sessions
    this.sessions = new SessionManager(this.apiBase, {
      host: this.mysqlHost, port: this.mysqlPort,
      user: this.mysqlUser, password: this.mysqlPassword,
    });
    await this.sessions.init(this.simUsers, this.registeredRatio);

    // 2. Launch browser pool
    console.log(chalk.gray('  Launching browsers...'));
    this.pool = new BrowserPool({
      browserCount: this.browserCount,
      contextsPerBrowser: this.contextsPerBrowser,
      frontendURL: this.frontendURL,
      apiBase: this.apiBase,
    });
    await this.pool.launch();
    console.log(chalk.green(`  Browser pool ready: ${this.browserCount} browsers`));

    // 3. Init runner
    this.runner = new JourneyRunner(this.pool, this.frontendURL, this.apiBase);

    // 4. Start simulation
    this.running = true;
    this._setupShutdown();
    this._printStatsLoop();
    console.log(chalk.green('\n  Simulation started. Press Ctrl+C to stop.\n'));

    await this._runLoop();
  }

  async _runLoop() {
    const maxConcurrent = this.browserCount * this.contextsPerBrowser;
    const workers = [];

    while (this.running) {
      const hour = new Date().getHours();
      const weight = HOURLY_WEIGHTS[hour];
      const targetActive = Math.max(1, Math.round(maxConcurrent * weight));

      // Launch journeys up to target
      while (this.activeJourneys < targetActive && this.running) {
        const session = this.sessions.pickSession();
        this.activeJourneys++;

        const p = (async () => {
          try {
            // Rate limit
            const delay = 1000 / this.qps * maxConcurrent;
            await sleep(randInt(Math.max(100, delay * 0.5), Math.max(200, delay * 1.5)));

            await this.runner.runJourney(session);
          } catch (err) {
            this.runner.stats.errors++;
          } finally {
            this.activeJourneys--;
          }
        })();

        workers.push(p);
        // Clean up completed workers periodically
        if (workers.length > 1000) {
          await Promise.race(workers);
          // Remove settled promises
          for (let i = workers.length - 1; i >= 0; i--) {
            const w = workers[i];
            // Can't easily check Promise status, just keep array bounded
          }
          workers.length = Math.min(workers.length, 500);
        }
      }

      // Wait a bit before checking again
      await sleep(2000);
    }

    console.log(chalk.yellow('\n  Shutting down...'));
    await this.pool.close();

    const s = this.runner.stats;
    console.log(chalk.bold('\n  ═════════════════════════════════════════════════'));
    console.log(chalk.bold('  Browser Simulation Summary'));
    console.log(chalk.bold('  ═════════════════════════════════════════════════'));
    console.log(`  Journeys:      ${chalk.green(s.journeys)}`);
    console.log(`  Page views:    ${chalk.blue(s.pageViews)}`);
    console.log(`  Searches:      ${chalk.cyan(s.searches)}`);
    console.log(`  Orders:        ${chalk.magenta(s.orders)}`);
    console.log(`  Payments:      ${chalk.green(s.payments)}`);
    console.log(`  Errors:        ${chalk.red(s.errors)}`);
    console.log(chalk.bold('  ═════════════════════════════════════════════════\n'));
  }

  _printStatsLoop() {
    const interval = setInterval(() => {
      if (!this.running) { clearInterval(interval); return; }
      const s = this.runner?.stats || {};
      const hour = new Date().getHours();
      const weight = HOURLY_WEIGHTS[hour];
      const maxConcurrent = this.browserCount * this.contextsPerBrowser;
      const target = Math.max(1, Math.round(maxConcurrent * weight));
      process.stdout.write(
        `\r  ${chalk.cyan(new Date().toLocaleTimeString())} ` +
        `active: ${chalk.yellow(this.activeJourneys)}/${target} ` +
        `journeys: ${chalk.green(s.journeys || 0)} ` +
        `PV: ${chalk.blue(s.pageViews || 0)} ` +
        `search: ${chalk.cyan(s.searches || 0)} ` +
        `orders: ${chalk.magenta(s.orders || 0)} ` +
        `paid: ${chalk.green(s.payments || 0)} ` +
        `errors: ${chalk.red(s.errors || 0)} `
      );
    }, 5000);
  }

  _setupShutdown() {
    let shuttingDown = false;
    const shutdown = () => {
      if (shuttingDown) return;
      shuttingDown = true;
      this.running = false;
    };
    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// CLI
// ─────────────────────────────────────────────────────────────────────────────

function main() {
  const program = new Command();
  program
    .name('browser-simulator')
    .description('Real browser user simulator using Playwright')
    .option('--frontend <url>', 'Frontend URL', 'http://dining-frontend-svc')
    .option('--api <url>', 'API base URL (defaults to frontend URL)', '')
    .option('--browsers <n>', 'Number of Chromium browser instances', '2')
    .option('--contexts-per-browser <n>', 'Contexts per browser', '25')
    .option('--qps <n>', 'Max actions per second', '100')
    .option('--sim-users <n>', 'Number of user sessions', '500')
    .option('--registered-ratio <r>', 'Ratio of registered (vs anonymous) users', '0.01')
    .option('--mysql-host <host>', 'MySQL host', 'n1')
    .option('--mysql-port <port>', 'MySQL port', '3306')
    .option('--mysql-user <user>', 'MySQL user', 'root')
    .option('--mysql-password <pwd>', 'MySQL password', process.env.MYSQL_PASSWORD || '')
    .parse(process.argv);

  const opts = program.opts();

  const sim = new BrowserSimulator({
    frontendURL: opts.frontend,
    apiBase: opts.api || opts.frontend,
    browsers: parseInt(opts.browsers),
    contextsPerBrowser: parseInt(opts.contextsPerBrowser),
    qps: parseInt(opts.qps),
    simUsers: parseInt(opts.simUsers),
    registeredRatio: parseFloat(opts.registeredRatio),
    mysqlHost: opts.mysqlHost,
    mysqlPort: parseInt(opts.mysqlPort),
    mysqlUser: opts.mysqlUser,
    mysqlPassword: opts.mysqlPassword,
  });

  sim.start().catch(err => {
    console.error(chalk.red(`\n  Fatal: ${err.message}`));
    console.error(err.stack);
    process.exit(1);
  });
}

main();
