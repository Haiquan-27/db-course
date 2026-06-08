/**
 * @fileoverview Data Validator — runs 6 automated checks against MySQL to verify
 * that the generated data satisfies constraints defined in the design spec (§10.9).
 *
 * Each check connects to MySQL via the mysql CLI, runs a SQL query (or queries),
 * and asserts a business rule. All 6 checks must pass for the data to be valid.
 *
 * Checks:
 *   1. City-restaurant density   — top cities should be tier-1 (一线城市)
 *   2. Dish price-cuisine        — hotpot avg > fastfood avg * 1.5
 *   3. Taste-cuisine correlation — spicy users >40% orders in spicy restaurants
 *   4. Time-meal matching        — lunch orders > late-night orders
 *   5. Power-law                 — top 5% users contribute 30-50% events
 *   6. Name authenticity         — all names 2-4 Chinese characters
 *
 * Usage:
 *   node validate-data.js --host localhost --port 3306 --user root --password '' --database db_course
 *
 * Dependencies: Uses the `mysql` CLI tool (must be installed and on PATH).
 *
 * @example
 *   node validate-data.js
 */

import { execSync } from 'node:child_process';

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

const DEFAULT_DB_CONFIG = {
  host: 'localhost',
  port: 3306,
  user: 'root',
  password: '',
  database: 'db_course'
};

// ─────────────────────────────────────────────────────────────────────────────
// MySQL helper (shells out to mysql CLI)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Execute a SQL query via the mysql CLI and return parsed results.
 *
 * @param {string} sql - SQL query to execute.
 * @param {object} cfg - Database connection config.
 * @returns {Array<object>} Array of row objects.
 */
function query(sql, cfg) {
  const args = [
    `--host=${cfg.host}`,
    `--port=${cfg.port}`,
    `--user=${cfg.user}`,
    cfg.password ? `--password=${cfg.password}` : '--skip-password',
    `--database=${cfg.database}`,
    '--batch',
    '--raw',
    '--silent',
    '--column-names',
    '-e',
    sql
  ];

  try {
    const stdout = execSync(`mysql ${args.join(' ')}`, {
      encoding: 'utf-8',
      timeout: 30000,
      maxBuffer: 10 * 1024 * 1024
    });

    return parseMysqlOutput(stdout);
  } catch (err) {
    throw new Error(`MySQL query failed: ${err.stderr || err.message}\nSQL: ${sql.slice(0, 200)}`);
  }
}

/**
 * Parse mysql CLI batch output into an array of objects.
 * Handles the --batch --raw --silent --column-names output format:
 *   col1\tcol2
 *   val1\tval2
 *
 * @param {string} output - Raw stdout from mysql CLI.
 * @returns {Array<object>} Array of row objects with column-name keys.
 */
function parseMysqlOutput(output) {
  const lines = output.trim().split('\n').filter((l) => l.trim().length > 0);
  if (lines.length === 0) return [];

  const headers = lines[0].split('\t');
  const rows = [];

  for (let i = 1; i < lines.length; i++) {
    const values = lines[i].split('\t');
    const row = {};
    for (let j = 0; j < headers.length; j++) {
      row[headers[j]] = values[j] !== undefined ? values[j] : null;
    }
    rows.push(row);
  }

  return rows;
}

/**
 * Run a SQL query and return the first row, or null.
 *
 * @param {string} sql - SQL query.
 * @param {object} cfg - DB config.
 * @returns {object|null}
 */
function queryOne(sql, cfg) {
  const rows = query(sql, cfg);
  return rows.length > 0 ? rows[0] : null;
}

/**
 * Run a SQL query and return a single scalar value.
 *
 * @param {string} sql - SQL query.
 * @param {object} cfg - DB config.
 * @returns {string|null}
 */
function queryValue(sql, cfg) {
  const row = queryOne(sql, cfg);
  if (!row) return null;
  return Object.values(row)[0];
}

// ─────────────────────────────────────────────────────────────────────────────
// Check definitions
// ─────────────────────────────────────────────────────────────────────────────

/**
 * @typedef {object} CheckResult
 * @property {string} name - Check name.
 * @property {boolean} passed - Whether the check passed.
 * @property {string} details - Human-readable details.
 */

/**
 * @typedef {Function} CheckRunner
 * @param {object} cfg - Database config.
 * @returns {Promise<CheckResult>}
 */

/** @type {CheckRunner[]} */
const CHECKS = [
  // ── Check 1: City-Restaurant Density ────────────────────────────────────
  async function checkCityDensity(cfg) {
    const rows = query(
      `SELECT city, COUNT(*) AS cnt
       FROM t_restaurant
       GROUP BY city
       ORDER BY cnt DESC
       LIMIT 10`,
      cfg
    );

    const topCities = rows.map((r) => r.city);
    const tier1Cities = ['上海', '北京', '广州', '深圳'];
    const matched = tier1Cities.filter((c) => topCities.includes(c));

    const passed = matched.length >= 2;
    return {
      name: 'City-restaurant density',
      passed,
      details: passed
        ? `Top cities: ${topCities.join(', ')}. Tier-1 matched: ${matched.join(', ')}`
        : `Tier-1 cities not in top 10. Top cities: ${topCities.join(', ') || '(empty)'}`
    };
  },

  // ── Check 2: Dish Price-Cuisine Consistency ─────────────────────────────
  async function checkPriceCuisine(cfg) {
    const rows = query(
      `SELECT r.cuisine_type, AVG(m.price) AS avg_price
       FROM t_menu_item m
       JOIN t_restaurant r ON m.restaurant_id = r.restaurant_id
       GROUP BY r.cuisine_type`,
      cfg
    );

    if (rows.length === 0) {
      return { name: 'Dish price-cuisine consistency', passed: false, details: 'No data in t_menu_item or t_restaurant' };
    }

    const findAvg = (cuisine) => {
      const match = rows.find(
        (r) => r.cuisine_type === cuisine || (r.cuisine_type && r.cuisine_type.includes(cuisine))
      );
      return match ? parseFloat(match.avg_price) : null;
    };

    const hotpotAvg = findAvg('火锅');
    const fastfoodAvg = findAvg('快餐');

    if (hotpotAvg === null || fastfoodAvg === null) {
      return {
        name: 'Dish price-cuisine consistency',
        passed: false,
        details: `Cannot find cuisine data: hotpot=${hotpotAvg}, fastfood=${fastfoodAvg}. Available: ${rows.map((r) => r.cuisine_type).join(', ')}`
      };
    }

    const passed = hotpotAvg > fastfoodAvg * 1.5;
    return {
      name: 'Dish price-cuisine consistency',
      passed,
      details: passed
        ? `Hotpot avg: ${hotpotAvg.toFixed(2)} | Fastfood avg: ${fastfoodAvg.toFixed(2)} | Ratio: ${(hotpotAvg / fastfoodAvg).toFixed(2)}x (threshold: 1.5x)`
        : `Hotpot avg: ${hotpotAvg.toFixed(2)} | Fastfood avg: ${fastfoodAvg.toFixed(2)} | Ratio: ${(hotpotAvg / fastfoodAvg).toFixed(2)}x < 1.5x`
    };
  },

  // ── Check 3: Taste-Cuisine Correlation ──────────────────────────────────
  async function checkTasteCorrelation(cfg) {
    // First check if t_user has taste_tags column
    try {
      const colCheck = queryOne(
        `SELECT COLUMN_NAME FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = '${cfg.database}'
           AND TABLE_NAME = 't_user'
           AND COLUMN_NAME = 'taste_tags'`,
        cfg
      );

      if (!colCheck) {
        return {
          name: 'Taste-cuisine correlation',
          passed: false,
          details: 't_user table does not have a taste_tags column. Cannot validate.'
        };
      }

      const totalOrdersVal = queryValue(`SELECT COUNT(*) AS cnt FROM t_order`, cfg);
      const totalOrders = parseInt(totalOrdersVal || '0', 10);

      if (totalOrders === 0) {
        return { name: 'Taste-cuisine correlation', passed: false, details: 'No orders found in t_order' };
      }

      let spicyInSpicyRest, spicyTotal;

      try {
        spicyInSpicyRest = parseInt(queryValue(
          `SELECT COUNT(*) AS cnt
           FROM t_user u
           JOIN t_order o ON u.user_id = o.user_id
           JOIN t_restaurant r ON o.restaurant_id = r.restaurant_id
           WHERE JSON_CONTAINS(u.taste_tags, '"辣"')
             AND r.cuisine_type IN ('川菜','火锅','湘菜')`,
          cfg
        ) || '0', 10);

        spicyTotal = parseInt(queryValue(
          `SELECT COUNT(*) AS cnt
           FROM t_user u
           JOIN t_order o ON u.user_id = o.user_id
           WHERE JSON_CONTAINS(u.taste_tags, '"辣"')`,
          cfg
        ) || '0', 10);
      } catch {
        // Fallback to LIKE
        spicyInSpicyRest = parseInt(queryValue(
          `SELECT COUNT(*) AS cnt
           FROM t_user u
           JOIN t_order o ON u.user_id = o.user_id
           JOIN t_restaurant r ON o.restaurant_id = r.restaurant_id
           WHERE u.taste_tags LIKE '%辣%'
             AND r.cuisine_type IN ('川菜','火锅','湘菜')`,
          cfg
        ) || '0', 10);

        spicyTotal = parseInt(queryValue(
          `SELECT COUNT(*) AS cnt
           FROM t_user u
           JOIN t_order o ON u.user_id = o.user_id
           WHERE u.taste_tags LIKE '%辣%'`,
          cfg
        ) || '0', 10);
      }

      if (spicyTotal === 0) {
        return {
          name: 'Taste-cuisine correlation',
          passed: false,
          details: 'No spicy-taste users with orders found.'
        };
      }

      const ratio = spicyInSpicyRest / spicyTotal;
      const passed = ratio > 0.4;

      return {
        name: 'Taste-cuisine correlation',
        passed,
        details: passed
          ? `Spicy-user orders in spicy restaurants: ${spicyInSpicyRest}/${spicyTotal} = ${(ratio * 100).toFixed(1)}% (>40%)`
          : `Spicy-user orders in spicy restaurants: ${spicyInSpicyRest}/${spicyTotal} = ${(ratio * 100).toFixed(1)}% (<=40%)`
      };
    } catch (err) {
      return { name: 'Taste-cuisine correlation', passed: false, details: `Error: ${err.message}` };
    }
  },

  // ── Check 4: Time-Meal Matching ─────────────────────────────────────────
  async function checkTimeMeal(cfg) {
    try {
      const rows = query(
        `SELECT HOUR(event_time) AS h, event_type, COUNT(*) AS cnt
         FROM t_track_event
         WHERE event_type = 'order'
         GROUP BY HOUR(event_time)
         ORDER BY h`,
        cfg
      );

      if (rows.length === 0) {
        return { name: 'Time-meal matching', passed: false, details: 'No order events in t_track_event' };
      }

      const sumOrders = (rows, startH, endH) => {
        return rows
          .filter((r) => {
            const h = parseInt(r.h, 10);
            return h >= startH && h < endH;
          })
          .reduce((s, r) => s + parseInt(r.cnt, 10), 0);
      };

      const lunchOrders = sumOrders(rows, 11, 14);
      const lateNightOrders = sumOrders(rows, 21, 24);

      const passed = lunchOrders > lateNightOrders;

      return {
        name: 'Time-meal matching',
        passed,
        details: passed
          ? `Lunch orders (11-14): ${lunchOrders} | Late-night orders (21-24): ${lateNightOrders} | Lunch > Late-night`
          : `Lunch orders (11-14): ${lunchOrders} | Late-night orders (21-24): ${lateNightOrders} | Lunch <= Late-night`
      };
    } catch (err) {
      return { name: 'Time-meal matching', passed: false, details: `Error: ${err.message}` };
    }
  },

  // ── Check 5: Power-Law Distribution ─────────────────────────────────────
  async function checkPowerLaw(cfg) {
    try {
      const rows = query(
        `SELECT user_id, COUNT(*) AS cnt
         FROM t_track_event
         GROUP BY user_id
         ORDER BY cnt DESC`,
        cfg
      );

      if (rows.length === 0) {
        return { name: 'Power-law distribution', passed: false, details: 'No events in t_track_event' };
      }

      const totalEvents = rows.reduce((s, r) => s + parseInt(r.cnt, 10), 0);

      if (totalEvents === 0) {
        return { name: 'Power-law distribution', passed: false, details: 'Total events is 0' };
      }

      const top5PctIndex = Math.max(1, Math.ceil(rows.length * 0.05));
      const top5Events = rows
        .slice(0, top5PctIndex)
        .reduce((s, r) => s + parseInt(r.cnt, 10), 0);

      const top5Share = top5Events / totalEvents;
      const passed = top5Share > 0.30 && top5Share < 0.50;

      return {
        name: 'Power-law distribution',
        passed,
        details: passed
          ? `Top 5% users (${top5PctIndex}/${rows.length}) contribute ${(top5Share * 100).toFixed(1)}% of events (target: 30-50%)`
          : `Top 5% users (${top5PctIndex}/${rows.length}) contribute ${(top5Share * 100).toFixed(1)}% of events (target: 30-50%)`
      };
    } catch (err) {
      return { name: 'Power-law distribution', passed: false, details: `Error: ${err.message}` };
    }
  },

  // ── Check 6: Name Authenticity ──────────────────────────────────────────
  async function checkNameAuthenticity(cfg) {
    try {
      const total = parseInt(queryValue(`SELECT COUNT(*) AS cnt FROM t_user`, cfg) || '0', 10);

      if (total === 0) {
        return { name: 'Name authenticity', passed: false, details: 'No users in t_user' };
      }

      const sampleSize = Math.min(total, 1000);
      const rows = query(
        `SELECT nickname FROM t_user LIMIT ${sampleSize}`,
        cfg
      );

      // Chinese character regex: CJK Unified Ideographs range
      const chineseNameRegex = /^[一-鿿]{2,4}$/;

      const invalidNames = rows.filter((r) => {
        const name = r.nickname || '';
        return !chineseNameRegex.test(name);
      });

      const passed = invalidNames.length === 0;
      const validCount = rows.length - invalidNames.length;

      let details = passed
        ? `All ${validCount}/${rows.length} sampled names are valid 2-4 Chinese characters`
        : `${invalidNames.length}/${rows.length} names are invalid: ${invalidNames.slice(0, 5).map((r) => `"${r.nickname}"`).join(', ')}...`;

      if (total > sampleSize) {
        details += ` (sampled ${sampleSize} of ${total} users)`;
      }

      return { name: 'Name authenticity', passed, details };
    } catch (err) {
      return { name: 'Name authenticity', passed: false, details: `Error: ${err.message}` };
    }
  }
];

// ─────────────────────────────────────────────────────────────────────────────
// Runner
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Run all 6 validation checks.
 *
 * @param {object} cfg - Database config.
 * @returns {Promise<{passed: number, failed: number, results: CheckResult[]}>}
 */
async function runAllChecks(cfg) {
  const results = [];

  for (const checkFn of CHECKS) {
    const result = await checkFn(cfg);
    results.push(result);

    const statusIcon = result.passed ? '\x1b[32mPASS\x1b[0m' : '\x1b[31mFAIL\x1b[0m';
    process.stdout.write(`  ${result.name.padEnd(38)} ... ${statusIcon}\n`);
    console.log(`    \x1b[90m${result.details}\x1b[0m`);
  }

  const passed = results.filter((r) => r.passed).length;
  const failed = results.filter((r) => !r.passed).length;

  return { passed, failed, results };
}

// ─────────────────────────────────────────────────────────────────────────────
// CLI entry point
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Command-line entry point.
 */
function main() {
  const args = process.argv.slice(2);
  const getArg = (flag, defaultVal) => {
    const idx = args.indexOf(flag);
    return idx >= 0 && idx < args.length - 1 ? args[idx + 1] : defaultVal;
  };
  const hasFlag = (flag) => args.includes(flag);

  if (hasFlag('--help') || hasFlag('-h')) {
    console.log(`
Usage: node validate-data.js [options]

Options:
  --host <host>        MySQL host (default: ${DEFAULT_DB_CONFIG.host})
  --port <port>        MySQL port (default: ${DEFAULT_DB_CONFIG.port})
  --user <user>        MySQL user (default: ${DEFAULT_DB_CONFIG.user})
  --password <pass>    MySQL password (default: empty)
  --database <db>      MySQL database (default: ${DEFAULT_DB_CONFIG.database})
  --help, -h           Show this help

Requires the \`mysql\` CLI client on PATH.
`);
    process.exit(0);
  }

  const cfg = {
    host: getArg('--host', DEFAULT_DB_CONFIG.host),
    port: parseInt(getArg('--port', String(DEFAULT_DB_CONFIG.port)), 10),
    user: getArg('--user', DEFAULT_DB_CONFIG.user),
    password: getArg('--password', DEFAULT_DB_CONFIG.password),
    database: getArg('--database', DEFAULT_DB_CONFIG.database)
  };

  console.log(`\n  \x1b[1mdb-course Data Validator\x1b[0m`);
  console.log(`  ${'─'.repeat(50)}`);
  console.log(`  Host:     ${cfg.host}:${cfg.port}`);
  console.log(`  Database: ${cfg.database}\n`);

  // Quick connectivity test
  try {
    execSync(`mysql --host=${cfg.host} --port=${cfg.port} --user=${cfg.user} ${cfg.password ? `--password=${cfg.password}` : '--skip-password'} --database=${cfg.database} --execute="SELECT 1"`, {
      encoding: 'utf-8',
      timeout: 10000
    });
  } catch (err) {
    console.error(`  \x1b[31mCannot connect to MySQL: ${err.message}\x1b[0m`);
    console.error(`  \x1b[90mMake sure the mysql CLI is installed and the server is running.\x1b[0m\n`);
    process.exit(1);
  }

  console.log(`  Connection OK.\n`);

  runAllChecks(cfg).then((result) => {
    console.log(`\n  \x1b[1mSummary\x1b[0m`);
    console.log(`  ${'─'.repeat(50)}`);
    console.log(`  Passed: \x1b[32m${result.passed}\x1b[0m / ${result.results.length}`);
    console.log(`  Failed: \x1b[${result.failed > 0 ? '31' : '32'}m${result.failed}\x1b[0m / ${result.results.length}`);

    if (result.passed === result.results.length) {
      console.log(`\n  \x1b[32mAll checks passed. Data is valid.\x1b[0m\n`);
    } else {
      console.log(`\n  \x1b[31mSome checks failed. Review details above.\x1b[0m\n`);
    }

    process.exit(result.failed > 0 ? 1 : 0);
  });
}

main();
