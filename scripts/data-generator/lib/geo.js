/**
 * @fileoverview Seed-data loaders (geo, names, cuisine affinity, meal weights, dishes).
 *
 * All file reads happen through this module so the offline generator has exactly
 * one place where the on-disk seed layout is known. Two rules matter for
 * reproducibility:
 *   - every `readdirSync` is **sorted** (directory order is filesystem-dependent);
 *   - nothing here reads the clock.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'csv-parse/sync';
import yaml from 'yaml';
import { provinceOf } from './provinces.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

/** Root of the seed data directory (`scripts/data-generator/seed`). */
export const SEED_DIR = path.resolve(__dirname, '..', 'seed');

/**
 * Read a CSV file into row objects. Returns [] when the file is absent.
 *
 * @param {string} filePath - Absolute path.
 * @returns {object[]} Rows.
 */
export function loadCsv(filePath) {
  if (!fs.existsSync(filePath)) return [];
  return parse(fs.readFileSync(filePath, 'utf-8'), { columns: true, skip_empty_lines: true, relax_column_count: true });
}

/**
 * Read a YAML file. Returns null when the file is absent.
 *
 * @param {string} filePath - Absolute path.
 * @returns {*} Parsed document.
 */
export function loadYaml(filePath) {
  if (!fs.existsSync(filePath)) return null;
  return yaml.parse(fs.readFileSync(filePath, 'utf-8'));
}

/**
 * Derive a commercial city tier from population rank.
 *
 * `seed/geo/cities.csv` has no usable tier column (the column *named* `tier`
 * actually holds GDP per capita — see `loadGeo`), but `price_sensitivity.csv` is
 * keyed by tier. Ranking by population is the standard, transparent derivation.
 *
 * @param {number} rank - 1-based population rank.
 * @returns {'一线'|'新一线'|'二线'|'三线'} Tier label.
 */
export function cityTierFromRank(rank) {
  if (rank <= 4) return '一线';
  if (rank <= 19) return '新一线';
  if (rank <= 49) return '二线';
  return '三线';
}

/**
 * Load city + district geography.
 *
 * ⚠️ `cities.csv`'s header is offset by one relative to its values: the column
 * named `gdp_per_capita` holds the **rank** (1, 2, …) and the column named `tier`
 * holds **GDP per capita** (185000, 175000, …). Read them accordingly; a comment
 * here beats everyone re-deriving it.
 *
 * The `province` column is ignored: in all 340 rows it repeats the city name
 * (`郑州,郑州市`) rather than naming a province-level division. `provinceOf()` from
 * `lib/provinces.js` supplies the real division for the largest cities.
 *
 * @returns {object} `{ cities, cityByCity, districtsByCity, cityWeights, totalWeight }`.
 */
export function loadGeo() {
  const rows = loadCsv(path.join(SEED_DIR, 'geo', 'cities.csv'));
  const cities = rows.map((r) => {
    const population = parseInt(r.population, 10) || 1_000_000;
    return {
      city: r.city,
      province: provinceOf(r.city),
      population,
      rank: parseInt(r.gdp_per_capita, 10) || 0,
      gdpPerCapita: parseFloat(r.tier) || 0,
      latitude: parseFloat(r.latitude),
      longitude: parseFloat(r.longitude),
    };
  }).map((c) => ({ ...c, tier: cityTierFromRank(c.rank) }));

  const cityByCity = new Map(cities.map((c) => [c.city, c]));
  const cityWeights = cities.map((c) => ({ city: c.city, weight: c.population }));
  const totalWeight = cityWeights.reduce((s, c) => s + c.weight, 0);

  const districtsByCity = new Map();
  for (const d of loadCsv(path.join(SEED_DIR, 'geo', 'districts.csv'))) {
    if (!districtsByCity.has(d.city)) districtsByCity.set(d.city, []);
    districtsByCity.get(d.city).push(d.district);
  }

  return { cities, cityByCity, districtsByCity, cityWeights, totalWeight };
}

/**
 * Load Chinese surnames with population weights.
 *
 * @returns {Array<{name: string, weight: number}>} Surnames (file order preserved).
 */
export function loadSurnames() {
  const content = fs.readFileSync(path.join(SEED_DIR, 'users', 'surnames.txt'), 'utf-8');
  return content.split('\n')
    .filter((l) => l.trim() && !l.startsWith('#'))
    .map((l) => {
      const parts = l.trim().split(/[,\s]+/);
      return { name: parts[0], weight: parseFloat(parts[1]) || 1 };
    });
}

/**
 * Load given names split by gender.
 *
 * @returns {{male: string[], female: string[]}} Given-name pools.
 */
export function loadGivenNames() {
  const read = (f) => fs.readFileSync(path.join(SEED_DIR, 'users', f), 'utf-8')
    .split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'));
  return { male: read('given_names_male.txt'), female: read('given_names_female.txt') };
}

/**
 * Load mobile-number prefixes.
 *
 * @returns {Array<{city: string, prefix: string}>} Prefixes.
 */
export function loadPhonePrefixes() {
  return loadCsv(path.join(SEED_DIR, 'users', 'phone_prefix.csv'));
}

/**
 * Load per-city meal-period weights.
 *
 * The CSV column is `afternoon_tea`; the journey generator's meal keys (and its
 * built-in time distribution) use `afternoon`, so the key is normalised here.
 * (The online coordinator reads `row.afternoon`, which does not exist and silently
 * falls back to 0.10 — the offline generator uses the real value.)
 *
 * @returns {Map<string, {breakfast: number, lunch: number, afternoon: number, dinner: number, latenight: number}>}
 */
export function loadMealWeights() {
  const out = new Map();
  for (const row of loadCsv(path.join(SEED_DIR, 'behavior', 'meal_time_weights.csv'))) {
    if (!row.city) continue;
    out.set(row.city, {
      breakfast: parseFloat(row.breakfast) || 0.08,
      lunch: parseFloat(row.lunch) || 0.28,
      afternoon: parseFloat(row.afternoon_tea ?? row.afternoon) || 0.10,
      dinner: parseFloat(row.dinner) || 0.38,
      latenight: parseFloat(row.latenight) || 0.16,
    });
  }
  return out;
}

/**
 * Load spend-level distributions by city tier.
 *
 * @returns {Map<string, number[]>} tier → weights for price_level 1..5.
 */
export function loadPriceSensitivity() {
  const out = new Map();
  for (const row of loadCsv(path.join(SEED_DIR, 'behavior', 'price_sensitivity.csv'))) {
    if (!row.city_tier) continue;
    out.set(row.city_tier, [
      parseFloat(row.price_level_1) || 0.2,
      parseFloat(row.price_level_2) || 0.2,
      parseFloat(row.price_level_3) || 0.2,
      parseFloat(row.price_level_4) || 0.2,
      parseFloat(row.price_level_5) || 0.2,
    ]);
  }
  return out;
}

/**
 * Load per-city cuisine affinity weights.
 *
 * @returns {Map<string, Array<{cuisine: string, weight: number}>>} city → affinity list.
 */
export function loadCityCuisineAffinity() {
  const out = new Map();
  for (const row of loadCsv(path.join(SEED_DIR, 'geo', 'city_cuisine_affinity.csv'))) {
    if (!row.city) continue;
    const list = [];
    for (const [k, v] of Object.entries(row)) {
      if (k === 'city') continue;
      const w = parseFloat(v);
      if (Number.isFinite(w) && w > 0) list.push({ cuisine: k, weight: w });
    }
    out.set(row.city, list);
  }
  return out;
}

/**
 * Load restaurant seed templates.
 *
 * @returns {{chains: object[], independent: object[], cityDistribution: object[]}} Templates.
 */
export function loadRestaurantSeeds() {
  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  const independent = loadYaml(path.join(SEED_DIR, 'restaurants', 'independent.yml'));
  return {
    chains: (chains && Array.isArray(chains.chains)) ? chains.chains : [],
    independent: (independent && Array.isArray(independent.independent_templates)) ? independent.independent_templates : [],
    cityDistribution: loadCsv(path.join(SEED_DIR, 'restaurants', 'city_distribution.csv')),
  };
}

/**
 * Load dish pools keyed by cuisine.
 *
 * File order is sorted before parsing so the resulting pools are byte-stable
 * across machines.
 *
 * @returns {Map<string, object[]>} cuisine → dishes.
 */
export function loadDishesByCuisine() {
  const out = new Map();
  const dir = path.join(SEED_DIR, 'dishes');
  if (!fs.existsSync(dir)) return out;
  for (const f of fs.readdirSync(dir).filter((x) => x.endsWith('.yml')).sort()) {
    const data = loadYaml(path.join(dir, f));
    if (data && Array.isArray(data.dishes)) {
      out.set(data.cuisine || path.basename(f, '.yml'), data.dishes);
    }
  }
  return out;
}

/**
 * Load everything the offline generator needs from `seed/`, once per process.
 *
 * @returns {object} Bundle of all seed data.
 */
export function loadAllSeedData() {
  return {
    geo: loadGeo(),
    surnames: loadSurnames(),
    givenNames: loadGivenNames(),
    phonePrefixes: loadPhonePrefixes(),
    mealWeights: loadMealWeights(),
    priceSensitivity: loadPriceSensitivity(),
    cityCuisineAffinity: loadCityCuisineAffinity(),
    restaurantSeeds: loadRestaurantSeeds(),
    dishesByCuisine: loadDishesByCuisine(),
  };
}

/**
 * Cities that have at least one restaurant, weighted by population.
 *
 * Shared by the generator (drawing users) and the calibration test (measuring the
 * journey yield): a user in a city with no restaurants produces no journeys at all,
 * which silently cuts event volume by ~40%.
 *
 * @param {object[]} restaurants - Restaurant pool.
 * @param {object} geo - Result of `loadGeo()`.
 * @returns {{cityWeights: Array<{city: string, weight: number}>, totalCityWeight: number, covered: number, uncovered: number}}
 */
export function coveredCities(restaurants, geo) {
  const have = new Set();
  for (const r of restaurants) have.add(r.city);
  const cityWeights = geo.cityWeights.filter((c) => have.has(c.city));
  const totalCityWeight = cityWeights.reduce((s, c) => s + c.weight, 0);
  return {
    cityWeights,
    totalCityWeight,
    covered: cityWeights.length,
    uncovered: geo.cityWeights.length - cityWeights.length,
  };
}
