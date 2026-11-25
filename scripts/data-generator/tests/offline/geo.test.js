/**
 * @fileoverview Geography — `cities.csv` is the seed, `lib/provinces.js` is the fix.
 *
 * The seed's `province` column repeats the city name in all 340 rows, so the province
 * published in the dataset comes from a hand-maintained map. A typo in that map would
 * either invent a province for a city that does not exist or leave the column empty
 * where it should be filled, so both directions are checked here.
 */

import test from 'node:test';
import assert from 'node:assert/strict';

import { CITIES_BY_DIVISION, PROVINCE_OF_CITY, provinceOf } from '../../lib/provinces.js';
import { loadGeo } from '../../lib/geo.js';

const geo = loadGeo();
const seedCities = new Set(geo.cities.map((c) => c.city));

test('every division member is a real city in the seed', () => {
  for (const [division, cities] of Object.entries(CITIES_BY_DIVISION)) {
    assert.ok(cities.length > 0, `${division} lists no cities`);
    for (const city of cities) {
      assert.ok(seedCities.has(city), `${division} lists ${city}, which is not in cities.csv`);
    }
  }
});

test('no city is claimed by two divisions', () => {
  const seen = new Set();
  for (const [division, cities] of Object.entries(CITIES_BY_DIVISION)) {
    for (const city of cities) {
      if (seen.has(city)) assert.fail(`${city} appears in more than one division (${division})`);
      seen.add(city);
    }
  }
  assert.equal(PROVINCE_OF_CITY.size, seen.size);
});

test('province is never just the city name', () => {
  // This is exactly the seed file's defect — publishing `province = 郑州市` for
  // `city = 郑州` is not a province-level division. The four municipalities are the
  // legitimate exception: 北京市 *is* the province-level division for 北京.
  const municipalities = new Set(['北京', '上海', '天津', '重庆']);
  for (const city of seedCities) {
    const province = provinceOf(city);
    assert.notEqual(province, city, `${city} maps to itself`);
    if (municipalities.has(city)) continue;
    assert.notEqual(province, `${city}市`, `${city} maps to its own city name`);
  }
});

test('the largest cities carry a real division', () => {
  assert.equal(provinceOf('北京'), '北京市');
  assert.equal(provinceOf('上海'), '上海市');
  assert.equal(provinceOf('广州'), '广东省');
  assert.equal(provinceOf('成都'), '四川省');
  assert.equal(provinceOf('郑州'), '河南省');
  assert.equal(provinceOf('深圳'), '广东省');
});

test('coverage is high where the population is', () => {
  const covered = geo.cityWeights.filter((c) => provinceOf(c.city) !== '');
  const total = geo.cityWeights.reduce((s, c) => s + c.weight, 0);
  const share = covered.reduce((s, c) => s + c.weight, 0) / total;
  assert.ok(share > 0.6, `only ${(share * 100).toFixed(1)}% of population-weighted cities have a province`);
});

test('unknown cities degrade to an empty province, not a guess', () => {
  assert.equal(provinceOf('不存在的城市'), '');
  const small = geo.cityWeights
    .filter((c) => provinceOf(c.city) === '')
    .map((c) => c.city);
  assert.ok(small.length > 0, 'expected some cities outside the map');
  for (const city of small) {
    const info = geo.cityByCity.get(city);
    assert.equal(info.province, '', `${city} picked up a province it should not have`);
  }
});

test('city tier is derived from population rank, not the mislabelled column', () => {
  // `cities.csv` names its columns one position off: `gdp_per_capita` holds the rank
  // and `tier` holds GDP per capita. `tier` here must be the derived commercial tier.
  const beijing = geo.cityByCity.get('北京');
  assert.equal(beijing.rank, 1);
  assert.ok(beijing.gdpPerCapita > 100000, 'gdpPerCapita should come from the `tier` column');
  assert.equal(beijing.tier, '一线');
  for (const city of geo.cities) {
    assert.ok(['一线', '新一线', '二线', '三线', '四线', '五线'].includes(city.tier), `${city.city}: tier ${city.tier}`);
  }
});
