/**
 * @fileoverview Province-level division for the largest cities.
 *
 * `seed/geo/cities.csv` has a `province` column, but it is unusable: in all 340 rows
 * it simply repeats the city name (`郑州,郑州市`, `杭州,杭州市`) and no row contains
 * `省` at all. Publishing that column as-is would put `province = 郑州市` in the
 * dataset, which is not a province-level division.
 *
 * The mapping below is grouped by division because that is how it is verifiable at a
 * glance: each list is the set of cities from `cities.csv` that belong to that
 * division. It covers the 120 most populous cities — ≈65% of users and ≈60% of
 * restaurants by population weight. Everything else gets an empty `province`, which is
 * a realistic missing-field pattern for a regional attribute (and the data dictionary
 * says so).
 *
 * `tests/offline/geo.test.js` checks that every key here exists in `cities.csv`, so a
 * typo cannot silently produce a province for a city that does not exist.
 */

/** Province-level division → its cities in `seed/geo/cities.csv`. */
export const CITIES_BY_DIVISION = {
  北京市: ['北京'],
  上海市: ['上海'],
  天津市: ['天津'],
  重庆市: ['重庆'],
  河北省: ['保定', '石家庄', '邯郸', '唐山', '沧州', '邢台', '廊坊'],
  山西省: ['太原', '运城'],
  辽宁省: ['沈阳', '大连'],
  吉林省: ['长春'],
  黑龙江省: ['哈尔滨', '齐齐哈尔'],
  江苏省: ['苏州', '南京', '徐州', '南通', '无锡', '盐城', '常州', '宿迁', '连云港', '淮安', '泰州', '扬州'],
  浙江省: ['杭州', '温州', '宁波', '金华', '台州', '嘉兴', '绍兴'],
  安徽省: ['合肥', '阜阳', '宿州', '亳州', '六安'],
  福建省: ['泉州', '福州', '厦门', '漳州'],
  江西省: ['赣州', '上饶', '南昌', '宜春', '九江', '吉安'],
  山东省: ['临沂', '青岛', '潍坊', '济南', '菏泽', '济宁', '烟台', '聊城', '德州', '泰安', '淄博'],
  河南省: ['郑州', '南阳', '周口', '商丘', '驻马店', '新乡', '信阳', '洛阳', '安阳', '平顶山', '开封', '许昌'],
  湖北省: ['武汉', '黄冈', '襄阳', '荆州'],
  湖南省: ['长沙', '衡阳', '邵阳', '常德', '永州', '岳阳', '郴州', '怀化'],
  广东省: ['广州', '深圳', '东莞', '佛山', '湛江', '茂名', '惠州', '揭阳', '汕头', '江门', '中山', '珠海', '肇庆'],
  广西壮族自治区: ['南宁', '玉林', '桂林', '贵港'],
  四川省: ['成都', '南充', '达州', '绵阳', '凉山', '宜宾'],
  贵州省: ['毕节', '遵义', '贵阳'],
  云南省: ['昆明', '曲靖', '昭通', '红河'],
  陕西省: ['西安', '渭南'],
  甘肃省: ['兰州'],
  新疆维吾尔自治区: ['喀什'],
  香港特别行政区: ['香港'],
};

/** City → province-level division (built from `CITIES_BY_DIVISION`). */
export const PROVINCE_OF_CITY = (() => {
  const out = new Map();
  for (const [division, cities] of Object.entries(CITIES_BY_DIVISION)) {
    for (const city of cities) out.set(city, division);
  }
  return out;
})();

/**
 * Province-level division for a city.
 *
 * @param {string} city - City name as it appears in `cities.csv`.
 * @returns {string} Division name, or '' when the city is not covered.
 */
export function provinceOf(city) {
  return PROVINCE_OF_CITY.get(city) || '';
}
