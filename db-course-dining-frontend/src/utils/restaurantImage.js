// 餐厅封面推导。
//
// t_restaurant 没有图片列、接口也不返回 image_url，所以封面只能由前端从
// 「菜系 + restaurant_id」推出来，文件放在 /img/restaurant/<prefix>_NN.jpg
// （assets-pvc 提供，每个菜系 30 张不同取景的实拍，见 restaurant-image-gen30）。
//
// 两个关键点：
//  1) NN 必须按 restaurant_id **稳定**推导。以前这里是 Math.random()，
//     同一张卡片每次重渲染都换图，看起来像随机贴图。
//  2) NN 的上界必须和实际生成的张数一致（30）。只有 3 张时 4000 多家店
//     反复显示同样 3 张图，列表页全是重复图。
export const RESTAURANT_IMAGE_VARIANTS = 30

// 菜系 -> 图片前缀，与 assets-pvc 里的文件名一致
export const CUISINE_PREFIX = {
  '火锅': 'restaurant_hot_pot',
  '川菜': 'restaurant_sichuan',
  '粤菜': 'restaurant_cantonese',
  '日料': 'restaurant_japanese',
  '西餐': 'restaurant_western',
  '烧烤': 'restaurant_bbq',
  '快餐': 'restaurant_fast_casual',
  '饮品': 'restaurant_beverages',
  '湘菜': 'restaurant_hunan',
  '韩餐': 'restaurant_korean',
  '西北菜': 'restaurant_northwestern',
  '本帮菜': 'restaurant_shanghai',
  '上海菜': 'restaurant_shanghai',
  '东南亚': 'restaurant_southeast_asian'
}

// 没有菜系信息时（例如订单列表只回 restaurant_id）用的通用内景图
export const GENERIC_PREFIX = 'restaurant_generic'

function stableHash(s) {
  let h = 5381
  for (let i = 0; i < s.length; i++) {
    h = ((h << 5) + h + s.charCodeAt(i)) >>> 0
  }
  return h
}

/**
 * @param {string} restaurantId 形如 r_00004103；缺失时退化为按菜系取图
 * @param {string} cuisineType  中文菜系，如 '日料'
 * @returns {string} /img/restaurant/<prefix>_NN.jpg（永远非空，便于兜底）
 */
export function restaurantCover(restaurantId, cuisineType) {
  const prefix = CUISINE_PREFIX[cuisineType] || GENERIC_PREFIX
  const id = String(restaurantId || '')
  const digits = id.replace(/\D/g, '')
  const h = digits ? Number(digits) : stableHash(id || String(cuisineType || ''))
  const num = String((h % RESTAURANT_IMAGE_VARIANTS) + 1).padStart(2, '0')
  return `/img/restaurant/${prefix}_${num}.jpg`
}
