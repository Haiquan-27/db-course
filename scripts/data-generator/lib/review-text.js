/**
 * @fileoverview Review text corpus.
 *
 * Template-based, keyed by star rating, so review sentiment tracks the rating the
 * way real reviews do (and so the rating↔text correlation is exploitable in a
 * teaching exercise). Placeholders: `{dish}`, `{restaurant}`, `{tag}`.
 */

/** @type {Record<number, {text: string, weight: number}[]>} */
export const REVIEW_TEMPLATES = {
  5: [
    { text: '{dish}太好吃了，分量也足，下次还会再点！', weight: 3 },
    { text: '速度快，包装也好，{dish}热乎着送到的。', weight: 3 },
    { text: '第一次点这家，超出预期，{restaurant}值得收藏。', weight: 2 },
    { text: '味道很正，{tag}口味的朋友应该会喜欢。', weight: 2 },
    { text: '好吃到光盘，配送小哥也很给力。', weight: 2 },
    { text: '性价比很高，{dish}分量比想象中大。', weight: 2 },
    { text: '连续点了三次了，稳定发挥。', weight: 1 },
    { text: '包装很用心，汤一点没洒，好评。', weight: 1 },
  ],
  4: [
    { text: '整体不错，{dish}味道可以，就是稍咸了点。', weight: 3 },
    { text: '送达及时，菜品也热，{restaurant}可以再点。', weight: 3 },
    { text: '味道挺好，就是分量一般。', weight: 2 },
    { text: '还不错，{dish}比预期好一些。', weight: 2 },
    { text: '口味偏{tag}，我比较喜欢，就是价格略高。', weight: 2 },
    { text: '出餐速度稍慢，好在味道没让人失望。', weight: 1 },
    { text: '包装有点简单，菜是好吃的。', weight: 1 },
  ],
  3: [
    { text: '中规中矩，{dish}没有想象中惊艳。', weight: 3 },
    { text: '味道一般，价格倒是还算合理。', weight: 3 },
    { text: '送得比较慢，菜有点凉了。', weight: 2 },
    { text: '分量偏少，男生可能不太够吃。', weight: 2 },
    { text: '和线下吃的感觉不太一样，可能是打包的原因。', weight: 1 },
    { text: '整体凑合，下次可能会试试别家。', weight: 1 },
  ],
  2: [
    { text: '等了快一个小时，{dish}也凉透了。', weight: 3 },
    { text: '味道偏咸，和图片差距有点大。', weight: 2 },
    { text: '分量太少了，性价比不行。', weight: 2 },
    { text: '汤汁洒出来了，包装需要改进。', weight: 2 },
    { text: '口味不合我，可能{tag}的人会更喜欢。', weight: 1 },
  ],
  1: [
    { text: '完全不是现做的，菜是温的，很失望。', weight: 3 },
    { text: '少送了一个菜，联系商家也没解决。', weight: 2 },
    { text: '又咸又油，实在吃不下。', weight: 2 },
    { text: '等了两个小时才到，体验极差。', weight: 2 },
  ],
};

/** Merchant reply templates (by the rating the merchant is responding to). */
export const REPLY_TEMPLATES = {
  low: [
    '非常抱歉给您带来不好的体验，我们已反馈给门店，请您联系客服为您处理。',
    '实在抱歉，出餐和配送的问题我们会立刻整改，欢迎您再给我们一次机会。',
    '感谢反馈，我们已加强打包和保温，希望下次能让您满意。',
  ],
  high: [
    '感谢您的认可，欢迎下次再来！',
    '谢谢支持，我们会继续保持出品质量。',
    '感谢好评，{dish}是我们的招牌，欢迎常来。',
    '谢谢您的喜欢，期待再次为您服务。',
  ],
};

/** Review tags by rating bucket. */
export const REVIEW_TAGS = {
  high: ['味道赞', '分量足', '配送快', '包装好', '性价比高', '会回购'],
  mid: ['味道一般', '出餐慢', '分量尚可', '价格适中'],
  low: ['配送慢', '菜凉了', '分量少', '口味不符', '包装差'],
};

/**
 * Pick a weighted template string.
 *
 * @param {Array<{text: string, weight: number}>} pool - Template pool.
 * @param {function(): number} rng - Random source.
 * @returns {string} Raw template.
 */
export function pickTemplate(pool, rng) {
  const total = pool.reduce((s, t) => s + t.weight, 0);
  let r = rng() * total;
  for (const t of pool) {
    r -= t.weight;
    if (r <= 0) return t.text;
  }
  return pool[pool.length - 1].text;
}

/**
 * Fill placeholders in a review text.
 *
 * @param {string} text - Template.
 * @param {object} ctx - `{dish, restaurant, tag}`.
 * @returns {string} Filled text.
 */
export function fillTemplate(text, ctx) {
  return text
    .replace(/\{dish\}/g, ctx.dish || '菜品')
    .replace(/\{restaurant\}/g, ctx.restaurant || '这家店')
    .replace(/\{tag\}/g, ctx.tag || '重口');
}
