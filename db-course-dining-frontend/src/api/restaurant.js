import request from './request'

/**
 * 获取餐厅列表
 */
export function getRestaurants(params) {
  return request.get('/restaurants', { params })
}

/**
 * 获取餐厅详情
 */
export function getRestaurantDetail(id) {
  return request.get(`/restaurants/${id}`)
}

/**
 * 获取餐厅菜单
 */
export function getRestaurantMenu(id, params) {
  return request.get(`/restaurants/${id}/menu`, { params })
}

/**
 * 获取推荐餐厅
 */
export function getRecommendations(params) {
  return request.get('/restaurants/recommendations', { params })
}

/**
 * 搜索建议
 */
export function getSearchSuggestions(params) {
  return request.get('/restaurants/search/suggestions', { params })
}
