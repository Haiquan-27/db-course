import request from './request'

/**
 * 获取菜品详情
 */
export function getMenuItemDetail(dishId) {
  return request.get(`/menu/items/${dishId}`)
}

/**
 * 获取热门菜品
 */
export function getHotMenuItems(params) {
  return request.get('/menu/items/hot', { params })
}
