import request from './request'

/**
 * 创建订单
 */
export function createOrderApi(data) {
  return request.post('/orders', data)
}

/**
 * 获取订单详情
 */
export function getOrderDetail(id) {
  return request.get(`/orders/${id}`)
}

/**
 * 获取当前用户订单列表
 */
export function getUserOrders(params) {
  return request.get('/orders/user/current', { params })
}

/**
 * 取消订单
 */
export function cancelOrder(id) {
  return request.put(`/orders/${id}/cancel`)
}

/**
 * 支付订单
 */
export function payOrder(id, data) {
  return request.post(`/orders/${id}/pay`, data)
}

/**
 * 更新订单状态（制作中/配送中/已完成）
 */
export function updateOrderStatus(id, data) {
  return request.put(`/orders/${id}/status`, data)
}

/**
 * 申请退款
 */
export function refundOrder(id, data) {
  return request.post(`/orders/${id}/refund`, data)
}
