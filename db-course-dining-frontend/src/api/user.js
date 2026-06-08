import request from './request'

/**
 * 获取用户资料
 */
export function fetchProfileApi() {
  return request.get('/users/me')
}

/**
 * 更新用户偏好
 */
export function updatePreferencesApi(preferences) {
  return request.put('/users/me/preferences', preferences)
}

/**
 * 获取用户行为
 */
export function getUserBehavior() {
  return request.get('/users/me/behavior')
}
