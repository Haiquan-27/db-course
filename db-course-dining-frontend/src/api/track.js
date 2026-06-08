import request from './request'

/**
 * 获取设备ID
 */
export function getDeviceId() {
  return request.get('/track/device-id')
}
