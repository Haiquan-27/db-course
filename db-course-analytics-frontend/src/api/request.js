import axios from 'axios'
import { ElMessage } from 'element-plus'

const request = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json'
  }
})

/**
 * `silent: true` 的请求失败时不弹全局 toast，让调用方自己把错误显示在页面上。
 *
 * 轮询路径必须用它：总览页每 30 秒拉一次实时层，接口一挂，toast 就每 30 秒叠一条，
 * 而页面上本来已经有一个常驻的行内错误框在说同一件事 —— toast 叠到十几条之后，
 * 用户要一条条点掉才能看见图。默认（非轮询）仍然弹 toast：手动点一次"刷新"失败
 * 却没有任何反馈，比弹窗更糟。
 */
function isSilent(config) {
  return config?.silent === true
}

request.interceptors.response.use(
  (response) => {
    const res = response.data
    if (res.code !== undefined && res.code !== 0) {
      if (!isSilent(response.config)) ElMessage.error(res.message || '请求失败')
      return Promise.reject(new Error(res.message || '请求失败'))
    }
    return res
  },
  (error) => {
    const msg = error.response?.data?.message || error.message || '网络错误'
    if (!isSilent(error.config)) ElMessage.error(msg)
    return Promise.reject(error)
  }
)

export default request
