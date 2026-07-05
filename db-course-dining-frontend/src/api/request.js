import axios from 'axios'
import { ElMessage } from 'element-plus'
import { useStorageConfigStore } from '@/stores/storageConfig'
import { useStudentIdStore } from '@/stores/studentId'

const request = axios.create({
  baseURL: '/api/v1',
  timeout: 15000,
  headers: {
    'Content-Type': 'application/json'
  }
})

// 请求拦截器：注入 token + 本次会话的 4 个后端维度 header
request.interceptors.request.use(
  config => {
    const token = localStorage.getItem('dine_token')
    if (token) {
      config.headers['Authorization'] = `Bearer ${token}`
    }
    try {
      const s = useStorageConfigStore().session
      if (s) {
        config.headers['X-Dining-Cache']  = s.dining
        config.headers['X-Crowd-Backend'] = s.crowd
        config.headers['X-Graph-Backend'] = s.graph
        config.headers['X-Ad-Backend']    = s.ad
      }
    } catch (e) { /* store 未初始化：不注入，后端走公共默认 */ }
    try {
      const sid = useStudentIdStore().id
      if (sid) config.headers['X-Student-Id'] = sid
    } catch (e) { /* store 未初始化：不注入 X-Student-Id */ }
    return config
  },
  error => Promise.reject(error)
)

// 业务级登录失效处理：后端对需要鉴权的接口返回 HTTP 200 + {code:-1,message:'Unauthorized'}
// （非 HTTP 401），清掉本地失效 token 并跳登录页，避免用户卡在反复失败的死循环。
function handleSessionExpired() {
  ElMessage.error('登录已失效，请重新登录')
  localStorage.removeItem('dine_token')
  localStorage.removeItem('dine_user_id')
  localStorage.removeItem('dine_nickname')
  if (!window.location.pathname.startsWith('/login')) {
    const redirect = window.location.pathname + window.location.search
    window.location.href = '/login?redirect=' + encodeURIComponent(redirect)
  }
}

// 响应拦截器：统一错误处理
request.interceptors.response.use(
  response => {
    const res = response.data
    if (res.code !== 0 && res.code !== undefined) {
      // 业务级未授权（token 失效/不存在）：按登录失效处理
      if (res.code === -1 && /unauthorized/i.test(res.message || '')) {
        handleSessionExpired()
        return Promise.reject(new Error(res.message || '登录已失效'))
      }
      ElMessage.error(res.message || '请求失败')
      return Promise.reject(new Error(res.message || '请求失败'))
    }
    return response
  },
  error => {
    if (error.response) {
      const status = error.response.status
      switch (status) {
        case 401:
          handleSessionExpired()
          break
        case 403:
          ElMessage.error('没有权限')
          break
        case 404:
          ElMessage.error('资源不存在')
          break
        case 500:
          ElMessage.error('服务器错误')
          break
        default:
          ElMessage.error(error.response.data?.message || '网络错误')
      }
    } else if (error.code === 'ECONNABORTED') {
      ElMessage.error('请求超时')
    } else {
      ElMessage.error('网络连接失败')
    }
    return Promise.reject(error)
  }
)

export default request
