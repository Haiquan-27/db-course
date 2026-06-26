import axios from 'axios'
import { ElMessage } from 'element-plus'
import { useDbBackendStore } from '../stores/dbBackend'

const request = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json'
  }
})

// 请求拦截器：注入当前选中的数据库后端到请求 header
// nginx-strategy 根据 X-DB-Backend 把请求路由到对应 crowd-api 实例
// (Spring @Profile 在启动时固定，所以前端切换靠多实例 + 路由实现)
request.interceptors.request.use(
  (config) => {
    try {
      const store = useDbBackendStore()
      if (store?.backend) {
        config.headers['X-DB-Backend'] = store.backend
      }
    } catch (e) {
      // store 尚未初始化 (例如 Pinia 未 install 时)，降级为不带 header
      // 此时 nginx 会回退到默认后端 (hbase)
    }
    return config
  },
  (error) => Promise.reject(error)
)

request.interceptors.response.use(
  (response) => {
    const res = response.data
    if (res.code !== undefined && res.code !== 0) {
      ElMessage.error(res.message || '请求失败')
      return Promise.reject(new Error(res.message || '请求失败'))
    }
    return res
  },
  (error) => {
    const msg = error.response?.data?.message || error.message || '网络错误'
    ElMessage.error(msg)
    return Promise.reject(error)
  }
)

export default request
