import axios from 'axios'
import { ElMessage } from 'element-plus'
import { useDbBackendStore } from '../stores/dbBackend'
import { useStudentIdStore } from '../stores/studentId'

const request = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json'
  }
})

// 请求拦截器：注入当前选中的数据库后端 + 学生 ID 到请求 header
// - X-DB-Backend: nginx-strategy 据此把请求路由到对应 crowd-api 实例
//   (Spring @Profile 在启动时固定，前端切换靠多实例 + 路由)
// - X-Student-Id: 后端 (data-volume-api 等) 据此拼出该学生的
//   库名/表名/topic/路径 (db_course_crowd_<id> / crowd:<id>_packet / ...)
request.interceptors.request.use(
  (config) => {
    try {
      const dbStore = useDbBackendStore()
      if (dbStore?.backend) {
        config.headers['X-DB-Backend'] = dbStore.backend
      }
    } catch (e) {
      // store 尚未初始化，降级为不带 header (nginx 回退默认后端 hbase)
    }
    try {
      const sidStore = useStudentIdStore()
      if (sidStore?.hasId) {
        config.headers['X-Student-Id'] = sidStore.id
      }
    } catch (e) {
      // store 尚未初始化，不带 X-Student-Id (后端会 400 提示输入 ID)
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
