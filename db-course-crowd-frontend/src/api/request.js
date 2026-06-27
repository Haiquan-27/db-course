import axios from 'axios'
import { ElMessage } from 'element-plus'
import { useStudentIdStore } from '../stores/studentId'

const request = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json'
  }
})

// 请求拦截器：注入当前学生 ID 到请求 header
// - X-Student-Id: crowd-api 据此 (a) 拼出该学生的库名/表名/topic/路径
//   (db_course_crowd_<id> / crowd:<id>_packet / ...), 并 (b) 查该学生的默认
//   storage-backend 做应用层路由 (Plan 1)。crowd-frontend 不再注入
//   X-DB-Backend —— 切换器改为 POST /admin/storage-default 改该学生默认。
request.interceptors.request.use(
  (config) => {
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
