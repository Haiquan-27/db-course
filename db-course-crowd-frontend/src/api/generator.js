// 数据生成器 admin API 封装（独立 axios 实例，不复用 crowd 的 request.js）
//
// crowd 的 request.js 走 /api 并注入 X-Student-Id（crowd-api 据此拼学生库/表/topic）。
// 本文件指向生成器 admin（经 nginx `/generator/` 反代到 generator-svc:adminPort），
// 是按学生启停产流的控制面，不要混用。
//
// 端点契约（Plan 3 Task 3 提供）：
//   POST /start {studentId, qps?, concurrency?, durationSec?} → {ok, status:{running,activeJourneys,qps,concurrency,journeys,errors,studentId,remainingSec}}
//   POST /stop                   → {ok, status}
//   GET  /status                 → status 对象
import axios from 'axios'

const gen = axios.create({ baseURL: '/generator', timeout: 10000 })

// opts: { qps?, concurrency?, durationSec? } —— 不传的字段不发送，后端保持原值/默认。
// durationSec 留空/<=0 = 不限（跑到手动 /stop）。
export const startStress = (studentId, opts = {}) =>
  gen.post('/start', { studentId, ...opts })
export const stopStress = () => gen.post('/stop')
export const stressStatus = () => gen.get('/status')
