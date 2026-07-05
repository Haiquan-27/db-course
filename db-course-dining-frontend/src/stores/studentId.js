import { defineStore } from 'pinia'
import { ref, computed } from 'vue'

/**
 * dining-frontend 学生 ID（顶栏输入，按学生访问 crowd 推荐/广告）。
 *
 * 复用 crowd-frontend 的 studentId 模式 + 锁定机制：
 *  - 填写（非空 + 校验）后锁定 60s（lockUntil=now+60000，存 localStorage）
 *  - 锁定期间组件层 input disabled（不可改不可清空），先来先得
 *  - 刷新页面按 lockUntil 时间戳继续锁
 *  - 留空/清空 → 不注 X-Student-Id → crowd-api 走公共默认（老师表）
 *
 * store 只存 id + lockUntil；锁定/倒计时的 reactivity 由组件用 setInterval 驱动。
 */
const STORAGE_KEY_ID = 'dine:student-id'
const STORAGE_KEY_LOCK = 'dine:student-id-lock'
const ID_PATTERN = /^[a-z0-9_-]{1,64}$/
const LOCK_MS = 60_000

function loadId() {
  try {
    const v = localStorage.getItem(STORAGE_KEY_ID)
    if (v && ID_PATTERN.test(v)) return v
  } catch (e) {}
  return ''
}
function loadLockUntil() {
  try {
    const v = parseInt(localStorage.getItem(STORAGE_KEY_LOCK) || '0', 10)
    return Number.isFinite(v) ? v : 0
  } catch (e) {}
  return 0
}

export const useStudentIdStore = defineStore('studentId', () => {
  const id = ref(loadId())
  const lockUntil = ref(loadLockUntil())
  const hasId = computed(() => !!id.value)

  function persist() {
    try {
      if (id.value) localStorage.setItem(STORAGE_KEY_ID, id.value)
      else localStorage.removeItem(STORAGE_KEY_ID)
      localStorage.setItem(STORAGE_KEY_LOCK, String(lockUntil.value))
    } catch (e) {}
  }

  /** 设置学生 ID。非空 + 校验通过 → 触发锁定 60s。返回是否成功。 */
  function set(value) {
    const trimmed = (value || '').trim()
    if (trimmed && !ID_PATTERN.test(trimmed)) {
      console.warn('[studentId] invalid id (need ^[a-z0-9_-]+$):', trimmed)
      return false
    }
    id.value = trimmed
    lockUntil.value = trimmed ? Date.now() + LOCK_MS : 0   // 填写触发锁；清空不锁
    persist()
    return true
  }

  /** 清空（仅组件层在解锁后调用）。 */
  function clear() {
    id.value = ''
    lockUntil.value = 0
    persist()
  }

  return { id, lockUntil, hasId, set, clear }
})
