import { defineStore } from 'pinia'
import { ref, computed } from 'vue'

/**
 * 学生 ID（全局输入，替代 SSO/登录）
 *
 * 学生在顶部输入自己的 ID（如 t01），通过 axios 请求拦截器在每个请求上
 * 注入 `X-Student-Id` header，后端 (data-volume-api) 据此拼出该学生的
 * 库名/表名/topic/路径（db_course_crowd_<id> / crowd:<id>_packet /
 * track-raw-<id> / /db-course/<id>/ ...）。
 *
 * 默认空，持久化到 localStorage。后端校验 ^[a-z0-9_-]+$。
 */
const STORAGE_KEY = 'crowd:student-id'
const ID_PATTERN = /^[a-z0-9_-]{1,64}$/

function loadFromStorage() {
  try {
    const v = localStorage.getItem(STORAGE_KEY)
    if (v && ID_PATTERN.test(v)) return v
  } catch (e) {
    // localStorage 可能不可用，忽略
  }
  return ''
}

export const useStudentIdStore = defineStore('studentId', () => {
  const id = ref(loadFromStorage())

  const hasId = computed(() => !!id.value)

  function set(value) {
    const trimmed = (value || '').trim()
    if (trimmed && !ID_PATTERN.test(trimmed)) {
      console.warn('[studentId] invalid id (need ^[a-z0-9_-]+$):', trimmed)
      return false
    }
    id.value = trimmed
    try {
      if (trimmed) localStorage.setItem(STORAGE_KEY, trimmed)
      else localStorage.removeItem(STORAGE_KEY)
    } catch (e) {
      // ignore persistence errors
    }
    return true
  }

  function clear() {
    set('')
  }

  return { id, hasId, set, clear }
})
