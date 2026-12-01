import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { getMeta } from '../api/analytics'

/**
 * 全局状态：查询时间窗 + 各页面共用的选择器候选。
 *
 * ---------------------------------------------------------------------------
 * 为什么时间窗的默认值从服务端来，而不是前端自己算"昨天"
 * ---------------------------------------------------------------------------
 * 数据是 T+1 的，而且分区日期按 UTC 切（见后端 QueryWindow）。浏览器在 UTC+8，
 * 本地"昨天"在 UTC 下可能是"今天"，那个分区还没算出来 —— 表现是"默认进页面
 * 一片空白，手动把结束日期往前调一天就全有了"，而每个页面都要各自撞一次。
 *
 * meta 接口会把服务端实际采用的窗口回显出来，这里直接采纳它：前端不重新定义
 * "昨天"，只有一个地方定义，也就不会两边错开一天。
 */
export const useAnalyticsStore = defineStore('analytics', () => {
  /** 服务端窗口，null 表示"还没拿到 meta"。 */
  const window = ref(null)
  const meta = ref(null)
  const metaError = ref('')
  const metaLoading = ref(false)

  /** 页面自己的时间窗（el-date-picker 绑定），初始为服务端窗口。 */
  const from = ref('')
  const to = ref('')

  const eventNames = computed(() => meta.value?.eventNames || [])
  const funnelWindows = computed(() => meta.value?.funnelWindows || [])
  const dimensions = computed(() => meta.value?.dimensions || [])
  const distributionWindows = computed(() => meta.value?.distributionWindows || [])
  const boards = computed(() => meta.value?.boards || [])
  const retentionDays = computed(() => meta.value?.retentionDays || [])
  /**
   * sparkConfigured 是"配了 JDBC URL"，sparkAvailable 是"现在真的连得上"。
   * 两者分开：URL 配了但服务没起（或 Secret 没注入）时，只告诉用户"未配置"是错的 ——
   * 页面应该按"不可达"解释，而不是让用户去翻配置。
   */
  const sparkConfigured = computed(() => meta.value?.sparkConfigured === true)
  const sparkAvailable = computed(() => meta.value?.sparkAvailable === true)
  /** 最新一天有数据的 dt。顶栏的"数据截至"用它，不是窗口结束日。 */
  const dataThrough = computed(() => meta.value?.dataThrough || '')
  const cacheStatus = computed(() => meta.value?.cache || null)

  /**
   * 查询参数：默认就带着服务端窗口（loadMeta 会把它贴到 from/to 上，见上面的注释），
   * 用户手改日期之后带的就是用户的值。
   */
  const windowParams = computed(() => {
    const p = {}
    if (from.value) p.from = from.value
    if (to.value) p.to = to.value
    return p
  })

  async function loadMeta(force = false) {
    if (meta.value && !force) return meta.value
    metaLoading.value = true
    try {
      const res = await getMeta()
      meta.value = res.data || null
      window.value = meta.value?.window || null
      // 只在用户还没动过的时候贴上去，避免覆盖掉手动选的区间。
      if (!from.value && !to.value && window.value) {
        from.value = window.value.from
        to.value = window.value.to
      }
      metaError.value = ''
      return meta.value
    } catch (e) {
      // 这里吞掉异常是有意的：meta 拉不到时页面应该仍然能渲染（各页面自己会报
      // 各自的错误），而不是整站白屏。原因记在 metaError 里给页面显示。
      metaError.value = e?.message || '元数据加载失败'
      return null
    } finally {
      metaLoading.value = false
    }
  }

  /** 供"重置为服务端默认窗口"用。 */
  function resetWindow() {
    if (window.value) {
      from.value = window.value.from
      to.value = window.value.to
    }
  }

  return {
    window,
    meta,
    metaError,
    metaLoading,
    from,
    to,
    eventNames,
    funnelWindows,
    dimensions,
    distributionWindows,
    boards,
    retentionDays,
    sparkConfigured,
    sparkAvailable,
    dataThrough,
    cacheStatus,
    windowParams,
    loadMeta,
    resetWindow
  }
})
