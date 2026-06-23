import axios from 'axios'

// Detect dining API base URL from current hostname
function getDiningApiBase() {
  // In production, use the dining platform domain directly
  if (window.location.hostname === 'ad.cdp.bbt.sspu.edu.cn' ||
      window.location.hostname === 'dashboard.cdp.bbt.sspu.edu.cn') {
    return `${window.location.protocol}//dine.cdp.bbt.sspu.edu.cn`
  }
  // In development, use the Vite proxy prefix
  return ''
}

// Prefix for dining API paths (differs between dev and prod)
function getDiningApiPrefix() {
  if (window.location.hostname === 'ad.cdp.bbt.sspu.edu.cn' ||
      window.location.hostname === 'dashboard.cdp.bbt.sspu.edu.cn') {
    return '/api'
  }
  return '/dining-api/api'
}

const baseURL = getDiningApiBase()
const apiPrefix = getDiningApiPrefix()

const diningRequest = axios.create({
  baseURL: baseURL,
  timeout: 30000,
  headers: { 'Content-Type': 'application/json' }
})

diningRequest.interceptors.response.use(
  (response) => response.data,
  (error) => {
    console.error('Heatmap API error:', error)
    return Promise.reject(error)
  }
)

/**
 * Get heatmap data for a page URL and date range.
 */
export function getHeatmapData(params) {
  return diningRequest.get(`${apiPrefix}/v1/track/heatmap`, { params })
}

/**
 * Get overview statistics (PV, UV, clicks, avg duration).
 */
export function getOverviewStats(params) {
  return diningRequest.get(`${apiPrefix}/v1/track/stats/overview`, { params })
}

/**
 * Get page-level statistics ranked by total events.
 */
export function getPageStats(params) {
  return diningRequest.get(`${apiPrefix}/v1/track/stats/pages`, { params })
}

/**
 * Get distinct page URLs that have click events.
 */
export function getPageUrls(params) {
  return diningRequest.get(`${apiPrefix}/v1/track/stats/pages/urls`, { params })
}
