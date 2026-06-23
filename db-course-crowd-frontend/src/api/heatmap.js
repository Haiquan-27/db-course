import axios from 'axios'

const diningRequest = axios.create({
  baseURL: '',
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
  return diningRequest.get('/dining-api/api/v1/track/heatmap', { params })
}

/**
 * Get overview statistics (PV, UV, clicks, avg duration).
 */
export function getOverviewStats(params) {
  return diningRequest.get('/dining-api/api/v1/track/stats/overview', { params })
}

/**
 * Get page-level statistics ranked by total events.
 */
export function getPageStats(params) {
  return diningRequest.get('/dining-api/api/v1/track/stats/pages', { params })
}

/**
 * Get distinct page URLs that have click events.
 */
export function getPageUrls(params) {
  return diningRequest.get('/dining-api/api/v1/track/stats/pages/urls', { params })
}
