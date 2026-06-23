import request from './request'

/**
 * Get active ad campaigns for homepage banner
 */
export function getHomepageAds(params) {
  return request.get('/homepage/ads', { params })
}

/**
 * Get hot search keywords
 */
export function getHotKeywords(params) {
  return request.get('/homepage/hot-keywords', { params })
}

/**
 * Get cuisine navigation list
 */
export function getCuisines() {
  return request.get('/homepage/cuisines')
}

/**
 * Get district list
 */
export function getDistricts() {
  return request.get('/homepage/districts')
}
