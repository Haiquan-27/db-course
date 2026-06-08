import request from './request'

export function fetchCrowdList(params) {
  return request.get('/crowd/list', { params })
}

export function fetchCrowdDetail(crowdId) {
  return request.get(`/crowd/${crowdId}`)
}

export function exportCrowd(data) {
  return request.post('/crowd/export', data)
}

export function expandCrowd(data) {
  return request.post('/crowd/graph/expand', data)
}

export function fetchCrowdSuggestions(keyword) {
  return request.get('/crowd/suggestions', { params: { keyword } })
}
