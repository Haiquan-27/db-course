import request from './request'

export function fetchCampaignList(params) {
  return request.get('/ad/campaigns', { params })
}

export function createCampaign(data) {
  return request.post('/ad/campaigns', data)
}

export function updateCampaignStatus(id, status) {
  return request.put(`/ad/campaigns/${id}/status`, { status })
}

export function fetchCampaignReport(id) {
  return request.get(`/ad/campaigns/${id}/report`)
}

export function fetchAdvertiserList() {
  return request.get('/ad/advertisers')
}
