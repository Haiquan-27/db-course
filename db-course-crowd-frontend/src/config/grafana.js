export const GRAFANA_BASE_URL = import.meta.env.VITE_GRAFANA_URL || 'http://localhost:3000'

export const GRAFANA_DASHBOARDS = {
  realtimeOverview: {
    uid: 'cdp-realtime-overview',
    title: '实时数据概览',
    url: '/d/cdp-realtime-overview'
  },
  storageBenchmark: {
    uid: 'cdp-storage-benchmark',
    title: '存储性能对比',
    url: '/d/cdp-storage-benchmark'
  },
  pipelineMonitor: {
    uid: 'cdp-pipeline-monitor',
    title: '大数据管道监控',
    url: '/d/cdp-pipeline-monitor'
  }
}

export function getGrafanaDashboardUrl(dashboard, params = {}) {
  const base = GRAFANA_BASE_URL + dashboard.url
  const query = new URLSearchParams({
    orgId: '1',
    refresh: params.refresh || '30s',
    ...params
  }).toString()
  return base + '?' + query
}

export function getGrafanaEmbedUrl(dashboard, panelId, params = {}) {
  const url = getGrafanaDashboardUrl(dashboard, {
    ...params,
    kiosk: 'tv',
    viewPanel: panelId
  })
  return url
}
