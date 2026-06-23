/**
 * DineTracker — 前端埋点 SDK
 * 自动捕获 PV / 点击 / 停留时长 / 滚动深度
 * 支持批量上报与定时刷新
 */
class DineTracker {
  constructor(options = {}) {
    this.apiBase = options.apiBase || '/api/v1'
    this.trackEndpoint = options.trackEndpoint || '/api/v1/track'
    this.autoTrack = options.autoTrack !== false
    this.batchSize = options.batchSize || 10
    this.flushInterval = options.flushInterval || 5000
    this.maxRetries = options.maxRetries || 3
    this.maxQueueSize = options.maxQueueSize || 500
    this.eventQueue = []
    this.userId = this.getUserId()
    this._pageEnterTime = Date.now()
    this._deviceId = null
    this._flushInProgress = false
    this._retryCount = new Map()

    // 从 extraData 中提取的设备/OS 信息
    this._deviceType = this.detectDeviceType()
    this._osType = this.detectOsType()

    // 从 localStorage 中读取的城市/区域信息
    this._city = localStorage.getItem('dine_city') || ''
    this._district = localStorage.getItem('dine_district') || ''

    // 初始化
    this.getOrCreateDeviceId().then(() => {
      if (this.autoTrack) {
        this.initAutoTrack()
      }
      this.startFlushTimer()
    })
  }

  /**
   * 从 localStorage 获取或创建 deviceId
   */
  async getOrCreateDeviceId() {
    let deviceId = localStorage.getItem('dine_device_id')
    if (deviceId) {
      this._deviceId = deviceId
      return deviceId
    }
    try {
      const response = await fetch(`${this.apiBase}/track/device-id`)
      const result = await response.json()
      if (result.code === 0) {
        deviceId = result.data.device_id
        localStorage.setItem('dine_device_id', deviceId)
        this._deviceId = deviceId
        return deviceId
      }
    } catch (e) {
      console.warn('DineTracker: Failed to get deviceId', e)
    }
    // fallback: 生成一个简单的本地 ID
    deviceId = 'd_local_' + Date.now().toString(36) + Math.random().toString(36).substr(2, 6)
    localStorage.setItem('dine_device_id', deviceId)
    this._deviceId = deviceId
    return deviceId
  }

  /**
   * 从 localStorage 获取 userId
   */
  getUserId() {
    return localStorage.getItem('dine_token') ? (localStorage.getItem('dine_user_id') || '') : ''
  }

  /**
   * 设置 userId（登录后调用）
   */
  setUserId(userId) {
    this.userId = userId || ''
  }

  /**
   * 设置城市信息
   */
  setCityInfo(city, district) {
    if (city) {
      this._city = city
      localStorage.setItem('dine_city', city)
    }
    if (district) {
      this._district = district
      localStorage.setItem('dine_district', district)
    }
  }

  /**
   * 检测设备类型
   */
  detectDeviceType() {
    const ua = navigator.userAgent
    if (/Mobile|Android|iPhone|iPad|iPod/i.test(ua)) {
      return 'mobile'
    }
    if (/Tablet|iPad/i.test(ua)) {
      return 'tablet'
    }
    return 'desktop'
  }

  /**
   * 检测操作系统
   */
  detectOsType() {
    const ua = navigator.userAgent
    if (/iPhone|iPad|iPod/i.test(ua)) return 'ios'
    if (/Android/i.test(ua)) return 'android'
    if (/Windows/i.test(ua)) return 'windows'
    if (/Mac/i.test(ua)) return 'mac'
    if (/Linux/i.test(ua)) return 'linux'
    return 'unknown'
  }

  /**
   * 手动埋点：创建事件对象并入队
   */
  track(eventType, data = {}) {
    if (!this._deviceId) {
      console.warn('DineTracker: deviceId not ready')
      return
    }
    if (this.eventQueue.length >= this.maxQueueSize) {
      console.warn('DineTracker: queue full, dropping oldest event')
      this.eventQueue.shift()
    }
    const event = {
      device_id: this._deviceId,
      user_id: this.userId || data.user_id || '',
      event_type: eventType,
      page_url: data.page_url || window.location.href,
      element_id: data.element_id || '',
      restaurant_id: data.restaurant_id || '',
      duration_ms: data.duration_ms || 0,
      city: data.city || this._city,
      district: data.district || this._district,
      device_type: data.device_type || this._deviceType,
      os_type: data.os_type || this._osType,
      extra_data: data.extra_data ? (typeof data.extra_data === 'string' ? data.extra_data : JSON.stringify(data.extra_data)) : '',
      event_time: this.formatEventTime(new Date())
    }
    this.eventQueue.push(event)
    if (this.eventQueue.length >= this.batchSize) {
      this.flush()
    }
  }

  /**
   * 批量上报，带重试与退避
   */
  async flush() {
    if (this._flushInProgress || this.eventQueue.length === 0) return
    this._flushInProgress = true
    const batch = this.eventQueue.splice(0, this.batchSize)
    const batchKey = batch.map(e => e.event_time + e.event_type).join('|')
    let attempt = this._retryCount.get(batchKey) || 0

    try {
      const response = await fetch(`${this.apiBase}/track/batch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(batch)
      })
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`)
      }
      this._retryCount.delete(batchKey)
    } catch (e) {
      console.warn('DineTracker: flush failed', e)
      attempt += 1
      if (attempt <= this.maxRetries) {
        this._retryCount.set(batchKey, attempt)
        const delay = Math.min(1000 * Math.pow(2, attempt - 1), 30000)
        setTimeout(() => {
          this.eventQueue.unshift(...batch)
          this._flushInProgress = false
          this.flush()
        }, delay)
        return
      } else {
        console.error('DineTracker: max retries exceeded, dropping batch')
        this._retryCount.delete(batchKey)
      }
    }
    this._flushInProgress = false
    if (this.eventQueue.length >= this.batchSize) {
      this.flush()
    }
  }

  /**
   * 初始化自动埋点
   */
  initAutoTrack() {
    this.patchHistory()
    this.trackClicks()
    this.trackDuration()
    this.trackScrollDepth()
    // 触发首次 PV
    this.track('page_view', { page_url: window.location.href })
  }

  /**
   * 拦截 pushState / replaceState 以捕获 SPA 路由变更
   */
  patchHistory() {
    const origPush = window.history.pushState
    const origReplace = window.history.replaceState
    const self = this
    window.history.pushState = function (...args) {
      origPush.apply(this, args)
      self._onRouteChange()
    }
    window.history.replaceState = function (...args) {
      origReplace.apply(this, args)
      self._onRouteChange()
    }
    window.addEventListener('popstate', () => {
      self._onRouteChange()
    })
  }

  _onRouteChange() {
    this.track('page_view', { page_url: window.location.href })
    this._pageEnterTime = Date.now()
  }

  /**
   * 监听元素点击（data-track-element / data-track-restaurant 属性）
   * 同时采集点击坐标、视口尺寸、元素XPath用于热力图分析
   */
  trackClicks() {
    document.addEventListener('click', (e) => {
      const target = e.target.closest('[data-track-element], [data-track-restaurant]')
      if (!target) return
      const data = {
        element_id: target.getAttribute('data-track-element') || '',
        restaurant_id: target.getAttribute('data-track-restaurant') || '',
        extra_data: {
          click_x: Math.round(e.pageX),
          click_y: Math.round(e.pageY),
          viewport_width: window.innerWidth,
          viewport_height: window.innerHeight,
          element_xpath: this.getElementXPath(target),
          scroll_y: Math.round(window.scrollY || window.pageYOffset)
        }
      }
      this.track('click', data)
    }, true)
  }

  /**
   * 生成元素的简短XPath标识（用于热力图区域分析）
   */
  getElementXPath(el) {
    if (!el || el.nodeType !== 1) return ''
    const parts = []
    let current = el
    while (current && current.nodeType === 1) {
      let tag = current.tagName.toLowerCase()
      if (current.id) {
        parts.unshift(tag + '#' + current.id)
        break
      }
      const siblings = current.parentNode ? Array.from(current.parentNode.children).filter(c => c.tagName === current.tagName) : []
      if (siblings.length > 1) {
        const idx = siblings.indexOf(current) + 1
        tag += '[' + idx + ']'
      }
      parts.unshift(tag)
      current = current.parentNode
    }
    return parts.join('/')
  }

  /**
   * 页面停留时长：beforeunload / visibilitychange
   */
  trackDuration() {
    const self = this
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'hidden') {
        const duration = Date.now() - self._pageEnterTime
        self.track('page_view', {
          page_url: window.location.href,
          duration_ms: duration
        })
      } else {
        self._pageEnterTime = Date.now()
      }
    })
    window.addEventListener('beforeunload', () => {
      const duration = Date.now() - self._pageEnterTime
      self.track('page_view', {
        page_url: window.location.href,
        duration_ms: duration
      })
      self.flush()
    })
  }

  /**
   * 滚动深度追踪
   */
  trackScrollDepth() {
    let maxDepth = 0
    let throttled = false
    const self = this
    window.addEventListener('scroll', () => {
      if (throttled) return
      throttled = true
      setTimeout(() => {
        throttled = false
        const scrollTop = window.scrollY || document.documentElement.scrollTop
        const docHeight = document.documentElement.scrollHeight - window.innerHeight
        const depth = docHeight > 0 ? Math.round((scrollTop / docHeight) * 100) : 0
        if (depth > maxDepth) {
          maxDepth = depth
          if (depth % 25 === 0) {
            self.track('scroll', {
              page_url: window.location.href,
              extra_data: { scroll_depth: depth, viewport_width: window.innerWidth, viewport_height: window.innerHeight }
            })
          }
        }
      }, 500)
    }, { passive: true })
  }

  /**
   * Format date to ISO string with exactly 3-digit milliseconds
   * e.g. "2026-06-15T12:30:45.123" (no trailing Z)
   */
  formatEventTime(date) {
    const pad = (n, len = 2) => String(n).padStart(len, '0')
    const ms = String(date.getMilliseconds()).padStart(3, '0')
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${ms}`
  }

  /**
   * 启动定时上报
   */
  startFlushTimer() {
    setInterval(() => {
      this.flush()
    }, this.flushInterval)
  }
}

export { DineTracker }
export default DineTracker
