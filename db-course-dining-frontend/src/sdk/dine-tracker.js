/**
 * DineTracker — 前端埋点 SDK
 * 自动捕获 PV / 点击 / 停留时长 / 滚动深度
 * 支持批量上报与定时刷新、会话管理、来源归因、错误追踪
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
    this._sessionTimeout = 30 * 60 * 1000 // 30 minutes
    this._headersProvider = options.headersProvider || null

    // Device/OS detection
    this._deviceType = this.detectDeviceType()
    this._osType = this.detectOsType()

    // City/district from localStorage
    this._city = localStorage.getItem('dine_city') || ''
    this._district = localStorage.getItem('dine_district') || ''

    // Session management
    this._sessionId = this._initSession()

    // Referrer and UTM tracking
    this._referrer = document.referrer || ''
    this._utmSource = sessionStorage.getItem('dine_utm_source') || ''
    this._utmMedium = sessionStorage.getItem('dine_utm_medium') || ''
    this._utmCampaign = sessionStorage.getItem('dine_utm_campaign') || ''
    this._captureUtmParams()

    // Initialize
    this.getOrCreateDeviceId().then(() => {
      if (this.autoTrack) {
        this.initAutoTrack()
      }
      this.startFlushTimer()
    })
  }

  // ========== Session management ==========

  _initSession() {
    const storedId = sessionStorage.getItem('dine_session_id')
    const storedTs = sessionStorage.getItem('dine_session_ts')
    if (storedId && storedTs && (Date.now() - parseInt(storedTs, 10)) < this._sessionTimeout) {
      this._sessionLastActivity = parseInt(storedTs, 10)
      return storedId
    }
    return this._createNewSession()
  }

  _createNewSession() {
    const id = 'sess_' + Date.now().toString(36) + '_' + Math.random().toString(36).substr(2, 9)
    sessionStorage.setItem('dine_session_id', id)
    sessionStorage.setItem('dine_session_ts', String(Date.now()))
    this._sessionLastActivity = Date.now()
    return id
  }

  _checkSession() {
    if (Date.now() - this._sessionLastActivity > this._sessionTimeout) {
      this._sessionId = this._createNewSession()
    }
    this._sessionLastActivity = Date.now()
    sessionStorage.setItem('dine_session_ts', String(this._sessionLastActivity))
  }

  // ========== UTM tracking ==========

  _captureUtmParams() {
    const params = new URLSearchParams(window.location.search)
    const utmSource = params.get('utm_source')
    const utmMedium = params.get('utm_medium')
    const utmCampaign = params.get('utm_campaign')
    if (utmSource) {
      this._utmSource = utmSource
      sessionStorage.setItem('dine_utm_source', utmSource)
    }
    if (utmMedium) {
      this._utmMedium = utmMedium
      sessionStorage.setItem('dine_utm_medium', utmMedium)
    }
    if (utmCampaign) {
      this._utmCampaign = utmCampaign
      sessionStorage.setItem('dine_utm_campaign', utmCampaign)
    }
  }

  // ========== Device ID ==========

  async getOrCreateDeviceId() {
    let deviceId = localStorage.getItem('dine_device_id')
    if (deviceId) {
      this._deviceId = deviceId
      return deviceId
    }
    try {
      const response = await fetch(`${this.apiBase}/track/device-id`, {
        headers: { 'Content-Type': 'application/json', ...this._extraHeaders() }
      })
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
    deviceId = 'd_local_' + Date.now().toString(36) + Math.random().toString(36).substr(2, 6)
    localStorage.setItem('dine_device_id', deviceId)
    this._deviceId = deviceId
    return deviceId
  }

  // ========== User / City helpers ==========

  getUserId() {
    return localStorage.getItem('dine_token') ? (localStorage.getItem('dine_user_id') || '') : ''
  }

  setUserId(userId) {
    this.userId = userId || ''
  }

  setHeadersProvider(fn) {
    this._headersProvider = typeof fn === 'function' ? fn : null
  }

  _extraHeaders() {
    try {
      return this._headersProvider?.() || {}
    } catch (e) {
      return {}
    }
  }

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

  // ========== Device detection ==========

  detectDeviceType() {
    const ua = navigator.userAgent
    if (/Mobile|Android|iPhone|iPad|iPod/i.test(ua)) return 'mobile'
    if (/Tablet|iPad/i.test(ua)) return 'tablet'
    return 'desktop'
  }

  detectOsType() {
    const ua = navigator.userAgent
    if (/iPhone|iPad|iPod/i.test(ua)) return 'ios'
    if (/Android/i.test(ua)) return 'android'
    if (/Windows/i.test(ua)) return 'windows'
    if (/Mac/i.test(ua)) return 'mac'
    if (/Linux/i.test(ua)) return 'linux'
    return 'unknown'
  }

  // ========== Core track method ==========

  track(eventType, data = {}) {
    if (!this._deviceId) {
      console.warn('DineTracker: deviceId not ready')
      return
    }
    this._checkSession()
    if (this.eventQueue.length >= this.maxQueueSize) {
      console.warn('DineTracker: queue full, dropping oldest event')
      this.eventQueue.shift()
    }
    const event = {
      device_id: this._deviceId,
      user_id: this.userId || data.user_id || '',
      session_id: this._sessionId,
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
      event_time: this.formatEventTime(new Date()),
      referrer: data.referrer !== undefined ? data.referrer : this._referrer,
      utm_source: data.utm_source !== undefined ? data.utm_source : this._utmSource,
      utm_medium: data.utm_medium !== undefined ? data.utm_medium : this._utmMedium,
      utm_campaign: data.utm_campaign !== undefined ? data.utm_campaign : this._utmCampaign
    }
    this.eventQueue.push(event)
    if (this.eventQueue.length >= this.batchSize) {
      this.flush()
    }
  }

  // ========== Convenience methods for behavioral events ==========

  trackAddToCart(data = {}) {
    this.track('add_to_cart', {
      element_id: data.element_id || 'add_to_cart',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        dish_id: data.dish_id || '',
        dish_name: data.dish_name || '',
        quantity: data.quantity || 1,
        price: data.price || 0,
        ...data.extra_data
      }
    })
  }

  trackRemoveFromCart(data = {}) {
    this.track('remove_from_cart', {
      element_id: data.element_id || 'remove_from_cart',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        dish_id: data.dish_id || '',
        dish_name: data.dish_name || '',
        ...data.extra_data
      }
    })
  }

  trackCartView(data = {}) {
    this.track('cart_view', {
      element_id: 'cart_view',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        item_count: data.item_count || 0,
        total_amount: data.total_amount || 0,
        ...data.extra_data
      }
    })
  }

  trackFilterChange(data = {}) {
    this.track('filter_change', {
      element_id: data.element_id || 'filter_change',
      extra_data: {
        filter_type: data.filter_type || '',
        filter_value: data.filter_value || '',
        cuisine: data.cuisine || '',
        price_level: data.price_level || '',
        district: data.district || '',
        ...data.extra_data
      }
    })
  }

  trackShare(data = {}) {
    this.track('share', {
      element_id: data.element_id || 'share',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        share_target: data.share_target || '',
        ...data.extra_data
      }
    })
  }

  trackFavorites(data = {}) {
    this.track('favorites', {
      element_id: data.element_id || 'favorites',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        action: data.action || 'add',
        ...data.extra_data
      }
    })
  }

  trackMenuTabSwitch(data = {}) {
    this.track('menu_tab_switch', {
      element_id: data.element_id || 'menu_tab_switch',
      restaurant_id: data.restaurant_id || '',
      extra_data: {
        tab_name: data.tab_name || '',
        ...data.extra_data
      }
    })
  }

  // ========== Batch flush with retry ==========

  async flush() {
    if (this._flushInProgress || this.eventQueue.length === 0) return
    this._flushInProgress = true
    const batch = this.eventQueue.splice(0, this.batchSize)
    const batchKey = batch.map(e => e.event_time + e.event_type).join('|')
    let attempt = this._retryCount.get(batchKey) || 0

    try {
      const response = await fetch(`${this.apiBase}/track/batch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...this._extraHeaders() },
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

  // ========== Auto-tracking ==========

  initAutoTrack() {
    this.patchHistory()
    this.trackClicks()
    this.trackDuration()
    this.trackScrollDepth()
    this.trackErrors()
    this.track('page_view', { page_url: window.location.href })
  }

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
      this.flush()
    })
  }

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
   * Error tracking: capture JS runtime errors and unhandled promise rejections
   */
  trackErrors() {
    const self = this
    window.addEventListener('error', (e) => {
      self.track('js_error', {
        extra_data: {
          message: e.message || '',
          filename: e.filename || '',
          lineno: e.lineno || 0,
          colno: e.colno || 0,
          type: 'runtime'
        }
      })
    }, true)
    window.addEventListener('unhandledrejection', (e) => {
      self.track('js_error', {
        extra_data: {
          type: 'promise_rejection',
          reason: String(e.reason || '')
        }
      })
    })
  }

  // ========== Utility ==========

  formatEventTime(date) {
    const pad = (n, len = 2) => String(n).padStart(len, '0')
    const ms = String(date.getMilliseconds()).padStart(3, '0')
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${ms}`
  }

  startFlushTimer() {
    setInterval(() => {
      this.flush()
    }, this.flushInterval)
  }
}

export { DineTracker }
export default DineTracker
