import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { loginApi, registerApi } from '@/api/auth'
import { fetchProfileApi, updatePreferencesApi } from '@/api/user'

export const useUserStore = defineStore('user', () => {
  const token = ref(localStorage.getItem('dine_token') || '')
  const userId = ref(localStorage.getItem('dine_user_id') || '')
  const nickname = ref(localStorage.getItem('dine_nickname') || '')
  const city = ref(localStorage.getItem('dine_city') || '')
  const district = ref(localStorage.getItem('dine_district') || '')
  const preferences = ref([])

  const isLoggedIn = computed(() => !!token.value)

  async function login(phone, password) {
    const res = await loginApi({ phone, password })
    if (res.data.code === 0) {
      const data = res.data.data
      token.value = data.token
      userId.value = data.user_id
      nickname.value = data.nickname
      localStorage.setItem('dine_token', data.token)
      localStorage.setItem('dine_user_id', data.user_id)
      localStorage.setItem('dine_nickname', data.nickname)
      return true
    }
    return false
  }

  async function register(phone, password, nick, regCity, regDistrict) {
    const res = await registerApi({
      phone,
      password,
      nickname: nick,
      city: regCity,
      district: regDistrict
    })
    if (res.data.code === 0) {
      const data = res.data.data
      token.value = data.token
      userId.value = data.user_id
      nickname.value = nick
      localStorage.setItem('dine_token', data.token)
      localStorage.setItem('dine_user_id', data.user_id)
      localStorage.setItem('dine_nickname', nick)
      if (regCity) {
        city.value = regCity
        localStorage.setItem('dine_city', regCity)
      }
      if (regDistrict) {
        district.value = regDistrict
        localStorage.setItem('dine_district', regDistrict)
      }
      return true
    }
    return false
  }

  function logout() {
    token.value = ''
    userId.value = ''
    nickname.value = ''
    localStorage.removeItem('dine_token')
    localStorage.removeItem('dine_user_id')
    localStorage.removeItem('dine_nickname')
  }

  async function fetchProfile() {
    if (!token.value) return null
    const res = await fetchProfileApi()
    if (res.data.code === 0) {
      const data = res.data.data
      nickname.value = data.nickname || nickname.value
      city.value = data.city || city.value
      district.value = data.district || district.value
      preferences.value = data.preferences || []
      if (data.city) localStorage.setItem('dine_city', data.city)
      if (data.district) localStorage.setItem('dine_district', data.district)
      return data
    }
    return null
  }

  async function updatePreferences(prefs) {
    const res = await updatePreferencesApi(prefs)
    if (res.data.code === 0) {
      preferences.value = prefs
      return true
    }
    return false
  }

  return {
    token, userId, nickname, city, district, preferences, isLoggedIn,
    login, register, logout, fetchProfile, updatePreferences
  }
})
