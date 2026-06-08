import { defineStore } from 'pinia'
import { ref } from 'vue'

export const useTrackerStore = defineStore('tracker', () => {
  const deviceId = ref('')
  const eventCount = ref(0)

  function initDeviceId(id) {
    deviceId.value = id
  }

  function incrementCount() {
    eventCount.value++
  }

  return { deviceId, eventCount, initDeviceId, incrementCount }
})
