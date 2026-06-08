import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import { createOrderApi } from '@/api/order'

export const useCartStore = defineStore('cart', () => {
  const items = ref([])
  const restaurantId = ref('')
  const restaurantName = ref('')

  const totalAmount = computed(() => {
    return items.value.reduce((sum, item) => sum + item.price * item.quantity, 0)
  })

  const itemCount = computed(() => {
    return items.value.reduce((sum, item) => sum + item.quantity, 0)
  })

  function addItem(dish) {
    if (restaurantId.value && restaurantId.value !== dish.restaurant_id) {
      // 不同餐厅清空
      clearCart()
    }
    restaurantId.value = dish.restaurant_id
    restaurantName.value = dish.restaurant_name || ''
    const existing = items.value.find(i => i.dish_id === dish.dish_id && i.sku_id === (dish.sku_id || ''))
    if (existing) {
      existing.quantity++
    } else {
      items.value.push({
        dish_id: dish.dish_id,
        dish_name: dish.name || dish.dish_name,
        sku_id: dish.sku_id || '',
        spec_desc: dish.spec_desc || '',
        price: dish.price,
        quantity: 1,
        image_url: dish.image_url || ''
      })
    }
  }

  function removeItem(dishId, skuId) {
    const idx = items.value.findIndex(i => i.dish_id === dishId && i.sku_id === (skuId || ''))
    if (idx === -1) return
    if (items.value[idx].quantity > 1) {
      items.value[idx].quantity--
    } else {
      items.value.splice(idx, 1)
    }
    if (items.value.length === 0) {
      restaurantId.value = ''
      restaurantName.value = ''
    }
  }

  function clearCart() {
    items.value = []
    restaurantId.value = ''
    restaurantName.value = ''
  }

  async function checkout(remark, deviceId) {
    const payload = {
      restaurant_id: restaurantId.value,
      device_id: deviceId,
      items: items.value.map(i => ({
        dish_id: i.dish_id,
        sku_id: i.sku_id || undefined,
        quantity: i.quantity
      })),
      remark: remark || ''
    }
    const res = await createOrderApi(payload)
    if (res.data.code === 0) {
      clearCart()
      return res.data.data
    }
    throw new Error(res.data.message || '下单失败')
  }

  return { items, restaurantId, restaurantName, totalAmount, itemCount, addItem, removeItem, clearCart, checkout }
})
