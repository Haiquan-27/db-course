import { createRouter, createWebHistory } from 'vue-router'
import { useStorageConfigStore } from '@/stores/storageConfig'

const routes = [
  {
    path: '/select-backend',
    name: 'SelectBackend',
    component: () => import('@/components/SelectBackend.vue'),
    meta: { title: '选择后端', public: true }
  },
  {
    path: '/',
    name: 'Home',
    component: () => import('@/views/HomePage.vue'),
    meta: { title: '首页' }
  },
  {
    path: '/search',
    name: 'SearchResult',
    component: () => import('@/views/SearchResult.vue'),
    meta: { title: '搜索结果' }
  },
  {
    path: '/restaurant/:id',
    name: 'RestaurantDetail',
    component: () => import('@/views/RestaurantDetail.vue'),
    meta: { title: '餐厅详情' }
  },
  {
    path: '/dish/:id',
    name: 'DishDetail',
    component: () => import('@/views/DishDetail.vue'),
    meta: { title: '菜品详情' }
  },
  {
    path: '/order/confirm',
    name: 'OrderConfirm',
    component: () => import('@/views/OrderConfirm.vue'),
    meta: { title: '确认订单' }
  },
  {
    path: '/order/:id',
    name: 'OrderDetail',
    component: () => import('@/views/OrderDetail.vue'),
    meta: { title: '订单详情' }
  },
  {
    path: '/login',
    name: 'Login',
    component: () => import('@/views/LoginPage.vue'),
    meta: { title: '登录', public: true }
  },
  {
    path: '/register',
    name: 'Register',
    component: () => import('@/views/RegisterPage.vue'),
    meta: { title: '注册', public: true }
  },
  {
    path: '/profile',
    name: 'Profile',
    component: () => import('@/views/ProfilePage.vue'),
    meta: { title: '个人中心' }
  },
  {
    path: '/profile/orders',
    name: 'OrderHistory',
    component: () => import('@/views/OrderHistory.vue'),
    meta: { title: '订单历史' }
  },
  {
    path: '/cart',
    name: 'Cart',
    component: () => import('@/views/CartPage.vue'),
    meta: { title: '购物车' }
  }
]

const router = createRouter({
  history: createWebHistory(),
  routes
})

// 动态标题 + 后端选择守卫
// pinia 已在 main.js L14 `app.use(pinia)` 先于 L16 `app.use(router)` 注册，守卫内调 store 安全。
router.beforeEach((to, from, next) => {
  document.title = to.meta.title ? `${to.meta.title} - 美食点餐平台` : '美食点餐平台'
  const store = useStorageConfigStore()
  if (to.meta.public || to.name === 'SelectBackend') { next(); return }
  if (!store.isComplete) { next({ name: 'SelectBackend' }); return }
  next()
})

export default router
