# 菜品详情页 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`).

**Goal:** 新增菜品详情页 `/dish/:id`，HomePage 热门菜品 + RestaurantDetail 菜品卡点击进入详情（不再跳餐厅）。

**Architecture:** 后端 `getMenuItemDetail` + `cart.addItem` 已就绪，只做前端：`DishDetail.vue` NEW + router `/dish/:id` + 改两处点击。MenuItemCard 不改（按钮 `@click.stop` 已防冒泡），RestaurantDetail 在 `el-col` 加 @click。

**Tech Stack:** Vue 3 + Element Plus + Pinia + vue-router。

## Global Constraints

- 路由 `/dish/:id`，name `DishDetail`。
- DishDetail 用 `getMenuItemDetail(id)`（`@/api/menu`，已有）+ `cart.addItem`（`@/stores/cart`，已有）。
- image fallback `/img/dish/default.svg`（S3 已有，经 nginx /img/ → assets-svc）。
- HomePage `handleHotDishClick` 改跳 `/dish/:id`（保留 tracker 埋点）。
- RestaurantDetail 在 `el-col`（包 MenuItemCard）加 `@click="goToDish(dish)"`；MenuItemCard **不改**（加购按钮 `@click.stop` 阻止冒泡）。
- ApiResponse 解包：`res.data.code === 0` 时 `res.data.data` 为 VO。

---

## File Structure

| 文件 | 改动 |
|---|---|
| `db-course-dining-frontend/src/router/index.js` | 加 `/dish/:id` 路由 |
| `db-course-dining-frontend/src/views/DishDetail.vue` | NEW 详情页 |
| `db-course-dining-frontend/src/views/HomePage.vue` | `handleHotDishClick` 改跳 `/dish/:id` |
| `db-course-dining-frontend/src/views/RestaurantDetail.vue` | `el-col` 加 @click + `goToDish` |

---

## Task 1: DishDetail.vue + /dish/:id 路由

**Files:**
- Create: `db-course-dining-frontend/src/views/DishDetail.vue`
- Modify: `db-course-dining-frontend/src/router/index.js`

**Interfaces:**
- Consumes: `getMenuItemDetail(dishId)`（`@/api/menu`，返回 axios response，`.data.data` 为 MenuItemDetailVO）；`useCartStore().addItem(dish)`（已有）
- Produces: `/dish/:id` 路由可访问

- [ ] **Step 1: 新建 DishDetail.vue** — 创建 `db-course-dining-frontend/src/views/DishDetail.vue`：

```vue
<template>
  <div class="dish-detail" v-loading="loading">
    <div v-if="error" class="error-state">
      <el-empty :description="error" />
      <el-button @click="$router.back()">返回</el-button>
    </div>
    <template v-else-if="detail">
      <div class="detail-header">
        <el-button text @click="$router.back()">← 返回</el-button>
      </div>
      <div class="detail-content">
        <div class="dish-image">
          <el-image :src="detail.image_url || '/img/dish/default.svg'" fit="cover">
            <template #error>
              <div class="img-placeholder"><el-icon :size="40"><Bowl /></el-icon></div>
            </template>
          </el-image>
        </div>
        <div class="dish-info">
          <h1 class="dish-name">
            {{ detail.name }}
            <el-tag v-if="detail.is_recommended" type="danger" size="small">招牌</el-tag>
          </h1>
          <div class="dish-price-row">
            <span class="price">¥{{ detail.price }}</span>
            <span v-if="detail.original_price && detail.original_price > detail.price" class="original-price">¥{{ detail.original_price }}</span>
          </div>
          <p class="dish-desc" v-if="detail.description">{{ detail.description }}</p>
          <div class="dish-tags" v-if="tagList.length || tasteList.length || detail.cuisine_tag">
            <el-tag v-for="t in tagList" :key="'t'+t" size="small" type="info">{{ t }}</el-tag>
            <el-tag v-if="detail.cuisine_tag" size="small">{{ detail.cuisine_tag }}</el-tag>
            <el-tag v-for="t in tasteList" :key="'k'+t" size="small" type="warning">{{ t }}</el-tag>
          </div>
          <div class="dish-stats">
            <span v-if="detail.sales_count !== undefined && detail.sales_count !== null">已售 {{ detail.sales_count }}</span>
            <span v-if="detail.like_count !== undefined && detail.like_count !== null">{{ detail.like_count }} 赞</span>
          </div>
          <div class="dish-restaurant" v-if="detail.restaurant_id">
            <el-button text type="primary" @click="goToRestaurant">查看所属餐厅 →</el-button>
          </div>
          <div class="dish-action">
            <el-button type="primary" size="large" :disabled="detail.is_available === false" @click="addToCart">加入购物车</el-button>
          </div>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, computed, onMounted } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Bowl } from '@element-plus/icons-vue'
import { getMenuItemDetail } from '@/api/menu'
import { useCartStore } from '@/stores/cart'

const route = useRoute()
const router = useRouter()
const cart = useCartStore()
const detail = ref(null)
const loading = ref(true)
const error = ref('')

const tagList = computed(() => detail.value?.tags ? detail.value.tags.split(',').filter(Boolean) : [])
const tasteList = computed(() => detail.value?.taste_tags ? detail.value.taste_tags.split(',').filter(Boolean) : [])

async function loadDetail() {
  loading.value = true
  error.value = ''
  try {
    const res = await getMenuItemDetail(route.params.id)
    if (res.data.code === 0 && res.data.data) detail.value = res.data.data
    else error.value = res.data.msg || '菜品不存在'
  } catch (e) {
    error.value = '加载失败'
  } finally {
    loading.value = false
  }
}

function addToCart() {
  cart.addItem(detail.value)
  ElMessage.success('已加入购物车')
}

function goToRestaurant() {
  if (detail.value?.restaurant_id) router.push(`/restaurant/${detail.value.restaurant_id}`)
}

onMounted(loadDetail)
</script>

<style scoped>
.dish-detail { max-width: 900px; margin: 0 auto; padding: 20px; }
.error-state { text-align: center; padding: 40px; }
.detail-header { margin-bottom: 12px; }
.detail-content { display: flex; gap: 24px; }
.dish-image { width: 360px; height: 360px; flex-shrink: 0; border-radius: 12px; overflow: hidden; }
.dish-image .el-image, .img-placeholder { width: 100%; height: 100%; }
.img-placeholder { background: #f5f5f5; display: flex; align-items: center; justify-content: center; color: #ccc; }
.dish-info { flex: 1; min-width: 0; }
.dish-name { font-size: 24px; margin: 0 0 12px; display: flex; align-items: center; gap: 8px; }
.dish-price-row { margin-bottom: 16px; }
.price { font-size: 28px; font-weight: 700; color: #e74c3c; }
.original-price { font-size: 16px; color: #999; text-decoration: line-through; margin-left: 8px; }
.dish-desc { color: #666; line-height: 1.6; margin-bottom: 16px; }
.dish-tags { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 12px; }
.dish-stats { color: #999; font-size: 13px; margin-bottom: 16px; display: flex; gap: 16px; }
.dish-restaurant { margin-bottom: 20px; }
@media (max-width: 768px) {
  .detail-content { flex-direction: column; }
  .dish-image { width: 100%; height: 240px; }
}
</style>
```

- [ ] **Step 2: router 加路由** — `db-course-dining-frontend/src/router/index.js`，在 `/restaurant/:id` 路由之后加：

```js
  {
    path: '/dish/:id',
    name: 'DishDetail',
    component: () => import('@/views/DishDetail.vue'),
    meta: { title: '菜品详情' }
  },
```

- [ ] **Step 3: build 验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: build 成功，无 Vue 编译错误（ERESOLVE 先 `npm install --legacy-peer-deps`）。

- [ ] **Step 4: Commit**

```bash
git add db-course-dining-frontend/src/views/DishDetail.vue db-course-dining-frontend/src/router/index.js
git commit -m "feat(dining-fe): 菜品详情页 DishDetail.vue + /dish/:id 路由"
```

---

## Task 2: 改两处点击跳详情

**Files:**
- Modify: `db-course-dining-frontend/src/views/HomePage.vue`（`handleHotDishClick`）
- Modify: `db-course-dining-frontend/src/views/RestaurantDetail.vue`（`el-col` 加 @click + `goToDish`）

**Interfaces:**
- Produces: HomePage 热门菜品 + RestaurantDetail 菜品卡点击 → `/dish/:id`

- [ ] **Step 1: HomePage handleHotDishClick 改** — `HomePage.vue`，把现有 `handleHotDishClick` 函数体里的跳转分支替换（保留 tracker 埋点）：

现有代码（替换前）：
```js
  const restaurantId = dish.restaurant_id || dish.restaurantId
  if (restaurantId) {
    router.push(`/restaurant/${restaurantId}`)
  } else {
    ElMessage.info('暂无餐厅详情')
  }
```

替换为：
```js
  const dishId = dish.dish_id || dish.id
  if (dishId) {
    router.push(`/dish/${dishId}`)
  } else {
    ElMessage.info('暂无菜品详情')
  }
```

- [ ] **Step 2: RestaurantDetail el-col 加 @click** — `RestaurantDetail.vue`，给渲染 MenuItemCard 的 `<el-col>` 加 `@click`：

现有（约 line 66-73）：
```html
                <el-col
                  v-for="dish in getDishesByCategory(cat.category_id || cat.id)"
                  :key="dish.dish_id || dish.id"
                  :xs="24"
                  :sm="12"
                  :md="8"
                  style="margin-bottom: 12px"
                >
```

加一行 `@click="goToDish(dish)"`（在 style 后）：
```html
                <el-col
                  v-for="dish in getDishesByCategory(cat.category_id || cat.id)"
                  :key="dish.dish_id || dish.id"
                  :xs="24"
                  :sm="12"
                  :md="8"
                  style="margin-bottom: 12px"
                  @click="goToDish(dish)"
                >
```

- [ ] **Step 3: RestaurantDetail 加 goToDish 方法** — 在 `<script setup>` 里（其它 router 用法旁，如 `goToRestaurant` 附近）加：

```js
function goToDish(dish) {
  const id = dish.dish_id || dish.id
  if (id) router.push(`/dish/${id}`)
}
```

（确认 script setup 已 import `useRouter` 且有 `const router = useRouter()`——RestaurantDetail 已有 `goToRestaurant` 用 router，所以已就绪。）

- [ ] **Step 4: build 验证**

Run: `cd db-course-dining-frontend && npm run build`
Expected: build 成功，无编译错误。

- [ ] **Step 5: Commit**

```bash
git add db-course-dining-frontend/src/views/HomePage.vue db-course-dining-frontend/src/views/RestaurantDetail.vue
git commit -m "feat(dining-fe): 热门菜品 + 餐厅菜品卡点击跳菜品详情页"
```

---

## Task 3: 端到端验证（部署 + 浏览器）

> 不写代码。需部署 dining-frontend。

- [ ] **Step 1: 合并 + CI package**

合并 `docs/spec-dish-detail-page` → master（MR）。master CI 自动 build + `dining-frontend-image`，等 pipeline `manual`。

- [ ] **Step 2: deploy dining-frontend**

```bash
export KUBECONFIG=/home/xmg333/db-course/teacher.yaml
SHA=<merge short sha>
kubectl -n bigdata-infra-mxk set image deployment/dining-frontend dining-frontend=harbor.bbt.sspu.edu.cn/sspu/dining-frontend:$SHA
kubectl -n bigdata-infra-mxk rollout status deployment/dining-frontend --timeout=180s
```

- [ ] **Step 3: 浏览器验证（playwright http）**

打开 `http://dine.cdp.bbt.sspu.edu.cn/`，过守卫进主页：
- 热门菜品点击 → URL 变 `/dish/:id` → 显示详情（图/名/价/描述/标签/销量）
- 详情页「加入购物车」→ 购物车 +1
- 详情页「查看所属餐厅」→ `/restaurant/:id`
- 进餐厅详情 → 菜品卡点击 → `/dish/:id`（加购按钮仍能加购，不跳转）

---

## Self-Review

**1. Spec coverage**：§3.1 路由 → Task 1 Step 2 ✓；§3.2 DishDetail → Task 1 Step 1 ✓；§3.3 HomePage handleHotDishClick → Task 2 Step 1 ✓；§3.3 RestaurantDetail → Task 2 Step 2/3 ✓；§3.4 数据流 → DishDetail loadDetail + addToCart + goToRestaurant ✓；§4 验证 → Task 3 ✓。

**2. Placeholder scan**：无 TBD；每个 code step 含完整代码；命令含 expected ✓。

**3. Type consistency**：`/dish/:id` 路由（Task 1）+ HomePage/RestaurantDetail push（Task 2）一致 ✓；`dish.dish_id || dish.id`（Task 2 两处）一致 ✓；`getMenuItemDetail`（Task 1 用，menu.js 已有）一致 ✓；`cart.addItem`（已有）一致 ✓。

无问题，计划可执行。
