# 菜品详情页

> 设计日期：2026-07-05
> 范围：dining-frontend 新增菜品详情页 + 改点击跳转
> 目标：热门菜品 / 餐厅内菜品点击进入菜品详情页（图/名/价/描述/标签/销量 + 加购 + 跳餐厅），而非直接跳餐厅。

---

## 1. 背景与动机

当前 HomePage 热门菜品点击 `handleHotDishClick` → `router.push('/restaurant/:restaurantId')`（跳餐厅），RestaurantDetail 内菜品卡片（MenuItemCard）只加购不跳转。**没有菜品详情页**——菜品本身没有独立详情。

但后端**已就绪**：
- `MenuController @GetMapping("/items/{dishId}")` → `MenuItemDetailVO`（name/price/original_price/description/tags/taste_tags/cuisine_tag/sales_count/like_count/is_recommended/is_available/image_url/restaurant_id/skus）
- 前端 `api/menu.js` 的 `getMenuItemDetail(dishId)` 已封装
- `cart.addItem(dish)` 加购 API 已有

所以只需前端补详情页 + 路由 + 改两处点击。

## 2. 目标 / 非目标

### 目标
1. 新增 `DishDetail.vue`，展示菜品详情（MenuItemDetailVO 主要字段）。
2. 路由 `/dish/:id`。
3. HomePage 热门菜品点击 → `/dish/:dishId`（不再跳餐厅）。
4. RestaurantDetail 菜品卡片点击 → `/dish/:dishId`（一致性）。
5. 详情页：加购（cart.addItem）+ 跳餐厅链接（`/restaurant/:restaurant_id`）。

### 非目标（YAGNI）
- 规格 SKU 选择（MenuItemDetailVO.skus）——后续按需。
- 菜品评价/评论——无后端。
- 菜品相似推荐——后续。

## 3. 设计

### 3.1 路由
`router/index.js` 加：
```js
{ path: '/dish/:id', name: 'DishDetail', component: () => import('@/views/DishDetail.vue'), meta: { title: '菜品详情' } }
```

### 3.2 `DishDetail.vue`（NEW）
- `onMounted` → `getMenuItemDetail(route.params.id)` → 渲染 MenuItemDetailVO
- 展示：
  - 大图（`image_url || '/img/dish/default.svg'`）
  - 名 + is_recommended 徽标
  - 价（`price`）+ 原价划线（`original_price`，若 > price）
  - 描述（`description`）
  - tags / taste_tags / cuisine_tag（el-tag）
  - sales_count / like_count
  - 所属餐厅链接（`/restaurant/:restaurant_id`）
  - 加购按钮（`cart.addItem(detail)`）
- loading / error / 不存在态

### 3.3 改点击
- `HomePage.vue handleHotDishClick(dish)`：改 `router.push('/dish/' + (dish.dish_id||dish.id))`（移除跳餐厅逻辑，保留 track 埋点）
- `RestaurantDetail.vue`：MenuItemCard 加 `@click="goToDish(dish)"` → `router.push('/dish/'+dish.dish_id)`（注意 MenuItemCard 已有 `@click.stop` 的加购/移除按钮，菜品卡整体点击跳详情，按钮 stop 冒泡）

### 3.4 数据流
```
HomePage 热门菜品 click → /dish/:dishId
RestaurantDetail 菜品卡 click → /dish/:dishId
DishDetail mounted → getMenuItemDetail(id) → MenuItemDetailVO → 渲染
  → 加购：cart.addItem(detail)
  → 跳餐厅：/restaurant/:restaurant_id
```

## 4. 验证

- HomePage 热门菜品点击 → URL `/dish/:id` → 显示详情（图/名/价/描述/标签/销量）
- RestaurantDetail 菜品卡点击 → `/dish/:id`（加购按钮仍能加购，不跳转）
- 详情页加购 → 购物车数字 +1
- 详情页「所属餐厅」链接 → `/restaurant/:id`
- 不存在的 dishId → 友好错误态

## 5. 改动文件清单

| 文件 | 改动 |
|---|---|
| `db-course-dining-frontend/src/router/index.js` | 加 `/dish/:id` 路由 |
| `db-course-dining-frontend/src/views/DishDetail.vue` | NEW 详情页 |
| `db-course-dining-frontend/src/views/HomePage.vue` | `handleHotDishClick` 改跳 `/dish/:id` |
| `db-course-dining-frontend/src/views/RestaurantDetail.vue` | MenuItemCard 点击跳 `/dish/:id` |

## 6. 相关文档
- 前端后端切换 UI：[`architecture/frontend-backend-switch.md`](../../architecture/frontend-backend-switch.md)
