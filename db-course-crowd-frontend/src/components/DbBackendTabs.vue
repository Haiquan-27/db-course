<template>
  <div class="db-backend-tabs-wrap">
    <el-popover
      placement="bottom-end"
      :width="420"
      trigger="click"
      popper-class="db-backend-tabs-popper"
    >
      <template #reference>
        <div class="db-backend-trigger" :class="`side-${dbBackendStore.currentSide}`">
          <el-icon :size="14"><Coin /></el-icon>
          <span class="trigger-label">
            <span class="trigger-group">{{ dbBackendStore.currentGroup.label }}</span>
            <span class="trigger-sep">·</span>
            <span class="trigger-side">
              {{ dbBackendStore.current.label }}
              <span class="trigger-side-icon">{{ sideIcon }}</span>
            </span>
          </span>
          <el-icon :size="12" class="trigger-arrow"><ArrowDown /></el-icon>
        </div>
      </template>

      <div class="tabs-panel">
        <div class="panel-title">
          <el-icon :size="14"><Coin /></el-icon>
          <span>数据库后端对比</span>
          <span class="panel-hint">3 组场景，每组快/慢两实现</span>
        </div>

        <!-- 组选择 (3 个 tab) -->
        <el-tabs
          v-model="activeTab"
          class="group-tabs"
          @tab-change="handleGroupChange"
        >
          <el-tab-pane
            v-for="g in DB_COMPARE_GROUPS"
            :key="g.key"
            :label="g.label"
            :name="g.key"
          >
            <div class="group-content">
              <!-- 当前 backend 在该组里的归属 (高亮当前选中的那一侧) -->
              <div class="side-row">
                <button
                  type="button"
                  class="side-btn side-fast"
                  :class="{ active: isSideActive(g.key, 'fast') }"
                  @click="selectSide(g, 'fast')"
                >
                  <div class="side-btn-head">
                    <span class="side-tag-fast">快 ⚡</span>
                    <span class="side-label">{{ g.fast.label }}</span>
                  </div>
                  <div class="side-desc">{{ g.fast.desc }}</div>
                </button>

                <span class="vs-chip">VS</span>

                <button
                  type="button"
                  class="side-btn side-slow"
                  :class="{ active: isSideActive(g.key, 'slow') }"
                  @click="selectSide(g, 'slow')"
                >
                  <div class="side-btn-head">
                    <span class="side-tag-slow">慢 🐢</span>
                    <span class="side-label">{{ g.slow.label }}</span>
                  </div>
                  <div class="side-desc">{{ g.slow.desc }}</div>
                </button>
              </div>
            </div>
          </el-tab-pane>
        </el-tabs>

        <div class="panel-footer">
          <span class="footer-current">
            当前：<strong>{{ dbBackendStore.current.label }}</strong>
            <span class="footer-current-desc">({{ dbBackendStore.current.desc }})</span>
          </span>
          <span class="footer-hint">填学生 ID 改该学生默认；留空改<code>公共默认</code>（老师/无前缀表）</span>
        </div>
      </div>
    </el-popover>
  </div>
</template>

<script setup>
import { ref, computed } from 'vue'
import { Coin, ArrowDown } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import { useDbBackendStore, DB_COMPARE_GROUPS } from '../stores/dbBackend'
import { useDashboardStore } from '../stores/dashboard'
import { useStudentIdStore } from '../stores/studentId'
import request from '../api/request'

const dbBackendStore = useDbBackendStore()
const dashboardStore = useDashboardStore()
const studentIdStore = useStudentIdStore()

// 组选择 v-model (与 store.activeGroup 双向)
const activeTab = ref(dbBackendStore.activeGroup)

// 当前 backend 在该组哪一侧 → 决定按钮高亮
function isSideActive(groupKey, side) {
  if (dbBackendStore.activeGroup !== groupKey) return false
  return dbBackendStore.currentSide === side
}

const sideIcon = computed(() => {
  if (dbBackendStore.currentSide === 'fast') return '⚡'
  if (dbBackendStore.currentSide === 'slow') return '🐢'
  return ''
})

// 切组：仅切 activeGroup，不动 backend
function handleGroupChange(key) {
  dbBackendStore.setActiveGroup(key)
}

// 在某组里点快/慢按钮：POST crowd-api 改该学生在该维度的默认 storage-backend。
// 请求拦截器自动带 X-Student-Id；crowd-api 据此路由后续请求 (Plan 1)。
// dbBackendStore.set 仅用于本地 UI 高亮，不再驱动路由。
const DIM_MAP = { crowd: 'crowd', graph: 'graph', ad: 'ad' }

async function selectSide(group, side) {
  const target = group[side].value
  const sid = studentIdStore.id
  const dim = DIM_MAP[group.key]
  // 留空学生 ID → request.js 不带 X-Student-Id → crowd-api 写【公共默认】后端
  // (老师/无前缀表)。填了 ID → 写该学生的默认后端。两种都支持，与压测页
  // (BenchmarkStress) 留空学生 ID = 压测老师公共表的语义一致。
  const scope = sid ? `学生 ${sid}` : '公共默认（老师/无前缀表）'
  try {
    await request.post('/admin/storage-default', { [dim]: target })
    dbBackendStore.set(target)
    dbBackendStore.setActiveGroup(group.key)
    activeTab.value = group.key
    ElMessage.success(`已把${scope}的 ${group.label} 默认改为 ${group[side].label}`)
    // 路由已生效，刷新仪表盘 (失败不阻塞 UI；错误已在 request.js 响应拦截器里提示)
    try {
      await dashboardStore.fetchStats()
    } catch (e) {}
  } catch (e) {
    ElMessage.error('切换失败')
  }
}
</script>

<style scoped>
.db-backend-tabs-wrap {
  display: flex;
  align-items: center;
}

/* 触发器 (替代原 db-backend-wrap) */
.db-backend-trigger {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  background: linear-gradient(135deg, rgba(64,158,255,0.06), rgba(64,158,255,0.02));
  border: 1px solid rgba(64,158,255,0.18);
  border-radius: 8px;
  cursor: pointer;
  color: #606266;
  font-size: 12px;
  font-weight: 500;
  transition: all 0.2s;
  user-select: none;
}
.db-backend-trigger:hover {
  border-color: rgba(64,158,255,0.4);
  background: linear-gradient(135deg, rgba(64,158,255,0.1), rgba(64,158,255,0.04));
}
.db-backend-trigger.side-fast {
  background: linear-gradient(135deg, rgba(103,194,58,0.08), rgba(103,194,58,0.02));
  border-color: rgba(103,194,58,0.25);
  color: #529b2e;
}
.db-backend-trigger.side-slow {
  background: linear-gradient(135deg, rgba(230,162,60,0.08), rgba(230,162,60,0.02));
  border-color: rgba(230,162,60,0.25);
  color: #b88230;
}

.trigger-label {
  display: flex;
  align-items: center;
  gap: 4px;
  white-space: nowrap;
}
.trigger-group {
  color: #909399;
  font-weight: 500;
}
.trigger-sep {
  color: #c0c4cc;
  margin: 0 2px;
}
.trigger-side {
  font-weight: 600;
  color: inherit;
}
.trigger-side-icon {
  margin-left: 2px;
}
.trigger-arrow {
  color: #909399;
}

/* 面板 */
.tabs-panel {
  font-size: 13px;
}

.panel-title {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 4px 4px 10px;
  border-bottom: 1px solid #ebeef5;
  margin-bottom: 4px;
  font-weight: 600;
  color: #303133;
}
.panel-hint {
  margin-left: auto;
  font-size: 11px;
  color: #909399;
  font-weight: 400;
}

.group-tabs :deep(.el-tabs__header) {
  margin: 0 0 12px;
}
.group-tabs :deep(.el-tabs__nav-wrap::after) {
  height: 1px;
}
.group-tabs :deep(.el-tabs__item) {
  font-size: 13px;
  height: 36px;
  padding: 0 14px;
}

.group-content {
  padding: 4px 2px 8px;
}

.side-row {
  display: flex;
  align-items: stretch;
  gap: 8px;
}

.side-btn {
  flex: 1;
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 10px 12px;
  border: 1px solid #dcdfe6;
  border-radius: 8px;
  background: #fff;
  cursor: pointer;
  text-align: left;
  transition: all 0.18s;
  font-family: inherit;
}
.side-btn:hover {
  border-color: #409EFF;
  background: #f5f9ff;
}
.side-btn.active {
  border-width: 2px;
  padding: 9px 11px;
}
.side-btn.side-fast.active {
  border-color: #67C23A;
  background: linear-gradient(135deg, rgba(103,194,58,0.08), rgba(103,194,58,0.02));
  box-shadow: 0 2px 8px rgba(103,194,58,0.18);
}
.side-btn.side-slow.active {
  border-color: #E6A23C;
  background: linear-gradient(135deg, rgba(230,162,60,0.08), rgba(230,162,60,0.02));
  box-shadow: 0 2px 8px rgba(230,162,60,0.18);
}

.side-btn-head {
  display: flex;
  align-items: center;
  gap: 6px;
}
.side-tag-fast,
.side-tag-slow {
  font-size: 10px;
  font-weight: 700;
  padding: 1px 6px;
  border-radius: 4px;
  letter-spacing: 0.3px;
}
.side-tag-fast {
  background: rgba(103,194,58,0.16);
  color: #529b2e;
}
.side-tag-slow {
  background: rgba(230,162,60,0.16);
  color: #b88230;
}
.side-label {
  font-size: 13px;
  font-weight: 600;
  color: #303133;
}
.side-desc {
  font-size: 11px;
  color: #909399;
  line-height: 1.4;
}

.vs-chip {
  align-self: center;
  font-size: 10px;
  font-weight: 700;
  color: #c0c4cc;
  background: #f5f7fa;
  padding: 2px 6px;
  border-radius: 10px;
  letter-spacing: 1px;
}

.panel-footer {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px dashed #ebeef5;
  font-size: 12px;
}
.footer-current {
  color: #606266;
}
.footer-current strong {
  color: #303133;
  margin: 0 2px;
}
.footer-current-desc {
  color: #909399;
}
.footer-hint {
  color: #909399;
  font-size: 11px;
}
.footer-hint code {
  background: #f5f7fa;
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
  color: #606266;
}
</style>
