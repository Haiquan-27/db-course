<template>
  <div class="campaign-list">
    <div class="page-header">
      <h2>广告投放管理</h2>
      <el-button type="primary" @click="$router.push('/admin/campaigns/new')">
        <el-icon><Plus /></el-icon>新建广告
      </el-button>
    </div>

    <el-card shadow="never" class="filter-card">
      <el-form :inline="true" :model="filters" size="default">
        <el-form-item label="状态">
          <el-select v-model="filters.status" placeholder="全部" clearable style="width:120px">
            <el-option label="投放中" :value="1" />
            <el-option label="已暂停" :value="0" />
          </el-select>
        </el-form-item>
        <el-form-item label="广告主">
          <el-select v-model="filters.advertiser_id" placeholder="全部" clearable style="width:160px">
            <el-option v-for="a in campaignStore.advertisers" :key="a.advertiser_id" :label="a.name" :value="a.advertiser_id" />
          </el-select>
        </el-form-item>
        <el-form-item>
          <el-button type="primary" @click="loadData">查询</el-button>
          <el-button @click="resetFilters">重置</el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <el-card shadow="never" class="table-card">
      <el-table
        :data="campaignStore.campaigns"
        v-loading="campaignStore.loading"
        stripe
        style="width:100%"
        @row-dblclick="(row) => $router.push(`/admin/campaigns/${row.campaign_id}/report`)"
      >
        <el-table-column label="广告名称" prop="title" min-width="160">
          <template #default="{ row }">
            <div class="campaign-title">{{ row.title }}</div>
          </template>
        </el-table-column>
        <el-table-column label="广告主" prop="advertiser_name" width="110" />
        <el-table-column label="目标人群" prop="crowd_name" min-width="140">
          <template #default="{ row }">
            <el-tag size="small" type="info" effect="plain">{{ row.crowd_name }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="预算(元)" prop="budget" width="120" align="right">
          <template #default="{ row }">
            {{ row.budget?.toLocaleString() ?? '-' }}
          </template>
        </el-table-column>
        <el-table-column label="状态" prop="status" width="90" align="center">
          <template #default="{ row }">
            <el-tag :type="row.status === 1 ? 'success' : 'info'" size="small">
              {{ row.status === 1 ? '投放中' : '已暂停' }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="CTR" prop="ctr" width="90" align="right">
          <template #default="{ row }">
            <span :style="{ color: (row.ctr ?? 0) > 3 ? '#67C23A' : '#E6A23C', fontWeight: 600 }">
              {{ (row.ctr ?? 0).toFixed(2) }}%
            </span>
          </template>
        </el-table-column>
        <el-table-column label="消耗(元)" prop="spend" width="110" align="right">
          <template #default="{ row }">
            {{ row.spend?.toLocaleString() ?? '-' }}
          </template>
        </el-table-column>
        <el-table-column label="创意类型" prop="content_type" width="90" align="center">
          <template #default="{ row }">
            <el-tag size="small" :type="row.content_type === 'video' ? 'danger' : 'primary'" effect="plain">
              {{ { text: '文字', image: '图片', video: '视频' }[row.content_type] || row.content_type }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="操作" width="180" fixed="right">
          <template #default="{ row }">
            <el-button size="small" type="primary" link @click="$router.push(`/admin/campaigns/${row.campaign_id}/report`)">
              报表
            </el-button>
            <el-button
              size="small"
              :type="row.status === 1 ? 'warning' : 'success'"
              link
              @click="toggleStatus(row)"
            >
              {{ row.status === 1 ? '暂停' : '恢复' }}
            </el-button>
          </template>
        </el-table-column>
      </el-table>

      <div class="pagination-wrap">
        <el-pagination
          v-model:current-page="page"
          v-model:page-size="pageSize"
          :total="campaignStore.total"
          :page-sizes="[10, 20, 50]"
          layout="total, sizes, prev, pager, next"
          @change="loadData"
        />
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { ref, reactive, onMounted } from 'vue'
import { Plus } from '@element-plus/icons-vue'
import { useCampaignStore } from '../../stores/campaign'
import { ElMessage, ElMessageBox } from 'element-plus'

const campaignStore = useCampaignStore()

const page = ref(1)
const pageSize = ref(10)

const filters = reactive({
  status: null,
  advertiser_id: null
})

function resetFilters() {
  filters.status = null
  filters.advertiser_id = null
  loadData()
}

async function loadData() {
  await campaignStore.fetchList({
    page: page.value,
    size: pageSize.value,
    ...filters
  })
}

async function toggleStatus(row) {
  try {
    await ElMessageBox.confirm(
      `确定${row.status === 1 ? '暂停' : '恢复'}投放"${row.title}"？`,
      '操作确认',
      { confirmButtonText: '确定', cancelButtonText: '取消', type: 'warning' }
    )
    const newStatus = row.status === 1 ? 0 : 1
    await campaignStore.updateStatus(row.campaign_id, newStatus)
    row.status = newStatus
    ElMessage.success(newStatus === 1 ? '已恢复投放' : '已暂停投放')
  } catch (e) {
    if (e !== 'cancel' && e !== 'close') {
      ElMessage.error('状态更新失败')
    }
  }
}

onMounted(() => {
  campaignStore.fetchAdvertisers()
  loadData()
})
</script>

<style scoped>
.campaign-list {
  max-width: 1400px;
}
.page-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 20px;
}
.page-header h2 {
  margin: 0;
  font-size: 22px;
  color: #303133;
}
.filter-card {
  margin-bottom: 16px;
  border-radius: 8px;
}
.table-card {
  border-radius: 8px;
}
.campaign-title {
  font-weight: 500;
  color: #303133;
}
.pagination-wrap {
  display: flex;
  justify-content: flex-end;
  margin-top: 16px;
}
</style>
