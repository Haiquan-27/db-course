<template>
  <div class="campaign-report">
    <div class="page-header">
      <div>
        <h2>投放数据报表</h2>
        <p class="campaign-subtitle" v-if="campaign">{{ campaign.title }} — {{ campaign.advertiser_name }}</p>
      </div>
      <el-button @click="$router.back()">返回列表</el-button>
    </div>

    <!-- Stats Cards Row -->
    <el-row :gutter="16" class="stats-row">
      <el-col :span="4" v-for="stat in stats" :key="stat.label">
        <div class="stat-card-mini" :style="{ borderTopColor: stat.color }">
          <div class="stat-mini-label">{{ stat.label }}</div>
          <div class="stat-mini-value" :style="{ color: stat.color }">{{ stat.value }}</div>
          <div class="stat-mini-change" v-if="stat.change">
            <span :class="stat.change.startsWith('+') ? 'up' : 'down'">{{ stat.change }}</span>
          </div>
        </div>
      </el-col>
    </el-row>

    <!-- Charts Row -->
    <el-row :gutter="16">
      <el-col :span="14">
        <el-card shadow="never" class="chart-card">
          <template #header><span>每日投放数据趋势</span></template>
          <div class="chart-container">
            <VChart :option="dailyChartOption" autoresize class="chart-instance" />
          </div>
        </el-card>
      </el-col>
      <el-col :span="10">
        <el-card shadow="never" class="chart-card">
          <template #header><span>小时级投放分析</span></template>
          <div class="chart-container">
            <VChart :option="hourlyChartOption" autoresize class="chart-instance" />
          </div>
        </el-card>
      </el-col>
    </el-row>

    <!-- Campaign Info -->
    <el-card shadow="never" class="info-card" v-if="campaign">
      <template #header><span>投放信息</span></template>
      <el-descriptions :column="3" border size="small">
        <el-descriptions-item label="广告ID">{{ campaign.campaign_id }}</el-descriptions-item>
        <el-descriptions-item label="广告主">{{ campaign.advertiser_name }}</el-descriptions-item>
        <el-descriptions-item label="目标人群">{{ campaign.crowd_name }}</el-descriptions-item>
        <el-descriptions-item label="创意类型">{{ { text: '文字', image: '图片', video: '视频' }[campaign.content_type] }}</el-descriptions-item>
        <el-descriptions-item label="预算">{{ campaign.budget?.toLocaleString() }} 元</el-descriptions-item>
        <el-descriptions-item label="状态">
          <el-tag :type="campaign.status === 1 ? 'success' : 'info'" size="small">
            {{ campaign.status === 1 ? '投放中' : '已暂停' }}
          </el-tag>
        </el-descriptions-item>
        <el-descriptions-item label="开始时间">{{ formatTime(campaign.start_time) }}</el-descriptions-item>
        <el-descriptions-item label="结束时间">{{ formatTime(campaign.end_time) }}</el-descriptions-item>
        <el-descriptions-item label="已消耗">{{ campaign.spend?.toLocaleString() }} 元</el-descriptions-item>
      </el-descriptions>
    </el-card>
  </div>
</template>

<script setup>
import { ref, computed, onMounted } from 'vue'
import { useRoute } from 'vue-router'

const route = useRoute()
const campaignId = route.params.id

const campaign = ref(null)

const stats = ref([
  { label: '展示(Imp)', value: '1,250,000', color: '#409EFF', change: '+8.2%' },
  { label: '点击(Click)', value: '38,000', color: '#67C23A', change: '+12.5%' },
  { label: 'CTR', value: '3.04%', color: '#E6A23C', change: '+0.3%' },
  { label: '消耗(元)', value: '95,000', color: '#F56C6C', change: '+15.1%' },
  { label: '转化', value: '1,200', color: '#9A60B4', change: '+6.8%' },
  { label: 'ROI', value: '3.2x', color: '#5470C6', change: '+0.4x' }
])

// Find campaign from store or mock
import { useCampaignStore } from '../../stores/campaign'
const campaignStore = useCampaignStore()
onMounted(() => {
  if (campaignStore.campaigns.length === 0) {
    campaignStore.fetchList()
  }
  // Find in store or just create mock
  campaign.value = campaignStore.campaigns.find(c => c.campaign_id === campaignId) || {
    campaign_id: campaignId,
    advertiser_name: '海底捞',
    title: '火锅季满200减50',
    crowd_name: '晚餐辣味偏好人群',
    budget: 500000,
    status: 1,
    spend: 95000,
    content_type: 'image',
    start_time: '2026-06-01T00:00:00Z',
    end_time: '2026-06-30T23:59:59Z'
  }
})

function formatTime(t) {
  if (!t) return '--'
  return new Date(t).toLocaleString('zh-CN', { hour12: false })
}

// Mock daily data (last 7 days)
const dailyData = Array.from({ length: 7 }, (_, i) => {
  const date = new Date('2026-06-05')
  date.setDate(date.getDate() - (6 - i))
  return {
    date: `${date.getMonth() + 1}/${date.getDate()}`,
    impressions: Math.floor(900000 + Math.random() * 500000),
    clicks: Math.floor(28000 + Math.random() * 18000),
    orders: Math.floor(800 + Math.random() * 700)
  }
})

const dailyChartOption = computed(() => ({
  tooltip: {
    trigger: 'axis',
    backgroundColor: 'rgba(255,255,255,0.95)',
    borderWidth: 0
  },
  legend: {
    data: ['展示(万)', '点击(百)', '订单'],
    bottom: 0,
    icon: 'circle',
    itemWidth: 8,
    itemHeight: 8
  },
  grid: { left: 50, right: 20, top: 20, bottom: 40 },
  xAxis: {
    type: 'category',
    data: dailyData.map(d => d.date),
    axisLine: { lineStyle: { color: '#E4E7ED' } },
    axisLabel: { color: '#909399' }
  },
  yAxis: {
    type: 'value',
    splitLine: { lineStyle: { color: '#F2F3F5', type: 'dashed' } },
    axisLabel: { color: '#909399' }
  },
  series: [
    {
      name: '展示(万)',
      type: 'line',
      smooth: true,
      symbol: 'circle',
      symbolSize: 6,
      lineStyle: { width: 2, color: '#409EFF' },
      areaStyle: {
        color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [{ offset: 0, color: 'rgba(64,158,255,0.25)' }, { offset: 1, color: 'rgba(64,158,255,0.02)' }] }
      },
      data: dailyData.map(d => +(d.impressions / 10000).toFixed(1))
    },
    {
      name: '点击(百)',
      type: 'line',
      smooth: true,
      symbol: 'circle',
      symbolSize: 6,
      lineStyle: { width: 2, color: '#67C23A' },
      areaStyle: {
        color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [{ offset: 0, color: 'rgba(103,194,58,0.2)' }, { offset: 1, color: 'rgba(103,194,58,0.02)' }] }
      },
      data: dailyData.map(d => +(d.clicks / 100).toFixed(1))
    },
    {
      name: '订单',
      type: 'line',
      smooth: true,
      symbol: 'circle',
      symbolSize: 6,
      lineStyle: { width: 2, color: '#F56C6C' },
      data: dailyData.map(d => d.orders)
    }
  ]
}))

// Mock hourly data
const hourlyData = Array.from({ length: 24 }, (_, i) => ({
  hour: `${String(i).padStart(2, '0')}:00`,
  impressions: Math.floor(30000 + Math.random() * 80000 + (i >= 11 && i <= 13 ? 60000 : 0) + (i >= 17 && i <= 21 ? 90000 : 0)),
  clicks: Math.floor(800 + Math.random() * 3000 + (i >= 18 && i <= 20 ? 2000 : 0))
}))

const hourlyChartOption = computed(() => ({
  tooltip: {
    trigger: 'axis',
    axisPointer: { type: 'shadow' },
    backgroundColor: 'rgba(255,255,255,0.95)',
    borderWidth: 0
  },
  legend: {
    data: ['展示', '点击'],
    bottom: 0,
    icon: 'circle',
    itemWidth: 8,
    itemHeight: 8
  },
  grid: { left: 50, right: 20, top: 20, bottom: 40 },
  xAxis: {
    type: 'category',
    data: hourlyData.map(d => d.hour),
    axisLabel: { color: '#909399', rotate: 45, fontSize: 10 },
    axisLine: { lineStyle: { color: '#E4E7ED' } }
  },
  yAxis: {
    type: 'value',
    splitLine: { lineStyle: { color: '#F2F3F5', type: 'dashed' } },
    axisLabel: { color: '#909399' }
  },
  series: [
    {
      name: '展示',
      type: 'bar',
      barWidth: '35%',
      itemStyle: {
        color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [{ offset: 0, color: '#409EFF' }, { offset: 1, color: 'rgba(64,158,255,0.4)' }] },
        borderRadius: [4, 4, 0, 0]
      },
      data: hourlyData.map(d => d.impressions)
    },
    {
      name: '点击',
      type: 'bar',
      barWidth: '35%',
      itemStyle: {
        color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
          colorStops: [{ offset: 0, color: '#67C23A' }, { offset: 1, color: 'rgba(103,194,58,0.4)' }] },
        borderRadius: [4, 4, 0, 0]
      },
      data: hourlyData.map(d => d.clicks)
    }
  ]
}))
</script>

<style scoped>
.campaign-report {
  max-width: 1400px;
}
.page-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: 20px;
}
.page-header h2 {
  margin: 0 0 4px;
  font-size: 22px;
  color: #303133;
}
.campaign-subtitle {
  margin: 0;
  font-size: 14px;
  color: #909399;
}
.stats-row {
  margin-bottom: 16px;
}
.stat-card-mini {
  background: #fff;
  border-radius: 8px;
  padding: 16px;
  border-top: 3px solid #409EFF;
  box-shadow: 0 2px 8px rgba(0,0,0,0.04);
  transition: all 0.2s;
}
.stat-card-mini:hover {
  transform: translateY(-2px);
  box-shadow: 0 4px 16px rgba(0,0,0,0.08);
}
.stat-mini-label {
  font-size: 12px;
  color: #909399;
  margin-bottom: 6px;
}
.stat-mini-value {
  font-size: 20px;
  font-weight: 700;
}
.stat-mini-change {
  font-size: 11px;
  margin-top: 4px;
}
.stat-mini-change .up { color: #67C23A; }
.stat-mini-change .down { color: #F56C6C; }
.chart-card {
  border-radius: 8px;
  margin-bottom: 16px;
}
.chart-container {
  height: 320px;
}
.chart-instance {
  width: 100%;
  height: 100%;
}
.info-card {
  border-radius: 8px;
}
</style>
