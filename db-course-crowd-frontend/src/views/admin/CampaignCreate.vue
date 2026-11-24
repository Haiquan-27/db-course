<template>
  <div class="campaign-create">
    <div class="page-header">
      <h2>创建广告投放</h2>
    </div>

    <el-card shadow="never" class="form-card">
      <el-form
        ref="formRef"
        :model="form"
        :rules="rules"
        label-width="120px"
        label-position="left"
        size="large"
      >
        <el-form-item label="广告主" prop="advertiser_id">
          <el-select v-model="form.advertiser_id" placeholder="请选择广告主" style="width:300px">
            <el-option
              v-for="a in campaignStore.advertisers"
              :key="a.advertiser_id"
              :label="a.name"
              :value="a.advertiser_id"
            />
          </el-select>
        </el-form-item>

        <el-form-item label="广告标题" prop="title">
          <el-input v-model="form.title" placeholder="输入广告标题" maxlength="128" show-word-limit style="width:500px" />
        </el-form-item>

        <el-form-item label="目标人群" prop="crowd_id">
          <CrowdSelector v-model="selectedCrowd" placeholder="请选择目标人群包" style="width:500px" />
        </el-form-item>

        <el-form-item label="创意类型" prop="content_type">
          <el-radio-group v-model="form.content_type">
            <el-radio label="text">文字</el-radio>
            <el-radio label="image">图片</el-radio>
            <el-radio label="video">视频</el-radio>
          </el-radio-group>
        </el-form-item>

        <el-form-item label="投放预算(元)" prop="budget">
          <el-input-number
            v-model="form.budget"
            :min="1000"
            :max="10000000"
            :step="10000"
            style="width:300px"
          />
          <span class="form-hint">预算范围: 1,000 ~ 10,000,000 元</span>
        </el-form-item>

        <el-form-item label="开始时间" prop="start_time">
          <el-date-picker
            v-model="form.start_time"
            type="datetime"
            placeholder="选择开始时间"
            value-format="YYYY-MM-DD HH:mm:ss"
            style="width:300px"
          />
        </el-form-item>

        <el-form-item label="结束时间" prop="end_time">
          <el-date-picker
            v-model="form.end_time"
            type="datetime"
            placeholder="选择结束时间"
            value-format="YYYY-MM-DD HH:mm:ss"
            style="width:300px"
          />
        </el-form-item>

        <el-form-item>
          <el-button type="primary" :loading="submitting" :disabled="!hasAdvertisers" @click="handleSubmit">
            创建投放
          </el-button>
          <el-button @click="$router.back()">取消</el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <el-card shadow="never" class="preview-card" v-if="selectedCrowd">
      <template #header>
        <span>已选人群包预览</span>
      </template>
      <div class="preview-detail">
        <div class="preview-item">
          <span class="preview-label">人群包</span>
          <span class="preview-value">{{ selectedCrowd.name }}</span>
        </div>
        <div class="preview-item">
          <span class="preview-label">ID</span>
          <span class="preview-value code">{{ selectedCrowd.crowd_id }}</span>
        </div>
        <div class="preview-item">
          <span class="preview-label">用户量</span>
          <!-- 原来一律 (user_count/10000).toFixed(0) + '万'：几千人的人群包会显示成
               「0万」，看着像人群包是空的。小于是十万的按人显示，够大了再换万。 -->
          <span class="preview-value">{{ formatCount(selectedCrowd.user_count) }}</span>
        </div>
        <div class="preview-item">
          <span class="preview-label">存储后端</span>
          <el-tag size="small" :type="selectedCrowd.storage_type === 'hbase' ? 'success' : 'warning'">
            {{ selectedCrowd.storage_type?.toUpperCase() }}
          </el-tag>
        </div>
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { ref, reactive, onMounted, watch, computed } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { useCampaignStore } from '../../stores/campaign'
import CrowdSelector from '../../components/CrowdSelector.vue'

const router = useRouter()

// 人群包人数：1 万以下直接给人，免得几千人显示成「0万」。
function formatCount(n) {
  const v = Number(n || 0)
  return v >= 10000 ? (v / 10000).toFixed(1) + '万' : v.toLocaleString() + '人'
}
const campaignStore = useCampaignStore()
const formRef = ref(null)
const submitting = ref(false)

const hasAdvertisers = computed(() => campaignStore.advertisers.length > 0)

const selectedCrowd = ref(null)

const form = reactive({
  advertiser_id: '',
  title: '',
  crowd_id: '',
  content_type: 'image',
  budget: 50000,
  start_time: '',
  end_time: ''
})

watch(selectedCrowd, (val) => {
  form.crowd_id = val?.crowd_id || ''
})

const rules = {
  advertiser_id: [{ required: true, message: '请选择广告主', trigger: 'change' }],
  title: [{ required: true, message: '请输入广告标题', trigger: 'blur' }],
  crowd_id: [{ required: true, message: '请选择目标人群包', trigger: 'change' }],
  content_type: [{ required: true, message: '请选择创意类型', trigger: 'change' }],
  budget: [{ required: true, message: '请输入预算', trigger: 'blur' }],
  start_time: [{ required: true, message: '请选择开始时间', trigger: 'change' }],
  end_time: [
    { required: true, message: '请选择结束时间', trigger: 'change' },
    {
      validator: (rule, value, callback) => {
        if (value && form.start_time && new Date(value) <= new Date(form.start_time)) {
          callback(new Error('结束时间必须晚于开始时间'))
        } else {
          callback()
        }
      },
      trigger: 'change'
    }
  ]
}

async function handleSubmit() {
  const valid = await formRef.value.validate().catch(() => false)
  if (!valid) return

  submitting.value = true
  try {
    const result = await campaignStore.create({
      ...form,
      crowd_name: selectedCrowd.value?.name || ''
    })
    ElMessage.success('广告投放创建成功！')
    router.push('/admin/campaigns')
  } catch (e) {
    ElMessage.error('创建失败: ' + (e.message || '未知错误'))
  } finally {
    submitting.value = false
  }
}

onMounted(async () => {
  await campaignStore.fetchAdvertisers()
  if (!hasAdvertisers.value) {
    ElMessage.warning('暂无可用广告主，请检查后端数据')
  }
})
</script>

<style scoped>
.campaign-create {
  max-width: 900px;
}
.page-header {
  margin-bottom: 20px;
}
.page-header h2 {
  margin: 0;
  font-size: 22px;
  color: #303133;
}
.form-card {
  border-radius: 8px;
  margin-bottom: 16px;
}
.form-hint {
  margin-left: 12px;
  font-size: 12px;
  color: #909399;
}
.preview-card {
  border-radius: 8px;
}
.preview-detail {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.preview-item {
  display: flex;
  align-items: center;
  gap: 16px;
}
.preview-label {
  font-size: 13px;
  color: #909399;
  min-width: 70px;
}
.preview-value {
  font-size: 14px;
  color: #303133;
  font-weight: 500;
}
.preview-value.code {
  font-family: 'SF Mono', 'Fira Code', monospace;
  font-size: 12px;
  color: #606266;
}
</style>
