<template>
  <div class="register-page">
    <div class="register-card">
      <h1 class="register-title">注册</h1>
      <p class="register-subtitle">加入美食点餐，发现更多美味</p>
      <el-form
        ref="formRef"
        :model="form"
        :rules="rules"
        label-position="top"
        size="large"
        @submit.prevent="handleRegister"
      >
        <el-form-item label="手机号" prop="phone">
          <el-input
            v-model="form.phone"
            placeholder="请输入手机号"
            prefix-icon="Iphone"
            maxlength="11"
          />
        </el-form-item>
        <el-form-item label="密码" prop="password">
          <el-input
            v-model="form.password"
            type="password"
            placeholder="请设置密码（至少6位）"
            prefix-icon="Lock"
            show-password
          />
        </el-form-item>
        <el-form-item label="确认密码" prop="confirmPassword">
          <el-input
            v-model="form.confirmPassword"
            type="password"
            placeholder="请再次输入密码"
            prefix-icon="Lock"
            show-password
          />
        </el-form-item>
        <el-form-item label="昵称" prop="nickname">
          <el-input
            v-model="form.nickname"
            placeholder="请设置昵称"
            prefix-icon="User"
            maxlength="20"
          />
        </el-form-item>
        <el-form-item label="所在城市" prop="city">
          <el-select v-model="form.city" placeholder="请选择城市" style="width: 100%">
            <el-option
              v-for="c in cities"
              :key="c"
              :label="c"
              :value="c"
            />
          </el-select>
        </el-form-item>
        <el-form-item label="所在区域" prop="district">
          <el-select v-model="form.district" placeholder="请选择区域" style="width: 100%">
            <el-option
              v-for="d in filteredDistricts"
              :key="d"
              :label="d"
              :value="d"
            />
          </el-select>
        </el-form-item>
        <el-form-item>
          <el-button
            type="primary"
            native-type="submit"
            :loading="loading"
            style="width: 100%"
            size="large"
          >
            注册
          </el-button>
        </el-form-item>
      </el-form>
      <div class="register-footer">
        已有账号？
        <el-button text type="primary" @click="$router.push('/login')">
          立即登录
        </el-button>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive, inject, computed, watch } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Iphone, Lock, User } from '@element-plus/icons-vue'
import { useUserStore } from '@/stores/user'

const router = useRouter()
const userStore = useUserStore()
const tracker = inject('$tracker')

const formRef = ref(null)
const loading = ref(false)

const form = reactive({
  phone: '',
  password: '',
  confirmPassword: '',
  nickname: '',
  city: '',
  district: ''
})

const cityDistrictMap = {
  '北京': ['朝阳区', '海淀区', '东城区', '西城区', '丰台区', '昌平区'],
  '上海': ['浦东新区', '静安区', '徐汇区', '黄浦区', '长宁区', '闵行区'],
  '广州': ['天河区', '越秀区', '海珠区', '荔湾区', '番禺区', '白云区'],
  '深圳': ['福田区', '南山区', '罗湖区', '宝安区', '龙岗区', '龙华区'],
  '成都': ['武侯区', '锦江区', '青羊区', '金牛区', '成华区', '高新区'],
  '杭州': ['西湖区', '上城区', '拱墅区', '滨江区', '萧山区', '余杭区'],
  '武汉': ['洪山区', '江汉区', '武昌区', '江岸区', '硚口区', '汉阳区'],
  '重庆': ['渝中区', '江北区', '沙坪坝区', '九龙坡区', '南岸区', '渝北区'],
  '南京': ['玄武区', '鼓楼区', '秦淮区', '建邺区', '雨花台区', '栖霞区'],
  '西安': ['雁塔区', '碑林区', '莲湖区', '未央区', '新城区', '灞桥区'],
  '长沙': ['岳麓区', '芙蓉区', '天心区', '开福区', '雨花区', '望城区'],
  '天津': ['和平区', '河西区', '南开区', '河东区', '河北区', '红桥区']
}

const cities = Object.keys(cityDistrictMap)

const filteredDistricts = computed(() => {
  if (!form.city) return []
  return cityDistrictMap[form.city] || []
})

watch(() => form.city, (newCity, oldCity) => {
  if (oldCity && newCity !== oldCity) {
    form.district = ''
  }
})

const validateConfirm = (rule, value, callback) => {
  if (value !== form.password) {
    callback(new Error('两次输入的密码不一致'))
  } else {
    callback()
  }
}

const rules = {
  phone: [
    { required: true, message: '请输入手机号', trigger: 'blur' },
    { pattern: /^1[3-9]\d{9}$/, message: '手机号格式不正确', trigger: 'blur' }
  ],
  password: [
    { required: true, message: '请设置密码', trigger: 'blur' },
    { min: 6, message: '密码至少6位', trigger: 'blur' }
  ],
  confirmPassword: [
    { required: true, message: '请再次输入密码', trigger: 'blur' },
    { validator: validateConfirm, trigger: 'blur' }
  ],
  nickname: [
    { required: true, message: '请设置昵称', trigger: 'blur' },
    { min: 2, max: 20, message: '昵称长度2-20个字符', trigger: 'blur' }
  ],
  city: [
    { required: true, message: '请选择城市', trigger: 'change' }
  ],
  district: [
    { required: true, message: '请选择区域', trigger: 'change' }
  ]
}

async function handleRegister() {
  const valid = await formRef.value.validate().catch(() => false)
  if (!valid) return
  loading.value = true
  try {
    const success = await userStore.register(
      form.phone,
      form.password,
      form.nickname,
      form.city,
      form.district
    )
    if (success) {
      tracker?.setUserId(userStore.userId)
      tracker?.setCityInfo(form.city, form.district)
      tracker?.track('form_submit', {
        element_id: 'register_submit'
      })
      ElMessage.success('注册成功')
      router.push('/')
    } else {
      ElMessage.error('注册失败，请重试')
    }
  } catch (e) {
    ElMessage.error(e.response?.data?.message || '注册失败')
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.register-page {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  background: linear-gradient(135deg, #f39c12 0%, #e67e22 100%);
  padding: 20px;
}

.register-card {
  background: #fff;
  border-radius: 16px;
  padding: 40px;
  width: 100%;
  max-width: 480px;
  box-shadow: 0 8px 32px rgba(0, 0, 0, 0.12);
}

.register-title {
  text-align: center;
  margin: 0 0 4px;
  font-size: 28px;
  font-weight: 700;
  color: #2c3e50;
}

.register-subtitle {
  text-align: center;
  color: #95a5a6;
  margin: 0 0 30px;
  font-size: 14px;
}

.register-footer {
  text-align: center;
  font-size: 14px;
  color: #7f8c8d;
}
</style>
