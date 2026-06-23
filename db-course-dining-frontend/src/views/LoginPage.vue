<template>
  <div class="login-page">
    <div class="login-card">
      <h1 class="login-title">登录</h1>
      <p class="login-subtitle">欢迎回到美食点餐平台</p>
      <el-form
        ref="formRef"
        :model="form"
        :rules="rules"
        label-position="top"
        size="large"
        @submit.prevent="handleLogin"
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
            placeholder="请输入密码"
            prefix-icon="Lock"
            show-password
          />
        </el-form-item>
        <el-form-item>
          <el-button
            type="primary"
            native-type="submit"
            :loading="loading"
            style="width: 100%"
            size="large"
          >
            登录
          </el-button>
        </el-form-item>
      </el-form>
      <div class="login-footer">
        还没有账号？
        <el-button text type="primary" @click="$router.push('/register')">
          立即注册
        </el-button>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive, inject } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Iphone, Lock } from '@element-plus/icons-vue'
import { useUserStore } from '@/stores/user'

const router = useRouter()
const route = useRoute()
const userStore = useUserStore()
const tracker = inject('$tracker')

const formRef = ref(null)
const loading = ref(false)

const form = reactive({
  phone: '',
  password: ''
})

const rules = {
  phone: [
    { required: true, message: '请输入手机号', trigger: 'blur' },
    { pattern: /^1[3-9]\d{9}$/, message: '手机号格式不正确', trigger: 'blur' }
  ],
  password: [
    { required: true, message: '请输入密码', trigger: 'blur' },
    { min: 6, message: '密码至少6位', trigger: 'blur' }
  ]
}

async function handleLogin() {
  const valid = await formRef.value.validate().catch(() => false)
  if (!valid) return
  loading.value = true
  try {
    const success = await userStore.login(form.phone, form.password)
    if (success) {
      tracker?.setUserId(userStore.userId)
      tracker?.setCityInfo(userStore.city, userStore.district)
      tracker?.track('form_submit', {
        element_id: 'login_submit'
      })
      ElMessage.success('登录成功')
      const redirect = route.query.redirect
      if (redirect) {
        router.push(redirect)
      } else {
        router.push('/')
      }
    } else {
      tracker?.track('login_failure', {
        extra_data: { error: '登录失败，请检查账号密码' }
      })
      ElMessage.error('登录失败，请检查账号密码')
    }
  } catch (e) {
    const errorMessage = e.response?.data?.message || '登录失败'
    tracker?.track('login_failure', {
      extra_data: { error: errorMessage }
    })
    ElMessage.error(errorMessage)
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.login-page {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  background: linear-gradient(135deg, #f39c12 0%, #e67e22 100%);
  padding: 20px;
}

.login-card {
  background: #fff;
  border-radius: 16px;
  padding: 40px;
  width: 100%;
  max-width: 400px;
  box-shadow: 0 8px 32px rgba(0, 0, 0, 0.12);
}

.login-title {
  text-align: center;
  margin: 0 0 4px;
  font-size: 28px;
  font-weight: 700;
  color: #2c3e50;
}

.login-subtitle {
  text-align: center;
  color: #95a5a6;
  margin: 0 0 30px;
  font-size: 14px;
}

.login-footer {
  text-align: center;
  font-size: 14px;
  color: #7f8c8d;
}
</style>
