<template>
  <el-dialog
    v-model="visible"
    title="确认支付"
    width="420px"
    :close-on-click-modal="false"
    :close-on-press-escape="!paying"
    :show-close="!paying"
    @close="handleClose"
  >
    <div class="payment-modal">
      <!-- 金额 -->
      <div class="amount-section">
        <span class="amount-label">支付金额</span>
        <span class="amount-value">¥{{ amount }}</span>
      </div>

      <!-- 支付方式 -->
      <div class="pay-method-section" v-if="!paying && !paySuccess">
        <p class="section-title">选择支付方式</p>
        <div class="pay-methods">
          <div
            v-for="method in payMethods"
            :key="method.value"
            :class="['pay-method-card', { active: selectedMethod === method.value }]"
            @click="selectedMethod = method.value"
          >
            <span class="method-icon">{{ method.icon }}</span>
            <span class="method-name">{{ method.label }}</span>
            <el-icon v-if="selectedMethod === method.value" class="check-icon"><Check /></el-icon>
          </div>
        </div>
      </div>

      <!-- 倒计时 -->
      <div class="countdown-section" v-if="!paying && !paySuccess">
        <el-icon><Clock /></el-icon>
        <span>支付剩余时间 {{ countdownText }}</span>
      </div>

      <!-- 支付中动画 -->
      <div class="processing-section" v-if="paying">
        <el-icon class="processing-icon" :size="48"><Loading /></el-icon>
        <p class="processing-text">支付处理中...</p>
        <el-progress :percentage="payProgress" :show-text="false" :stroke-width="6" />
      </div>

      <!-- 支付成功 -->
      <div class="success-section" v-if="paySuccess">
        <el-icon class="success-icon" :size="48"><CircleCheckFilled /></el-icon>
        <p class="success-text">支付成功</p>
      </div>
    </div>

    <template #footer>
      <el-button v-if="!paying && !paySuccess" @click="handleClose">取消</el-button>
      <el-button
        v-if="!paying && !paySuccess"
        type="primary"
        :disabled="!selectedMethod"
        @click="handlePay"
      >
        确认支付
      </el-button>
      <el-button v-if="paySuccess" type="primary" @click="handleClose">完成</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { ref, computed, watch, onUnmounted } from 'vue'
import { Check, Clock, Loading, CircleCheckFilled } from '@element-plus/icons-vue'

const props = defineProps({
  modelValue: Boolean,
  amount: { type: [Number, String], default: '0.00' }
})

const emit = defineEmits(['update:modelValue', 'success'])

const visible = computed({
  get: () => props.modelValue,
  set: (val) => emit('update:modelValue', val)
})

const payMethods = [
  { value: 'alipay', label: '支付宝', icon: '💳' },
  { value: 'wechat', label: '微信支付', icon: '💚' }
]

const selectedMethod = ref('alipay')
const paying = ref(false)
const payProgress = ref(0)
const paySuccess = ref(false)
const countdown = ref(900) // 15 minutes in seconds
let countdownTimer = null

const countdownText = computed(() => {
  const m = Math.floor(countdown.value / 60)
  const s = countdown.value % 60
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
})

watch(visible, (val) => {
  if (val) {
    selectedMethod.value = 'alipay'
    paying.value = false
    payProgress.value = 0
    paySuccess.value = false
    countdown.value = 900
    startCountdown()
  } else {
    stopCountdown()
  }
})

function startCountdown() {
  stopCountdown()
  countdownTimer = setInterval(() => {
    if (countdown.value > 0) {
      countdown.value--
    } else {
      stopCountdown()
      handleClose()
    }
  }, 1000)
}

function stopCountdown() {
  if (countdownTimer) {
    clearInterval(countdownTimer)
    countdownTimer = null
  }
}

onUnmounted(() => {
  stopCountdown()
})

function handlePay() {
  paying.value = true
  payProgress.value = 0

  // Simulate progress
  const progressInterval = setInterval(() => {
    if (payProgress.value < 90) {
      payProgress.value += Math.random() * 20
      if (payProgress.value > 90) payProgress.value = 90
    }
  }, 200)

  // Emit after simulated delay (actual payment call is in parent)
  setTimeout(() => {
    clearInterval(progressInterval)
    payProgress.value = 100
    setTimeout(() => {
      paying.value = false
      paySuccess.value = true
      emit('success', selectedMethod.value)
    }, 500)
  }, 1500)
}

function handleClose() {
  if (paying.value) return
  visible.value = false
}
</script>

<style scoped>
.payment-modal {
  text-align: center;
}

.amount-section {
  padding: 20px 0;
  border-bottom: 1px solid #f0f0f0;
  margin-bottom: 20px;
}

.amount-label {
  display: block;
  font-size: 14px;
  color: #95a5a6;
  margin-bottom: 8px;
}

.amount-value {
  font-size: 36px;
  font-weight: 700;
  color: #e74c3c;
}

.section-title {
  font-size: 14px;
  color: #666;
  margin: 0 0 12px;
}

.pay-methods {
  display: flex;
  gap: 12px;
  justify-content: center;
}

.pay-method-card {
  flex: 1;
  padding: 16px 12px;
  border: 2px solid #e8e8e8;
  border-radius: 8px;
  cursor: pointer;
  transition: all 0.2s;
  position: relative;
}

.pay-method-card:hover {
  border-color: #409eff;
}

.pay-method-card.active {
  border-color: #409eff;
  background: #ecf5ff;
}

.method-icon {
  font-size: 28px;
  display: block;
  margin-bottom: 6px;
}

.method-name {
  font-size: 14px;
  color: #333;
}

.check-icon {
  position: absolute;
  top: 6px;
  right: 6px;
  color: #409eff;
}

.countdown-section {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  margin-top: 16px;
  font-size: 13px;
  color: #95a5a6;
}

.processing-section {
  padding: 30px 0;
}

.processing-icon {
  color: #409eff;
  animation: spin 1s linear infinite;
}

@keyframes spin {
  from { transform: rotate(0deg); }
  to { transform: rotate(360deg); }
}

.processing-text {
  margin: 12px 0 16px;
  font-size: 16px;
  color: #333;
}

.success-section {
  padding: 30px 0;
}

.success-icon {
  color: #67c23a;
}

.success-text {
  margin-top: 12px;
  font-size: 18px;
  font-weight: 600;
  color: #333;
}
</style>
