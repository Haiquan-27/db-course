<template>
  <div
    class="ad-banner"
    :data-track-element="adData?.ad_id || 'ad_banner'"
    @click="handleClick"
  >
    <el-card shadow="never" class="ad-card" :body-style="{ padding: 0 }">
      <div class="ad-inner">
        <div class="ad-content">
          <h3 class="ad-title">{{ adData?.title || '限时特惠' }}</h3>
          <p class="ad-desc">{{ adData?.description || '精选好店，等你来尝' }}</p>
          <el-button type="warning" size="small" round>立即查看</el-button>
        </div>
        <div class="ad-image">
          <!-- 视频广告：poster 用同一张 banner 图；素材缺失（/video/ad/<ad_id>_promo.mp4 不存在）
               时回退成静态图，而不是留一个空白框。 -->
          <video
            v-if="adData?.content_type === 'video' && !videoFailed"
            :src="adData?.video_url"
            :poster="adData?.image_url"
            class="ad-img"
            muted
            autoplay
            loop
            playsinline
            preload="metadata"
            @error="videoFailed = true"
          />
          <el-image
            v-else
            :src="adData?.image_url || '/img/ad/default.svg'"
            fit="cover"
            class="ad-img"
          >
            <template #error>
              <div class="ad-img-placeholder">&#127860;</div>
            </template>
          </el-image>
        </div>
      </div>
    </el-card>
  </div>
</template>

<script setup>
import { inject, ref, watch } from 'vue'
import { useRouter } from 'vue-router'

const props = defineProps({
  adData: { type: Object, default: null }
})

const tracker = inject('$tracker')
const router = useRouter()

// 视频素材不存在（/video/ad/<ad_id>_promo.mp4 未生成）时置 true → 回退显示 banner 静态图
const videoFailed = ref(false)
// 换了一条广告就重新给 video 一次机会（否则上一条的失败状态会粘住）
watch(() => props.adData?.ad_id, () => { videoFailed.value = false })

function handleClick() {
  tracker?.track('click', {
    element_id: props.adData?.ad_id || 'ad_banner',
    restaurant_id: props.adData?.restaurant_id || '',
    extra_data: { title: props.adData?.title, ad_id: props.adData?.ad_id }
  })
  const rid = props.adData?.restaurant_id
  if (rid) {
    router.push(`/restaurant/${rid}`)
  }
}
</script>

<style scoped>
.ad-banner {
  cursor: pointer;
  margin-bottom: 20px;
}

.ad-card {
  border-radius: 12px;
  overflow: hidden;
  background: linear-gradient(135deg, #fef3e2 0%, #fff8f0 100%);
  border: 1px solid #fde8d0;
}

.ad-inner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 20px 24px;
}

.ad-content {
  flex: 1;
}

.ad-title {
  margin: 0 0 6px;
  font-size: 18px;
  color: #e67e22;
}

.ad-desc {
  margin: 0 0 12px;
  font-size: 14px;
  color: #7f8c8d;
}

.ad-image {
  width: 100px;
  height: 70px;
  flex-shrink: 0;
}

.ad-img {
  width: 100%;
  height: 100%;
  border-radius: 8px;
}

.ad-image video.ad-img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  border-radius: 8px;
}

.ad-img-placeholder {
  width: 100%;
  height: 100%;
  background: #f0f0f0;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 30px;
  border-radius: 8px;
}
</style>
