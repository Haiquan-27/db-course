import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5174,
    proxy: {
      // 只代理 analytics-api 一个后端：点餐系统与素材服务已整体删除。
      '/api': {
        target: 'http://localhost:8081',
        changeOrigin: true
      }
    }
  }
})
