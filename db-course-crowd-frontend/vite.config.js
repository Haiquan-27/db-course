import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5174,
    proxy: {
      '/dining-api': {
        target: 'http://localhost:8080',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/dining-api/, '')
      },
      '/api': {
        target: 'http://localhost:8081',
        changeOrigin: true
      },
      '/generator': {
        // 数据生成器 admin API（Plan 3 部署）。
        // 生产经 nginx /generator/ 反代到 generator-svc:adminPort；dev 直连本机 :9099。
        target: 'http://localhost:9099',
        changeOrigin: true
      }
    }
  }
})
