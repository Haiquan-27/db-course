import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5174,
    proxy: {
      '/dining-api': {
        target: 'http://n1:8080',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/dining-api/, '')
      },
      '/api': {
        target: 'http://n1:8081',
        changeOrigin: true
      }
    }
  }
})
