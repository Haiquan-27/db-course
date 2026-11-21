import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import { fileURLToPath, URL } from 'node:url'

export default defineConfig({
  plugins: [vue()],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url))
    }
  },
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://n1:8080',
        changeOrigin: true
      },
      '/crowd-api': {
        target: 'http://n1:8081',
        changeOrigin: true,
        rewrite: p => p.replace(/^\/crowd-api/, '')
      }
    }
  }
})
