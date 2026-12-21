import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 15173,
    // The browser calls /api on this server, and Vite hands it to nginx:
    // one origin, so no CORS. In production nginx does the same.
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:18080',
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
    },
  },
  test: { environment: 'jsdom' },
})
