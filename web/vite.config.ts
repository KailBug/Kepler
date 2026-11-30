import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const target = process.env.KEPLER_API_URL ?? 'http://127.0.0.1:8080'

export default defineConfig({
    plugins: [react()],
    server: {
        port: 5174,
        proxy: {
            '/api': { target, changeOrigin: true },
            '/healthz': { target, changeOrigin: true },
            '/mcp': { target, changeOrigin: true },
        },
    },
    build: {
        outDir: 'dist',
        emptyOutDir: true,
    },
})
