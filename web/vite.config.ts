import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    proxy: {
      '/api': 'http://127.0.0.1:4200',
      '/metrics': 'http://127.0.0.1:4200',
      '/webhooks': 'http://127.0.0.1:4200',
      '/docs': 'http://127.0.0.1:4200',
      '/openapi.json': 'http://127.0.0.1:4200',
      '/healthz': 'http://127.0.0.1:4200',
      '/readyz': 'http://127.0.0.1:4200',
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    manifest: true,
    cssCodeSplit: false,
    assetsInlineLimit: 100000,
    rollupOptions: {
      output: {
        entryFileNames: 'assets/app.js',
        chunkFileNames: 'assets/chunk-[name]-[hash:12].js',
        manualChunks(id) {
          // Keep the framework cacheable across UI-only updates.
          if (/\/node_modules\/(react|react-dom|scheduler|@tanstack)\//.test(id)) return 'runtime';
          // Avoid a separate HTTP request per shared icon.
          if (id.includes('/node_modules/lucide-react/')) return 'icons';
        },
        assetFileNames: (info) =>
          info.names?.some((n) => n.endsWith('.css'))
            ? 'assets/app.css'
            : 'assets/[name][extname]',
      },
    },
  },
});
