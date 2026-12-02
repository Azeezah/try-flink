import { defineConfig } from 'vite';
import { svelte } from '@sveltejs/vite-plugin-svelte';
export default defineConfig(({ command }) => ({
  plugins: [svelte()],
  base: command === 'serve' ? '/' : '/static/app/',
  server: { proxy: { '/api': 'http://127.0.0.1:5000' } },
  build: { outDir: '../static/app', emptyOutDir: true },
}));
