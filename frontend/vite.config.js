import { defineConfig } from 'vite';
import { svelte } from '@sveltejs/vite-plugin-svelte';
export default defineConfig({
  plugins: [svelte()],
  base: '/static/app/',
  build: { outDir: '../static/app', emptyOutDir: true },
});
