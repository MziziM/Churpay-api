import { defineConfig } from 'astro/config';
import sitemap from '@astrojs/sitemap';

// Static marketing site. Every page is HTML at build time; interactivity is small inline scripts.
export default defineConfig({
  site: 'https://churpay.com',
  output: 'static',
  integrations: [sitemap()],
  build: { inlineStylesheets: 'auto' },
});
