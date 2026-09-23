import { defineConfig } from 'astro/config';
import sitemap from '@astrojs/sitemap';

// Static marketing site. Every page is HTML at build time; interactivity is small inline scripts.
export default defineConfig({
  site: 'https://churpay.com',
  output: 'static',
  // /jobs/detail is the shell nginx serves for every job slug, /404 is the not-found page, and /app/paystack/* is the
  // app's payment return: none is a page to index.
  integrations: [sitemap({ filter: (page) => !/\/(jobs\/detail|404|app\/paystack\/[a-z]+)\/?$/.test(page) })],
  build: { inlineStylesheets: 'auto' },
});
