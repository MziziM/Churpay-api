# churpay-site

Static marketing site for Churpay, built with Astro. Replaces the landing and pricing pages of `churpay-web`.
Design source: `churpay-api/public/admin/mockups/website-sunset.html`. Tokens: `brand/tokens.css`. Artwork: `brand/illustrations`.

```bash
cd churpay-site
npm install
npm run dev      # http://localhost:4321
npm run build    # dist/
```

Rules
- One typeface, Figtree (variable, preloaded). Codec Pro is not loaded; it lives only inside the logo images.
- Colours come from `src/styles/tokens.css`. No `!important`. Component CSS lives next to the component.
- Artwork is the shared SVG sprite (`src/components/Sprite.astro`), Soweto sunset roles. Church palettes are an app concern, not a site concern.
- Interactive pieces (fee calculator) are plain scripts inside the component. Add a framework island only when state must be shared.
- Content that changes (plans, timeline, projects) lives in `src/data/*.json`, not in markup.

Budget (landing page, throttled mobile): LCP < 2.5s, transfer < 300 KB. Run Lighthouse against `npm run preview` before merging.
