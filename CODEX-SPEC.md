# Churpay UI/UX Implementation Spec

Use this file with `CHURPAY_UI_UX_LOCK.md` as the current production source of truth.

## Brand Lock

- Brand name: Churpay.
- Primary mark: the current teal stacked-bars Churpay mark.
- Core palette: teal `#09A895`, ink `#000000`, white `#FFFFFF`, warm page background `#FAFAF9`.
- Product font: Codec Pro.
- Do not introduce retired logo directions, retired blue palettes, blue sidebars, PayFast-first payment copy, dark-mode portal toggles, or root-level experimental design pages.

## Product Direction

- Churpay is giving-first: money in, money out, then church operations.
- Admin and super-admin portals ship in the current light Churpay interface.
- Navigation should stay simple, grouped, and plain-language.
- Keep working production features intact. Simplify placement and labels before rebuilding behavior.

## Production Assets

- Current locked assets live under `churpay-api/public/assets/brand/`, `churpay-web/public/assets/brand/`, and `brand/`.
- Brand token sources are `brand/brand.js`, `brand/tokens.css`, `churpay-api/brand/brand.js`, and `churpay-api/brand/tokens.css`.
- New references must use current Churpay assets only.

## Validation

Before finishing brand or UI work, run searches for retired names and colors:

```bash
rg -i "retired-brand-term-or-color" .
```

Any retired-brand match must be removed, renamed, recolored, or explicitly justified as unrelated to UI branding.
