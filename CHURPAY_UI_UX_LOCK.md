# Churpay UI/UX Lock

This is the current production visual lock for Churpay. Do not reintroduce retired preview pages, old logo files, PayFast-first copy, portal dark-mode toggles, or experimental "vessel" source assets.

## Locked Brand Assets

### Native App
- Splash/logo source: `assets/generated/churpay-logo-native-transparent.png`
- iOS icon: `assets/generated/icon-ios-1024.png`
- Android adaptive foreground: `assets/generated/adaptive-icon-foreground-1024.png`
- Android icon export: `assets/generated/icon-android-1024.png`
- Header logos: `assets/churpay-brandheader-4x.png` and `assets/churpay-brandheader-light-4x.png`

### API-Hosted Portals
- Sidebar/splash wordmark: `churpay-api/public/assets/brand/churpay-portal-mark-1024x500.png`
- Portal splash: `churpay-api/public/assets/brand/churpay-portal-splash-1024x500.png`
- Auth/header logo: `churpay-api/public/assets/brand/churpay-brandheader.png`
- Light wordmark fallback: `churpay-api/public/assets/brand/churpay-logo-light.png`
- Mark/favicon: `churpay-api/public/assets/brand/churpay-mark.png`

### Marketing Website
- Main nav logo: `churpay-web/public/assets/churpay-logo.png`
- Footer/dark logo: `churpay-web/public/assets/churpay-logo-light.png`
- Brand mark: `churpay-web/public/assets/churpay-mark.svg`

## Locked Product Direction

- Portals are light-mode only for production. Do not add visible dark-mode buttons.
- Portal headers must follow the current admin header rhythm: page eyebrow, page title, account metadata, refresh/log out actions.
- Sidebar navigation uses the current Churpay wordmark and simple line icons only.
- Buttons use the clean bordered style or the Churpay teal filled style. Do not mix in black selected pills, blue outlines, or old green underline hover states.
- Modals use the standard Churpay modal shell: centered, readable, compact type, one clear close action, no oversized stat tiles.
- Website pages and footer-linked pages must share the same header/footer system as the home page.
- Payment copy is Paystack-first. Do not reintroduce PayFast as a user-facing payment provider.

## Retired Assets

The old preview/audit HTML files, `assets/brand-preview`, `brand/source-assets/vessel-*`, `assets/generated/vessel-*`, and old admin backup HTML/CSS files are retired. If a future redesign needs reference material, create a new dated folder under `design-archive/` instead of placing experiments in the repo root or production asset folders.
