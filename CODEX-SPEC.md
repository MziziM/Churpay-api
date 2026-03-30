# Churpay — Vessel Brand Identity Implementation Spec

> Codex: read this entire document before starting. Every file listed must be touched. Grep the validation list at the end to confirm zero old values remain.

---

## 0. Source of Truth

### Approved Visual References

| File | Status | Notes |
|------|--------|-------|
| `churpay-native-app-redesign.html` | **Approved** | 12 mobile screens — match colors, typography, card patterns exactly |
| `churpay-redesign.html` | **Direction only** | Website has a broken mobile header and stale pricing copy. Use for color/type direction, NOT layout or copy. |

### Final Vessel Colors

| Token | Hex | CSS Variable | JS Key |
|-------|-----|-------------|--------|
| Teal (primary) | `#0BA896` | `--cp-teal` | `primary` |
| Teal dim | `rgba(11,168,150,0.12)` | `--cp-teal-dim` | `focus` |
| Teal hover | `#0DC5AE` | `--cp-teal-hover` | `accent` (dark) |
| Ink (background) | `#08080A` | `--cp-bg` | `background` (dark) |
| Ink surface | `#0E0F11` | `--cp-surface` | — |
| Ink card | `#141518` | `--cp-card` | `card` (dark) |
| Ink elevated | `#1A1B1F` | `--cp-elevated` | — |
| White | `#FAFAF9` | `--cp-white` | `background` (light) |
| Fg | `rgba(255,255,255,0.92)` | `--cp-text` | `text` (dark) |
| Fg dim | `rgba(255,255,255,0.55)` | `--cp-text-muted` | `muted` (dark) |
| Fg faint | `rgba(255,255,255,0.25)` | `--cp-text-faint` | — |
| Fg ghost | `rgba(255,255,255,0.07)` | `--cp-border` | `border` (dark) |
| Success | `#1E9E6B` | `--cp-success` | `success` |
| Error | `#E5463A` | `--cp-danger` | `danger` |
| Warning | `#F59E0B` | `--cp-warn` | — |
| On-primary | `#08080A` | — | `onPrimary` (dark) |

### Final Font Usage by Surface

| Surface | Display / Headlines | Body / UI | Monospace |
|---------|-------------------|-----------|-----------|
| **React Native app** (`App.js`) | Syne 800 (load via expo-font) | Inter 400/500 (system fallback OK) | — |
| **Marketing website** (`churpay-web/`) | `'Syne', sans-serif` weight 800 | `'Inter', -apple-system, sans-serif` weight 400/500 | — |
| **Admin portal** (`churpay-api/public/admin/`) | `'Syne', sans-serif` weight 800 (page title / dashboard headings only) | `'Inter', -apple-system, sans-serif` weight 400/500 | System monospace stack (unchanged) |
| **Email templates** (server-side JS) | — (emails use system fonts) | `Inter, 'Segoe UI', Arial, sans-serif` | — |
| **Public giving pages** (`give.html`, `giving-link.html`) | — | `Inter, -apple-system, 'Segoe UI', sans-serif` | — |

### Vessel Logo SVGs

**Mark only** (app icon, favicon, small contexts):
```svg
<svg xmlns="http://www.w3.org/2000/svg" width="128" height="128" viewBox="0 0 128 128">
  <path d="M 94.85,27.23 A 48.0,48.0 0 1,1 94.85,100.77" fill="none" stroke="#0BA896" stroke-width="9.6" stroke-linecap="round"/>
  <path d="M 94.85,27.23 L 104.45,16.67" fill="none" stroke="#0BA896" stroke-width="9.6" stroke-linecap="round"/>
</svg>
```

**Wordmark** (nav bars, headers — text fill depends on bg):
```svg
<svg xmlns="http://www.w3.org/2000/svg" width="235" height="80" viewBox="0 0 235 80">
  <path d="M 58.00,18.55 A 28.0,28.0 0 1,1 58.00,61.45" fill="none" stroke="#0BA896" stroke-width="5.6" stroke-linecap="round"/>
  <path d="M 58.00,18.55 L 63.60,12.39" fill="none" stroke="#0BA896" stroke-width="5.6" stroke-linecap="round"/>
  <text x="92.0" y="49.6" font-family="Syne, 'Helvetica Neue', Arial, sans-serif" font-weight="800" font-size="25.8" fill="CONTEXT_DEPENDENT" letter-spacing="-0.02em">churpay</text>
</svg>
```
- Dark bg → `fill="#FAFAF9"`
- Light bg → `fill="#0A0A0A"`

---

## 1. Complete File List (44 files across 8 groups)

### Group A — Brand Token Sources (update first, everything else reads from these)

| # | File | What to change |
|---|------|---------------|
| A1 | `brand/brand.js` | Replace all color values with Vessel tokens (see Section 2) |
| A2 | `brand/tokens.css` | Replace all CSS variables with Vessel tokens (see Section 3) |
| A3 | `brand/logo.js` | **Line 8 currently contains the old wifi-wordmark SVG** with `#0094ab` (icon) and `#153360` (wordmark text). Replace `logoSvgXml` with the **Vessel wordmark/lockup** (open C mark + "churpay" Syne 800 text) — NOT the mark-only icon. `BrandLogo` renders this as the full lockup on Welcome/Login screens at landscape aspect ratio, so keep `aspectRatio: 2`. Use the wordmark SVG from Section 0 with `fill="#FAFAF9"` (dark bg default). Update `usage.lightBg` to `{ recommendedBg: "#FAFAF9", preferredText: "#0A0A0A" }` and `usage.darkBg` to `{ recommendedBg: "#08080A", preferredText: "#FFFFFF" }`. If mark-only usage is needed elsewhere (e.g. app icon, success screen), add a separate `markSvgXml` export alongside `svgXml` rather than replacing the wordmark. |
| A4 | `churpay-api/brand/brand.js` | Mirror of A1 — apply same changes |
| A5 | `churpay-api/brand/tokens.css` | Mirror of A2 — apply same changes |
| A6 | `churpay-api/public/brand/tokens.css` | Mirror of A2 — this is the copy that `give.html` and `giving-link.html` import via `<link>` |

### Group B — Native App & Expo Config

| # | File | What to change |
|---|------|---------------|
| B1 | `app.json` | Line 9: icon path stays `./assets/generated/icon-1024.png` (regenerate the PNG). Line 11: splash path stays `./assets/generated/splash-2000.png` (regenerate the PNG). Line 13: `backgroundColor` → `"#08080A"`. Line 51: adaptive icon path stays (regenerate the PNG). Line 52: adaptive icon `backgroundColor` → `"#08080A"`. |
| B2 | `assets/generated/icon-1024.png` | Regenerate: Vessel mark (teal `#0BA896` on ink `#08080A`) at 1024×1024 |
| B3 | `assets/generated/adaptive-icon-foreground-1024.png` | Regenerate: Vessel mark centered, transparent bg, 1024×1024 |
| B4 | `assets/generated/splash-2000.png` | Regenerate: Vessel mark centered on `#08080A`, 2000px tall |
| B5 | `icon.png` | Regenerate: Vessel mark at root icon size |
| B6 | `App.js` | Line 1406: replace `#EAF2FF` → `rgba(255,255,255,0.92)`. Add Syne font loading for headlines via expo-font. |
| B7 | `src/ui/theme.js` | Verify it re-exports correctly from updated `brand/brand.js` |

### Group C — Marketing Website

| # | File | What to change |
|---|------|---------------|
| C1 | `churpay-web/src/styles.css` | Full replacement: fonts, CSS vars, all hardcoded colors (see Section 5) |
| C2 | `churpay-web/src/App.jsx` | Verify logo references point to Vessel SVG. Update any inline styles with old colors. |
| C3 | `churpay-web/public/assets/churpay-logo.svg` | Verify contains Vessel wordmark SVG — no old wifi icon paths |
| C4 | `churpay-web/public/churpay-logo.png` | Regenerate from Vessel SVG |
| C5 | `churpay-web/public/favicon.png` | Regenerate: Vessel mark at 32×32 / 64×64 |
| C6 | `churpay-web/public/apple-touch-icon.png` | Regenerate: Vessel mark at 180×180 |

### Group D — Admin Portal & API (light theme — see Section 4)

| # | File | What to change |
|---|------|---------------|
| D1 | `churpay-api/public/admin/styles.css` | **Keep light backgrounds.** Replace only accent/brand colors and font. See Section 4 for the approved light-admin `:root` block. |
| D2 | `churpay-api/public/give.html` | Update font stack to Inter. Replace teal gradient fallback `rgba(14,165,183,.18)` → `rgba(11,168,150,.12)`. Replace fallback hex `#070A12` → `#08080A`. |
| D3 | `churpay-api/public/giving-link.html` | Same changes as D2 |
| D4 | `churpay-api/public/favicon.png` | Regenerate: Vessel mark |
| D5 | `churpay-api/public/apple-touch-icon.png` | Regenerate: Vessel mark |

### Group E — Email Templates (server-side JS with inline HTML)

| # | File | What to change |
|---|------|---------------|
| E1 | `churpay-api/src/email-branding.js` | Line 2: `BRAND.navy` → `"#08080A"`. Line 3: `BRAND.teal` → `"#0BA896"`. Replace all inline `color:#0f172a` → `#08080A`. Replace `background:#0f766e` → `#0BA896`. Replace `color:#0f766e` → `#0BA896`. Replace `background:#e6f7f9` → `rgba(11,168,150,0.12)`. Keep email body `background:#FAFAF9` and card `background:#FFFFFF` (emails stay light). Update font stack to `Inter, 'Segoe UI', Arial, sans-serif`. |
| E2 | `churpay-api/src/book-demo-email.js` | Line 31: `BRAND.navy` → `"#08080A"`. Line 32: `BRAND.teal` → `"#0BA896"`. Same inline color replacements as E1. |
| E3 | `churpay-api/src/payments/apply-payment-event.js` | Replace all inline `color:#0f172a` → `#08080A`. Replace gradient `linear-gradient(135deg,#0f2f57 0%,#00a9c0 100%)` → `background:#08080A`. Replace `#cde8ff` → `rgba(255,255,255,0.55)`. Update font stack. |
| E4 | `churpay-api/src/routes.payments.js` | Line 29093: Replace inline `:root` vars — `--text: #0f172a` → `#08080A`, `--brand: #0ea5b7` → `#0BA896`, `--bg: #ffffff` → `#FAFAF9`, `--soft: #f8fbfd` → `#F5F5F4`. Line 7278: `background:#00a9c0` → `#0BA896`. |

### Group F — Logo SVG & PNG Assets

| # | File | What to change |
|---|------|---------------|
| F1 | `assets/churpay-logo.svg` | Verify contains Vessel SVG with `#0BA896`, no old colors |
| F2 | `assets/churpay-logo.png` | Regenerate from Vessel SVG |
| F3 | `churpay-api/public/assets/brand/churpay-logo.svg` | Replace with Vessel wordmark SVG (currently contains old wifi icon with `#0094ab`/`#153360`) |
| F4 | `churpay-api/public/assets/brand/churpay-logo-bold.svg` | Replace with Vessel wordmark SVG (currently contains old wifi icon with `#0094ab`/`#153360`) |
| F5 | `churpay-api/public/assets/brand/churpay-mark.svg` | Replace with Vessel mark SVG (currently contains old gradient `#1E3A5F` → `#0EA5B7`) |
| F6 | `churpay-api/public/assets/brand/churpay-logo.png` | Regenerate from Vessel SVG |
| F7 | `churpay-api/public/assets/brand/churpay-logo-500x250.png` | Regenerate from Vessel SVG (used in email header via `email-branding.js`) |

### Group G — Android Splash (already modified in git status)

| # | File | What to change |
|---|------|---------------|
| G1 | `android/app/src/main/res/drawable-hdpi/splashscreen_logo.png` | Verify contains Vessel mark, not old logo |
| G2 | `android/app/src/main/res/drawable-mdpi/splashscreen_logo.png` | Same |
| G3 | `android/app/src/main/res/drawable-xhdpi/splashscreen_logo.png` | Same |
| G4 | `android/app/src/main/res/drawable-xxhdpi/splashscreen_logo.png` | Same |
| G5 | `android/app/src/main/res/drawable-xxxhdpi/splashscreen_logo.png` | Same |

### Group H — Documentation (update last)

| # | File | What to change |
|---|------|---------------|
| H1 | `brand/README.md` | Update color table, font names, logo description to Vessel identity |
| H2 | `churpay-api/brand/README.md` | Mirror of H1 |
| H3 | `churpay-web/UX_UI_REDESIGN_SYSTEM.md` | Update font references: Red Hat Display → Syne, IBM Plex Mono → remove |
| H4 | `churpay-web/PROJECT_BRIEF.md` | Update any old color references |

---

## 2. Brand Token Replacement — `brand/brand.js`

```javascript
// brand/brand.js — The Vessel Brand Identity
export const Brand = {
  colors: {
    light: {
      background: "#FAFAF9",
      card: "#FFFFFF",
      text: "#08080A",
      muted: "rgba(8,8,10,0.55)",
      border: "rgba(8,8,10,0.07)",
      primary: "#0BA896",
      accent: "#08080A",
      focus: "rgba(11,168,150,0.12)",
      onPrimary: "#FAFAF9",
    },
    dark: {
      background: "#08080A",
      card: "#141518",
      text: "rgba(255,255,255,0.92)",
      muted: "rgba(255,255,255,0.55)",
      border: "rgba(255,255,255,0.07)",
      primary: "#0BA896",
      accent: "#0DC5AE",
      focus: "rgba(11,168,150,0.12)",
      onPrimary: "#08080A",
      success: "#1E9E6B",
      danger: "#E5463A",
    },
  },
  spacing: { xs: 4, sm: 8, md: 12, lg: 20, xl: 28, xxl: 36 },
  radius: { sm: 12, md: 16, lg: 20, pill: 999 },
  typography: { h1: 28, h2: 22, body: 16, small: 14 },
  fonts: {
    display: "Syne",
    displayWeight: "800",
    body: "Inter",
    bodyWeight: "400",
  },
};
```

## 3. Brand Token Replacement — `brand/tokens.css`

```css
/* brand/tokens.css — The Vessel Brand Identity */
:root {
  --cp-teal: #0BA896;
  --cp-teal-dim: rgba(11,168,150,0.12);
  --cp-teal-hover: #0DC5AE;

  --cp-bg: #08080A;
  --cp-surface: #0E0F11;
  --cp-card: #141518;
  --cp-elevated: #1A1B1F;
  --cp-card-border: rgba(255,255,255,0.07);
  --cp-line: rgba(255,255,255,0.07);
  --cp-line-strong: rgba(255,255,255,0.14);

  --cp-text: rgba(255,255,255,0.92);
  --cp-text-muted: rgba(255,255,255,0.55);
  --cp-text-faint: rgba(255,255,255,0.25);
  --cp-text-on-primary: #08080A;

  --cp-primary: #0BA896;
  --cp-primary-hover: #0DC5AE;
  --cp-accent: #08080A;
  --cp-teal-soft: rgba(11,168,150,0.12);
  --cp-danger: #E5463A;
  --cp-success: #1E9E6B;
  --cp-warn: #F59E0B;

  --cp-r-sm: 12px;
  --cp-r-md: 16px;
  --cp-r-lg: 22px;
  --cp-r-pill: 999px;

  --cp-s-xs: 6px;
  --cp-s-sm: 10px;
  --cp-s-md: 16px;
  --cp-s-lg: 24px;
  --cp-s-xl: 32px;

  --cp-h1: 28px;
  --cp-h2: 22px;
  --cp-body: 16px;
  --cp-small: 13px;
  --cp-weight-bold: 800;
  --cp-weight-semi: 600;
  --cp-weight-regular: 400;

  --cp-shadow: 0 18px 48px rgba(0,0,0,0.45);

  --cp-hero: linear-gradient(140deg, rgba(11,168,150,0.18), rgba(8,8,10,0.28), #08080A);
}
```

## 4. Admin Portal — `churpay-api/public/admin/styles.css` (Light Theme)

The admin portal uses an **approved light theme**. Do NOT convert it to dark mode. Only replace old brand accent colors, old navy references, and the font stack. Keep all light backgrounds, light panels, and dark-on-light text intact.

Replace the `:root` block (lines 1–26):

```css
:root {
  --bg: #FAFAF9;
  --bg-soft: #F5F5F4;
  --panel: #FFFFFF;
  --panel-2: #F5F5F4;
  --border: rgba(8,8,10,0.07);
  --border-strong: rgba(8,8,10,0.14);
  --text: #08080A;
  --text-soft: rgba(8,8,10,0.55);
  --text-faint: rgba(8,8,10,0.25);
  --primary: #0BA896;
  --primary-2: #0DC5AE;
  --danger: #E5463A;
  --ok: #1E9E6B;
  --warn: #F59E0B;
  --radius-sm: 12px;
  --radius-md: 16px;
  --radius-lg: 22px;
  --space-1: 6px;
  --space-2: 10px;
  --space-3: 14px;
  --space-4: 18px;
  --space-5: 24px;
  --space-6: 32px;
  --shadow-1: 0 8px 24px rgba(8,8,10,0.06);
  --font: "Inter", -apple-system, BlinkMacSystemFont, Roboto, Arial, sans-serif;
  /* --admin-color-* vars below derive from the above — they will inherit automatically */
}
```

Then search-and-replace hardcoded old colors in the rest of the file:
- All `#1e3a5f` / `color-mix(...#1e3a5f...)` → use `#08080A` in the mix
- All `#0ea5b7` → `#0BA896`
- All `#0ea5a3` → `#0BA896`
- All `#0b7a89` → `#0DC5AE`
- All `#f87171` → `#E5463A`
- All `#34d399` → `#1E9E6B`
- All `#0f172a` → `#08080A`
- All `#111827` → `#F5F5F4`
- All `#0b1424` → `#F5F5F4`
- Replace `"Segoe UI", "Inter"` → `"Inter", -apple-system` in the `--font` variable

Add Syne for dashboard headings only — apply `font-family: 'Syne', sans-serif; font-weight: 800;` to the page title / main dashboard heading selectors.

## 5. Website Styles — `churpay-web/src/styles.css`

**Line 1** — Replace Google Fonts import:
```css
@import url("https://fonts.googleapis.com/css2?family=Syne:wght@400;600;700;800&family=Inter:wght@400;500;600;700&display=swap");
```

**Lines 3–20** — Replace `:root`:
```css
:root {
  --cp-teal: #0BA896;
  --cp-bg: #08080A;
  --cp-surface: #141518;
  --cp-text: rgba(255,255,255,0.92);
  --cp-muted: rgba(255,255,255,0.55);
  --cp-border: rgba(255,255,255,0.07);
  --cp-shadow: 0 16px 40px rgba(0,0,0,0.3);
  --r-md: 14px;
  --r-lg: 22px;
  --s-1: 8px;
  --s-2: 12px;
  --s-3: 16px;
  --s-4: 24px;
  --s-5: 32px;
  --s-6: 48px;
}
```

**Global search-and-replace across file** (30+ occurrences of Red Hat Display, 15+ of IBM Plex Mono):
- `"Red Hat Display"` → `"Syne"` everywhere (display headings)
- `"IBM Plex Mono", monospace` → `"Inter", sans-serif` (or remove monospace styling if purely decorative)
- `"Manrope"` → `"Inter"` (body font)
- Remove `--cp-navy` variable. Replace all `var(--cp-navy)` references → `var(--cp-teal)` or `#08080A` depending on context
- `background: radial-gradient(circle at top right, #dff6f9, ...)` → `background: var(--cp-bg);`
- Nav white bg `rgba(255, 255, 255, 0.95)` → `rgba(8,8,10,0.82)` + `backdrop-filter: blur(16px)`
- White card backgrounds → `var(--cp-surface)`
- Every hardcoded old hex (see Section 6 color map)

---

## 6. Complete Old → New Color Map

Use this for search-and-replace across ALL files:

| Find | Replace with | Context |
|------|-------------|---------|
| `#0EA5A3` / `#0ea5a3` | `#0BA896` | Old primary teal |
| `#0EA5B7` / `#0ea5b7` | `#0BA896` | Old web teal |
| `#0094ab` / `#0094AB` | `#0BA896` | Old icon teal |
| `#0f766e` | `#0BA896` | Old email teal |
| `#00a9c0` / `#00A9C0` | `#0BA896` | Old ticket email teal |
| `#0C8A9A` | `#0BA896` | Old primary-dark |
| `#0b7a89` | `#0DC5AE` | Old admin primary-2 |
| `#37C6D3` / `#37c6d3` | `#0DC5AE` | Old dark accent |
| `#1E3A5F` / `#1e3a5f` | `#08080A` | Old navy |
| `#1F2B4F` / `#1f2b4f` | `#08080A` | Old accent navy |
| `#153360` | `#08080A` | Old logo text |
| `#0f172a` | `#08080A` | Old email/admin navy |
| `#0f2f57` | `#08080A` | Old email gradient dark |
| `#061A3A` / `#061a3a` | `#08080A` | Old dark bg |
| `#070A12` | `#08080A` | Old tokens bg |
| `#111827` | Context-dependent: `#0E0F11` (dark surface) or `#F5F5F4` (admin light) | Old bg-soft |
| `#0B244A` / `#0b244a` | `#141518` | Old dark card |
| `#0B1020` / `#0b1020` | `#141518` | Old tokens surface/card |
| `#0b1424` | Context-dependent: `#1A1B1F` (dark) or `#F5F5F4` (admin light) | Old panel-2 |
| `#0B1324` / `#0b1324` | `rgba(255,255,255,0.92)` (dark) / `#08080A` (light) | Old text |
| `#10233b` | `rgba(255,255,255,0.92)` (dark) / `#08080A` (light) | Old web text |
| `#F7F9FC` / `#f7f9fc` | `#FAFAF9` | Old light bg |
| `#f5f8fc` / `#F5F8FC` | `#FAFAF9` | Old web bg |
| `#f3f7fb` | `#FAFAF9` | Old email body bg |
| `#f2f6fb` | `#FAFAF9` | Old ticket email bg |
| `#f8fbff` | `#FAFAF9` | Old ticket card bg |
| `#f8fbfd` | `#FAFAF9` | Old payment page soft |
| `#f8fafc` / `#F8FAFC` | `#FAFAF9` | Old tokens text (light) |
| `#EAF2FF` / `#eaf2ff` | `rgba(255,255,255,0.92)` | Old dark text |
| `#dff6f9` | Remove (gradient artifact) | Old gradient |
| `#e6f7f9` | `rgba(11,168,150,0.12)` | Old status pill bg |
| `#cde8ff` | `rgba(255,255,255,0.55)` | Old email subtitle |
| `#667085` | `rgba(255,255,255,0.55)` (dark) / `rgba(8,8,10,0.55)` (light) | Old muted |
| `#9AA8C0` / `#9aa8c0` | `rgba(255,255,255,0.55)` | Old dark muted |
| `#475569` | `rgba(8,8,10,0.55)` | Old email muted (on light bg) |
| `#52607a` | `rgba(8,8,10,0.55)` | Old email muted 2 (on light bg) |
| `#64748b` | `rgba(8,8,10,0.55)` | Old email label (on light bg) |
| `#334155` | `rgba(8,8,10,0.55)` | Old email note text (on light bg) |
| `#5f7189` | `rgba(255,255,255,0.55)` (dark) / `rgba(8,8,10,0.55)` (light) | Old web muted |
| `#17335D` / `#17335d` | `rgba(255,255,255,0.07)` | Old dark border |
| `#dbe5f2` | `rgba(8,8,10,0.07)` | Old web border (light context) |
| `#dbe4f0` | `rgba(8,8,10,0.07)` | Old payment border |
| `#dbe3ee` | `rgba(8,8,10,0.07)` | Old email card border |
| `#d7e4f2` | `rgba(8,8,10,0.07)` | Old ticket border |
| `#d8e5f3` | `rgba(8,8,10,0.07)` | Old ticket detail border |
| `#e2e8f0` | `rgba(8,8,10,0.07)` | Old notes border |
| `#E4E8F0` / `#e4e8f0` | `rgba(8,8,10,0.07)` | Old brand border |
| `#E6F7FA` / `#e6f7fa` | `rgba(11,168,150,0.12)` | Old focus highlight |
| `#0E3B6F` / `#0e3b6f` | `rgba(11,168,150,0.12)` | Old dark focus |
| `#03121F` / `#03121f` | `#08080A` | Old dark onPrimary |
| `#FCA5A5` | `#E5463A` | Old warn (now error red) |
| `#F87171` / `#f87171` | `#E5463A` | Old danger |
| `#34D399` / `#34d399` | `#1E9E6B` | Old success |

### Font replacements

| Find | Replace with |
|------|-------------|
| `"Red Hat Display"` | `"Syne"` |
| `"IBM Plex Mono", monospace` | `"Inter", sans-serif` (or keep system monospace for code blocks) |
| `"Manrope"` | `"Inter"` |
| Google Fonts import `Red+Hat+Display` | `Syne:wght@400;600;700;800` |
| Google Fonts import `IBM+Plex+Mono` | `Inter:wght@400;500;600;700` |

### Email template notes

Email clients have poor CSS support. Keep emails using **light backgrounds** (`#FAFAF9`) with **dark text** (`#08080A`) for readability. The accent header band should use `background:#08080A` with teal text/logo, or `background:#0BA896` with ink text. Do NOT send dark-mode-only emails.

---

## 7. Validation Checklist

After all changes, grep the entire repo for old values. Exclude only: `node_modules`, `.git`, `dist`, `build`, `*.pdf`, and the specific mockup HTML files that are not production code.

**Every result is a missed replacement:**

```bash
EXCLUDES='--glob !node_modules --glob !.git --glob !dist --glob !build --glob !*.pdf --glob !churpay-native-app-redesign.html --glob !churpay-redesign.html --glob !churpay-improvements-preview.html --glob !churpay-brand-mockups.html --glob !churpay-full-design.html --glob !churpay-growth-mockups.html --glob !churpay-logo-concepts.html --glob !design-concept.html --glob !ui-review.html --glob !generate-*.py'

# Old teals
rg -i '#0EA5A3|#0ea5b7|#0094ab|#0f766e|#00a9c0|#0C8A9A|#0b7a89' $EXCLUDES

# Old navys / dark blues
rg -i '#1E3A5F|#1F2B4F|#153360|#0f172a|#0f2f57|#061A3A|#070A12|#0B244A|#0b1020|#0b1424|#111827' $EXCLUDES

# Old light backgrounds
rg -i '#F7F9FC|#f5f8fc|#f3f7fb|#f2f6fb|#f8fbff|#f8fbfd|#dff6f9|#e6f7f9' $EXCLUDES

# Old text colors
rg -i '#0B1324|#10233b|#EAF2FF|#F8FAFC' $EXCLUDES

# Old accents
rg -i '#37C6D3|#0E3B6F|#E6F7FA|#03121F' $EXCLUDES

# Old fonts
rg -i 'Red Hat Display|IBM Plex Mono|Manrope' $EXCLUDES

# Old border/muted that should be rgba now
rg -i '#17335D|#dbe5f2|#dbe4f0|#dbe3ee|#d7e4f2|#d8e5f3|#e2e8f0|#E4E8F0' $EXCLUDES
```

All of these should return **zero results** when done.

---

## 8. Execution Order

1. **A1–A6** — Token sources first (brand.js, tokens.css, logo.js — all 3 copies)
2. **F1–F7** — Logo SVG & PNG assets
3. **B1–B7** — Native app + Expo config + generated PNGs
4. **G1–G5** — Android splash PNGs
5. **C1–C6** — Marketing website
6. **D1–D5** — Admin portal (light theme) + public giving pages
7. **E1–E4** — Email templates
8. **H1–H4** — Documentation
9. Run validation grep (Section 7) — fix any remaining hits
