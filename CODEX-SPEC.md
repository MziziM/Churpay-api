# Churpay — UI/UX Implementation Spec

> Current production lock: `CHURPAY_UI_UX_LOCK.md`.
> The old Vessel preview/source assets have been retired. Use the Churpay assets named in the lock file as the source of truth.

> Codex: read this entire document before starting. Every file listed must be touched. Grep the validation list at the end to confirm zero old values remain.

---

## 0. Source of Truth

### Approved Visual References

| File | Status | Notes |
|------|--------|-------|
| `native-sample-brand-locked.html` | **Approved / Locked** | Exact native source of truth. Match this file directly before adding any interpretation. |
| `native-roles-preview.html` | **Approved / Locked** | Exact native source of truth for Pastor, Admin, Kiosk, and Children role shells. |
| `admin-vessel-redesign.html` | **Approved / Locked** | All 6 admin tabs (Home, Finance, People, Church Life, Comms, Setup) with Vessel identity. |
| `admin-churchlife-tabs.html` | **Approved / Locked** | All 11 Church Life sub-tabs. Pixel-level reference for every sub-view. |
| `super-vessel-redesign.html` | **Approved / Locked** | All 11 super admin panels (Core + Tools). Pixel-level reference. |
| `churpay-native-app-redesign.html` | Superseded reference | Earlier sample only. Use only if `native-sample-brand-locked.html` is missing. |
| `churpay-redesign.html` | **Direction only** | Website has a broken mobile header and stale pricing copy. Use for color/type direction, NOT layout or copy. |

### LOCKED: Native Brand Behavior

> Native reference file: `/Users/mzizimzwakhe/Documents/Churpay-demo/native-sample-brand-locked.html`
>
> If implementation code and a loose redesign note disagree, the locked sample wins.

- **Boot / splash** uses the Vessel **mark only** on an ink background. Do not use the full lockup on the launch surface.
- **Pre-session auth screens** keep the top brand treatment:
  - `Login`
  - `Password reset`
  - `Create account`
  - `Verify email`
  - `Join church`
- On those native auth surfaces, use the **Vessel mark + live `churpay` wordmark in Syne 800**. Do not rely on the baked SVG lockup there.
- **Logged-in product screens** do **not** show the top logo. Once a member, pastor, or admin is inside the product, the screen title and content lead.
- **Member/staff/admin navigation** must use product-consistent icons only. Do not use emoji nav items.
- **Do not restyle native layouts beyond the locked sample.** Keep the same composition, calmness, spacing rhythm, and card treatment shown in `native-sample-brand-locked.html`.
- **Role-specific native shells** for `Pastor`, `Admin`, `Kiosk`, and `Children` must follow `/Users/mzizimzwakhe/Documents/Churpay-demo/native-roles-preview.html` directly before any extra interpretation.

### LOCKED: Native Product Flow

> This is the current approved app flow. Do not reintroduce old detours, duplicate nav, or long-form home screens without explicit approval.

- **Boot**
  - `Welcome` is redirect-only. It is not a real onboarding screen.
  - Launch resolves immediately to:
    - `Login` if signed out
    - `JoinChurch` if signed in but not linked to a church
    - `ChurchLife` for normal members with church membership
    - staff/admin home routes for staff roles

- **Auth**
  - `Login`
  - `PasswordReset`
  - `Register`
  - `VerifyEmail`
  - `JoinChurch`
  - `Register` already contains church join inputs and profile completion fields.
  - Do not reintroduce a separate visual `Welcome` step before login.

- **Member primary navigation**
  - Bottom tabs are locked as:
    - `Give`
    - `Life`
    - `Alerts`
    - `Profile`
  - Add `Pastor` only when the current user has pastor dashboard access.
  - Do not reintroduce `Recurring` as a bottom tab.

- **Giving flow**
  - `Give` is the main giving home.
  - `External Giving` lives inside the `Give` family as an internal mode switch, not as a bottom tab.
  - `Recurring` and `History` live under `Profile`, not in the bottom tab bar.
  - `Confirm giving` keeps one main action and `Other options` in a bottom sheet.

- **Church Life**
  - `ChurchLife` is the member home screen.
  - First screen stays calm:
    - hero
    - one action grid
    - `This Sunday`
  - Do not bring back the old top chip row or duplicate workspace chooser.

- **Profile**
  - `Profile` is a summary hub first, not a long form.
  - Main `Profile` screen shows:
    - hero
    - summary card
    - account summary rows
    - `Account tools`
    - `Workspace tools` when relevant
  - Deeper editing lives behind:
    - `Edit details`
    - `Notifications`
    - `Security`

- **Alerts**
  - `Alerts` is a primary tab.
  - Keep the shared member header pattern and the cleaner list style.

- **History**
  - `History` is accessed from `Profile`.
  - Keep the shared app header and clean transaction list treatment.

### Final Vessel Colors

| Token | Hex | CSS Variable | JS Key |
|-------|-----|-------------|--------|
| Teal (primary) | `#0BA896` | `--cp-teal` | `primary` |
| Teal dim | `rgba(11,168,150,0.12)` | `--cp-teal-dim` | `focus` |
| Teal hover | `#0DC5AE` | `--cp-teal-hover` | `accent` (dark) |
| Ink (background) | `#0A0A0A` | `--cp-bg` | `background` (dark) |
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
| On-primary | `#0A0A0A` | — | `onPrimary` (dark) |

### Final Font Usage by Surface

| Surface | Display / Headlines | Body / UI | Monospace |
|---------|-------------------|-----------|-----------|
| **React Native app** (`App.js`) | Syne 800 (load via expo-font) | Inter 400/500 (system fallback OK) | — |
| **Marketing website** (`churpay-web/`) | `'Syne', sans-serif` weight 800 | `'Inter', -apple-system, sans-serif` weight 400/500 | — |
| **Admin portal** (`churpay-api/public/admin/`) | `'Syne', sans-serif` weight 800 (page title / dashboard headings only) | `'Inter', -apple-system, sans-serif` weight 400/500 | System monospace stack (unchanged) |
| **Email templates** (server-side JS) | — (emails use system fonts) | `Inter, 'Segoe UI', Arial, sans-serif` | — |
| **Public giving pages** (`give.html`, `giving-link.html`) | — | `Inter, -apple-system, 'Segoe UI', sans-serif` | — |

### LOCKED: Typography Enforcement Rules

> **DO NOT skip this section.** Every rendered "churpay" or "Churpay" text must use Syne 800. Every body/UI text must use Inter 400/500.

**Banned fonts** — these must NOT appear anywhere in the final codebase:
- `"Red Hat Display"` → replace with `"Syne"` weight 800
- `"DM Sans"` → replace with `"Inter"` weight 400
- Any system-only font stack for display headings

**Google Fonts imports** — every HTML entry point must include:
```html
<link rel="preconnect" href="https://fonts.googleapis.com" />
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
<link href="https://fonts.googleapis.com/css2?family=Syne:wght@700;800&family=Inter:wght@400;500;600&display=swap" rel="stylesheet" />
```

**CSS @import** (alternative for CSS-only files):
```css
@import url("https://fonts.googleapis.com/css2?family=Syne:wght@700;800&family=Inter:wght@400;500;600&display=swap");
```

**Logo SVG wordmark** — the `<text>` element MUST use:
```
font-family="Syne, sans-serif" font-weight="800"
```
Do NOT vectorize/outline the text into glyph paths. Keep it as a live `<text>` element so browsers render it with the actual Syne font. If you cannot use a `<text>` element, the SVG `font-family` must still reference Syne.

**Admin portal** — `churpay-api/public/admin/styles.css` must define:
```css
--font: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
--font-display: "Syne", sans-serif;
```
Use `var(--font-display)` for headings (h1, h2, dashboard titles). Use `var(--font)` for body/UI.

**Validation** — after completing all changes, confirm zero hits:
```bash
grep -rn '"Red Hat Display"' churpay-web/src/ churpay-api/public/
grep -rn '"DM Sans"' churpay-web/src/ churpay-api/public/
```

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
| A3 | `brand/logo.js` | **Line 8 currently contains the old wifi-wordmark SVG** with `#0094ab` (icon) and `#153360` (wordmark text). Replace `logoSvgXml` with the **Vessel wordmark/lockup** (open C mark + "churpay" Syne 800 text) — NOT the mark-only icon. `BrandLogo` renders this as the full lockup on Welcome/Login screens at landscape aspect ratio, so keep `aspectRatio: 2`. Use the wordmark SVG from Section 0 with `fill="#FAFAF9"` (dark bg default). Update `usage.lightBg` to `{ recommendedBg: "#FAFAF9", preferredText: "#0A0A0A" }` and `usage.darkBg` to `{ recommendedBg: "#0A0A0A", preferredText: "#FFFFFF" }`. If mark-only usage is needed elsewhere (e.g. app icon, success screen), add a separate `markSvgXml` export alongside `svgXml` rather than replacing the wordmark. |
| A4 | `churpay-api/brand/brand.js` | Mirror of A1 — apply same changes |
| A5 | `churpay-api/brand/tokens.css` | Mirror of A2 — apply same changes |
| A6 | `churpay-api/public/brand/tokens.css` | Mirror of A2 — this is the copy that `give.html` and `giving-link.html` import via `<link>` |

### Group B — Native App & Expo Config

| # | File | What to change |
|---|------|---------------|
| B1 | `app.json` | Line 9: icon path stays `./assets/generated/icon-1024.png` (regenerate the PNG). Line 11: splash path stays `./assets/generated/splash-2000.png` (regenerate the PNG). Line 13: `backgroundColor` → `"#0A0A0A"`. Line 51: adaptive icon path stays (regenerate the PNG). Line 52: adaptive icon `backgroundColor` → `"#0A0A0A"`. |
| B2 | `assets/generated/icon-1024.png` | Regenerate: Vessel mark (teal `#0BA896` on ink `#0A0A0A`) at 1024×1024 |
| B3 | `assets/generated/adaptive-icon-foreground-1024.png` | Regenerate: Vessel mark centered, transparent bg, 1024×1024 |
| B4 | `assets/generated/splash-2000.png` | Regenerate: Vessel mark centered on `#0A0A0A`, 2000px tall. Splash uses the mark only, not the full lockup. |
| B5 | `icon.png` | Regenerate: Vessel mark at root icon size |
| B6 | `App.js` | Line 1406: replace `#EAF2FF` → `rgba(255,255,255,0.92)`. Add Syne font loading for headlines via expo-font. Apply the locked native brand behavior above: boot uses mark-only, pre-session auth screens keep the top brand, logged-in screens remove the top logo. |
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
| D2 | `churpay-api/public/give.html` | Update font stack to Inter. Replace teal gradient fallback `rgba(14,165,183,.18)` → `rgba(11,168,150,.12)`. Replace fallback hex `#070A12` → `#0A0A0A`. |
| D3 | `churpay-api/public/giving-link.html` | Same changes as D2 |
| D4 | `churpay-api/public/favicon.png` | Regenerate: Vessel mark |
| D5 | `churpay-api/public/apple-touch-icon.png` | Regenerate: Vessel mark |

### Group E — Email Templates (server-side JS with inline HTML)

| # | File | What to change |
|---|------|---------------|
| E1 | `churpay-api/src/email-branding.js` | Line 2: `BRAND.navy` → `"#0A0A0A"`. Line 3: `BRAND.teal` → `"#0BA896"`. Replace all inline `color:#0f172a` → `#0A0A0A`. Replace `background:#0f766e` → `#0BA896`. Replace `color:#0f766e` → `#0BA896`. Replace `background:#e6f7f9` → `rgba(11,168,150,0.12)`. Keep email body `background:#FAFAF9` and card `background:#FFFFFF` (emails stay light). Update font stack to `Inter, 'Segoe UI', Arial, sans-serif`. |
| E2 | `churpay-api/src/book-demo-email.js` | Line 31: `BRAND.navy` → `"#0A0A0A"`. Line 32: `BRAND.teal` → `"#0BA896"`. Same inline color replacements as E1. |
| E3 | `churpay-api/src/payments/apply-payment-event.js` | Replace all inline `color:#0f172a` → `#0A0A0A`. Replace gradient `linear-gradient(135deg,#0f2f57 0%,#00a9c0 100%)` → `background:#0A0A0A`. Replace `#cde8ff` → `rgba(255,255,255,0.55)`. Update font stack. |
| E4 | `churpay-api/src/routes.payments.js` | Line 29093: Replace inline `:root` vars — `--text: #0f172a` → `#0A0A0A`, `--brand: #0ea5b7` → `#0BA896`, `--bg: #ffffff` → `#FAFAF9`, `--soft: #f8fbfd` → `#F5F5F4`. Line 7278: `background:#00a9c0` → `#0BA896`. |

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
      text: "#0A0A0A",
      muted: "rgba(8,8,10,0.55)",
      border: "rgba(8,8,10,0.07)",
      primary: "#0BA896",
      accent: "#0A0A0A",
      focus: "rgba(11,168,150,0.12)",
      onPrimary: "#FAFAF9",
    },
    dark: {
      background: "#0A0A0A",
      card: "#141518",
      text: "rgba(255,255,255,0.92)",
      muted: "rgba(255,255,255,0.55)",
      border: "rgba(255,255,255,0.07)",
      primary: "#0BA896",
      accent: "#0DC5AE",
      focus: "rgba(11,168,150,0.12)",
      onPrimary: "#0A0A0A",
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

  --cp-bg: #0A0A0A;
  --cp-surface: #0E0F11;
  --cp-card: #141518;
  --cp-elevated: #1A1B1F;
  --cp-card-border: rgba(255,255,255,0.07);
  --cp-line: rgba(255,255,255,0.07);
  --cp-line-strong: rgba(255,255,255,0.14);

  --cp-text: rgba(255,255,255,0.92);
  --cp-text-muted: rgba(255,255,255,0.55);
  --cp-text-faint: rgba(255,255,255,0.25);
  --cp-text-on-primary: #0A0A0A;

  --cp-primary: #0BA896;
  --cp-primary-hover: #0DC5AE;
  --cp-accent: #0A0A0A;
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

  --cp-hero: linear-gradient(140deg, rgba(11,168,150,0.18), rgba(8,8,10,0.28), #0A0A0A);
}
```

## 4. Admin Portal — LOCKED Vessel Design System

> **Source of truth:** `admin-vessel-redesign.html` (all 6 tabs) and `admin-churchlife-tabs.html` (all 11 Church Life sub-tabs).
> These HTML mockups are the exact visual target. Match them pixel-for-pixel.

### 4.0 Design Principles (NON-NEGOTIABLE)

1. **Two colors carry everything.** Teal `#0BA896` carries the brand. Ink `#0A0A0A` carries the content. No gradients, no extra accent colors, no navy, no blue.
2. **Restraint.** Teal is used ONLY for: the mark, primary CTAs, status chips, and the lead stat in each view. Everything else is ink/gray.
3. **Editorial typography.** Syne 800 for all headings — tight letter-spacing (`-0.02em` to `-0.04em`). Inter 400/500 for body/UI.
4. **Ink sidebar, light content.** Sidebar is `#0A0A0A`. Main content area is `#FAFAF9` page with `#FFFFFF` cards.
5. **The mark lives in the sidebar.** The Vessel mark (open C, 260° arc, upward tick) sits top-left in the sidebar, always teal, paired with the "chur**pay**" wordmark in Syne 800 (white text, "pay" in teal).

### 4.1 Shell Layout

```
┌─────────────────────────────────────────────┐
│ SIDEBAR (224px)  │  MAIN CONTENT            │
│ #0A0A0A          │  #FAFAF9 page bg          │
│                  │                           │
│ [mark] churpay   │  TOPBAR (#FFFFFF)         │
│ ─────────────    │  ├─ kicker (10px caps)    │
│ Home             │  ├─ h1 (Syne 800, 20px)  │
│ Finance          │  └─ user name + role      │
│ People           │                           │
│ ● Church Life    │  CONTENT AREA             │
│ Comms            │  ├─ hero card             │
│ Setup            │  ├─ stat grid             │
│                  │  ├─ tables / cards        │
│ v2.0 · Vessel    │  └─ ...                   │
└─────────────────────────────────────────────┘
```

### 4.2 CSS Variables — `:root` block

Replace the existing `:root` block (lines 1–26) with:

```css
:root {
  /* Page */
  --bg: #FAFAF9;
  --bg-soft: #F5F5F4;
  --panel: #FFFFFF;
  --panel-2: #F5F5F4;
  --border: rgba(10,10,10,0.06);
  --border-strong: rgba(10,10,10,0.14);

  /* Text */
  --text: #0A0A0A;
  --text-soft: rgba(10,10,10,0.45);
  --text-faint: rgba(10,10,10,0.28);

  /* Brand */
  --primary: #0BA896;
  --primary-2: #0DC5AE;
  --danger: #E5463A;
  --ok: #1E9E6B;
  --warn: #F59E0B;
  --warn-text: #C77D08;

  /* Sidebar (ink) */
  --sidebar-bg: #0A0A0A;
  --sidebar-text: rgba(255,255,255,0.92);
  --sidebar-muted: rgba(255,255,255,0.4);
  --sidebar-border: rgba(255,255,255,0.07);
  --sidebar-active-bg: #0BA896;
  --sidebar-active-text: #0A0A0A;

  /* Layout */
  --sidebar-width: 224px;
  --radius-sm: 12px;
  --radius-md: 16px;
  --radius-lg: 18px;
  --radius-xl: 22px;
  --radius-pill: 999px;

  /* Spacing */
  --space-1: 6px;
  --space-2: 10px;
  --space-3: 14px;
  --space-4: 18px;
  --space-5: 24px;
  --space-6: 32px;

  /* Elevation */
  --shadow-1: 0 8px 24px rgba(10,10,10,0.06);

  /* Fonts */
  --font: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
  --font-display: "Syne", sans-serif;
}
```

### 4.3 Sidebar Styles

```css
/* Sidebar — ink background */
.sidebar {
  width: var(--sidebar-width);
  background: var(--sidebar-bg);
  color: var(--sidebar-text);
  padding: 28px 16px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

/* Mark + wordmark lockup */
.sidebar-brand {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 4px 12px 24px;
}
.sidebar-wordmark {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 19px;
  letter-spacing: -0.04em;
  color: var(--sidebar-text);
}
.sidebar-wordmark .pay { color: var(--primary); }

/* Nav items */
.sidebar-nav-item {
  padding: 11px 14px;
  border-radius: var(--radius-sm);
  font-size: 13px;
  font-weight: 500;
  color: var(--sidebar-muted);
  letter-spacing: -0.01em;
}
.sidebar-nav-item.active {
  color: var(--sidebar-active-text);
  background: var(--sidebar-active-bg);
  font-weight: 600;
}

/* Footer */
.sidebar-footer {
  margin-top: auto;
  padding: 8px 6px 0;
  border-top: 1px solid var(--sidebar-border);
  font-size: 11px;
  color: rgba(255,255,255,0.2);
}
```

### 4.4 Topbar Styles

```css
.topbar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 18px 32px;
  border-bottom: 1px solid var(--border);
  background: var(--panel);
}
.topbar-kicker {
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.12em;
  text-transform: uppercase;
  color: var(--text-faint);
  margin-bottom: 2px;
}
.topbar h1 {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 20px;
  letter-spacing: -0.03em;
  color: var(--text);
}
```

### 4.5 Component Styles

**Cards:**
```css
.card {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  padding: 24px;
}
.card h3 {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 15px;
  letter-spacing: -0.02em;
  color: var(--text);
  margin-bottom: 4px;
}
.card .subtitle {
  font-size: 12px;
  color: var(--text-soft);
}
```

**Hero card:**
```css
.hero-card {
  border-radius: var(--radius-xl);
  padding: 32px;
  position: relative;
  overflow: hidden;
}
.hero-card::after {
  content: "";
  position: absolute;
  right: -40px; top: -40px;
  width: 220px; height: 220px;
  background: radial-gradient(circle, rgba(11,168,150,0.06) 0%, transparent 70%);
  pointer-events: none;
}
.hero-card h2 {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 24px;
  letter-spacing: -0.03em;
  line-height: 1.1;
  color: var(--text);
}
.hero-card p {
  font-size: 13px;
  color: var(--text-soft);
  max-width: 380px;
}
```

**Stat cards:**
```css
.stat-value {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 22px;
  letter-spacing: -0.03em;
  color: var(--text);
}
.stat-value.teal { color: var(--primary); }
.stat-label {
  font-size: 10px;
  font-weight: 600;
  color: var(--text-soft);
  margin-top: 3px;
  text-transform: uppercase;
  letter-spacing: 0.07em;
}
```

**Tables:**
```css
.table-card {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  overflow: hidden;
}
.table-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 16px 24px;
  border-bottom: 1px solid rgba(10,10,10,0.05);
}
.table-header h3 {
  font-family: var(--font-display);
  font-weight: 800;
  font-size: 14px;
  letter-spacing: -0.02em;
}
.table-header .count {
  font-size: 10px;
  font-weight: 600;
  color: var(--text-soft);
  background: rgba(10,10,10,0.04);
  padding: 3px 10px;
  border-radius: var(--radius-pill);
}
table th {
  font-size: 10px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.1em;
  color: rgba(10,10,10,0.3);
  padding: 9px 24px;
  border-bottom: 1px solid var(--border);
}
table td {
  padding: 11px 24px;
  font-size: 13px;
  color: var(--text);
  border-bottom: 1px solid rgba(10,10,10,0.04);
}
table td.dim { color: var(--text-soft); }
```

**Badges / status chips:**
```css
.badge {
  display: inline-block;
  padding: 3px 10px;
  border-radius: var(--radius-pill);
  font-size: 10px;
  font-weight: 700;
}
.badge-ok     { background: rgba(30,158,107,0.08);  color: #1E9E6B; }
.badge-warn   { background: rgba(245,158,11,0.08);  color: #C77D08; }
.badge-danger { background: rgba(229,70,58,0.08);   color: #E5463A; }
.badge-teal   { background: rgba(11,168,150,0.08);  color: #0BA896; }
```

**Buttons:**
```css
.btn {
  padding: 8px 16px;
  border-radius: var(--radius-pill);
  font-size: 12px;
  font-weight: 600;
  border: none;
  letter-spacing: -0.01em;
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.btn-primary { background: var(--primary); color: var(--text); }
.btn-ghost   { background: transparent; border: 1px solid var(--border); color: var(--text); }
.btn-danger  { background: transparent; border: 1px solid rgba(229,70,58,0.2); color: var(--danger); font-size: 11px; }
```

**Sub-tab pills (Church Life):**
```css
.sub-tab {
  padding: 7px 14px;
  border-radius: var(--radius-pill);
  font-size: 11px;
  font-weight: 600;
  color: var(--text-soft);
  background: transparent;
  border: 1px solid transparent;
}
.sub-tab.active {
  background: var(--text);
  color: var(--bg);
}
```

### 4.6 Color Replacement Map (hardcoded values in `styles.css` and `app.js`)

| Find | Replace | Context |
|------|---------|---------|
| `#0ea5b7` | `#0BA896` | Old primary |
| `#0ea5a3` | `#0BA896` | Old primary variant |
| `#0b7a89` | `#0DC5AE` | Old primary-2 |
| `#f87171` | `#E5463A` | Old danger |
| `#34d399` | `#1E9E6B` | Old success |
| `#0f172a` | `#0A0A0A` | Old navy bg |
| `#111827` | `#F5F5F4` | Old bg-soft |
| `#0b1424` | `#F5F5F4` | Old panel-2 |
| `#1e3a5f` | `#0A0A0A` | Old navy gradients |
| `"Segoe UI", "Inter"` | `"Inter", -apple-system` | Font stack order |

Also in `app.js`: replace any hardcoded `#0ea5a3` in SVG/chart code → `#0BA896`.

### 4.7 LOCKED: All 6 Admin Tab Designs

#### Tab 1 — Home
- **Kicker:** "Admin Portal"
- **Hero card:** Church name as Syne 800 h2 (e.g. "The Great Commission"), subtitle with member greeting
- **Stat grid (4 cols):** Lead stat in teal (e.g. total giving amount), others ink. Labels: uppercase 10px
- **Action cards (3 cols):** Syne 800 h4 title + Inter body description
- **Two-col tables:** "Recent transactions" + "Fund totals" side by side

#### Tab 2 — Finance
- **Kicker:** "Giving & Payments"
- **Hero card:** "Review giving" — Syne 800 h2 with subtitle
- **Stat grid (4 cols):** Lead giving stat in teal, others ink
- **Two-col layout:** "Giving trend" chart card + "Recent giving" table
- **Full-width table:** "Church donors" with name/total/last gift/method

#### Tab 3 — People
- **Kicker:** "People & Roles"
- **Card:** "People" h3 + subtitle about member records
- **Table with filter bar:** Search input + role dropdown + Apply button
- **Full table:** Name / Phone / Email / Role (teal badge) / Joined

#### Tab 4 — Church Life (see Section 4.8 for all 11 sub-tabs)
- **Kicker:** "Church Life"
- **Sub-tab pill bar:** Overview · Attendance · Insights · Services · Care · Groups · Prayer · Events · Broadcasts · Volunteers · Children
- Active pill: ink bg (`#0A0A0A`), white text
- Inactive pill: transparent bg, muted text

#### Tab 5 — Comms
- **Kicker:** "Comms & Follow-up"
- **CTA button:** "Send broadcast" (teal, top-right)
- **Hero card:** "Reach your church" — Syne 800 h2
- **Stat grid (4 cols):** Recent broadcasts, audience reached, sent, failed
- **Table:** "Broadcasts" with title/status/audience/sent date
- **Two-col layout:** "Saved audiences" (name/segment/status) + "Templates" (name/segment/status)

#### Tab 6 — Setup
- **Kicker:** "Admin Portal"
- **Two-col form layout:**
  - Left: "Church profile" — church name, join code, Save changes (teal)
  - Right: "Admin account" — full name, email, new password, Save changes (teal)
- **Two-col info cards:**
  - Left: "Payments" — payment provider connected status (teal badge), Refresh status button
  - Right: "ChurPay Growth" — plan name, price, usage bar (teal fill)
- **Full-width card:** "Accountant access" — checkboxes (Dashboard, Transactions, Statements, Funds, Members), Save access (teal)

### 4.8 LOCKED: All 11 Church Life Sub-tab Designs

> Every sub-tab shares the same shell: ink sidebar, topbar with "Church Life" kicker, sub-tab pill bar at the top of content area.

#### Sub-tab 1 — Overview
- **Hero card:** "Sunday Morning Service" — Syne 800 h2, subtitle about live ministry flow
- **Stat grid (4 cols):** Last attendance (teal), open care cases, active groups, prayer requests
- **Two-col tables:** "Recent services" (service/date/attendance/status) + "Care needing attention" (title/status/due)

#### Sub-tab 2 — Attendance
- **Card:** "Attendance overview" with service selector dropdown
- **Stat grid (3 cols):** This week (teal), last week, 4-week average
- **Chart card:** "Attendance trend" — service name + last 8 weeks
- **Table:** "Check-in records" with name/check-in time/method (App=teal badge, Desk=green badge)/door

#### Sub-tab 3 — Insights
- **Hero card:** "Ministry insights" — Syne 800 h2
- **Stat grid (4 cols):** Attendance growth % (teal), retention rate, avg services/month, new visitors (90d)
- **Two-col layout:**
  - Left: "Engagement trend" chart card
  - Right: "Visitor journey" funnel — 4 teal progress bars (First-time → Returned → Joined → Active in groups)
- **Full-width card:** "Attendance heatmap" chart

#### Sub-tab 4 — Services & Check-ins
- **CTA button:** "+ New service" (teal, top-right)
- **Card:** "Service management" description
- **Table:** "Services" with name/day/time/check-in status/status
- **Two-col layout:**
  - Left: "Check-in desk" — service selector + door mode selector + "Open check-in desk" teal button
  - Right: "Quick stats" — 2-col stat grid (checked in teal, visitors ink)

#### Sub-tab 5 — Care
- **CTA button:** "+ New case" (teal, top-right)
- **Card:** "Pastoral care" description
- **Stat grid (4 cols):** Open cases (teal), overdue, closed this month, avg days to close
- **Table:** "Active care cases" with person/type/title/assigned/status/due
- **Card:** "Care timeline" — vertical timeline with colored dots (teal=action taken, gray=info, warn=needs attention, red=overdue) + h4 title + p description

#### Sub-tab 6 — Groups
- **CTA button:** "+ New group" (teal, top-right)
- **Card:** "Groups" description
- **Stat grid (4 cols):** Total groups (teal), active, total members, meetings this month
- **Table:** "All groups" with group/leader/members/meets/status (Active=teal, Paused=green)

#### Sub-tab 7 — Prayer
- **CTA button:** "+ Add request" (teal, top-right)
- **Hero card:** "Prayer focus" — Syne 800 h2
- **Two-col layout:**
  - Left: "This week's focus" card with teal left border (3px solid `#0BA896`) + description text + chip tag
  - Right: "Prayer stats" — 2-col stat grid (active requests teal, answered this month ink)
- **Table:** "Prayer requests" with request/from/date/status (Active=teal, Answered=green)

#### Sub-tab 8 — Events
- **CTA button:** "+ New event" (teal, top-right)
- **Stat grid (3 cols):** Upcoming (teal), this week, total registrations
- **Table:** "Upcoming events" with event/date/time/registered/capacity/status (Open=teal, Filling up=warn)
- **Table:** "Past events" with event/date/attended/status (Completed=green)

#### Sub-tab 9 — Broadcasts
- **CTA button:** "+ New broadcast" (teal, top-right)
- **Card:** "Ministry broadcasts" description (distinct from Comms tab)
- **Stat grid (3 cols):** Sent this month (teal), audience reached, drafts
- **Table:** "Recent broadcasts" with title/type (SMS/Push/Email)/audience/sent/status (Sent=green, Draft=warn)

#### Sub-tab 10 — Volunteers & Rotas
- **CTA button:** "+ Add volunteer" (teal, top-right)
- **Card:** "Volunteers & Rotas" description
- **Stat grid (4 cols):** Active volunteers (teal), ministries, upcoming rotas, reviews due
- **Table:** "Ministries" with ministry/lead/volunteers/next rota
- **Rota grid card:** "Upcoming rota — [date]" subtitle "[service name]"
  - 5-column grid: Role / Assigned / Backup / Confirmed (teal=Yes, warn=Pending) / Notes
  - Grid uses `1px` gap with `rgba(10,10,10,0.04)` background showing through as lines

#### Sub-tab 11 — Children's Church
- **CTA button:** "+ Register child" (teal, top-right)
- **Card:** "Children's Church" description
- **Stat grid (4 cols):** Registered children (teal), checked in today, age groups, volunteers on duty
- **Two-col layout:**
  - Left table: "Age groups" with group/ages/children/room
  - Right card: "Today's volunteers" — avatar circles (teal bg `rgba(11,168,150,0.1)`, teal initials) + name + role
- **Table:** "Checked-in children" with child/age/group/guardian/check-in time/status (In class=teal)
- **Safety card:** Red left border (`3px solid #E5463A`) — "Safety protocol" with guardian checkout rules

### 4.9 Validation — Admin Portal

After completing all admin portal changes, confirm:
```bash
# Zero old colors
grep -rn '#0ea5b7\|#0ea5a3\|#0b7a89\|#f87171\|#34d399\|#0f172a\|#1e3a5f\|#111827\|#0b1424' churpay-api/public/admin/

# Syne loaded
grep -n 'Syne' churpay-api/public/admin/index.html

# font-display variable exists
grep -n 'font-display' churpay-api/public/admin/styles.css

# No old font stacks
grep -n '"Segoe UI", "Inter"' churpay-api/public/admin/styles.css
```

## 4A. Super Admin Portal — LOCKED Vessel Design System

> **Source of truth:** `super-vessel-redesign.html` — all 11 panels. Match pixel-for-pixel.
> The super admin portal reuses the same `admin/styles.css` stylesheet. All Section 4 design principles, CSS variables, and component styles apply identically. This section only documents what is **different** from the church admin portal.

### 4A.0 Key Differences from Church Admin

1. **Sidebar nav grouping.** Two groups separated by a divider + uppercase label:
   - **Core:** Overview, Revenue, Churches, Onboarding, Growth Ops, Platform
   - **Tools:** Transactions, Funds, Jobs, Members, Audit Logs
2. **Group labels** in sidebar: `font-size: 10px; font-weight: 700; letter-spacing: 0.1em; text-transform: uppercase; color: rgba(255,255,255,0.18);`
3. **Onboarding badge count** — red pill on the nav item: `background: #E5463A; color: #fff; font-size: 9px; font-weight: 700; padding: 2px 7px; border-radius: 999px;`
4. **Category chips** — each panel starts with a teal chip label (e.g. "Platform Overview", "Revenue", "Activation", "Growth Ops", "Revenue Tools", "Members", "Compliance") above the hero/intro card.
5. **Stat grids use 6 columns** (not 4) for overview panels to fit more platform-wide metrics.
6. **Kicker text** per panel: "Super Admin Portal", "Growth Ops", "Activation", "Platform Control", "Revenue Tools", "Jobs", "Members", "Compliance".
7. **Footer:** `v2.0 · Super Admin` (not `v2.0 · Vessel`).

### 4A.1 LOCKED: All 11 Super Admin Panel Designs

#### Panel 1 — Overview (Core)
- **Kicker:** "Super Admin Portal"
- **Chip:** "Platform Overview"
- **Hero card:** "Overview" — system health description
- **Stat grid row 1 (6 cols):** Donations 30d (teal), total processed, net platform revenue, active churches, active funds, failed payments
- **Stat grid row 2 (6 cols):** Growth active, growth trialing, growth past due, projected MRR (teal), projected ARR, renewals next 30d
- **Two-col layout:**
  - Left: "Revenue breakdown" — inline metric rows (fees collected, provider fees, super cut, month fees, subscriptions)
  - Right: "Recent platform transactions" table — ref/donation/fee/church/status/date

#### Panel 2 — Revenue (Core)
- **Kicker:** "Super Admin Portal"
- **Chip:** "Revenue"
- **Hero card:** "Revenue & Growth"
- **Stat grid (6 cols):** Website sessions (teal), page views, demo bookings, contact messages, trial starts, new members
- **Two-col charts:** "Traffic trend" + "Growth trend" (chart placeholders)
- **Two-col tables:** "Top pages" (page/views/sessions/users) + "Growth funnel" (date/bookings/contacts/trials/members)

#### Panel 3 — Churches (Core)
- **Kicker:** "Super Admin Portal"
- **Chip:** "Churches"
- **CTA button:** "Create church" (teal, top-right)
- **Table with filter bar:** Search + Limit + Apply
- **Church table:** Church/join code/status/growth/created/actions (View button)
- **Church detail card (below table):**
  - Church name + join code subtitle
  - Stat grid (6 cols): Growth status (teal), total processed, recent transactions, staff, funds, last activity
  - Action buttons: Invite admin, Mark growth past due, Cancel growth (danger)
  - Two-col tables: "Funds" (name/code/status) + "Staff" (name/email/role)

#### Panel 4 — Onboarding (Core)
- **Kicker:** "Activation"
- **Chip:** "Activation"
- **Description:** "Review documents, fix details, and approve churches from one calmer activation queue."
- **Table with filter bar:** Status dropdown + Search + Limit + Apply
- **Onboarding table:** Church/code/admin/email verified/docs/status/submitted
- **Request detail card (below table):**
  - Two-col layout: Church details (name/join code/address) + Admin details (name/email/phone)
  - Document action buttons: Preview CIPC, Preview bank letter, Edit details, Replace CIPC, Replace bank letter
  - Decision buttons: Approve (teal) + Reject (danger)

#### Panel 5 — Growth Ops (Core)
- **Kicker:** "Growth Ops"
- **Chip:** "Growth Ops"
- **Hero card:** "Growth Ops & CRM"
- **Stat grid (6 cols):** Leads (teal), demos booked, onboarding pending, growth active, at risk, pipeline rows
- **Two-col layout:** "CRM pipeline" table (church/stage/growth/contact/updated) + "Growth demand graph" chart
- **Full-width table:** "Demo bookings" with filter bar — church/contact/slot/meeting/status/submitted

#### Panel 6 — Platform (Core)
- **Kicker:** "Platform Control"
- **Chip:** "Platform Control"
- **Description:** "Environment, rate-limit, and maintenance visibility."
- **Two-col cards:**
  - Left: "Environment" — data rows (runtime, webhook status with green badge)
  - Right: "Rate limits" — data rows (current limits, maintenance mode with green badge)
- **Table:** "Legal & content" — key/title/version/updated/actions (Edit button)

#### Panel 7 — Transactions (Tools)
- **Kicker:** "Revenue Tools"
- **Chip:** "Revenue Tools"
- **CTA button:** "Export CSV" (ghost, top-right)
- **Full filter bar:** Church/Fund/Provider/Status/Search/From/To/Limit + Apply
- **Full table:** Ref/donation (Syne bold)/fee/total/super cut/church/fund/status/date

#### Panel 8 — Funds (Tools)
- **Kicker:** "Revenue Tools"
- **Chip:** "Revenue Tools"
- **Filter bar:** Church + Search + Apply
- **Table:** Name/code/church/status/created/actions (QR + Edit buttons)

#### Panel 9 — Jobs (Tools)
- **Kicker:** "Jobs"
- **CTA button:** "Create advert" (teal, top-right)
- **Filter bar:** Status/Church/Search/Limit + Apply
- **Table:** Title/church/type/status (Published=teal, Draft=warn, Closed=green)/published/expires/actions
- **Job form card (below table):** Two-column form grid — title, church, status, employment type, location, department, description (full-width textarea), application URL, expires at + Save/Reset/Delete buttons

#### Panel 10 — Members (Tools)
- **Kicker:** "Members"
- **Chip:** "Members"
- **Filter bar:** Search + Role dropdown + Church dropdown + Apply
- **Full table:** Name/phone/email/church/role (Admin=teal, Member=green)/last active/joined/actions (Manage button)

#### Panel 11 — Audit Logs (Tools)
- **Kicker:** "Compliance"
- **Chip:** "Compliance"
- **Description:** "Latest super-admin activity — actor, action, and timestamp records."
- **Table:** "Recent activity" — time/actor/action (descriptive action strings)

### 4A.2 Super Admin Color & File References

The super admin portal lives at `churpay-api/public/super/`. Key files:
- `churpay-api/public/super/index.html` — imports `admin/styles.css` (shared stylesheet)
- `churpay-api/public/super/app.js` — application logic with hardcoded colors to replace
- `churpay-api/public/super/login/index.html` — login page

Apply the same color replacement map from Section 4.6 to all super admin files. The super admin shares `admin/styles.css`, so CSS changes propagate automatically. Only `app.js` needs separate color fixes for any hardcoded hex values in chart/SVG code.

### 4A.3 Validation — Super Admin

```bash
# Zero old colors in super admin JS
grep -rn '#0ea5b7\|#0ea5a3\|#0b7a89\|#f87171\|#34d399\|#0f172a\|#1e3a5f' churpay-api/public/super/

# Syne loaded (inherits from admin index, verify super index also links)
grep -n 'Syne\|fonts.googleapis' churpay-api/public/super/index.html
```

## 5. Website Styles — `churpay-web/src/styles.css`

**Line 1** — Replace Google Fonts import:
```css
@import url("https://fonts.googleapis.com/css2?family=Syne:wght@400;600;700;800&family=Inter:wght@400;500;600;700&display=swap");
```

**Lines 3–20** — Replace `:root`:
```css
:root {
  --cp-teal: #0BA896;
  --cp-bg: #0A0A0A;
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
- Remove `--cp-navy` variable. Replace all `var(--cp-navy)` references → `var(--cp-teal)` or `#0A0A0A` depending on context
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
| `#1E3A5F` / `#1e3a5f` | `#0A0A0A` | Old navy |
| `#1F2B4F` / `#1f2b4f` | `#0A0A0A` | Old accent navy |
| `#153360` | `#0A0A0A` | Old logo text |
| `#0f172a` | `#0A0A0A` | Old email/admin navy |
| `#0f2f57` | `#0A0A0A` | Old email gradient dark |
| `#061A3A` / `#061a3a` | `#0A0A0A` | Old dark bg |
| `#070A12` | `#0A0A0A` | Old tokens bg |
| `#111827` | Context-dependent: `#0E0F11` (dark surface) or `#F5F5F4` (admin light) | Old bg-soft |
| `#0B244A` / `#0b244a` | `#141518` | Old dark card |
| `#0B1020` / `#0b1020` | `#141518` | Old tokens surface/card |
| `#0b1424` | Context-dependent: `#1A1B1F` (dark) or `#F5F5F4` (admin light) | Old panel-2 |
| `#0B1324` / `#0b1324` | `rgba(255,255,255,0.92)` (dark) / `#0A0A0A` (light) | Old text |
| `#10233b` | `rgba(255,255,255,0.92)` (dark) / `#0A0A0A` (light) | Old web text |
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
| `#03121F` / `#03121f` | `#0A0A0A` | Old dark onPrimary |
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

Email clients have poor CSS support. Keep emails using **light backgrounds** (`#FAFAF9`) with **dark text** (`#0A0A0A`) for readability. The accent header band should use `background:#0A0A0A` with teal text/logo, or `background:#0BA896` with ink text. Do NOT send dark-mode-only emails.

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
