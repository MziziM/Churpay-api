# Projects page + giving modals — implementation spec

**For:** Codex
**Visual source of truth:** [`churpay-web/public/projects-redesign-mockup.html`](public/projects-redesign-mockup.html) — open at `localhost:5173/projects-redesign-mockup.html`. Every layout, spacing, color, type size and interaction in this spec already exists, working, in that file. When in doubt, match the mockup pixel-for-pixel.

**Goal:** Replace the generic, `event-*`-borrowed `/projects` UI with a dedicated Churpay-branded design, and add four branded modals (project detail, give, share, thank-you). Keep the carousel and the filter bar.

**Brand mark:** Use the canonical **stacked-bars mark** (teal `#09a895`). Inline SVG (tight, recolorable) — matches the live nav and `public/assets/brand/churpay-mark.svg`:
```html
<svg viewBox="0 0 472 496" fill="#09a895" aria-hidden="true"><rect x="0" y="0" width="472" height="166" rx="83"/><circle cx="82" cy="248" r="83"/><rect x="0" y="330" width="472" height="166" rx="83"/></svg>
```
(Earlier experimental logo directions are superseded — do **not** use them.)

---

## 1. Scope & files

| File | Change |
|---|---|
| `churpay-web/src/App.jsx` | Rewrite `ProjectsPage`, `ProjectGrid`, `ProjectCarousel` (lines ~1671–1942). Add 4 modal components + shared modal shell. Add a project-detail open/close state. **Do not touch `EventsPage`, `EventPosterGrid`, `EventPosterCarousel`** — they share the old `event-*`/`carousel-*` classes, which is exactly why we are namespacing the new styles. |
| `churpay-web/src/styles.css` | Append a new `/* ===== Projects redesign ===== */` block. Port the mockup's `<style>` rules, renamed with the prefixes in §3. Do **not** redefine `:root` tokens — reuse the existing ones. |
| API | Optional: add `giverCount` to `/api/public/projects` (see §2). |

No new dependencies. No router changes (the `/projects` route stays; giving still flows through `buildProjectGivePath`).

---

## 2. Data

`GET ${API_BASE}/api/public/projects?limit=24` already returns everything except giver count. Per-project fields (confirmed in `churpay-api/src/routes.public.js`):

| Field | Use |
|---|---|
| `title` | Card + carousel + modal headline |
| `slug` | Give path |
| `summary` | Card description (2-line clamp), carousel none |
| `story` | **Project detail modal** body (falls back to `summary`) |
| `coverImageUrl`, `imageUrls[]` | Images — use existing `getProjectImageUrl()`; detail-modal gallery uses `[coverImageUrl, ...imageUrls]` deduped |
| `targetAmount`, `raisedAmount` | Progress — use existing `getProjectProgress()` |
| `progressPercent` (`null` = open-ended), `progressLabel` | Progress % / "Open-ended" |
| `endsAt` (nullable) | Derive **days left** = `ceil((endsAt - now)/86400000)`; hide the chip if null or ≤0 |
| `churchName` | Eyebrow; **avatar initial** = `churchName.trim()[0].toUpperCase()` |
| `joinCode`, `fundCode` | Give path via existing `buildProjectGivePath()` |
| `currency` | Money formatting (current `formatProjectMoney` hardcodes `R `; leave as-is) |

**Not available — handle explicitly:**
- **Giver count.** The mockup shows "214 givers". Either (a) add `count(distinct t.member_id)` (or `count(*)` over paid txns) as `giverCount` to the `project_giving` CTE and surface it, or (b) omit the givers chip entirely. **Recommended: add it** — it's a one-line addition to the existing CTE and it's strong social proof for giving. If omitted, drop the chip everywhere (carousel meta, card has none, detail stats → 2 columns).

Keep the existing `projects.filter(p => p?.title && p?.joinCode)` guard.

---

## 3. Class-name map (namespace to avoid collisions)

The mockup uses generic names (`.card`, `.btn`, `.bar`, `.pct`, `.eyebrow`) that already exist in `styles.css`. Rename on the way in:

| Mockup class | Ship as | | Mockup class | Ship as |
|---|---|---|---|---|
| `.head` / `.stats` / `.stat` | `.pj-head` / `.pj-stats` / `.pj-stat` | | `.pcar*` | keep `.pj-car*` |
| `.eyebrow` | `.pj-eyebrow` | | `.filterbar` / `.pill` | `.pj-filterbar` / `.pj-pill` |
| `.card` (grid) | `.pj-card` | | `.search` | `.pj-search` |
| `.bar` / `.bar > i` | `.pj-bar` / `.pj-bar > i` | | `.scrim` / `.modal` | `.pjm-scrim` / `.pjm-modal` |
| `.btn` variants | reuse existing site buttons if equivalent, else `.pj-btn*` | | `#m-detail/give/share/thanks` | `.pjm-detail` etc. |

`.num` (tabular figures) and `.pj-eyebrow` are tiny utilities — define once. Buttons: if the site already has a teal primary + ghost button, reuse them; otherwise port `.pj-btn`, `.pj-btn-teal`, `.pj-btn-ghost`, `.pj-btn-white`, `.pj-btn-glass`.

---

## 4. Tokens — reuse, do not redefine

From existing `:root` in `styles.css`:
`--cp-teal: #09a895` (accent only), `--cp-text: #000`, `--cp-muted: #5f7189`, `--cp-border: #dbe5f2`, `--font-brand` (Codec Pro).

Add only these new tokens (scoped to the projects block, not `:root` if you prefer):
```
--teal-ink:#057264;   /* teal text on light bg (AA contrast) */
--teal-wash:#eafaf7;   /* teal tint chips/avatars */
--line:#e6edf4;        /* lighter hairline than --cp-border */
--paper:#f6f9fc;       /* segmented-control / receipt bg */
--r-card:18px; --r-modal:24px;
```
**Teal is an accent only** — progress fills, percentages, primary CTA, active states. Body text is black; secondary text is `--cp-muted`.

---

## 5. Page structure

```
ProjectsPage
 ├─ MarketingNav (unchanged)
 ├─ <main>
 │   ├─ loading / error / empty states (unchanged logic, restyle to .pj-eyebrow + muted text)
 │   └─ when projects.length:
 │       ├─ PjHeader            (NEW — editorial header + stats ledger)
 │       ├─ ProjectCarousel     (RESTYLED — branded, keeps existing behavior)
 │       ├─ PjFilterBar         (RESTYLED — sticky pills + count + search)
 │       └─ ProjectGrid         (RESTYLED — pj-card grid)
 ├─ Modals (rendered once at page root, driven by state):
 │   ├─ ProjectDetailModal
 │   ├─ GiveModal
 │   ├─ ShareModal
 │   └─ ThankYouModal
```

### State (lift into `ProjectsPage`)
```js
const [activeProject, setActiveProject] = useState(null); // project object
const [modal, setModal] = useState(null);                 // 'detail' | 'give' | 'share' | 'thanks' | null
```
Helpers: `openDetail(p)`, `openGive(p)`, `openShare(p)`, `openThanks(p)`, `closeModal()`.

### Behavior change (important)
- **Cards and carousel slides no longer navigate straight to the giving page.** A card/slide click → `openDetail(project)`.
- Inside the detail modal: **Give → `openGive`**, **Share → `openShare`**.
- Give modal **Continue** → real giving flow. For the live product, redirect to `buildProjectGivePath(activeProject, anonymous)` carrying the chosen amount/frequency as query params (e.g. `&amount=100&interval=monthly`). The thank-you modal is the **post-return success state** — wire it to the checkout-success callback, not to a fake button. In the mockup it's stubbed.
- Carousel "Give now" can shortcut directly to `openGive` (skips detail), "Learn more" → `openDetail`.

---

## 6. Section specs

### 6a. PjHeader (`.pj-head`)
Two-column grid `1.55fr / 1fr`, `align-items:end`, padding `64px 0 40px`.
- **Left:** `.pj-eyebrow` "Projects · Live from Churpay churches" → `<h1>` `clamp(40px,5.4vw,68px)`, weight 900, `letter-spacing:-.035em`, `line-height:.98`. Apply the teal highlight to the last word via a span: `background:linear-gradient(180deg,transparent 62%,var(--teal-wash) 62%)`. Lead paragraph, `--cp-muted`, `max-width:34ch`.
- **Right (`.pj-stats`):** `border-top:2px solid #000; padding-top:18px`, three `.pj-stat` rows (`flex; justify-content:space-between; align-items:baseline`). Big value `30px/900/-.03em` (first value teal via `--teal-ink`, `R` prefix in a muted `15px` `<small>`), right-aligned 2-line `12px` muted label.
- **Stats data:** aggregate from the loaded list — total raised = `Σ raisedAmount` (format compact, e.g. `R 4.2m`), active = `projects.length` (or API meta), funded = `count(progressPercent===100)`. If you don't want client aggregation, hardcode is **not** acceptable — compute from the array.

### 6b. ProjectCarousel (`.pj-car`) — restyle, keep logic
Keep the existing index/auto-advance/pause-on-hover/dots/arrows/counter/progress-bar logic from the current `ProjectCarousel`. Only the markup + CSS change. Use `projects.slice(0,6)`.
- Container: `position:relative; height:480px; border-radius:18px; overflow:hidden; background:#0a0a0a`.
- Slides: absolutely positioned, cross-fade via `opacity .55s` (`.active` = visible). `<img class="bg">` `object-fit:cover; transform:scale(1.04)`.
- Overlay `.pj-car-grad`: dual gradient — horizontal `rgba(8,12,20,.92)→.62→.12→transparent` (left-weighted so copy stays legible) plus a bottom vertical `.6→transparent`.
- Tag (top-left): glass chip `rgba(255,255,255,.16)` + blur + `1px` white-28% border, uppercase `.14em`.
- Copy (bottom-left, `padding:0 0 56px 44px`, `max-width:560px`, white): church row (glass avatar 30px + name 13px white-82%), `<h2>` `clamp(28px,4vw,44px)/900/-.035em`, progress block (raised `20px/900` + `raised` small; `.pct` in `#3ee0c9`; bar `7px` track white-20%, fill teal→`#2fe3cb`), meta row (target · givers · days-left, white-78%, bold values white), actions: **white button** "Give now" + **glass button** "Learn more".
- Controls: `1/6` counter top-right; **dots centered bottom (`bottom:44px`)**, active dot widens to `22px`; **arrow pair bottom-right** (`prev right:78px`, `next right:24px`, `bottom:34px`), 44px glass circles. Autoplay progress line `.pj-car-bar` at the very bottom (`height:3px`, teal fill, 5s `width:0→100%` keyframe, restarts each slide, frozen while paused).
- **Arrows must not sit at vertical-center** — they overlapped the headline there. Keep them as the bottom-right pair.

### 6c. PjFilterBar (`.pj-filterbar`) — restyle, keep logic
Keep existing `projectFilter`/`projectSearch` state + `filteredProjects` memo. `position:sticky; top:65px` (below nav), hairline top+bottom, blur bg.
- Pills (`.pj-pill`): `1.5px` border, `999px`, `13.5px/600`, muted; hover → black border+text; **active → solid black bg, white text**. Same four filters: All / Still raising / Funded / Open target.
- Right cluster: count `{filteredProjects.length} projects` (muted, tabular) + search field (`999px` pill, magnifier icon, `240px`).

### 6d. ProjectGrid (`.pj-card`)
Section: `.pj-eyebrow` "Active & raising" + a hairline rule, then grid `repeat(3,1fr)` gap `22px`.
Card (`<article>`, clickable → `openDetail`):
- Image `aspect-ratio:16/10`, `object-fit:cover`, hover `scale(1.04)`; badge top-left (`Project`, or **`Funded`** teal-filled when `progressPercent===100`, or `Open target`).
- Body: church row (6px teal dot + name, `12px/600` muted), `<h3>` `18.5px/800/-.02em`, summary `13.5px` muted **2-line clamp**, then mini-progress pinned to bottom (`margin-top:auto`): raised `15px/800` + `raised` small, `.pct` `--teal-ink` (or "Open" muted for open-ended), `6px` bar.
- Hover: `translateY(-3px)` + `--shadow-card`.
- Empty filter result → muted "No projects match this filter."

---

## 7. Modal system

### Shared shell (`.pjm-scrim` / `.pjm-modal`)
- Scrim: `position:fixed; inset:0; z-index:100; background:rgba(8,16,32,.55); backdrop-filter:blur(4px)`; flex-center; `padding:24px`; fade in `opacity .2s`.
- Modal: white, `border-radius:24px`, `--shadow-modal` (`0 40px 120px -40px rgba(8,24,48,.55)`), `max-height:92vh; overflow:auto`; enter transition `transform: translateY(12px) scale(.985) → none` `.22s`.
- Close button: top-right 38px circle, hairline border, `×` icon.
- Small Churpay stacked-bars mark + label in headers where shown (inline SVG above, teal `#09a895`).
- **Dismissal:** click on scrim backdrop (not modal), close button, and **Esc**. Lock `body` scroll while any modal is open; restore when the last closes.
- One scrim per modal; only the one matching `modal` state renders/shows.

### 7a. ProjectDetailModal (`max-width:920px`)
Two-column `1.05fr / 1fr` (stacks <880px).
- **Left media:** hero image `height:340px object-fit:cover` + thumbnail strip on `#0a0a0a` (first 3 of `[cover, ...imageUrls]`); clicking a thumb swaps the hero and moves the `.active` ring (teal). If only one image, hide the strip.
- **Right body:** church row (teal-wash avatar 28px + name · "Churpay church"), `<h2>` `26px/900/-.03em`, story `14.5px #3c4858` (use `story` || `summary`), a 3-up stat strip (Raised / Target / Givers — hairline top+bottom) , progress (label "X% funded" / "Open target", right side "N days left" if `endsAt`), bar, then bottom actions: **teal "Give to this project"** (flex:1) + square share icon-button.
- Buttons → `openGive(activeProject)` / `openShare(activeProject)`.

### 7b. GiveModal (`max-width:480px`)
- Header: Churpay mark + "Secure giving".
- Project line: `.pj-eyebrow` churchName + `<h3>` title.
- **Amount:** 3×2 grid of preset chips `R50 / R100 / R250 / R500 / R1,000 / Other`; selected chip = teal border + teal-wash bg + `--teal-ink` text. Below: custom input row with `R` prefix (`20px/800`). "Other" focuses+selects the custom input. Typing in custom clears chip selection. Default selection: `R100`.
- **Frequency:** segmented control `One-off / Monthly` (pill thumb, active = white card + shadow).
- **Toggles** (iOS-style 46×27 switches, teal when on): "Give anonymously" (off by default) and "Cover the transaction fee" (**on** by default).
- **CTA:** full-width teal "Continue · R {total}" — total = chosen/typed amount, live. On click (live): redirect to `buildProjectGivePath(activeProject, anonymous)` + `&amount=&interval=`. Trust line under it: lock icon + "Secured by Churpay · powered by Paystack".
- State: `amount` (number), `frequency` ('once'|'monthly'), `anonymous` (bool), `coverFee` (bool).

### 7c. ShareModal (`max-width:440px`, centered text)
- Churpay mark, `<h3>` "Share this project", sub line.
- **QR** (140px, hairline frame) encoding `buildProjectShareUrl(activeProject)`. Use a small QR lib or an inline SVG generator; the mockup uses a static decorative QR placeholder — replace with a real QR of the share URL.
- Copy-link field: readonly input with the share URL + "Copy" button → `navigator.clipboard.writeText`, button flips to "Copied ✓" teal for ~1.8s.
- Target row (4): WhatsApp / X / Facebook / Email with the brand-colored icon tiles from the mockup. Wire to standard share intents:
  - WhatsApp `https://wa.me/?text={encoded title + url}`
  - X `https://twitter.com/intent/tweet?text=&url=`
  - Facebook `https://www.facebook.com/sharer/sharer.php?u=`
  - Email `mailto:?subject=&body=`
- Keep the existing `navigator.share` path as a progressive enhancement if you want, but this modal replaces the `window.alert`/`window.prompt` fallback in the current `shareProject()`.

### 7d. ThankYouModal (`max-width:440px`, centered)
- Teal check medallion (88px teal-wash circle, teal check icon) with a `pop` entrance animation.
- `<h2>` "Thank you, {firstName}." (use the giver's first name from the giving session; fallback "Thank you."), amount line ("You gave **R {amount}** to" / **{project title}**).
- Receipt note card (`--paper` bg): "A tax receipt is on its way to your email. You'll see this gift in your Churpay giving history."
- Actions: teal "Done" (→ close) + ghost "Share this project" (→ close + `openShare`).
- **Wire to the real post-payment success state**, not a button. In the mockup it's triggered manually for preview.

---

## 8. Responsive
- `≤880px`: header → 1 col; carousel `height:440px`, copy padding `0 22px 50px`; grid → 2 col; detail modal → single column (media on top, `hero height:230px`).
- `≤600px`: tighten gutters to 18px; grid → 1 col; hide the filter count; search → `150px`; nav links collapse to the existing mobile menu (MarketingNav already handles this).

## 9. Accessibility
- Modals: `role="dialog" aria-modal="true"` + `aria-label`/`aria-labelledby`; focus moves into the modal on open and returns to the trigger on close; **focus trap** while open; Esc closes.
- Carousel: dots are `role="tab"` with `aria-selected`; arrows have `aria-label`; auto-advance pauses on hover **and** on focus-within.
- Cards/slides: clickable element is a real `<button>`/`<a>` with an accessible name (project title); progress bars get `aria-label`.
- Switches: `role="switch" aria-checked`; segmented control: `role="radiogroup"`.
- Contrast: use `--teal-ink` (#057264) for teal text on white, never raw `--cp-teal` for small text.

## 10. Acceptance checklist
- [ ] `EventsPage` visually unchanged (no `event-*`/`carousel-*` regressions).
- [ ] Carousel retains auto-advance, pause-on-hover, dots, arrows, counter, progress line — restyled per §6b.
- [ ] Filters + search still work via existing memo logic.
- [ ] Card/slide click opens detail modal; detail→give→(checkout) and detail→share wired.
- [ ] Give modal computes live total; anonymous + cover-fee + frequency carried into the giving path.
- [ ] Share modal QR + copy + intents use the real share URL.
- [ ] Thank-you modal driven by checkout success, not a stub.
- [ ] Esc/backdrop/close all dismiss; body scroll locked while open; focus trapped.
- [ ] Open-ended projects (`progressPercent===null`) render "Open"/"Open-ended" everywhere, no NaN.
- [ ] Mobile: 1-col grid, stacked detail modal, collapsed nav.
- [ ] Giver count: either surfaced from API or fully removed (no "undefined givers").
