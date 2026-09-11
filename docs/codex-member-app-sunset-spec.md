# Codex spec · Member app visual system ("Soweto sunset")

Mockups: `churpay-api/public/admin/mockups/member-zevoa.html` (board) and `member-prototype.html` (tappable).
Artwork source: `brand/illustrations/churpay-illustrations.svg`. Palettes: `brand/illustration-palettes.json`. Brief: `docs/illustration-brief.md`.

This is a restyle of screens that already exist in `App.js`. No new features except the three listed under "New behaviour". Do not rename routes, tabs or strings.

## 1. Tokens (native, `brand/brand.js` → `src/components/ui/theme.js`)
| Role | Light | Dark |
|---|---|---|
| page | #F7F8F8 | #0E0F11 |
| card | #FFFFFF | #17191D |
| ink | #141B22 | #F2F4F5 |
| muted | #5C6670 | #A7AEB5 |
| faint (labels, min 12pt) | #626B74 | #8B929A |
| line | #E8EBEE | #262A30 |
| action (structure: tabs, secondary buttons, profile card) | #1B2430 | #E8ECEF with ink text |
| give (primary buttons, selected fund/amount/frequency, progress, completed pill) | #087F73, white text | #087F73, white text |
| brand mark | #09A895 | #09A895 |
| art-pale2 (notice, calculator, promo backgrounds) | palette `pale2` | palette dark `pale2` |

Typeface: **Figtree** (variable) for every interface string, web and native. Web: `/assets/fonts/Figtree-Variable.woff2` is declared in `brand/tokens.css` and `--font` already points at it. Native: add `@expo-google-fonts/figtree` (400, 500, 600) and set it in `theme.js`; Codec Pro stays only in the logo images. Rules: white text only on `give` or `action`, never on #09A895. Type floor 12pt; tab labels 11pt. Radii: cards 16–22, pills 999. Shadows: one soft card shadow, none on artwork.

## 2. Components (build once in `src/components/ui/`)
- `Tile` — artwork + label, 16 radius. Used by sign-in shortcuts, Give funds, Church Life tools.
- `GivenStrip` — certificate object, "Given this year", amount, 18A pill, chevron → MemberTransactions. Empty variant: hands-and-heart + "Your first gift starts your 18A record". Show only when the member has a church.
- `AmountDisplay` — R prefix in `give`, 44pt amount, cents in faint.
- `QuickAmounts` — 50 / 100 / 200 / 500 from `quickAmounts`.
- `Segment` — Once / Weekly / Monthly.
- `TitheCalc` — existing income → suggested tithe, with Use.
- `SummaryRows` — Donation amount, Processing fee, Church receives, Total charged.
- `TodayCard` — Church Life top card: "This Sunday · today", service time, Check in (give) and Kids QR (ghost). Hidden when no published service.
- `StatusPill` — COMPLETED / PENDING / RECORDED / ACTIVE / PAUSED.
- `EmptyState` — artwork, title, one line, optional button.
- `Illustration` — wraps `@churpay/illustrations` symbols, props `name`, `size`, `palette`, `mode`.

## 3. Screens (existing → treatment)
- **LoginScreen**: hero `il-hero` with Churpay brand header top-left and church logo (round, logo only) top-right when a church is known; three tiles Give (→ ExternalGiving), Scan (→ existing QR deep-link scanner), Find church (→ JoinChurch); then the existing fields and buttons. Sign in button uses `give`.
- **JoinChurchScreen**: results as rows with `ob-church`; selected row ring in brand teal; join code field; usher illustration above the join button.
- **GiveScreen** (Android): church header + `GivenStrip` + fund tiles + `AmountDisplay` + `QuickAmounts` + `Segment` + `TitheCalc` + button ("Confirm Gift" / "Set Up Weekly|Monthly") + last-gift row with `StatusPill`.
- **IosGivingLinkScreen**: church header + `GivenStrip` + `il-give` hero + "Open giving website" (`give`) + giving history rows.
- **ConfirmScreen**: `il-give` hero, "You're giving" amount, `SummaryRows`, visibility row, start date + cycles, Confirm button, Other options / Cancel.
- **PendingScreen / SuccessScreen**: as slides 07; Success primary = Back home.
- **MemberTransactionsScreen**: `GivenStrip`, fund chips, month groups, `StatusPill`.
- **RecurringGivingsScreen**: plan cards with Pause / Edit / Resume, Create new setup.
- **ChurchLifeScreen**: `TodayCard`, then the eight tool tiles (labels only), then Children to pick up, Your next assignments, My groups as cards.
- **ProjectsScreen**: gallery with "n of m", title, progress in `give`, raised of target, Support a project (`give`) + Share (ghost). Small rows for other projects.
- **NotificationsScreen**: push banner with Turn on / Open device settings; This week / Earlier; service item carries Check in (`give`) and Can't attend (ghost) inline.
- **ProfileScreen**: member card (charcoal) with name, church, Given this year, Member since; Account and Church sections as illustrated rows; Log out / Sign out all devices at bottom.
- **Hosted giving page** (`churpay-api/public/give.html`): same components as GiveScreen in web CSS, with Churpay header + church logo, email for receipt, Pay button, thank-you page with "Back to the Churpay app" deep link.

## 4. New behaviour (only these)
1. `GET /api/member/giving-summary` → `{ yearTotal, taxYear, certificateReady }` from completed transactions. Feeds `GivenStrip` and the profile card. Hide when total is 0 and no church.
2. Church setting `illustrationPalette` (`soweto-sunset` default | `highveld` | `jozi-market` | `black-white`) in Admin › Branding; served with church profile; app maps roles at render.
3. Hosted thank-you page opens `churpay://give/done?ref=…`; app refreshes giving history on return.
4. **Login shortcuts.** Member setting `loginShortcuts` (stored per device, synced to the member profile when signed in): exactly five of `give | scan | find | apologies | checkin | prayer | events`, default `give, scan, find, apologies, checkin`; edited from Profile › Login shortcuts (list of seven with check marks, tap to swap, max five). The login screen shows a 3×2 grid of equal tiles: **Login** always first (charcoal) and carrying the last method used as a second line (`Apple`, `Google`, the masked email, or the masked phone; nothing on first run), read from secure storage `lastLoginMethod` set on every successful sign-in. Tapping Login opens the form with that method pre-selected (Apple/Google fire immediately; email/phone prefilled). Then the member's five. Below the grid, two public cards from the church profile: **This Sunday** (church name and address, service-time pills from `serviceSchedule`, Directions opens Maps) and the church's newest live **project** (title, raised of target, days left, Support → project give flow, guest allowed). Create account and Forgot password live on the login form, not on this screen. Login opens the existing form screen: Churpay wordmark and the church logo at the top, “Sign in to {church}.”, identifier, password/PIN, Sign in, Sign in with Apple (iOS), Sign in with Google, Forgot password, then a “New to Churpay?” group with two rows: Create an account (→ RegisterScreen) and Have a join code? (→ JoinChurch), and the usher illustration anchored at the bottom. Biometric unlock stays automatic on launch, no button. Tiles route to existing screens: give→GiveScreen (guest allowed), scan→QR scanner, find→JoinChurch, apologies→ChurchLife “Can’t attend”, checkin→Check in, prayer→Prayer, events→Events.

## 5. Illustrations
`src/illustrations/` is generated (19 components, react-native-svg, see its README). Wrap the app in `IllustrationProvider palette={church.illustrationPalette} dark={scheme==='dark'}`; components take `width`. Colours resolve from `brand/illustration-palettes.json` at render; the shop-sign cameo is fixed teal. Do not hand-edit; the design toolchain regenerates when the commissioned set lands.

**Fund tiles.** Funds gain an optional `iconId` (one of the `ob-*` ids). Resolution order: (1) admin-picked `iconId`; (2) fund code: TITHE→ob-coins, OFFERING→ob-gift, BUILDING→ob-church, MISSIONS→ob-globe; (3) fund name keywords (case-insensitive): camp|youth→ob-tent, feed|food|meal→ob-bowl, mission|outreach→ob-globe, build|roof|sanctuary→ob-church, kid|child|children→ob-people, shirt|merch→ob-shirt, thanks|gift→ob-gift, 18a|certificate→ob-cert, event|conference→ob-cal; (4) ob-more. Admin › Funds form shows the thirteen tiles as a picker (current highlighted) to set `iconId`; no uploads. Icons appear the moment a fund is created, no app update needed. The Give screen shows at most eight tiles in two rows of four; with more than eight active funds the eighth tile is “More” (ob-more) and opens the full fund sheet. Order: church-set order, then name.

## 6. Acceptance
- No text below 12pt except tab labels at 11pt. All text on tints ≥ 4.5:1; primary buttons ≥ 4.5:1.
- Every screen has a loading, empty and error state using `EmptyState`.
- Palette switch and dark mode change artwork and tints only; tabs, buttons and the brand mark are identical across churches.
- iOS path and Android path show identical fund tiles, amounts and confirm rows.
- Pastor Home and kiosk untouched in this pass.
