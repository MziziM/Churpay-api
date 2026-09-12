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

**Dark mode token rule.** Add `onAction` (light: #FFFFFF, dark: #111827) and use it for every label drawn on `action`. Selected states (fund tile, search result, time pill) use `tealSoft` = rgba(9,168,149,.20) in dark with `ink` text, never the light mint tint. Status badges in dark: pale teal text (#9FF0E2) on rgba(9,168,149,.22).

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

## 4b. Guest giving path (new)
Give from the login screen opens **GiveScreen in guest mode**: header “Giving as a guest”, a banner “Sign in for receipts and your 18A · Login”, no Given-this-year strip, no history, Weekly/Monthly locked with a one-line reason, This Sunday card above Confirm Gift. Confirm Gift → **Your details**: full name, email (required, receipt), phone (optional), toggles *Give anonymously* (off) and *Remember me on this phone* (on, stores name/email in secure storage), then Pay. Payment uses the existing hosted flow with `guest: true`, `donorName`, `donorEmail`, `anonymous`. Success → **Guest success**: receipt line “Sent to {email}”, a card “Keep this gift on your record · Create account” that opens RegisterScreen prefilled; on account creation the API attaches guest gifts with the same verified email to the new member (`POST /api/member/claim-guest-gifts`). Guest gifts never count toward a member’s 18A until claimed.

## 4c. Error states (new)
- **Payment failed**: title “Payment failed”, greyed coins on a red-tinted tile, amount and reference, rows Reason (provider message mapped to plain words: declined, cancelled, timed out, insufficient funds), Charged “Nothing”, Church. Buttons: Try again (same method), Pay another way (back to Confirm with method sheet), Get help on WhatsApp (prefilled with reference).
- **Session expired**: full screen, logo + church logo, usher illustration, “Signed out to keep you safe.”, copy states the inactivity period. Primary button is the last login method; Use another way opens the login form; Give without signing in opens guest mode. Triggered on 401 with `session_revoked` or `expired`.
- **Offline**: charcoal banner at the top of every tab: “You're offline · Showing {last sync}. Gifts are saved and sent when you're back.” Give stays usable: Confirm becomes “Save gift for when I'm online” and the queued gift shows in history as *Queued · sends when online* (dashed border) until the existing offline queue flushes; then it becomes Pending/Completed. Recurring set-up and Church Life writes are disabled offline with the same one-line reason pattern.

## 4d. Language (new)
Strings live in `src/i18n/{en,zu,st}.json` (73 keys, `screen.element`). Member setting `language` from Profile › Language (English, isiZulu, Sesotho; radio list), stored on device and profile; default follows the phone locale when `zu` or `st`. Use a tiny `t(key)` hook with English fallback; never translate amounts, dates or fund names (funds are church data). Tab labels in zu/st render at 10pt minimum because the words are longer. The zu/st drafts were written by design and **must be reviewed by a native speaker before release**; the review is a to-do in the README.

## 4e. Household check-in (new)
Check in (Church Life tool and login shortcut) opens **Check in · family**, not a single-person check-in. Service picker (today's services from `serviceSchedule`, next one preselected). Then the household list from the existing Family / My children data: the member, spouse/partner, each child with their room (Kids church, Toddlers, by age band from church settings), other adults in the household. Everyone who checked in last time is preselected; tap a row to toggle; the button reads “Check in N people”. **Bring a guest** adds a name-only row for one service (no account). “Someone can't come?” opens Can't attend with that person preselected.
Submit is one call: `POST /church-life/check-in` with `{ serviceId, attendees: [{ memberId | childId | guestName }] }`. Response returns one **family pickup code** (4 digits + QR) covering all children checked in; Kids church staff scan or type it at pickup (existing `pickupCode` flow). **Checked in** screen: “Welcome, {surname} family · N checked in”, the pickup code large on a charcoal card with the QR, a room list per person, Done, Add someone, Give now. The code stays reachable from Notifications and the Home header until the service ends.
Attendance records one row per attendee so headcounts and the child-safety register stay exact.

## 4f. Apologies (Can't attend) copy and flow
Tile label **Apologies** (SA church usage: “send my apologies”); screen title **Send apologies**. Intro: “Let {church} know you won't be there. Only the pastor and care team see this.” Sections: **Who** (household rows, member preselected; children can be included or left as still expected), **Which service** (Sun 09:00 / Sun 11:00 / Wed 18:30 from `serviceSchedule`, plus **Longer** → date range), **Reason · optional** chips: Away, Work, Not well, Family, Other; free text “Anything the church should know?” (placeholder “e.g. back on the 28th”). Button **Send apologies**. Existing Can't attend endpoint; add `attendees[]`, `reason`, `until`.
**Apologies sent**: “Thank you for letting us know · See you on the 28th” (date parsed from the note or range, else “See you soon”), rows Sent to {care team}, children still expected with their room, a card “Give this Sunday anyway?” → Give, a ghost button “Ask for prayer while I'm away” → Prayer with the note prefilled, Done. “Not well” also offers the prayer button first. Pastor Home shows apologies as a list with reason and return date; no push to the member.

## 4g. Progress (projects)
No thin progress bars in the app. Project progress is a **Bricks** component: ten rounded segments, slightly slanted, in the church's art colour (`art`), unfilled ones in `art-pale`, the last filled one in `art-dark`; 9pt tall on cards, 7pt on compact rows. Copy beside it is “R52 300 raised · **R67 700 to go**” and “44% there” (never “funded” or “of target”). Funded projects show all ten bricks in `art` with “Funded · thank you”. The website keeps its own bars; this rule is app-only.

## 4h. Status words
No uppercase status pills. Transaction and history rows show a small mark and a sentence-case word in the row's trailing slot: **Received** (check, teal-deep) for completed, **Counted** (check) for recorded cash, **On its way** (clock, art-dark) for pending, **Sends when online** (cloud) for queued, **Didn't go through** (art-dark) for failed. The 18A hint reads “18A in Feb” in muted text. Same words on the hosted give page and receipts. Map API statuses: COMPLETED→Received, RECORDED→Counted, PENDING→On its way, QUEUED→Sends when online, FAILED/CANCELLED→Didn't go through.

## 4i. Splash and boot
Native splash (`app.json` → `assets/splash-sunset.png`, dark `assets/splash-sunset-dark.png`, resizeMode cover, background #FBF0E6 / #2A2320): wordmark centred over the Soweto street scene in the church palette. The in-app `BootScreen` shows the same image with the loading line in the art colour. Re-export both from the login hero artwork when the commissioned set lands so splash and login are one scene.

## 5. Illustrations
`src/illustrations/` is generated (19 components, react-native-svg, see its README). Wrap the app in `IllustrationProvider palette={church.illustrationPalette} dark={scheme==='dark'}`; components take `width`. Colours resolve from `brand/illustration-palettes.json` at render; the shop-sign cameo is fixed teal. Do not hand-edit; the design toolchain regenerates when the commissioned set lands.

**Fund tiles.** Funds gain an optional `iconId` (one of the `ob-*` ids). Resolution order: (1) admin-picked `iconId`; (2) fund code: TITHE→ob-coins, OFFERING→ob-gift, BUILDING→ob-church, MISSIONS→ob-globe; (3) fund name keywords (case-insensitive): camp|youth→ob-tent, feed|food|meal→ob-bowl, mission|outreach→ob-globe, build|roof|sanctuary→ob-church, kid|child|children→ob-people, shirt|merch→ob-shirt, thanks|gift→ob-gift, 18a|certificate→ob-cert, event|conference→ob-cal; (4) ob-more. Admin › Funds form shows the thirteen tiles as a picker (current highlighted) to set `iconId`; no uploads. Icons appear the moment a fund is created, no app update needed. The Give screen shows at most eight tiles in two rows of four; with more than eight active funds the eighth tile is “More” (ob-more) and opens the full fund sheet. Order: church-set order, then name.

## 6. Acceptance
- No text below 12pt except tab labels at 11pt. All text on tints ≥ 4.5:1; primary buttons ≥ 4.5:1.
- Every screen has a loading, empty and error state using `EmptyState`.
- Palette switch and dark mode change artwork and tints only; tabs, buttons and the brand mark are identical across churches.
- iOS path and Android path show identical fund tiles, amounts and confirm rows.
- Pastor Home and kiosk untouched in this pass.

## 7. Build status (2026-09-11, Claude builds)
Built in code against `member-prototype.locked.html`: login home (+ session-ended state), sign-in form, Create account (3 steps), Verify email, Join church, Give home with fund sheet and pill tab bar, Give to another church, Confirm (other options as chips), Pending (+ payment failed), Success, Transactions, Recurring plans, iOS Give tab, Church Life (today card, tools, household check-in, apologies), Profile, Projects, Notifications, guest giving (`src/screens/GuestGiveScreen.js`: church picker → guest give → your details → hosted checkout → guest success), Scan. Shared pieces live in `src/components/ui/sunset.js`.
Open: offline giving queue (no gift queue exists yet; only church-life actions queue offline), recurring pause/edit (API has cancel only), WhatsApp help link (no number configured), 18A month label (static "18A in Feb" until the certificate schedule is exposed by the API).

### 7a. Update 2026-09-11 evening
- Every size scales from the 368pt lock (`src/components/ui/scale.js`), screens fill the phone, no background circles, boot keeps the loading bar.
- Household check-in issues one family pickup code (member route reuses the first child's token for the batch), done screen matches `checkin_done`.
- Send apologies matches `apologies`: Who (member + children), Which service + Longer (back-on date), reason chips, note; API stores `attendees` and `until_date` (migration 20260911_2000).
- Assignments card shows day · time (API now returns `serviceStartsAt`) and a working Confirm.
- Payment failed offers "Get help on WhatsApp" when the church has a contact phone (`churchContactPhone` on the profile).
- isiZulu and Sesotho: every visible string in the member screens goes through `t()`; drafts in `src/i18n/zu.json` and `st.json` need native review.
- Dark mode compared against the lock's `.phone.dark` renders: Home, Church Life, Projects, Profile match.
- Fund sheet: Featured (the four home tiles) then All funds when a church has more than eight funds.

### Sign-in form, leaner (2026-09-12)
User: "the sign-in screen is too busy, lean towards sunset." The form now has one warm card (art-pale2, "Welcome back" + "Sign in to {church}." + the church logo in a white circle), the two fields, Sign in, Sign in with Google (Apple on iOS), and one line of links: Forgot password? · Create an account · Join with a code. The wordmark row, the "New to Churpay?" rows and the bottom illustration were removed from this screen. Dark mode follows the tokens.
- 2026-09-12: the usher illustration returns to the foot of the lean sign-in form (centered, `il-usher`, 150pt at lock scale), per founder request.
- 2026-09-12: "Find church" is no longer a login shortcut (it only opened the create-account flow); defaults are Give, Scan, Apologies, Check in, Prayer. The login hero always shows the church circle (the church's logo, or the church illustration); church pickers (guest give, join, switch) show the church's logo when it has one (`/public/churches/search` now returns `logoUrl`).

### Hosted giving web and thank-you (2026-09-12)
- `api.churpay.com/g/<join code>` now follows the prototype's "s-hosted" frame through `assets/brand/give-sunset.css` + `give-sunset.js` layered over give.html (ids and the page script untouched): church header card (wordmark + the church's logo), "Give to {church}", fund chips with illustrations driving #fundSelect, big amount with cents, quick amounts R50/R100/R200/R500, Once/Weekly/Monthly segment, sunset fields, fee rows, teal "Continue to pay", "PayShap · Card · EFT · receipt emailed". One phone-width column on every screen; project story, shop and the review dialog restyled in the same language.
- The return page after Paystack (`/api/paystack/return|cancel`) is the prototype's "s-safari_done" frame: gift illustration, "Thank you, {name}", amount, fund · church, Fee / Reference / Receipt rows, "Back to the Churpay app" when the intent came from the app (`payment_intents.channel = 'app'`), otherwise "Back to giving".
