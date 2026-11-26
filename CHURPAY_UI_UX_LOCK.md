# Churpay UI/UX Lock

This is the current production visual lock for Churpay. Do not reintroduce retired preview pages, old logo files, PayFast-first copy, portal dark-mode toggles, retired blue palettes, or experimental source assets.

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

## Locked: Church Onboarding Wizard (DO NOT REVERT)

The public church onboarding at `/onboarding` — `ChurchOnboardingPage` in `churpay-web/src/App.jsx` plus the `.vo-*` wizard styles in `churpay-web/src/styles.css` — is the **multi-step wizard** and is LOCKED.

- **Do NOT** revert it to the old single-page form. The retired version had stacked sections titled "Church profile", "Church size and pricing", "Church address and contacts", "Pastor details", "Admin access" and a "Direct settlement details" callout with an activate-settlement toggle. That form is retired.
- The locked design is a **5-step wizard**: `Church · You · Get paid · Verify · Review`, with:
  - a horizontal pill stepper rail and a "Join Churpay · Step N of 5" label;
  - per-step headers (`STEP X` kicker + e.g. "Tell us about your church");
  - clean **white, roundish (12px) inputs**;
  - **Province** and **Church size** as dropdowns;
  - FICA documents as a **2×2 upload-tile grid** on the Verify step (teal check when uploaded), authority cards, and confirmation checkboxes;
  - inline red `*` on required fields and the join-code reward line;
  - a **"Save & finish later"** localStorage draft (never persists password or bank account number).
- All field bindings and `onSubmit` are preserved — this is presentation/flow only, no API contract change.
- Last locked: 2026-06-19, commit `8f624d0b`, tag `PROD-onboarding-wizard-locked-2026-06-19`. If a change is needed, edit the wizard in place — do not replace it with the old form.

## Locked: Portal look and illustrations (2026-10-19)

The founder asked for the UI/UX to be checked for consistency and then locked "so that you don't just change it as you please". Every portal screen, including any new one, is built from what already exists. Nothing new is invented.

### Owner portal pages (Pulse, Money, Churches, Finance, Board, HR, Company, Growth, Admin)
- Built with `public/super/lock-ui.js` (`window.LockUI`) only:
  - `head` (17px title, 12.5px line, 32px pill buttons, the first one dark);
  - `card` (22px corners). Adding or "See all" goes in the card's corner chip, never as a loose button;
  - `list` / `row`: an illustration, then a 13px title over an 11.5px line, then the status word (with its icon), then the row's 28px pill buttons. The first plain button is teal, `.danger` is warm, and the whole row opens what it is about;
  - `kpis` for numbers, `bricks` for progress, `actions` for a card's buttons.
- The host element carries the class `lock`.
- No page-specific CSS, no full-size buttons inside rows, no CRM tables on owner business tabs. Month-by-month numbers stay `BetaTables`.
- Pulse's Today list keeps its own rows (`today.js`). Your list under it is a `LockUI.card` with `LockUI.list`.

### CRM and sales-rep pages
`sales-crm.js` keeps its own language:
- `illoRow` rows with `.sales-crm-text-action` text actions;
- `beta-tools` filter bars with labelled fields;
- `page-pill` tabs (30px);
- `formPanel` for every form.

### AI in the CRM (2026-10-19)
- Built from the CRM's own pieces only: the brief is an `illoRow` in a `rows` list; "Tell it in your own words" is the inline form (`inline-action-card` + `drawer-form`); answers and coaching are `card`s with an `h3`; buttons are the usual `btn ghost` / `btn primary` with the `sparkles` icon; Ask and Coaching sit with the other header buttons.
- Text the AI read or wrote starts with ✦. The AI fills a form or a draft and a person saves or sends it; it never saves or sends on its own.

### Church admin portal (checked 2026-10-19)
- All 61 tabs and pills open with no errors, and every picture they name is drawn.
- Guide cards (`beta-guide.js`) use the page-action buttons: 32px pills, the two of them the same height.
- Wrappers drawn as `.card` with no background or border are not cards; their square corners are right.

### Sales-rep portal (checked 2026-10-19)
- All six tabs open with no errors and no missing pictures, and so do the Pipeline's panels and a church's page.
- Page and card actions are 32px pills. The Commission, Claims and leave, and Account buttons were 42px; their rule is now in `sales-crm.css`.
- Cards inside a CRM panel (`.sales-crm-modal .card`) are page-coloured blocks with 16px corners, on purpose, so they sit inside the panel's own 22px edge. It is the same in the owner portal.

### Apps: member, pastor and kiosk (checked 2026-10-19)
- Built from the shared pieces in `src/components/ui/sunset.js` (Tile, Row, StatusWord, Bricks, Chips, EmptyState) and the theme; the app's own look was locked 2026-09-11 and the kiosk's on the same day.
- Every pop-up is `appAlert` / `showNotice` (`src/components/ui/notice.js`): a centred card with an illustration. Never the phone's plain alert, never a bottom sheet for a pop-up.
- Two views slide up on purpose and stay: the Give fund picker (the flow Apple approved) and a project's full page. They are whole views, not pop-ups.
- Pictures come from `ILLO_BY_ID` in `sunset.js`; an unknown id shows as ⋯. Every picture a church can choose in the portal (`beta-illo.js`) must be in that map.
- Colours outside the theme are deliberate and stay: the event ticket (printed-paper look), the black Sign in with Apple button (Apple's rule), the dark camera scanner, black photo and video backgrounds, shadows, the kiosk's own palette and the label printer.
- Checked on a running app 2026-10-19 (pastor, member, church admin and door tablet, against the test server): every tab and page opens with no errors.
- A number that went down is warm (`palette.danger`), one that went up is teal, on every trend arrow and pill.
- Text sizes go through `ui()` so they grow with the phone like the rest; the summary rows (`SumRows`) did not.
- Something only the portal can do (staff roles, kiosk logins, counter PINs, bank statements) opens a note saying where in the portal, never a page that cannot do it.
- Guarded by `tests/ui-lock.unit.test.mjs`.

### Member app, new look (LOCKED 2026-11-11, tag lock-2026-11-11-newlook-member)
Replaces the member parts of "Apps" above. Built to the member app artifacts (6CubUAhqeX4yPBzB1ov6u8, cover artifact WhceVQUSTSDvysSkBvB1sE) with the founder's changes on the day.
- Pieces: `src/components/newlook/` (tokens, parts: Card, Row, Label, Button, SmallButton, Chips, Seg, HeaderCard; ChurchTop). Paper #F4F5F3, ink #121514, teal #09A895 for what is chosen; Figtree and IBM Plex Mono.
- **The church's branding stays** ("on member app we should not strip away church branding"): `ChurchTop` opens member Home, the sign-in screen and the sign-in form — the church's cover edge to edge under the clock (held at its focus point), its logo on the cover's edge, its name and welcome line. No cover: logo or the church drawing. Uniform everywhere ("uniformity is the order of the day").
- **Home is giving only**: ChurchTop, Given this year, funds, amount, Once / Weekly / Monthly, Confirm gift. No welcome line, no tiles on Home.
- **Sign-in screen**: ChurchTop, "Welcome back to <church>.", Login (ink) and Give (teal) tiles, This Sunday with its times in ink chips. The street drawing (church and car) is retired.
- **Sign-in form**: ChurchTop and just "Sign in".
- Church Life: the church's top with this Sunday inside it; tool pages keep the tab bar. What's on: Next up card, one card per month, the church's photos and posters on the rows.
- Transactions, thank-you, Monthly giving, Pledges, Projects, Alerts and Profile: rows grouped in white cards, status as a word, one button per row.
- Every church's drawings are Churpay teal. No explanation lines under tabs, pills or buttons. The fees table only shows when a member pays a fee.
- Guarded by `tests/newlook-member-lock.unit.test.mjs`.

### Portals, new look (LOCKED 2026-11-11, tag lock-2026-11-11-newlook-portal)
Church admin portal, owner portal, CRM and the reps' portal, copied from the demos: portal AW1BooH4eCb3PteUtWSkrC, owner NuveNQ1rWVWwsxCs28VB1F, CRM 4kgjZmikr5tbb7EZQYmhEX, reps 9XFzFTgxHucdRsSe2RrR9F ("you must copy the demos please so that no back and forth").
- **Everything that worked keeps working** ("what is working should work with new ui/ux"): when a demo shows less than the live page, the extra tools fold behind one button (More tools) or stay below the demo's layout; nothing is dropped.
- Colours and type: paper #F4F5F3, white cards with hairlines, ink #121514, teal for what is chosen and for charts; IBM Plex Mono for figures and column heads. Status is a word; a word that acts is a pill button.
- Every page opens with one header card that names the open page, with its pills joined underneath. A page's own buttons (up to three) sit on the header card's right. They press the real buttons, so every handler stays. Guide boxes stay, after the pills.
- Church portal Home: the demo's five cards (Sunday, Waiting on you, Close the month, Performance, Church life) and the welcome with Change the look and Service plan. Overviews: figures, then one or two cards. Reports keeps its trend charts.
- Owner portal: Pulse greets with four figures and Today. Every other tab shows figures first, then one card or table. No summary cards that repeat another pill (HR › Team is one Team card; Who we are is mission, vision and values).
- CRM and the reps' pipeline: views under the header, Add a church on it, the other tools behind More tools. The pipeline is a table (Church, Stage, Next step, When) with Call, WhatsApp and Done on every row. On phones each row stacks and the page never scrolls sideways.
- Reps' portal rail: Search finds a church in the pipeline, Alerts opens the CRM's alerts, and Ask AI shows only when CHUR AI is on.
- Guarded by `tests/newlook-portal-lock.unit.test.mjs`.

### Pastor and church admin apps, new look (LOCKED 2026-11-11, tag lock-2026-11-11-newlook-staffapps)
Replaces the pastor and admin parts of "Apps" above. Copied from the demos: pastor app 6ZCYcboMeuQZvUpgg8M6Xs, church admin app AgwFX3StRifoV5zQtgoCVS. Built from `src/components/newlook/`; the admin app uses the pastor app's pieces so both read as one app.
- **Home is one card** in both apps: the church's cover, logo and name with the date (pastor) or welcome line (admin), then "Morning, Pastor Sam." / "Morning, Thandi." and what needs them today. Under it: This Sunday (pastor) or the week's giving (admin), Needs you, Last Sunday's figures, This month.
- **Every other tab and page** opens with the header card: the back circle, the page's drawing, its name in bold, the page's own round button.
- **Rows sit together in white cards** with hairlines, under a bold heading. Status is a word in the small line (bold when someone is needed). A row with something to do ends in a pill button, black when it is waiting on them; a plain way into a page ends in ›.
- Figures are plain white boxes; a fall is warm and a rise is teal. Money is one card: the label, the amount large and light, the change, then the teal bars.
- This Sunday: the service in bold, a teal bar for who said yes, "Open the plan". The one main action is the big black pill.
- Pastor More and admin Setup open with their own white card (avatar or initials, name, church, Edit).
- Everything that worked keeps working: every row, button and page goes where it went before.
- Guarded by `tests/newlook-staffapps-lock.unit.test.mjs`.

### Door and kids tablet, new look (LOCKED 2026-11-11, tag lock-2026-11-11-newlook-kiosk)
Replaces the kiosk parts of "Apps" above. Copied from the kiosk demo Mk4fRsaUXSemX4Q9mPUd3e (`src/kiosk/ChurchLifeKioskRedesign.js`).
- Colours: paper, white cards with a hairline, ink for the button that does it, teal for what was chosen; errors red.
- **Start screen**: the church's own card (its cover, logo, name, "Welcome home.", today's services as pills) beside four big tiles (the first with an ink edge). No street drawing, no peach wash. A footer (Churpay, which tablet, how many are in, the menu button) instead of the top bar.
- **Every other screen**: a white top bar (Churpay, the church, the service, the count, Start, the menu); each flow opens with a header card (drawing in a soft square, the question); the white panel on the right (under, upright).
- Pieces: the 68pt black pill, choices as teal pills, tiles with a heavier foot, rows ending in "Choose" (teal with a tick once chosen), labels in mono caps, fields with the label above, a switch row for "Brought an envelope?".
- Done screens are light, with the drawing, the words large, and what happens next in white rows. Pop-ups are white, in the middle, and never close on a tap outside.
- Everything that worked keeps working: every tile, search, check-in, kids step, pickup, count and the tablet menu.
- Guarded by `tests/newlook-kiosk-lock.unit.test.mjs`.

### Public pages and emails, new look (LOCKED 2026-11-11, tag lock-2026-11-11-newlook-public)
Copied from the public pages demo BYrtXLFuHsi46SqeyeFgJq and the emails demo 4M92D8877bLHY6hR7mrBEQ. Only the look changed: every page's fields, words and steps, and every email's subject, words and plain text, are their own.
- **Church pages open with the church's own card**: its cover edge to edge (held where the church set it), its logo on the cover's edge, its name and town (`public/assets/newlook/church-card.js`, loaded in `<head>`): give, check-in, online check-in, giving links, event sign-up. The forms page keeps its header with the church logo (it has no church id).
- **The shared look** (`public/assets/newlook/public-pages.css`, the give page's `give-sunset.css` block, and each page's own new-look block): paper, white cards with a hairline, small caps labels, labels above white fields, choices teal when chosen, the one black button; Churpay's own pages (rating, supplier, proposal) use the website's bar.
- The give page: the church card, the giving form in one white card, fund tiles and choices teal when chosen, black Give. The header never rewrites the subtitle it watches (the freeze fixed 2026-11-11).
- The rating page shows numbered boxes 1–5 (same answers, same words).
- **Emails** (`src/email-branding.js`): the wordmark above a white card with a hairline; in it a Sunday objects drawing (`public/assets/brand/email/nl-*.png`), the status as a small caps word (red only for a problem), the headline, the words, hairline rows and one pill button; the footer under the card. Ticket emails (`src/ticket-email.js`) in the same look.
- One typeface: Figtree (no IBM Plex Mono, founder 2026-11-11).
- Guarded by `tests/newlook-public-lock.unit.test.mjs`, `tests/newlook-email-frame.unit.test.mjs` and `tests/give-page-no-freeze.unit.test.mjs`.

### Every surface, as it stands (LOCKED 2026-11-26, tag lock-2026-11-26-ui)
Founder 2026-11-26: "ui/ux please lock it so that you dont just change it".
- The look and the flow of every portal, app, tablet, public page and email are locked as they are at this tag.
- A request for a feature is not a request for a new look. New work is built from the pieces already on that surface; where a piece is missing, ask.
- Nothing is moved, restyled, renamed or re-ordered unless the founder asked for that change in his own words.
- A look change the founder asks for is shown to him first, and goes live on his yes.

### Church calendar, portal and app (LOCKED 2026-11-26, guarded by tests/calendar-look-lock.unit.test.mjs)
- Portal, Church Life, Calendar opens on Month. In order: Coming up, the month beside the day picked, then the three cards (the period, This year, Weekly service times). Year and Week keep the three cards first.
- Coming up: up to 8 things to come, each a 150 by 190 tile with its name and date. The tile is the church's poster, or our own drawing where there is none. Never a coloured tile.
- The month: Monday first, a teal mark under a day with something on, today outlined, the day picked filled.
- A row shows the poster as its picture (`img.ph`), else its drawing. An activity row opens Edit activity, a service row opens Edit service.
- Weekly service times ends with Poster for all services (Running, or None).
- The app's What's on has the same form: Coming up, the month, the day picked; List is the year.

### Sizes, everywhere (guarded by tests/portal-button-consistency.unit.test.mjs)
- Buttons are pills: 28px in a row, 32px for page actions and filters, 36px in sheets. 40px on touch screens.
- Cards have 22px corners.
- Tables, every portal (locked 2026-10-21, guarded by tests/portal-table-consistency.unit.test.mjs): column heads 11.5px grey (500), cells 13px, the first column (the name) 13px medium. A phone-only size inside @media is the only exception. Change the original rule, never add a second one.
- A word that does something is a pill button; a word that says how things are stays a status word (2026-10-21, tests/ui-lock).

### Illustrations
- One set, `churpay-api/public/admin/illustrations-sunset.svg.html` (64×60 viewBox).
- Its five colours: navy `#3D405B`, terracotta `#E07A5F` (dark `#C25E45`), sand `#F2CC8F`, cream `#EAE4D9`, white. People use the skin tones `#6B4630` `#8A5A3B` `#A9754F`.
- An illustration must say what the row **is**: money is coins, a date is the calendar, a document is the certificate or statement, a person is a person.
- **When no illustration fits, draw a new one in this style.** Never borrow one that means something else; the gift box means a gift or money given, not a to-do.
- A new drawing goes into all three copies:
  - the portal set;
  - `brand/documents/sprite.svg`;
  - `brand/illustrations/churpay-illustrations.svg`.
- Bump `SPRITE_URL` in `public/admin/beta-sunset.js`, because browsers keep the set cached.
- `tests/ui-lock.unit.test.mjs` fails if a page names an illustration that is not drawn.

### Changing any of this
Only when the founder asks. A look change is shown to the founder first (show before build). Approved wording is never changed during a look fix.

## Retired Assets

Old preview/audit HTML files, `assets/brand-preview`, old generated logo experiments, and old admin backup HTML/CSS files are retired. If a future redesign needs reference material, create a new dated folder under `design-archive/` instead of placing experiments in the repo root or production asset folders.
