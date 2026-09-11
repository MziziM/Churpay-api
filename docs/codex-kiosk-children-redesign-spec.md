# Codex Spec — Kiosk + Children Tablet Redesign

Date: 2026-07-14
Design owner: Claude (mockup approved by Mzwakhe)
Implementer: Codex
Branch: `codex/kiosk-children-redesign`

## Reference design (source of truth)

`churpay-api/public/admin/mockups/kiosk-children-redesign.html`
Serve `churpay-api/public` locally and open `/admin/mockups/kiosk-children-redesign.html`. Eight screens, switchable via the pills at the top. Match these screens, not your own interpretation.

Brand rules are locked (`CHURPAY_UI_UX_LOCK.md`): teal `#09A895` for state/CTAs only, white/light surfaces, black text, Codec Pro (`Brand.fonts` in `brand/brand.js`), radii 12/16/20. No dark backgrounds except the idle right panel and pickup-code card, exactly as mocked.

## Scope

**In scope:** the kiosk-mode presentation of `AdminCheckInsScreen` (`App.js:19061`) — the screen used by Door and Kids tablets (`isKioskMode(profile)` true) — plus two small backend additions (new-convert flag, cash-count endpoint).

**Out of scope:** the non-kiosk desk/admin rendering of the same screen (staff logged in personally), member `ChurchLifeScreen`, admin web portal, pastors tabs. Do not touch those renders. Where kiosk and desk share components, branch on the existing `kioskMode` flag.

**Preserve, do not rebuild:** member search (`searchAdminChurchLifeCheckInMembers`), check-in submit (`createAdminChurchLifeUsherCheckIn`), entry methods TAP/QR/USHER, event desk + ticket scanner, children household lookup (`getAdminChurchLifeChildrenHousehold`), child check-in (`createAdminChurchLifeChildCheckIn`), pickup verify/release (`verifyAdminChurchLifeChildPickupToken`, `pickupAdminChurchLifeChildCheckIn`), Brother label printing (`src/kiosk/brotherPrinter`, `printKioskLabel`), and device modes DOOR/KIDS/VISITOR (`CHURCH_LIFE_KIOSK_ACTIONS`). The kiosk account's initial sign-in PIN is sufficient; do not add a second tablet-lock PIN after login.

## Redesign 2026-09-11 (source of truth; supersedes the RN values and screen sketches below where they differ)
Reference: `churpay-api/public/admin/mockups/kiosk-sunset.html`. Same eight flows, same money rule, same endpoints. The kiosk now uses the **member app's component set** (see `docs/codex-member-app-sunset-spec.md` §2) at tablet scale:
- Shell: white top bar with Churpay wordmark, church logo mark, church name, service, live-count chip (teal soft), device chip (outline). Frame 1200×834, page #F7F8F8, cards white radius 18–22, shadows soft. Type Figtree: h2 34/600, row title 19/500, meta 14, buttons 20/500 in 66px pills. Sentence case everywhere, no uppercase labels.
- **Idle**: sunset gradient with the Soweto street scene (`il-hero`) along the bottom; “Welcome home.” 72/600; service pills; four **tiles** (same tile as the app's login shortcuts, 72px illustration): Check in (teal ring), Kids church, I'm new here, Count offering (soft, staff). Tap a tile → that flow; the tap-anywhere pill is gone.
- **Door check-in**: search card 24px with the caret; result **rows** (illustration, name, meta, tag pill, chevron; selected = teal ring). Side: hero card (`il-usher`) with the selected person, **household chips** to check in more than one person at once (this replaces single-person check-in), Entry chips, envelope **note** row with switch and amount/fund line (notes only, never books), teal pill “Check in N people”.
- **Door confirmed**: charcoal, `il-give` on a pale tile, teal check ring, “Welcome, Thabo and Lindiwe.”, one line of facts, two mini cards (kids room + next event), auto-advance line.
- **Kids**: steps as chips; parent card with teal ring; children as **tiles** 2-col (illustration by room, allergy chip in art colours, teal check), youth tile dimmed, dashed “Add a child” tile. Side: rooms list, Checked in by chips, teal pill.
- **Pickup code + label**: the app's **pickup card** (charcoal, code 96px, QR) so tablet and parent phone show the same object; print line in teal; two rotated label previews with the room chip.
- **Pickup / release**: four code boxes (4-digit family code, matches the app), scan pill, warning card on `art-pale2`; side: match card (teal ring) with kid rows + registered guardian; release pill names children and guardian.
- **Visitor / new convert**: three big fields, decision **tile** with the heart illustration (`il-give`) and check; side: “What happens next” three illustrated rows; “Save and check in”. Confirmation as door confirmed, with `il-camper`.
- **Cash count**: recorder + witness as person tiles with teal ring, funds as rows with fund illustrations and amount boxes (filled = charcoal ring), total 56/600; side: envelopes-noted card (art-pale2), audit trail list, fine print, lock pill “Submit count · both PINs”. **Count saved**: light screen, coins illustration, amount 64/600, status word “On its way to the Money tab for approval”, three mini cards, Done / View.
- Dark mode: not used on kiosks (always light, church-lit rooms).

## Kiosk design system (RN values)

- Type: screen title 36–40 ExtraBold, section kicker 13 Bold uppercase +0.14em tracking (teal-deep `#078575`), card title 20–21 Bold, meta 14–15 News, buttons 21 ExtraBold. Never below 13.
- Touch targets: rows/cards ≥ 56px tall, primary buttons ≥ 64px.
- Layout: landscape split — content pane (~60%) + action side panel (~40%, `#f4f4f3` bg, left hairline border). Reuse the existing `kioskLandscape` flag (`App.js:19069`); portrait stacks side panel below.
- Selected state: 1.5px teal border + `#f0fbf9` wash. Neutral borders `rgba(0,0,0,0.08)`.
- Top bar on every kiosk screen: brand mark, church name, service label, live count chip (teal wash), device-mode chip (neutral outline).

## Screens

### 1. Idle / attract (Door + Kids)
New kiosk-only idle state shown when no flow is active (and after the confirmation screen). Left: kicker with day + selected service, "Welcome home." display, one-line helper, black "Tap anywhere to begin" pill. Right: solid teal panel with live checked-in count (`summary.total` / `childrenSummary` for KIDS) and current service. Tap → default mode for the device (`defaultCheckInMode`). Existing PIN lock still overlays on idle timeout; do not change lock logic.

### 2. Door check-in (DOOR, members mode)
Split layout. Main: "Who's checking in?" + one large search field (existing `memberSearchQuery` flow) + result cards (avatar initials, name, member/visitor + last-seen meta, "Tap to select"), max ~5. Bottom link: "Can't find them? Register a new person →" (goes to screen 7). Side panel: selected person name, service line, ENTRY segmented control (TAP/QR/USHER = `checkInEntryMethod`), one collapsed line "+ Note a giving envelope (optional)", big teal "Check in {firstName}".

**Giving change:** the door records envelope *notes only* — expanding the giving line captures amount + fund and submits the existing `CASH_EXPECTED` path. Remove kiosk-mode cash-received amount entry and terminal capture from door check-in (`doorGivingMode`, `doorCashFlow` "received", `doorTerminalResult` stay available on the non-kiosk desk render). Cash money is booked only via screen 8.

### 3. Door confirmed
Full-screen teal overlay after successful check-in: white check ring, "Welcome, {firstName}!", "Checked in to {service} · {time}", "Ready for the next person in 4…" countdown. Auto-resets to screen 2 with cleared search after ~4s; any tap resets immediately. Replaces the toast/inline feedback in kiosk mode.

### 4. Kids check-in (KIDS)
Three-step header: Parent → Children → Done (done = teal check, active = black).
- Step 1: parent search (existing `childrenParentRef` + `getAdminChurchLifeChildrenHousehold`). Selected parent shows as a teal-bordered card with "Change parent".
- Step 2: "Who's staying with us today?" — household children as 2-col tap cards (initials, name, age + room, allergy pill `#f9e9de`/`#a4450f` when the profile has an allergy note, teal check circle when selected). Youth-tagged children (existing `KIDS_ROSTER_YOUTH_TAG_KEYS`) render disabled with "checks in at Door". Bottom link: "+ Add a child not on this list (walk-in)" — opens the existing walk-in fields (`walkInChildName`, `walkInGuardianName/Phone`) as a modal sheet, not a parallel form.
- Side panel: per-child room rows, CHECKED IN BY segmented (USHER/TEACHER = `childrenMethod`), big "Check in {n} children" → existing `createAdminChurchLifeChildCheckIn` per child.

### 5. Kids done — pickup code + label
After submit: black code card with kicker "Pickup code · {family} family", the pickup code huge (single line, fits at ~80px), helper line naming the children. Print status line "…printing on {printer}" (existing `printKioskLabel({template: "KIDS_PICKUP"})` + `printerConfig`). Right panel: label preview mock + note that the code also appears in the parent app (Church Life → Children). Buttons: "Next family" (reset to step 1) and ghost "Reprint labels". Printer settings stay reachable from the quick-tools area, not this screen.

### 6. Pickup / release (KIDS)
Left: "Enter the pickup code" — 5 big code boxes (single hidden input driving them, existing `pickupManualCode`), "or scan the label / parent app QR" button (existing scanner + `verifyAdminChurchLifeChildPickupToken`). Static note: wrong guardian → call the kids lead, never override.
Right: match cards on verify — child name, room, checked-in time/desk, REGISTERED GUARDIAN row (avatar, name, phone). Other open check-ins on the same code render as secondary cards "Same code — collect together?" (selectable). Release button names children and guardian: "Release {children} to {guardian}" → `pickupAdminChurchLifeChildCheckIn` per selected child; disabled until a verified match exists.

### 7. Visitor / new convert (DOOR + VISITOR modes)
Replaces the kiosk register desk form. Visible fields: Full name*, Phone*, Came with (optional member name). One toggle card: "Made a first-time decision today" (teal cross icon) — the new-convert flag. "+ More details" link expands the existing register fields (email, DOB, address, heard-about etc. — keep the state vars, collapsed by default). Side panel "What happens next": checked in on save / follow-up → new-converts team / appears in First-time visitors (30d). One button: "Register & check in {firstName}" = `registerAdminChurchLifeMember` then immediate check-in to the selected service (existing usher check-in path).

**Backend:** add optional `newConvert: boolean` (and `decisionDate`) to the register payload. Persist as a member tag `new_convert` + create a follow-up entry surfaced by the existing follow-ups API (`listAdminChurchLifeFollowups`) under a NEW_CONVERTS segment. Unit test in `churpay-api/tests/`.

### 8. After-service cash count (DOOR; staff/kiosk action)
New kiosk action reachable from the door quick-tools ("Count offering") once a service has started.
- COUNTED BY: two person cards — Recorder + Witness. Each picked via the member search limited to staff/volunteer roles (admin, finance, usher team). Both required; must be different people.
- Amount per fund: rows for the church's active funds (`doorCashFunds` source), right-aligned amount inputs, live TOTAL COUNTED display.
- Audit trail panel (read-only, always visible): Recorded by / Witnessed by / Device (kiosk label + location) / Service + date.
- Reconciliation line: sum of today's `CASH_EXPECTED` envelope notes for the service ("6 expected · R2 300 — reconcile in the portal").
- Submit: "Submit count — both PINs" → each counter enters their personal 4-digit PIN in a modal (sequential: recorder then witness).

**Backend (new endpoint):** `POST /api/church-life/cash-counts` with `{serviceId, entries: [{fundId, amountCents}], recorderMemberId, recorderPin, witnessMemberId, witnessPin, deviceLabel}`. Verify both PINs, reject same-person, create cash records in the existing **pending → admin confirm/reject queue** (same review flow the app already renders around `App.js:24282`) with `recordedByMemberId` + `witnessedByMemberId` stored and shown in the queue row. The kiosk device account alone must never create a confirmed giving record.

**Personal counter PINs:** extend the existing access-logins work (kiosk usernames/PINs, commit `7464b2d9`) with an optional per-member counter PIN (hashed, set by church admin under Device & access in the admin portal). No PIN → member can't be selected as counter. Unit tests: PIN verify, same-person rejection, pending-not-confirmed state, queue attribution fields.

## Flow summary (the money rule)

Door notes envelopes (intent, per giver — feeds statements/IT3(d)). After service, two named people count and submit (screen 8). Admin approves in the existing confirm queue. Every step attributed: giver on the note, recorder + witness on the count, admin on the approval.

## Acceptance checklist

- [ ] Door tablet: idle → search → confirm loop works with 3 taps for a repeat member; confirmation auto-resets.
- [ ] Kiosk door mode has no cash-received/terminal fields; envelope note still submits `CASH_EXPECTED`.
- [ ] Kids: parent → children → done; walk-in via sheet; labels print; "Next family" resets cleanly.
- [ ] Pickup: manual code and QR both verify; guardian shown before release; sibling same-code release works.
- [ ] Visitor: 2-field register + decision toggle; new convert lands in follow-ups; register also checks in.
- [ ] Cash count: two distinct counters with valid PINs required; lands in admin confirm queue with both names; kiosk cannot self-confirm.
- [ ] Non-kiosk desk render of `AdminCheckInsScreen` unchanged.
- [ ] All type/touch sizes per the kiosk design system above; portrait degrades to stacked layout.

## Build status (2026-09-11, Claude builds)

`src/kiosk/ChurchLifeKioskRedesign.js` now copies the ten locked frames of `kiosk-sunset.locked.html` (commit 983de4ab): idle stage with hero, copy and four tiles; door search + side card; charcoal confirmations; kids steps, parent card, child tiles, rooms; pickup code card with QR and label previews; five-box pickup entry with guardian match; visitor form with "What happens next"; cash count with counters, per-fund amounts, audit trail, both-PIN pad and the light "Count saved." receipt. Every size is the prototype's pixel value scaled from the 1200pt frame. Verified on a 1280×800dp tablet emulator against headless renders of the lock (door.desk / kids.desk device accounts on the local test church).

Backend-dependent notes: the KIDS device is refused the member/visitor service check-in by the API (teacher role), so the visitor confirmation shows the "registered, but check-in failed" line on that tablet; releases require reviewed collectors and an approved collector row (child-safety triggers); the door envelope tally on the cash-count side is per-tablet session state because device roles cannot read pending cash givings.

### Second pass (2026-09-11, later)

User: "I want everything to be the same locked prototype." Every remaining difference was removed: the tablet now hides the status bar and drops the top safe-area inset so the top bar is flush like the frame; the idle stage shows the day's service pills; the door side shows household chips (`Name · kids`, from `householdChildren` now returned by the member search route) and "Check in N people"; Tap is the default entry and is recorded as the check-in method; the door confirmation carries the kids-church and next-event cards; the visitor confirmation carries "Sit with the X row" and "No pressure to give"; the family pickup code is four digits (API `CHILD_PICKUP_TOKEN_LENGTH = 4`, unique among a church's open check-ins; 5- and 12-character codes stay valid) with four boxes on the pickup frame; label previews show parent and phone; the cash count keeps the envelope tally card and the "View the count" button; phone numbers print as `082 555 0147`. Unit tests in `churpay-api/tests/kiosk-redesign-ui.unit.test.mjs` now assert the locked frames.

### Gap fixes (2026-09-11, late)

- Device permissions: the usher (door) device now holds the children permissions, so the door tablet runs Kids church, and the teacher (kids) device holds the usher check-in permissions, so the kids tablet runs Check in and I'm new here. The app's role gates were widened to match.
- Door kids chips are live: ticked children go into Kids church on one family code during the same check-in; the confirmation card reads "Thabo and Naledi · In Kids church · pickup code 7812".
- Room names come from `church_resources` (household roster, member search) when a room is assigned.
- "Kids in" counts present children only (`presentCount` on the children summary).
- "Envelopes noted at the door" reads the server (`GET /admin/church-life/door-envelopes?serviceId=`), falling back to the tablet's own tally.

Still open: household adults (spouses) are not modelled, so "Check in 2 people" only happens with children; printer line needs a configured printer; portrait layout untested (no orientation lock library); pickup scan path needs a camera.
