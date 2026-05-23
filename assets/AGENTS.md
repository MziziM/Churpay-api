# ChurPay AGENTS.md — Pastor App Redesign Rules

This file is the binding specification for implementing the pastor app redesign.
Every task below must be executed exactly as written.
Do not improvise beyond the spec. Do not rewrite working screens that are not listed here.

---

## Design Reference

The approved layout is defined inline in this file (see Screen Specifications below).
The visual language uses the existing ChurPay brand system — warm, clean, card-based.
Do not invent colors or spacing outside the token table below.

---

## Design Token Mapping

All styling must use `useTheme()` from `src/components/ui/theme.js`.
That hook returns `{ palette, spacing, radius, typography }` from `brand/brand.js`.

| Purpose | Token |
|---|---|
| Primary action color | `palette.primary` |
| Screen background | `palette.background` |
| Card background | `palette.card` |
| Subtle highlight / chip bg | `palette.focus` |
| Body text | `palette.text` |
| Secondary / meta text | `palette.muted` |
| Dividers and borders | `palette.border` |
| Danger / urgent | `palette.danger` or `"#EF4444"` |
| Warning / due | `"#E89C1D"` |
| Success / confirmed | `palette.success` or `"#22C55E"` |
| `radius.sm` | 12 |
| `radius.md` | 16 |
| `radius.lg` | 20 |
| `radius.pill` | 999 |
| `spacing.xs` | 4 |
| `spacing.sm` | 8 |
| `spacing.md` | 12 |
| `spacing.lg` | 20 |

**The "This Sunday" dark card** uses `palette.card` with a dark overlay — in dark scheme it is naturally dark. In light scheme, use `palette.text` (dark ink) as background with `palette.background` text. Do NOT hardcode `#38292c` or any hex from the preview HTML.

---

## Existing UI Components — Reuse, Do Not Re-implement

| Component | Location | Use for |
|---|---|---|
| `<Screen>` | `src/components/ui/Screen.js` | All screen wrappers |
| `<Card>` | `src/components/ui/Card.js` | All card/section surfaces |
| `<PrimaryButton>` | `src/components/ui/PrimaryButton.js` | Primary CTAs ("Create new service", etc.) |
| `<TextField>` | `src/components/ui/TextField.js` | Text inputs |
| `<BrandLogo>` | `src/components/ui/BrandLogo.js` | Logo |
| `<TopHeroHeader>` | `App.js` (inline) | Screen title + subtitle + optional avatar |
| `<ChoicePillRow>` | `App.js` (inline) | Sub-pill filter rows (Upcoming/Past/Insights, etc.) |
| `<StatusChip>` | `App.js` (inline) | Status badges (Needs team / Ready / Open / etc.) |
| `<AdminTabBar>` | `App.js` (inline) | **Do not use for pastor** — admin/super only |
| `useTheme()` | `src/components/ui/theme.js` | Theme tokens in every component |

Do not create new Card, Button, or theme primitive components.
Do not install new packages without approval.

---

## Target Navigation Structure

When the logged-in user is a non-admin staff role (pastor, volunteer, usher, teacher):

```
PastorTabNavigator  ← new bottom tab bar: PastorTabBar
├── Home        → PastorHomeScreen
├── Services    → PastorServicesScreen
├── Care        → PastorCareScreen
├── Comms       → PastorCommsScreen
└── More        → PastorMoreScreen

Push screens (stack, not tabs):
├── ServiceComposerScreen   (from "Create new service" FAB)
├── BroadcastComposerScreen (from Comms FAB)
└── CareDetailScreen        (from Care item tap)
```

Update `resolveStaffHomeRoute()` in `App.js`:
```js
// Before:
if (key !== "admin" && key !== "super") return "AdminCheckIns";
// After:
if (key !== "admin" && key !== "super") return "PastorHome";
```

---

## Bottom Tab Bar — PastorTabBar

Create `PastorTabBar` as a new component in `App.js`. Replace `AdminTabBar` for pastor roles only. `AdminTabBar` is untouched.

### Spec
- Position: bottom, fixed
- Background: dark pill — `palette.text` (near-black) at 96% opacity, `radius.lg` corners, `spacing.sm` padding
- Height: auto (content-driven, ~56px)
- 5 tabs in order: **Home · Services · Care · Comms · More**
- Active tab: white text + white icon, subtle white background block (`rgba(255,255,255,0.10)`, `radius.md`)
- Inactive tab: `rgba(255,255,255,0.55)` text + icon
- Each tab: icon on top, label below, `fontSize: 11`, `fontWeight: "700"`
- Tap: `navigation.replace(screenName)`

### Tab config
```js
const PASTOR_TABS = [
  { key: "home",     label: "Home",     screen: "PastorHome",     icon: "home-outline",          iconActive: "home" },
  { key: "services", label: "Services", screen: "PastorServices", icon: "calendar-outline",      iconActive: "calendar" },
  { key: "care",     label: "Care",     screen: "PastorCare",     icon: "heart-outline",         iconActive: "heart" },
  { key: "comms",    label: "Comms",    screen: "PastorComms",    icon: "mail-outline",          iconActive: "mail" },
  { key: "more",     label: "More",     screen: "PastorMore",     icon: "ellipsis-horizontal",   iconActive: "ellipsis-horizontal" },
];
```

Icons from `@expo/vector-icons` `Ionicons` (already installed).

---

## Screen Specifications

---

### PastorHomeScreen

**Route name:** `"PastorHome"`
**Active tab:** `home`

#### Layout (top to bottom)

1. **Top bar row** — `flexDirection: "row"`, `justifyContent: "space-between"`, `alignItems: "center"`:
   - Left: title `"Home"` (`typography.h1`, `fontWeight: "800"`, `palette.text`) + subtitle `"Good morning, Pastor {firstName}"` (`palette.muted`, 13px)
   - Right: avatar circle (42×42, `radius.md`, `palette.primary` background, initials in white)

2. **Attention chips** — horizontal `ScrollView`, `showsHorizontalScrollIndicator={false}`, gap `spacing.sm`. Each chip:
   - Background `palette.focus`, `radius.pill`, padding `spacing.xs` × `spacing.md`
   - `fontSize: 12`, `fontWeight: "700"`, `palette.text`
   - Urgent items: `palette.danger` background tint (`rgba(EF4444, 0.12)`), `palette.danger` text
   - Success items (confirmed volunteers, etc.): `palette.success` tint, `palette.success` text
   - **Only render chips where count > 0** — filter zero-count items out entirely
   - Data from `getPastorOverview()` — map: `urgentFollowups`, `careNeeds`, `volunteersConfirmed`

3. **"This Sunday" card** — `<Card>` with inverted dark style:
   - In dark scheme: use `palette.card` (naturally dark)
   - In light scheme: `backgroundColor: palette.text`, all text `palette.background`
   - Header: bold label `"This Sunday"` + meta `"11:00 AM service pulse"` (muted)
   - 2×2 KPI grid, each KPI: large number (`fontWeight: "800"`, 24px) + label (12px, muted)
     - Expected attendance | First-time guests | Open serving gaps | Care follow-ups
   - Data: `listAdminChurchLifeServices({ limit: 1, upcoming: true })` + `getPastorOverview()`

4. **Quick actions grid** — 2×2, gap `spacing.sm`:
   - Each action: `<Card>` with `radius.lg`, label (`fontWeight: "700"`, `palette.text`) + description (`palette.muted`, 12px)
   - Services → `navigation.navigate("PastorServices")`
   - Care → `navigation.navigate("PastorCare")`
   - Comms → `navigation.navigate("PastorComms")`
   - Check-ins → `navigation.navigate("AdminCheckIns")` (opens existing admin check-in screen)

5. **`<PastorTabBar activeTab="home" />`**

**State:** `loading`, `overview` (from `getPastorOverview()`), `nextService`
**No modals on this screen.**

---

### PastorServicesScreen

**Route name:** `"PastorServices"`
**Active tab:** `services`

#### Layout

1. **Top bar row** — title `"Services"` + subtitle `"Dedicated planning screen"` + avatar

2. **`<ChoicePillRow options={["Upcoming","Past","Insights"]} />`**
   - Active pill: `backgroundColor: palette.text`, `color: palette.background` (dark filled)
   - Inactive pill: `backgroundColor: palette.focus`, `color: palette.text`

3. **Service list** — `<Card>` container, FlatList inside:
   - Each row: `flexDirection: "row"`, `justifyContent: "space-between"`, `alignItems: "center"`, `padding: spacing.md`, `borderRadius: radius.lg`, `backgroundColor: palette.focus`, `marginBottom: spacing.sm`
   - Left: service name (`fontWeight: "700"`, `palette.text`) + meta (date · time · status note) (`palette.muted`, 12px)
   - Right: `<StatusChip>` — `"Needs team"` (warning bg) or `"Ready"` (success bg)
   - Data: `listAdminChurchLifeServices({ upcoming: true })` or `{ upcoming: false }` based on pill

4. **"Create new service" button** — `<PrimaryButton label="Create new service" />`, full-width, navigates to `ServiceComposerScreen`

5. **`<PastorTabBar activeTab="services" />`**

---

### PastorCareScreen

**Route name:** `"PastorCare"`
**Active tab:** `care`

#### Layout

1. **Top bar row** — title `"Care"` + subtitle `"Follow-ups and prayer"` + avatar

2. **`<ChoicePillRow options={["All","Follow-ups","Prayer","My assigned"]} />`**

3. **Attention strip** — horizontal chips, non-zero only: Urgent · Due today · Open

4. **Unified triage list** — sorted: urgent first, then due-today, then by date:
   - Top 2 items: expanded with inline action buttons (`"Log call"` / `"Pray & log"` + `"Assign"` / `"Snooze"`)
   - Remaining: compact row — avatar/icon frame, name, description, `<StatusChip>`
   - Tap expanded or compact item → `navigation.navigate("CareDetail", { item })`
   - Data: merge `listAdminChurchLifeFollowups()` + `listAdminChurchLifePrayerRequests()` client-side

5. **`<PastorTabBar activeTab="care" />`**

---

### PastorCommsScreen

**Route name:** `"PastorComms"`
**Active tab:** `comms`

#### Layout

1. **Top bar row** — title `"Comms"` + subtitle `"Broadcasts and announcements"` + avatar

2. **`<ChoicePillRow options={["All","Push","WhatsApp"]} />`**

3. **Broadcast list** — `<Card>` container, FlatList:
   - Each item: title (`fontWeight: "700"`), body excerpt (max 80 chars + "…"), audience chip (`palette.focus` bg, `palette.primary` text), date (`palette.muted`)
   - Data: `listAdminChurchLifeBroadcasts()`

4. **FAB** — bottom-right, 52×52, `palette.primary`, pencil icon (`Ionicons` `"create-outline"`), navigates to `BroadcastComposerScreen`

5. **`<PastorTabBar activeTab="comms" />`**

---

### PastorMoreScreen

**Route name:** `"PastorMore"`
**Active tab:** `more`

#### Layout

1. **Top bar row** — title `"More"` + subtitle `"Settings, desk tools, and profile"` + avatar

2. **Privacy mode card** — `<Card>`:
   - Row: label `"Privacy mode"` (`fontWeight: "700"`) + description `"Hide sensitive member details in shared spaces"` (`palette.muted`, 12px) + `<Switch>` toggle on the right
   - Toggle wired to `privacyMode` boolean state, persisted via `AsyncStorage`

3. **Tools card** — `<Card>` with header `"Tools"`, list of tappable rows:
   - **Check-ins desk** — meta `"Jump into service desk mode"`, badge `"Open"` (success) → `navigation.navigate("AdminCheckIns")`
   - **Volunteers** — meta `"Review team attention and role gaps"`, badge showing open gaps count (warning) → `navigation.navigate("AdminChurch")` or appropriate screen
   - **Profile & church** — meta `"Account, church identity, switch to member view"`, badge `"Manage"` (neutral) → `navigation.navigate("Profile")`

   Each tool row: `flexDirection: "row"`, `justifyContent: "space-between"`, `padding: spacing.md`, `backgroundColor: palette.focus`, `borderRadius: radius.lg`, `marginBottom: spacing.sm`

4. **`<PastorTabBar activeTab="more" />`**

---

## What NOT to Do

- Do not modify `GiveScreen`, `AdminCheckInsScreen`, `AdminFunds`, `AdminTransactions`, `AdminQr`, or any existing admin screen
- Do not modify `AdminTabBar` — it stays for admin/super roles
- Do not change any API functions, auth logic, or backend routes
- Do not change `MemberTabBar` (the member bottom nav for regular members)
- Do not delete `PastorCenterScreen` until Phases 1–3 are complete and verified
- Do not install new navigation packages — React Navigation is already configured
- Do not create new theme primitives — use `useTheme()` only
- Do not hardcode hex colors — use `palette.*` tokens exclusively
- Do not add emojis as icons — use `@expo/vector-icons` `Ionicons`
- Do not add a Give or Check-in tab to the pastor bottom bar — Give is accessible via the member nav, Check-ins is under More

---

## Phased Delivery

Deliver in this exact order. Do not skip phases. Do not combine phases.

### Phase 1 — New screen components (no navigation wiring yet)
Register each as a named screen in the navigator but do not change `resolveStaffHomeRoute()` yet.
- `PastorHomeScreen` → register as `"PastorHome"`
- `PastorServicesScreen` → register as `"PastorServices"`
- `PastorCareScreen` → register as `"PastorCare"`
- `PastorCommsScreen` → register as `"PastorComms"`
- `PastorMoreScreen` → register as `"PastorMore"`

### Phase 2 — PastorTabBar + navigation switch
- Create `PastorTabBar` component
- Update `resolveStaffHomeRoute()`: return `"PastorHome"` for non-admin staff
- Wire all 5 tabs in the navigator

### Phase 3 — Push screens
- `ServiceComposerScreen` (from Services FAB)
- `BroadcastComposerScreen` (from Comms FAB)
- `CareDetailScreen` (from Care item tap)

### Phase 4 — Cleanup (only after Phases 1–3 verified)
- Delete `PastorCenterScreen` component (~1200 lines), `pastorTabs` array, its 3 modal states
- Remove `PASTOR_CENTER_DATA_STALE_MS`
- Remove `"PastorCenter"` from navigator
- Verify no dead imports remain

---

## Navigator Registration

Add to the existing `<Stack.Navigator>` in `App.js`:

```jsx
<Stack.Screen name="PastorHome"     component={PastorHomeScreen}     options={{ headerShown: false }} />
<Stack.Screen name="PastorServices" component={PastorServicesScreen} options={{ headerShown: false }} />
<Stack.Screen name="PastorCare"     component={PastorCareScreen}     options={{ headerShown: false }} />
<Stack.Screen name="PastorComms"    component={PastorCommsScreen}    options={{ headerShown: false }} />
<Stack.Screen name="PastorMore"     component={PastorMoreScreen}     options={{ headerShown: false }} />
```

---

## Acceptance Criteria

| Screen | Must pass |
|---|---|
| `PastorHomeScreen` | Loads without crash; shows pastor first name; attention chips hide when count = 0; "This Sunday" card shows next service data; all 4 quick action tiles navigate correctly |
| `PastorServicesScreen` | Filter pills switch between Upcoming/Past; each service row shows name, meta, status badge; Create button navigates to composer |
| `PastorCareScreen` | Merged list loads; filter pills work; urgent items first; expanded top 2 items show inline action buttons |
| `PastorCommsScreen` | Broadcast list loads; FAB navigates to composer |
| `PastorMoreScreen` | Privacy toggle persists on reload; Check-ins desk opens `AdminCheckIns`; Profile navigates correctly |
| `PastorTabBar` | Active tab highlighted (white, filled bg); inactive tabs 55% white; tapping each tab navigates correctly; renders on all 5 pastor screens |
