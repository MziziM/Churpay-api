# Fix spec — Church Life Children tab + message targeting

**For:** Codex · **Author:** Claude
**Constraint:** Keep the **existing admin portal design**. No reskin. Reuse the current classes (`.card`, `.stat-card`, `.field`, `.btn primary/ghost`, `.table-wrap`, `.meta-line`, `.filter-actions`). These are layout + data fixes only.

Files: `churpay-api/public/admin/index.html`, `churpay-api/public/admin/app.js`, one API endpoint, no schema changes (data already exists).

---

## Part A — Children tab is cluttered → clean it up

**Where:** `admin/index.html` operations panel, children section (~lines 3860–3982).

### Remove (pure clutter — same actions repeated 3×)
1. The entire **`.operations-workflow-grid-three`** block (~3879–3905) — three cards that all say "open kids desk / keep records / pickup." Their buttons move into the page header (below).
2. The **`.operations-children-launch-card`** aside (~3972–3981) — "How this workspace works" repeats the same instructions again.
3. Trim **`.operations-children-focus-card`** (~3860–3870) to a one-line header, or fold it into the page header.

### Keep
- The 4 `.stat-card`s (`operationsChildrenProfiles`, `operationsChildrenHousehold`, `operationsChildrenWalkIns`, `operationsChildrenOpenCheckins`).
- The **Children list** (`operationsChildrenBody`) + **roster** (`operationsChildrenCheckinsBody`) tables and all their IDs/JS.

### Add to the page header (one row, existing `.btn` classes)
Move the existing buttons here so there's **one** place for actions:
```html
<div class="filter-actions">
  <button id="addChildProfileBtn" class="btn ghost">Add child profile</button>
  <button id="walkInChildCheckinBtn" class="btn primary">Open kids desk</button>
</div>
```
(Reuse the existing button IDs so app.js handlers keep working.)

### Add the missing filters (the list only filters by Source today)
In `.operations-children-filters`, add two selects **matching the existing `<label class="field">` + `<select>` pattern** used by `operationsChildrenSourceFilter`:
```html
<label class="field"><span>Age</span>
  <select id="operationsChildrenAgeFilter">
    <option value="ALL">All ages</option>
    <option value="0-3">0–3 Nursery</option>
    <option value="4-6">4–6 Pre-K</option>
    <option value="7-10">7–10 Juniors</option>
    <option value="11-12">11–12 Pre-teens</option>
  </select>
</label>
<label class="field"><span>Gender</span>
  <select id="operationsChildrenGenderFilter">
    <option value="ALL">Any gender</option>
    <option value="MALE">Boys</option>
    <option value="FEMALE">Girls</option>
  </select>
</label>
```

### Add Age + Gender columns to the children table
`operationsChildren` `<thead>`: insert `<th>Age</th><th>Gender</th>` after `Child`. In app.js where rows render into `operationsChildrenBody`, compute and show them:
- **Age** = from `date_of_birth` (`church_household_children.date_of_birth`, or the linked member's). `floor((now - dob)/year)`. Blank if no DOB.
- **Gender** = `church_household_children.gender` (MALE/FEMALE/OTHER/UNSPECIFIED) → "Boy/Girl/—".
- Apply `operationsChildrenAgeFilter` + `operationsChildrenGenderFilter` in the same client-side filter that already handles search + source.

**Acceptance:** Children tab shows one action row, 4 stats, a filterable list (search + age + gender + source) with Age/Gender columns, and the live roster. No duplicated workflow cards or "how this works" aside.

---

## Part B — Message targeting by gender / age / family / household

**Where:** `admin/index.html` `#communicationsBroadcastForm` inside `#communicationsBroadcastDialog`. The composer + `#communicationsBroadcastSegmentKeySelect` + `#communicationsBroadcastSegmentTagInput` already exist — extend them; don't rebuild.

### 1. Replace the single segment select with composable `.field` selects (same look)
Keep `#communicationsBroadcastSegmentKeySelect` for saved/legacy segments, and add four standard `.field` selects beside it so audience is built from dimensions:
```html
<label class="field"><span>Gender</span>
  <select id="bcGender"><option value="ALL">Everyone</option><option value="MALE">Men</option><option value="FEMALE">Women</option></select>
</label>
<label class="field"><span>Age band</span>
  <select id="bcAge"><option value="ALL">All ages</option>
    <option value="0-12">Children 0–12</option><option value="13-18">Youth 13–18</option>
    <option value="19-35">Young adults 19–35</option><option value="36-59">Adults 36–59</option>
    <option value="60-200">Seniors 60+</option></select>
</label>
<label class="field"><span>Family &amp; household</span>
  <select id="bcFamily"><option value="ALL">Anyone</option>
    <option value="PARENTS">Parents</option><option value="HH_WITH_KIDS">Households with kids</option>
    <option value="HEADS">Heads of household</option><option value="SINGLE">Single members</option></select>
</label>
<label class="field"><span>Group</span>
  <select id="bcGroup"><option value="ALL">All members</option>
    <option value="VOLUNTEER">Volunteers</option><option value="LEADER">Leaders</option>
    <option value="NEW">New members</option><option value="BAPTISED">Baptised</option></select>
</label>
```
(Use `<select multiple>` only if you want multi-pick per dimension; single-select keeps it simplest and matches the current form.)

### 2. Live reach line (reuse `.meta-line`)
Add under the selects:
```html
<p id="communicationsBroadcastReach" class="meta-line">Reaches 0 members</p>
```
On any select `change`, debounce-call the count endpoint and set e.g.
*"Reaches 38 members · 41 match, 38 reachable with a contact on file."*
Disable submit when reachable = 0.

### 3. API — audience count + resolution
New endpoint: `GET /api/churches/me/broadcast-audience?gender&age&family&group&channels` → `{ matched, reachable }`, and the same filter object is sent with the broadcast so the server resolves recipients. **One WHERE-builder** drives both (count and send) over `members`:
- **gender** → `upper(members.gender) = $gender`
- **age** → `date_part('year', age(members.date_of_birth)) between $min and $max` (skip rows with null DOB)
- **family** →
  - PARENTS / HEADS → members appearing as `member_pk` with `relationship_type in ('PARENT','MOTHER','FATHER','GUARDIAN')` in `church_family_relationships`, or with rows in `church_household_children`.
  - HH_WITH_KIDS → members in a household that has any `church_household_children`.
  - SINGLE → members with no active `church_family_relationships`.
- **group** → existing role/flags (`members.role`, baptism_status, new-member window).
- **reachable** → of matched, those with a usable channel for the chosen channels (phone for SMS/WhatsApp, push token/app account for in-app).
Persist the chosen filter into `church_broadcasts.segment_key` (encode as a stable key, e.g. `gender=FEMALE;age=13-18`) + `data_json` for the full filter, so delivery + history stay consistent with the existing tables.

**Acceptance:** From the existing composer, an admin picks Gender/Age/Family/Group, sees a live "reaches N" before sending, and the broadcast delivers to exactly that set via the existing `church_broadcasts` + `church_broadcast_recipients` flow. No new visual style introduced.

---

## Why it was broken (root cause — VERIFIED in code)
- **Children tab:** not a data problem at all. `GET /church-life/household/children` (`routes.payments.js:6860`) **already returns `age`, `ageGroup`, `gender`, `dateOfBirth`** per child. The tab just (a) repeats the same CTA in 3 cards + an aside, and (b) never renders the age/gender columns or filters. **Pure UI fix — no API/schema change.**
- **Targeting:** a resolver exists — `listChurchBroadcastAudience` (`church-growth-jobs.js:630`) — but it has real bugs:
  1. **`WOMEN` resolves by tag, not gender:** `WOMEN → listAudienceByTag(buildTagAliases("women"))`. So it depends on members being tagged "women", not `members.gender`. And **there is no `MEN` segment.** → "by gender" is unreliable.
  2. **No family/household segments.** The switch covers CHILDREN/YOUTH/ADULTS/SENIORS/WOMEN/TAG/growth-keys — nothing for parents, households-with-kids, or heads of household. → "by family/household" was never implemented.
  3. **Single `segment_key`** — cannot combine dimensions (e.g. Women + Youth).
  4. Age bands DO work (`listAudienceByAgeRange`, off DOB) — leave as-is.

### Messaging fix maps to `church-growth-jobs.js` (not a from-scratch build)
- Add `listAudienceByGender(churchId, 'MALE'|'FEMALE')` using `members.gender`; route `MEN`/`WOMEN` to it (drop the tag-based WOMEN).
- Add `PARENTS` / `HOUSEHOLDS_WITH_KIDS` / `HEADS_OF_HOUSEHOLD` / `SINGLE` resolving over `church_family_relationships` + `church_household_children`.
- Change `listChurchBroadcastAudience` to accept a **filter object** (`{gender, ageBand, family, group}`) intersected with AND, instead of a single `segmentKey`; keep `segmentKey` for saved/growth segments. Persist the filter in `church_broadcasts.segment_key`/`data_json`.
- **Live count:** the function already returns rows — add a count call (or `limit: 0` count mode) behind `GET /admin/church-life/broadcast-audience?…` for the reach line. The existing `church_broadcast_saved_audiences` + send path (`messaging-router.js` `recordBroadcastRecipient`) stay unchanged.

## Note on households (separate, related)
"Households not working" stems from the data living in **two** tables (`church_family_relationships` for adults, `church_household_children` for kids) with nothing unifying them. The `family` segment above joins both. A fuller Households view (one card per family) is a follow-up — flag if you want that specced too.
