// Founder 2026-11-21: "house hold ui/ux old".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const portal = read("public/admin/beta-app.js");
const page = portal.slice(portal.indexOf("function paintHouseholdsPage"), portal.indexOf("function betaMergeHousehold"));

test("the list has no tiles and no explanation lines, and a search box", () => {
  assert.doesNotMatch(page, /renderMiniCard\(/);
  assert.doesNotMatch(page, /Same address and surname join automatically|Open one to change roles|Confirm family, or say/);
  assert.match(page, /input\.placeholder = 'Family, person, address or phone'/);
  assert.match(page, /\{label:'Head', render:function\(row\)/);
  // one button on a line; Merge and Remove are inside the opened household
  assert.match(page, /\{label:'Open', action:'household-open', id:row\.id\}\n\s+\]\); \}\}/);
  assert.doesNotMatch(read("public/admin/beta-sunset.js"), /<span>Found from addresses<\/span>/);
});

test("a household opens as a page of its own, not the old narrow pop-up", () => {
  assert.match(page, /var body = openBetaDetailPage\(row\.name, /);
  assert.doesNotMatch(page, /betaDialog\(|beta-submission-sheet/);
  assert.match(page, /\{label:'Rename', action:'household-rename', id:row\.id\},\s+\{label:'Merge into…', action:'household-merge', id:row\.id, cls:'ghost'\},\s+\{label:'Remove household', action:'household-remove', id:row\.id, cls:'danger'\}/);
  // taking someone out asks first
  assert.match(page, /betaConfirm\('Take ' \+ m\.name \+ ' out of ' \+ row\.name \+ '\? Their profile stays\.'/);
  // every change redraws the page, and Back shows the list as it is now
  assert.match(page, /var again = function\(r\)\{ if\(r && r\.message\) showToast\(r\.message\); betaOpenHousehold\(id\); \};/);
  assert.match(page, /back\.addEventListener\('click', function\(\)\{ refreshSectionPageNow\(\); \}\)/);
  assert.match(portal, /action === 'household-rename'/);
});

// Founder 2026-11-21: "improve all" (the six flow points).
test("1 and 6: Waiting for a yes is the card only; Look at addresses again is a header button that runs at once", () => {
  assert.doesNotMatch(page, /appendPageSubhead\(card, 'Waiting for a yes'/);
  const sunset = read("public/admin/beta-sunset.js");
  assert.doesNotMatch(sunset, /more in the table below/);
  assert.match(portal, /render:renderHouseholdsPage, actions:\['createHousehold','recheckHouseholds'\]/);
  assert.equal((portal.match(/if\(action === 'recheckHouseholds'\)\{ recheckHouseholdsNow\(\); return/g) || []).length, 2);
});

test("2 and 3: the third card is the members with no home yet, each with Place; nothing says how a home was found", () => {
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /card\('', 'No home yet', /);
  assert.match(sunset, /rowActs\(\[\['Place', 'household-place', r\.memberPk\]\]\)/);
  assert.doesNotMatch(sunset, /How homes were found/);
  assert.doesNotMatch(page, /label:'Found'|HOUSEHOLD_FOUND/);
  const api = read("src/routes.payments.js");
  assert.match(api, /not exists \(select 1 from church_household_members hm where hm\.church_id = \$1 and hm\.member_pk = m\.id\)/);
  assert.match(api, /return \{ households, suggestions, noHome, meta:/);
  assert.match(portal, /placeInHousehold:function\(payload\)\{/);
});

test("4 and 5: full names when surnames differ; a member's profile opens their home; merge picks from a list", () => {
  assert.match(page, /return inHome\.map\(function\(m\)\{ return oneFamily \? String\(m\.name \|\| ''\)\.split\(' '\)\[0\] : m\.name; \}\)/);
  assert.match(portal, /\{label:'Open household', action:'household-open', id:home\.id, cls:'ghost'\}/);
  assert.match(portal, /openInlineActionCard\('mergeHousehold', 'Merge ' \+ row\.name/);
  assert.doesNotMatch(portal, /Type the name of the household to keep/);
});
