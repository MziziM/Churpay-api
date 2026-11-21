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
  assert.match(portal, /action === 'household-recheck'/);
});
