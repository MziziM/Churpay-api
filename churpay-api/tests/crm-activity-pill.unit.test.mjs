// CRM › Activity (founder 2026-11-12: "where can we place team activity" → "Yes, make it a pill"): the owner's Team activity
// is its own page after Pipeline; the More tools button goes on the owner portal; reps keep My history in a window.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const html = readFileSync(new URL("../public/super/beta.html", import.meta.url), "utf8");
const js = readFileSync(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");

test("the Activity pill and its page sit after Pipeline and draw the activity", () => {
  assert.match(html, /qa-label">Pipeline<\/span><\/button>\n\s*<button type="button"><span class="ci"><i class="ti ti-list-check" aria-hidden="true"><\/i><\/span><span class="qa-label">Activity<\/span>/);
  assert.match(html, /data-page="pipeline"><div id="suSalesCrm"><\/div><\/div>\n[^\n]*\n\s*<div class="section-page" data-page="crmactivity"><div id="suCrmActivity"><\/div><\/div>/);
  assert.match(html, /if\(label==='Activity'&&SalesCrm\.renderActivityPage\) SalesCrm\.renderActivityPage\(\$\('suCrmActivity'\)\);/);
  assert.match(js, /window\.SalesCrm=\{renderActivityPage:renderActivityPage,/);
  assert.match(js, /exposed\.renderActivity=function\(host,o\)\{ openActivity\(o\|\|\{\},host\); \};/);
  assert.match(js, /var p=host\?\{shell:host,focus:function\(\)\{\}\}:openPanel\(/);
});

test("the owner portal drops the More tools button; a rep's update opens the page; reps keep My history", () => {
  assert.match(js, /activityBtn\.hidden=IS_OWNER_PORTAL;/);
  assert.match(js, /if\(!goActivityPage\(\{rep:n\.actorEmail,when:'week'\}\)\) openActivity\(\{rep:n\.actorEmail,when:'week'\}\);/);
  assert.match(js, /' My history'/);
});
