import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const appSource = fs.readFileSync(new URL("../public/admin/app.js", import.meta.url), "utf8");
const htmlSource = fs.readFileSync(new URL("../public/admin/index.html", import.meta.url), "utf8");
const stylesSource = fs.readFileSync(new URL("../public/admin/styles.css", import.meta.url), "utf8");
const routesSource = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("Home and Church Life expose actionable new-convert stats", () => {
  assert.match(htmlSource, /id="statNewConverts"/);
  assert.match(htmlSource, /id="operationsNewConverts"/);
  assert.equal(
    (htmlSource.match(/data-home-launch="operations:new-converts"/g) || []).length,
    2
  );
  assert.match(appSource, /loadHomeNewConvertFollowups/);
  assert.match(appSource, /type:\s*"NEW_CONVERTS"/);
  assert.match(appSource, /newConvertsThisMonth/);
  assert.match(appSource, /newConvertsOpen/);
});

test("new-convert stats open a focused Care queue", () => {
  assert.match(htmlSource, /id="operationsFollowupFilterNewConvertsBtn"/);
  assert.match(appSource, /target === "operations:new-converts"/);
  assert.match(appSource, /state\.operationsFollowupFilter = "NEW_CONVERTS"/);
  assert.match(appSource, /\["OPEN", "NEW_CONVERTS", "CLOSED", "ALL"\]/);
  assert.match(appSource, /filterMode === "NEW_CONVERTS"\s*\?\s*newConvertRows/);
});

test("Classic People exposes new converts and can move them into Members", () => {
  assert.match(htmlSource, /data-member-profile-block="NEW_CONVERT"/);
  assert.match(htmlSource, /id="peopleNewConvertsCount"/);
  assert.match(htmlSource, /<option value="NEW_CONVERT">New converts<\/option>/);
  assert.match(appSource, /tag:\s*normalizeMemberProfileFilter\(query\.profileType\) === "NEW_CONVERT" \? "new_convert" : ""/);
  assert.match(appSource, /moveToMembersBtn\.textContent = "Move to members"/);
  assert.match(appSource, /tag\.toLowerCase\(\) !== "new_convert"/);
  assert.match(routesSource, /as "newConvertCount"/);
  assert.match(routesSource, /newConverts: Number\(profileCounts\?\.newConvertCount/);
});

test("actionable stat cards keep keyboard focus and responsive grids", () => {
  assert.match(stylesSource, /button\.stat-card\.stat-card-action:focus-visible/);
  assert.match(stylesSource, /#panel-operations \.operations-overview-stat-grid\s*\{\s*grid-template-columns: repeat\(5/);
  assert.match(stylesSource, /#panel-dashboard\.home-panel \.admin-churpay-stat-grid[\s\S]*repeat\(5/);
});
