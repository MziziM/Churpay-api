import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Founder 2026-11-16: "when check in everyone on check it says check in 1 even when selected more". People already
// checked in were still shown ticked but not counted, so the ticks and the button's number disagreed.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
const api = fs.readFileSync(path.join(root, "churpay-api/src/routes.payments.js"), "utf8");

test("a tick means the button will check that person in: nobody already in is ticked", () => {
  assert.match(app, /on: !lifeMemberCheckedIn,\n\s+trailing: lifeMemberCheckedIn \? <SunsetStatus kind="ok">\{t\("Checked in"\)\}<\/SunsetStatus> : null,/);
  assert.match(app, /on: !lifeAdultsAlreadyIn\.has\(String\(m\.memberPk\)\) && lifeSelectedAdultPks\.includes\(String\(m\.memberPk\)\),/);
  assert.match(app, /on: !row\.checkedIn && lifeSelectedChildIds\.includes\(row\.childId\),/);
  assert.doesNotMatch(app, /on: row\.checkedIn \|\| lifeSelectedChildIds/);
});

test("adults of the home already checked in to the service are not counted or checked in again", () => {
  assert.match(app, /const lifeAdultsToCheckIn = lifeAdultRows\.filter\(\(m\) => !lifeAdultsAlreadyIn\.has\(String\(m\.memberPk\)\) && /);
  assert.match(app, /activeServiceStatus\?\.householdCheckedIn/);
  assert.match(api, /householdCheckedIn: householdIn\.get\(String\(row\?\.id\)\) \|\| \[\],/);
  // only confirmed people of the member's own home, in this church
  assert.match(api, /where mine\.member_pk = \$2 and mine\.church_id = \$3 and mine\.status = 'CONFIRMED'\s+and other\.status = 'CONFIRMED' and other\.member_pk <> \$2/);
});
