import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

// 2026-09-26: household adults drop off, parents collect, the desk picks who is collecting.
const routes = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
// The kiosk translates its words (t()/tk() from src/lib/i18n, 2026-09-28). Read it with the wrappers peeled off, so
// these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const kiosk = untranslated(fs.readFileSync(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8"));
const migration = fs.readFileSync(new URL("../migrations/20260926_2100__child_dropped_off_by.sql", import.meta.url), "utf8");

test("only dropped_off_by gives a non-parent sight of a check-in (never the staff who checked in)", () => {
  assert.match(migration, /add column if not exists dropped_off_by_member_pk/);
  // member-facing filters and pickup-token reuse must not treat checked_in_by (staff or kids-desk device) as family
  assert.doesNotMatch(routes, /or cc\.checked_in_by_member_pk = \$\d/);
  assert.doesNotMatch(routes, /or checked_in_by_member_pk\s*=\s*\$\d/);
  assert.doesNotMatch(routes, /parent_member_pk = \$3 or checked_in_by_member_pk = \$3/);
  assert.doesNotMatch(routes, /ck\.checked_in_by_member_pk = m\.id/);
  assert.match(routes, /ck\.dropped_off_by_member_pk = m\.id/);
});

test("kids desk records a household adult as the dropper and refuses anyone outside the household", () => {
  assert.match(routes, /req\.body\?\.droppedOffByMemberPk/);
  assert.match(routes, /DROPPER_NOT_IN_HOUSEHOLD/);
  assert.match(routes, /async function findChurchChildrenDeskMatches/);
  assert.match(kiosk, /Which family\?/);
  assert.match(kiosk, /dropping off, not the parent/);
});

test("kiosk pickup: the desk taps who is collecting, only allowed people can be chosen", () => {
  assert.match(routes, /async function listChurchChildPickupCollectors/);
  assert.match(kiosk, /Who is collecting\? Tap them\./);
  assert.match(kiosk, /disabled=\{!c\.allowed \|\| childrenSubmitting\}/);
});

test("visiting children: the drop-off guardian collects with the matching code, confirmed by the desk", () => {
  const visitor = fs.readFileSync(new URL("../migrations/20260926_2300__visitor_child_pickup.sql", import.meta.url), "utf8");
  assert.match(visitor, /add column if not exists pickup_code_verified_at/);
  // the trigger only lets a walk-in go when the code was checked on this release and the collector is the recorded guardian
  assert.match(visitor, /new\.pickup_code_verified_at is not null and old\.pickup_code_verified_at is null/);
  assert.match(visitor, /new\.parent_name is not distinct from old\.parent_name/);
  assert.match(visitor, /Walk-in pickup needs a supervisor/);
  assert.match(routes, /presented !== expected \|\| req\.body\?\.guardianConfirmed !== true/);
  assert.match(kiosk, /Visiting family\?/);
  assert.match(kiosk, /Visiting family\. Ask their name and phone, then tap to confirm\./);
  // a visiting child needs a guardian name and phone at drop-off
  assert.match(kiosk, /!String\(walkInGuardianName \|\| ""\)\.trim\(\) \|\| String\(walkInGuardianPhone \|\| ""\)\.replace\(\/\\D\/g, ""\)\.length < 9/);
});

test("the kiosk decides 'visiting child' from the server's explicit flag, never from a missing field", () => {
  const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(routes, /visitor: !String\(row\.householdChildId \|\| ""\)\.trim\(\)/);
  assert.match(routes, /visitor: !String\(existing\?\.householdChildId \|\| ""\)\.trim\(\)/);
  assert.match(kiosk, /matches\.every\(\(m\) => m\?\.visitor === true\)/);
  assert.match(app, /matches\.every\(\(row\) => row\?\.visitor === true\)/);
  assert.doesNotMatch(kiosk, /every\(\(m\) => !String\(m\?\.householdChildId/);
});

test("door kiosk: household adults see the household's children, record the drop-off, and the code stays up", () => {
  const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(routes, /own children, plus the children of confirmed adults in the same household/);
  assert.match(app, /droppedOffByMemberPk: selectedDoorMember\?\.id \|\| undefined/);
  assert.match(app, /const holdSeconds = kioskDoorConfirmation\.kidsCode \? 12 : 4;/);
  // portrait tablets: forms that scroll get a real share of the height
  assert.match(kiosk, /scrollingMain \? 1\.6 : undefined/);
  assert.match(kiosk, /More people match\. Keep typing/);
});

test("door: the family checks in together, ushers by default, QR means their pass was scanned", () => {
  const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(routes, /as "householdAdults"/);
  assert.match(routes, /`m\.id::text = \$3`/);
  assert.match(app, /useState\("USHER"\);/);
  assert.match(app, /setKioskDoorEntryMethod\("QR"\)/);
  assert.match(app, /doorSelectedAdultIds\.length/);
  // the door's three links are buttons since 2026-11-15; the pass scanner is the "Scan their pass" button
  assert.match(kiosk, /<KB label=.{0,8}Scan their pass.{0,8} onPress=\{onScanPass\}/);
  assert.match(kiosk, /Show the check-in QR/);
  assert.doesNotMatch(kiosk, /\{ key: "TAP", label: "Tap" \}/);
});

test("a wrong counter PIN or current password is 422, never 401 (a 401 signs the app out)", () => {
  const auth = fs.readFileSync(new URL("../src/routes.auth.js", import.meta.url), "utf8");
  assert.match(routes, /status\(422\)\.json\(\{ error: "Recorder or witness PIN is incorrect\.", code: "COUNTER_PIN_INCORRECT" \}\)/);
  assert.doesNotMatch(routes, /status\(401\)\.json\(\{ error: "Recorder or witness PIN is incorrect\." \}\)/);
  assert.match(auth, /status\(422\)\.json\(\{ error: "Current password is incorrect\.", code: "CURRENT_PASSWORD_INCORRECT" \}\)/);
  // the tablet menu asks before signing out
  assert.match(kiosk, /Sign this tablet out\?/);
});
