import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const read = (...p) => fs.readFileSync(path.join(root, ...p), "utf8");
const prefs = read("src", "lib", "loginPrefs.js");
const login = read("src", "screens", "LoginHomeScreen.js");
const app = read("App.js");
// The pastors app translates its words (2026-09-28, t()/tk() from src/lib/i18n). Read it with the wrappers
// peeled off, so these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const pastor = untranslated(read("src", "screens", "PastorScreens.js"));

test("login shortcuts offer every tool a member can reach, not six we picked", () => {
  for (const key of ["give", "scan", "checkin", "apologies", "prayer", "children", "family", "calendar", "events", "volunteer", "help", "projects"]) {
    assert.match(prefs, new RegExp(`key: "${key}"`), `${key} is not offered as a shortcut`);
    assert.match(login, new RegExp(`\\b${key}: \\(\\) =>`), `${key} has no route on the login screen`);
  }
  assert.match(prefs, /export const MAX_SHORTCUTS = 8;/);
});

test("a shortcut behind sign-in lands on its tool afterwards, instead of on Home", () => {
  assert.match(login, /AsyncStorage\.setItem\("churpay\.login\.pendingTool"/);
  assert.match(app, /AsyncStorage\.getItem\("churpay\.login\.pendingTool"\)/);
  assert.match(app, /navigation\.navigate\("MemberTabs", \{ screen: "ChurchLife", params: \{ openAction: pending\.tool \} \}\)/);
});

test("Church Life opens any of its tools on request, and the Household screen's `action` link works", () => {
  assert.match(app, /String\(route\?\.params\?\.openAction \|\| route\?\.params\?\.action \|\| ""\)/);
  assert.match(app, /openLifeTool\(requested\);/);
});

test("the pastors More screen has no check-ins desk, and its rows open what they say", () => {
  const at = pastor.indexOf("function PastorMoreScreen");
  const more = pastor.slice(at, pastor.indexOf("\nfunction ", at + 10));
  assert.doesNotMatch(more, /Check-ins desk/);
  assert.match(more, /title="Volunteers"[^\n]*navigation\.navigate\("PastorVolunteers"\)/);
  assert.match(more, /title="Church details"[^\n]*navigation\.navigate\("AdminChurch"\)/);
  // "Profile and church" used to open the member's personal profile
  assert.doesNotMatch(more, /title="Profile and church"/);
  assert.match(app, /<Stack\.Screen name="PastorVolunteers" component=\{PastorVolunteersScreen\}/);
});

test("pastor screens read the church's schedules, not the pastor's own serving roster", () => {
  assert.match(pastor, /listAdminChurchLifeSchedules\(\{ limit: 120, fromDate: todayIso \}\)/);
  assert.doesNotMatch(pastor, /readPastorScreenData\(\(\) => listChurchLifeVolunteerSchedules\(/);
});

test("pastors have no check-ins desk in Profile either", () => {
  // founder 2026-09-23: removed from pastor More first, then from Profile › Church
  const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
  const profile = app.slice(app.indexOf("function ProfileScreen("));
  assert.match(profile, /const canOpenStaffDesk =\s*normalizeStaffRole\(profile\?\.role\) !== "pastor" &&/);
});
