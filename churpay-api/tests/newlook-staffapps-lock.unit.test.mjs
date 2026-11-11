import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// LOCK 2026-11-11 (founder: "Yes, lock them"): the pastor app and the church admin app in the new look, copied from
// their demos (pastor 6ZCYcboMeuQZvUpgg8M6Xs, church admin AgwFX3StRifoV5zQtgoCVS). Tag lock-2026-11-11-newlook-staffapps.
// See CHURPAY_UI_UX_LOCK.md › "Pastor and church admin apps, new look". Change any of this only when the founder asks.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const pastor = read("src/screens/PastorScreens.js");
const admin = read("src/screens/AdminWorkspaceScreens.js");
const between = (src, a, b) => src.slice(src.indexOf(a), src.indexOf(b, src.indexOf(a) + a.length));

test("both apps are built from the new look's kit", () => {
  assert.match(pastor, /import \* as NL from "\.\.\/components\/newlook";/);
  assert.match(admin, /import \* as NL from "\.\.\/components\/newlook";/);
  // the admin app uses the pastor app's pieces, so both read as one app
  for (const piece of ["PTtl", "PGroup", "PRow", "PTrio", "PMonthBars", "StaffPillBar"]) {
    assert.match(admin, new RegExp(`\\b${piece}\\b`), `admin app does not use ${piece}`);
  }
});

test("Home is one card in both apps: the church's cover, logo and name, then the greeting and what needs them", () => {
  const home = between(pastor, "function PastorHomeScreen(", "function PastorServicesScreen(");
  assert.match(home, /<NL\.HomeCard/);
  assert.match(home, /<PGroup title=\{t\("This Sunday"\)\}>/);
  assert.match(home, /<PGroup title=\{t\("Needs you"\)\}>/);
  assert.match(home, /<PTrio /);
  assert.match(home, /<PGroup title=\{t\("This month"\)\}>/);
  const adminHome = between(admin, "function HomeTab(", "function MoneyTab(");
  assert.match(adminHome, /<NL\.HomeCard /);
  assert.match(adminHome, /<PGroup title=\{t\("Needs you"\)\}>/);
});

test("every other tab and page opens with the header card: back, the page's drawing, its name, its round button", () => {
  const ttl = between(pastor, "const PTtl = ", "\n};\n");
  assert.match(ttl, /<NL\.Drawing id=\{art\} width=\{NL\.s\(40\)\}/);
  assert.match(ttl, /borderColor: NL\.C\.line, borderRadius: NL\.s\(18\)/);
  assert.match(pastor, /const PTTL_ILLO = \[/);
});

test("rows sit together in white cards; status is a word; an action is a pill button, a plain link a ›", () => {
  assert.match(pastor, /const PGroupCtx = React\.createContext\(false\);/);
  assert.match(pastor, /const PGroup = \(\{ title, link, onLink, children, style \}\) => \{/);
  assert.match(pastor, /onPress && \(action \|\| \(need && status\)\) \? <NL\.SmallButton solid=\{need && !!status\}/);
  assert.match(pastor, /: onPress \? <RNText style=\{\{ color: NL\.C\.faint, fontSize: NL\.s\(18\) \}\}>›<\/RNText>/);
});

test("figures are plain white boxes; a fall is warm and a rise is teal", () => {
  assert.match(pastor, /const PStatBox = /);
  assert.match(pastor, /const P_FALL = "#B3261E";/);
  assert.doesNotMatch(between(pastor, "const PTrio = ", "\n};\n"), /backgroundColor: P_TEAL_DEEP/);
});

test("This Sunday card, one black main button, and More opens with the pastor's own white card", () => {
  const sunday = between(pastor, "const PSundayCard = ", "\n};\n");
  assert.match(sunday, /backgroundColor: NL\.C\.teal/);
  assert.match(sunday, /\{t\("Open the plan"\)\}/);
  assert.match(pastor, /return <NL\.Button onPress=\{onPress\} disabled=\{disabled\}>\{label\}<\/NL\.Button>;/);
  const more = between(pastor, "function PastorMoreScreen(", "const todayISO");
  assert.match(more, /<NL\.SmallButton onPress=\{\(\) => switchToMember\("Profile"\)\}>\{t\("Edit"\)\}/);
  assert.doesNotMatch(more, /backgroundColor: palette\.action, borderRadius: ui\(22\)/);
  // the admin app's Setup opens with the church's own card and Edit
  assert.match(between(admin, "function SetupTab(", "export function AdminWorkspaceScreen"), /<NL\.SmallButton onPress=\{\(\) => navigation\.navigate\("AdminChurch"\)\}>\{t\("Edit"\)\}/);
});
