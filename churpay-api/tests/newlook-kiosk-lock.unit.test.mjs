import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// LOCK 2026-11-11 (founder: "Yes, lock it"): the door and kids tablet in the new look, copied from the kiosk demo
// Mk4fRsaUXSemX4Q9mPUd3e. Tag lock-2026-11-11-newlook-kiosk. See CHURPAY_UI_UX_LOCK.md › "Door and kids tablet, new
// look". Change any of this only when the founder asks.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const kiosk = fs.readFileSync(path.join(root, "src/kiosk/ChurchLifeKioskRedesign.js"), "utf8");
const between = (a, b) => kiosk.slice(kiosk.indexOf(a), kiosk.indexOf(b, kiosk.indexOf(a) + a.length));

test("the new look's colours: paper, white cards, ink for the button that does it, teal for what was chosen", () => {
  assert.match(kiosk, /page: "#F4F5F3",/);
  assert.match(kiosk, /action: "#121514",/);
  assert.match(kiosk, /tealSoft: "#E3F4F1",/);
  assert.match(kiosk, /artDark: "#B3261E",/);
});

test("the start screen is the church's own card beside four big tiles; no street drawing, a footer instead of the bar", () => {
  const idle = between("function IdleScreen(", "\n}\n");
  assert.match(idle, /<CoverPhoto uri=\{cover\} focus=\{look\?\.coverFocus\} height=\{coverH\} \/>/);
  assert.match(idle, /\{t\("Welcome home\."\)\}/);
  assert.match(idle, /ring=\{!!tile\.first\}/);
  assert.doesNotMatch(idle, /il-hero|LinearGradient/);
  assert.match(kiosk, /getPublicChurchVisit\(lookChurchId\)/);
  assert.match(kiosk, /\/\/ the start screen's footer \(\.kfoot\)/);
  // 2026-11-21 (founder: "yes add them"): the footer's three dots are Printer and Sign out buttons
  assert.match(kiosk, /<KB label=\{t\("Printer"\)\} onPress=\{\(\) => props\.setPrinterSettingsOpen\?\.\(true\)\} \/>/);
});

test("the other screens: white top bar with Start, a header card per flow, the white panel on the right", () => {
  assert.match(kiosk, /onStart=\{backToIdle\}/);
  assert.match(kiosk, /function KB\(\{ label, onPress, solid = false, disabled = false \}\)/);
  assert.match(kiosk, /function H2\(\{ children, icon, sub \}\)/);
  assert.match(kiosk, /<H2 icon="ob-people">\{t\("Who's checking in\?"\)\}<\/H2>/);
  assert.match(kiosk, /width: landscape \? k\(430\) : undefined/);
});

test("the pieces: 68pt black pill, teal choices, tiles with a heavier foot, rows that end in Choose, mono labels", () => {
  assert.match(kiosk, /height: k\(68\), borderRadius: 999/);
  assert.match(kiosk, /backgroundColor: on \? C\.tealSoft : C\.card, borderWidth: 1\.5, borderColor: on \? C\.teal/);
  assert.match(kiosk, /borderBottomWidth: dashed \? 1\.5 : 4,/);
  assert.match(kiosk, /\{t\("Choose"\)\}/);
  assert.match(kiosk, /fontFamily: MONO, fontSize: k\(14\)/);
});

test("done screens are light; pop-ups are white, in the middle", () => {
  const ok = between("function OkScreen(", "\n}\n");
  assert.match(ok, /backgroundColor: C\.page/);
  assert.match(ok, /<Illo id=\{art\} width=\{k\(150\)\} \/>/);
  assert.match(kiosk, /maxWidth: k\(Math\.max\(width, 600\)\), backgroundColor: C\.card/);
});
