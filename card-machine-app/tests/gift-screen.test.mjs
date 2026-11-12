// Gift screen layout guards (founder 2026-11-12): the screen never scrolls while an amount is typed, there is no
// "Today" title on it, the giver is found with a search bar, and the Close page uses the new look's white cards.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const app = readFileSync(new URL("../App.js", import.meta.url), "utf8");
const ui = readFileSync(new URL("../src/ui.js", import.meta.url), "utf8");
const amount = app.slice(app.indexOf("function AmountScreen("), app.indexOf("// ---- 3 Who is giving"));
const close = app.slice(app.indexOf("function CloseScreen("), app.indexOf("// ---- App ----"));

test("the gift screen is fixed: no scroll, keys share the height left", () => {
  assert.match(amount, /<Screen\n\s+gap=\{10\}/);
  assert.doesNotMatch(amount, /<Screen\s+scroll/);
  assert.match(amount, /<Keypad fill onKey=\{onKey\} \/>/);
  assert.match(ui, /fill \? \{ flex: 1, minHeight: 0,/);
});

test("no Today title on the gift screen; a search bar finds the giver; Close the service stays", () => {
  assert.doesNotMatch(amount, /<Ttl/);
  assert.match(amount, /<SearchBar label="Search by phone or name" onPress=\{onWho\} \/>/);
  assert.match(amount, /<PersonRow big name=\{giver\.name\}/);
  assert.match(amount, /label="Close the service"/);
});

test("Who is giving: the search field is ready to type; visitor and no-name choices kept", () => {
  assert.match(app, /searchRef\.current\?\.focus\?\.\(\)/);
  assert.match(app, /title="Add a visitor" onPress=/);
  assert.match(app, /title="Visitor or prefers not to say" onPress=\{\(\) => onPick\(\{ withoutName: true, name: "No name" \}\)\}/);
});

test("Close page in the new look: white total card, fund bars, white notes; no dark hero card", () => {
  assert.doesNotMatch(close, /backgroundColor: palette\.action/);
  assert.match(close, /<FundBar pct=/);
  assert.match(close, /<Banner illo="ob-bank"/);
});
