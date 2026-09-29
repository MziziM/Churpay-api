import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

// 2026-09-27: the decision happens at the altar call, after the person registered at the door in the morning.
const routes = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
// The kiosk translates its words (t()/tk() from src/lib/i18n, 2026-09-28). Read it with the wrappers peeled off, so
// these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const kiosk = untranslated(fs.readFileSync(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8"));
const pastor = fs.readFileSync(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
const portal = fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("one endpoint records a decision for an existing person (tag + new-convert follow-up)", () => {
  assert.match(routes, /"\/admin\/church-life\/new-converts\/decision"/);
  assert.match(routes, /to_jsonb\('new_convert'::text\)/);
  assert.match(routes, /await upsertNewConvertFollowup\(\{\s*tx: t,/);
});

test("kiosk: the morning form has no decision toggle; 'Made a decision today' finds the person", () => {
  assert.doesNotMatch(kiosk, /Made a first-time decision today<\/Text>/);
  assert.match(kiosk, /\{ key: "decision", label: "Made a decision today" \}/);
  assert.match(kiosk, /recordChurchLifeNewConvertDecision\(\{ memberPk: chosen\.id, serviceId: selectedService\?\.id \}\)/);
});

test("pastors app and portal record it too", () => {
  assert.match(pastor, /Record a first-time decision/);
  assert.match(pastor, /function DecisionSheet/);
  assert.match(portal, /action:'record-decision'/);
  assert.match(portal, /recordDecision:\{ title:'Record a first-time decision'/);
});
