import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const scan = await import(path.join(root, "scripts", "i18n-scan.mjs"));

const baselineFile = path.join(root, "src", "i18n", "UNTRANSLATED.txt");
const baseline = new Set(
  fs.readFileSync(baselineFile, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line)),
);

// t(key) is `TABLES[lang][key] || en[key] || key`, so a key no table has renders as the key itself —
// English, silently, for an isiZulu or Sesotho member. The three tables were in step with EACH OTHER
// while ~40% of the app was still English, because none of them was in step with the code.
test("no new English creeps into the app: the untranslated list may shrink, never grow", () => {
  const missing = scan.untranslated();
  const added = missing.filter((k) => !baseline.has(k));
  assert.deepEqual(
    added,
    [],
    `${added.length} string(s) are asked for but in no language table. Add them to src/i18n/*.json ` +
      `(all three), or if that is genuinely not translatable yet, append to src/i18n/UNTRANSLATED.txt:\n` +
      added.map((k) => `  ${JSON.stringify(k)}`).join("\n"),
  );
});

test("the untranslated list stays honest: nothing on it is actually translated now", () => {
  const en = scan.table("en");
  const stale = [...baseline].filter((k) => k in en);
  assert.deepEqual(
    stale,
    [],
    `these are translated now and should be removed from UNTRANSLATED.txt:\n` +
      stale.map((k) => `  ${JSON.stringify(k)}`).join("\n"),
  );
});

test("the three tables stay in step with each other as well", () => {
  const en = scan.table("en");
  for (const lang of ["zu", "st"]) {
    const table = scan.table(lang);
    const missing = Object.keys(en).filter((k) => !(k in table));
    assert.equal(missing.length, 0, `${lang} is missing ${missing.length}: ${missing.slice(0, 5).join(", ")}`);
  }
});

test("the welcome greeting is not stored twice under two names", () => {
  // login.welcome held a good isiZulu greeting for months while the screen asked for the literal and got
  // English. One string, one key.
  for (const lang of ["en", "zu", "st"]) {
    const table = scan.table(lang);
    assert.ok(!("login.welcome" in table), `${lang} still carries the orphaned login.welcome`);
    assert.ok(table["Welcome back to your church."], `${lang} has no greeting for the login home`);
  }
  const zu = scan.table("zu");
  assert.notEqual(zu["Welcome back to your church."], "Welcome back to your church.", "isiZulu greeting is English");
});

test("Church Life's tile labels are translated too, though they are data rather than t(\"...\") calls", () => {
  // the labels live in an array and render via t(item.label), so a scan for literal t() calls never saw
  // them — renaming a tile used to leave it silently English with nothing to catch it
  const en = scan.table("en");
  for (const label of ["My family", "Kids check-in", "Add a child", "Prayer", "Events"]) {
    assert.ok(en[label], `the Church Life tile "${label}" is not in the tables`);
  }
  const keys = scan.keysAskedForByTheApp();
  assert.ok(keys.has("My family"), "the scanner cannot see the tile labels");
});

test("the three family tiles no longer compete over the same word", () => {
  const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
  const at = app.indexOf("const churchLifeHomeActions");
  const block = app.slice(at, app.indexOf("];", at));
  assert.match(block, /key: "family", label: "My family"/);
  assert.match(block, /label: "Kids check-in"/);
  assert.match(block, /key: "household", label: "Add a child"/);
  // the old overlapping labels are gone
  assert.doesNotMatch(block, /label: "Household"/);
  assert.doesNotMatch(block, /label: "My children"/);
  assert.doesNotMatch(block, /label: "Children"/);
});

test("every translation keeps the blanks the code fills in ({name}, {amount}…)", () => {
  // t() fills {name} by replacing the text "{name}"; a translation that drops or renames a blank shows the pastor a
  // sentence with a hole in it (or the raw "{amount}"), so a slip in wording must fail here, not on a phone.
  const blanks = (text) => (String(text).match(/\{[a-zA-Z]+\}/g) || []).sort().join(",");
  const en = scan.table("en");
  for (const lang of ["zu", "st"]) {
    const table = scan.table(lang);
    for (const key of Object.keys(en)) {
      if (!(key in table)) continue;
      assert.equal(blanks(table[key]), blanks(en[key]), `${lang} "${key}" lost or renamed a blank`);
    }
  }
});
