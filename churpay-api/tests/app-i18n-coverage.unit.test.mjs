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
