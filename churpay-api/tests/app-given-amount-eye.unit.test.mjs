// Founder 2026-11-26: "on amount given on member app can we add eye that can hide or show the amount".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../../" + p, import.meta.url), "utf8");
const app = read("App.js");

test("one choice for the whole app, kept on the phone", () => {
  assert.match(app, /const GIVEN_HIDDEN_KEY = "churpay\.member\.givenHidden";/);
  assert.match(app, /AsyncStorage\.setItem\(GIVEN_HIDDEN_KEY, next \? "1" : "0"\)/);
  assert.match(app, /givenHiddenStore\.subs\.forEach\(\(fn\) => fn\(next\)\);/); // every screen showing it changes together
});

test("the eye sits beside every Given this year amount, and hides only the figure", () => {
  assert.equal((app.match(/givenHidden \? GIVEN_HIDDEN_WORD/g) || []).length, 4);
  assert.equal((app.match(/<GivenEye hidden=\{givenHidden\} onToggle=\{toggleGivenHidden\}/g) || []).length, 4);
  assert.equal((app.match(/const \[givenHidden, toggleGivenHidden\] = useGivenHidden\(\);/g) || []).length, 3);
  assert.doesNotMatch(app.slice(app.indexOf("const givenThisYearFromTransactions"), app.indexOf("const givenThisYearFromTransactions") + 900), /givenHidden/); // the sum itself is untouched
});

test("it is a button with a name in each language", () => {
  assert.match(app, /accessibilityLabel=\{hidden \? t\("Show amount"\) : t\("Hide amount"\)\}/);
  for (const lang of ["en", "zu", "st"]) {
    const words = JSON.parse(read(`src/i18n/${lang}.json`));
    assert.ok(words["Hide amount"] && words["Show amount"], lang);
  }
});
