import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Owner portal › Churches › Add a church = the website's own five-step sign-up (founder 2026-11-11: "when adding church
// on portal church form is not showing all details that we have on sign up form"; chose "Same five steps").
// public/super/add-church.html is written by churpay-site/scripts/export-portal-signup.py from the website's build.
const here = path.dirname(fileURLToPath(import.meta.url));
const api = path.resolve(here, "..");
const addChurch = fs.readFileSync(path.join(api, "public/super/add-church.html"), "utf8");
const signupSrc = fs.readFileSync(path.resolve(api, "../churpay-site/src/components/Onboarding.astro"), "utf8");
const beta = fs.readFileSync(path.join(api, "public/super/beta.html"), "utf8");
const names = (s) => [...new Set([...s.matchAll(/<(?:input|select|textarea)\b[^>]*\bname="([A-Za-z]+)"/g)].map((m) => m[1]))].sort();

test("Add a church asks every question the website's sign-up asks (re-run export-portal-signup.py when it changes)", () => {
  assert.deepEqual(names(addChurch), names(signupSrc));
  assert.ok(names(addChurch).length > 40);
});

test("the portal copy sends the same application with the owner's sign-in, and no rep codes", () => {
  assert.match(addChurch, /const API = "";/);
  assert.match(addChurch, /headers: \{ 'Content-Type': 'application\/json', \.\.\.ownerAuth\(\) \}/);
  assert.match(addChurch, /const repCode = '';/);
  assert.match(addChurch, /const signupRef = '';/);
  assert.match(addChurch, /const DRAFT_KEY = 'churpay\.addchurch\.draft';/);
  assert.match(addChurch, /postMessage\(\{ type: 'churpay:church-added'/);
});

test("the portal opens the five steps from Add a church and keeps the one-page form as Quick record", () => {
  assert.match(beta, /newChurch\.addEventListener\('click',function\(\)\{ openAddChurchSteps\(\); \}\)/);
  assert.match(beta, /frame\.src='\/super\/add-church\.html'/);
  assert.match(beta, /if\(ev\.origin!==location\.origin \|\| ev\.source!==frame\.contentWindow\) return;/);
  assert.match(beta, /id="suQuickChurchBtn"[^>]*>Quick record</);
  assert.match(beta, /pick\(row,'addedBy','added_by'\) \? who\+' · Added by Churpay'/);
});

test("the church window shows the church's own look, not the old street drawing", () => {
  assert.doesNotMatch(beta, /kit\.svg\('il-sunday'/);
  assert.match(beta, /class="greet-art c360-look" data-c360-look/);
});
