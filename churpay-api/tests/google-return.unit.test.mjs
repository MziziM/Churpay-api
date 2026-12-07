// Google sign-in in the phone apps: Google answers our own page, which sends the answer straight back to the app
// (founder 2026-12-07: members could not sign up with Gmail; Expo's auth.expo.io relay lost the sign-in).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const src = fs.readFileSync(new URL("../src/routes.auth.js", import.meta.url), "utf8");
const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");

test("the return page exists for Google's form post and for a plain visit", () => {
  assert.match(src, /router\.post\("\/google\/return", googleReturnToApp\)/);
  assert.match(src, /router\.get\("\/google\/return", googleReturnToApp\)/);
});

test("the return page only ever sends people to the app, with only Google's answer fields", () => {
  assert.match(src, /const GOOGLE_RETURN_APP_URL = "churpaydemo:\/\/oauth\/google";/);
  assert.match(src, /const GOOGLE_RETURN_FIELDS = \["id_token", "state", "error", "error_description"\];/);
});

test("the phone apps no longer use Expo's auth.expo.io relay for Google", () => {
  assert.match(app, /useChurpayReturn: true/);
  assert.match(app, /response_mode: "form_post"/);
  assert.match(app, /\/api\/auth\/google\/return/);
});
