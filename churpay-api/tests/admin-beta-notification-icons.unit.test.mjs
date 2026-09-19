import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const betaHtml = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));

test("beta notifications draw the app's illustration for each notification type", () => {
  assert.match(betaHtml, /function notificationDigestVisual\(item\)/);
  assert.match(betaHtml, /illo:'ob-coins'/);
  assert.match(betaHtml, /illo:'ob-cal'/);
  assert.match(betaHtml, /illo:'ob-house'/);
  assert.match(betaHtml, /illo:'ob-child'/);
  assert.match(betaHtml, /illo:'ob-pray'/);
  assert.doesNotMatch(betaHtml, /isUnread \? 'ti ti-bell-filled'/);
});

test("beta notification icon colours communicate state with restrained tones", () => {
  assert.match(betaHtml, /notification-item__icon\.is-pending/);
  assert.match(betaHtml, /notification-item__icon\.is-danger/);
  assert.match(betaHtml, /notification-item__icon\.is-neutral/);
  assert.match(betaHtml, /var\(--amber,#d97706\)/);
  assert.match(betaHtml, /var\(--coral,#ef6f61\)/);
  assert.match(betaHtml, /var\(--teal,#09a895\)/);
});
