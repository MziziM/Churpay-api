import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const adminHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");
const adminCss = await readFile(new URL("../public/admin/styles.css", import.meta.url), "utf8");
const adminApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const paymentsRoutes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("classic admin promotes the beta portal with a reversible action", () => {
  assert.match(adminHtml, /Available in beta/);
  assert.match(adminHtml, /Meet the new Churpay admin\./);
  assert.match(adminHtml, /href="\/admin\/beta\.html">Try beta<\/a>/);
  assert.match(adminHtml, /id="classicCutoverDismissBtn"/);
  assert.match(adminHtml, /return to Classic anytime/);
  assert.equal((adminHtml.match(/href="\/admin\/beta\.html"/g) || []).length, 1);
  assert.doesNotMatch(adminHtml, /sidebar-beta-switch|admin-beta-switch/);
});

test("beta preview is responsive and respects reduced motion", () => {
  assert.match(adminCss, /\.classic-cutover-preview/);
  assert.match(adminCss, /\.classic-cutover-actions a\.btn[\s\S]*justify-content: center[\s\S]*text-decoration: none/);
  assert.doesNotMatch(adminCss, /sidebar-beta-switch|admin-beta-switch/);
  assert.match(adminCss, /@media \(max-width: 760px\)/);
  assert.match(adminCss, /@media \(prefers-reduced-motion: reduce\)/);
});

test("beta preview is enabled by default but remains configurable", () => {
  assert.match(adminApp, /classicCutoverNudge: \{ enabled: true \}/);
  assert.match(adminApp, /return nudge\.enabled !== false/);
  assert.match(paymentsRoutes, /classicCutoverNudgeEnabled !== false/);
});

test("dismissal lasts only until the Classic page is refreshed", () => {
  assert.match(adminApp, /dismissedClassicCutoverNudges\.add\(churchId\)/);
  assert.doesNotMatch(adminApp, /classicCutoverNudge\.dismissed|localStorage\.setItem\(key, "1"\)/);
});
