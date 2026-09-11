import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const adminHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");
const adminCss = await readFile(new URL("../public/admin/styles.css", import.meta.url), "utf8");
const adminApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const paymentsRoutes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("classic admin introduces its workspaces and staff guide", () => {
  assert.match(adminHtml, /Available in Classic/);
  assert.match(adminHtml, /Your church workspaces are here\./);
  assert.match(adminHtml, /href="\/admin\/readiness-training\.html"[^>]*>Open staff guide<\/a>/);
  assert.match(adminHtml, /id="classicCutoverDismissBtn"/);
  assert.match(adminHtml, /Open planning, child safety, household events, migration, support, and activation/);
  assert.equal((adminHtml.match(/href="\/admin\/beta\.html"/g) || []).length, 0);
  assert.doesNotMatch(adminHtml, /sidebar-beta-switch|admin-beta-switch/);
});

test("workspace introduction is responsive and respects reduced motion", () => {
  assert.match(adminCss, /\.classic-cutover-preview/);
  assert.match(adminCss, /\.classic-cutover-actions a\.btn[\s\S]*justify-content: center[\s\S]*text-decoration: none/);
  assert.doesNotMatch(adminCss, /sidebar-beta-switch|admin-beta-switch/);
  assert.match(adminCss, /@media \(max-width: 760px\)/);
  assert.match(adminCss, /@media \(prefers-reduced-motion: reduce\)/);
});

test("workspace introduction is enabled by default but remains configurable", () => {
  assert.match(adminApp, /classicCutoverNudge: \{ enabled: true \}/);
  assert.match(adminApp, /return nudge\.enabled !== false/);
  assert.match(paymentsRoutes, /classicCutoverNudgeEnabled !== false/);
});

test("dismissal lasts only until the Classic page is refreshed", () => {
  assert.match(adminApp, /dismissedClassicCutoverNudges\.add\(churchId\)/);
  assert.doesNotMatch(adminApp, /classicCutoverNudge\.dismissed|localStorage\.setItem\(key, "1"\)/);
});
