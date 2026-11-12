// Portal load speed (founder 2026-11-12: "why pages in portals take long to load"): measured in the founder's Chrome,
// the owner portal waited ~2.7 s on Google Analytics before drawing any tab, and the church portal's Home fetched
// draft/cancelled events and Admin's notification reports, six calls at a time.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const read = (p) => readFileSync(new URL(p, import.meta.url), "utf8");
const owner = read("../public/super/beta.html");
const routes = read("../src/routes.super.js");
const app = read("../public/admin/beta-app.js");

test("owner portal: the tabs draw without waiting for Google Analytics", () => {
  assert.match(owner, /var analyticsP=safeRequest\('\/api\/super\/analytics\/overview', \{ overview:\{\} \}\);/);
  assert.match(owner, /Promise\.resolve\(live\.analyticsRes\|\|\{ overview:\{\} \}\),/);
  assert.match(owner, /analyticsP\.then\(function\(a\)\{ live\.analyticsRes=a; renderGrowth\(a, bookings, jobs, projects\);/);
  const all = owner.slice(owner.indexOf("function reloadSuperData"), owner.indexOf("function publishSunsetLive"));
  assert.equal((all.match(/safeRequest\('\/api\/super\/analytics\/overview'/g) || []).length, 1, "asked once, outside the wait");
});

test("server keeps Google Analytics figures 10 minutes (a failure 1 minute)", () => {
  assert.match(routes, /const GA_OVERVIEW_TTL_MS = 10 \* 60 \* 1000;/);
  assert.match(routes, /const GA_OVERVIEW_FAIL_TTL_MS = 60 \* 1000;/);
  assert.match(routes, /async function loadGoogleAnalyticsOverviewFresh\(/);
});

test("church Home: no draft or cancelled events; notification reports only on Admin; 8 calls at a time", () => {
  assert.match(app, /if\(area==='home' && \/church-life\\\/events\\\?\/\.test\(path\) && \/status=\(DRAFT\|CANCELLED\)\/\.test\(path\)\) return false;/);
  assert.match(app, /\(\^\|\\\/\)api\\\/notifications\|/);
  assert.doesNotMatch(app, /church-operations\\\/subscription\|\\\/notifications\|/);
  assert.match(app, /if\(workspaceRequestsInFlight<8\)run\(\);/);
});
