import assert from "node:assert/strict";
import test from "node:test";
import { readFile } from "node:fs/promises";

process.env.DATABASE_URL ||= "postgres://test:test@127.0.0.1:5432/churpay_test"; // never connected here
const { describeConsoleError, errorFingerprint, normalizeErrorMessage } = await import("../src/error-tracking.js");

test("the same error groups together whatever ids, emails, times and numbers it carried", () => {
  const a = normalizeErrorMessage("payout 9d72a208-ad7b-4170-8b5a-a018edced193 for thandi@example.test failed at 2026-09-21T10:00:00.000Z after 1204 ms");
  const b = normalizeErrorMessage("payout bb9aff20-f3d6-49d3-becc-7ada24fcc347 for sipho@example.test failed at 2026-09-22T11:30:00.000Z after 877 ms");
  assert.equal(a, b);
  assert.equal(errorFingerprint({ source: "api", tag: "[payouts]", message: a }), errorFingerprint({ source: "api", tag: "[payouts]", message: b }));
  assert.notEqual(errorFingerprint({ source: "api", tag: "[payouts]", message: a }), errorFingerprint({ source: "worker", tag: "[payouts]", message: a }));
});

test("console.error arguments become a tag, a message and a stack", () => {
  const err = new Error("relation does not exist");
  const d = describeConsoleError(["[admin/subscription-invoices] list error", err.message, err.stack]);
  assert.equal(d.tag, "[admin/subscription-invoices] list error");
  assert.equal(d.message, "relation does not exist");
  assert.match(d.stack, /\n\s+at /);
  assert.equal(describeConsoleError([err]).message, "relation does not exist");
});

test("it is installed at start-up, answers 5xx are caught, the portals report crashes, and only production emails", async () => {
  const [index, tracking, pub, admin, owner] = await Promise.all(["../src/index.js", "../src/error-tracking.js", "../src/routes.public.js", "../public/admin/beta.html", "../public/super/beta.html"].map((f) => readFile(new URL(f, import.meta.url), "utf8")));
  assert.match(index, /installErrorTracking\(\{ source:/);
  assert.match(index, /app\.use\(errorTrackingMiddleware\)/);
  assert.match(tracking, /res\.statusCode >= 500 && !ctx\.captured/);
  assert.match(tracking, /process\.env\.NODE_ENV !== "production" && process\.env\.ERROR_ALERTS !== "on"/);
  assert.match(pub, /router\.post\("\/client-errors"/);
  assert.match(admin, /\/api\/public\/client-errors/);
  assert.match(owner, /\/api\/public\/client-errors/);
});

test("production listens on the loopback address only", async () => {
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /process\.env\.NODE_ENV === "production" \? "127\.0\.0\.1" : "0\.0\.0\.0"/);
});

test("portal secondary text passes 4.5:1 on every ground, and touch screens get 40px controls", async () => {
  const css = await readFile(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
  const lum = (h) => { const [r, g, b] = [0, 2, 4].map((i) => parseInt(h.slice(1).slice(i, i + 2), 16) / 255).map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4)); return 0.2126 * r + 0.7152 * g + 0.0722 * b; };
  const ratio = (a, b) => (Math.max(lum(a), lum(b)) + 0.05) / (Math.min(lum(a), lum(b)) + 0.05);
  const muted = css.match(/--muted:(#[0-9A-Fa-f]{6})/)[1]; const faint = css.match(/--faint:(#[0-9A-Fa-f]{6})/)[1];
  for (const ground of ["#FFFFFF", "#F1F2F3", "#EEF1F4", "#FBF0E6"]) { assert.ok(ratio(muted, ground) >= 4.5, `muted on ${ground}`); assert.ok(ratio(faint, ground) >= 4.5, `faint on ${ground}`); }
  assert.match(css, /@media \(max-width:860px\),\(pointer:coarse\)\{\s*\.nv-top \.nav button\{height:40px/);
});

test("an error quiet for 3 days clears itself, and Mark fixed removes the row at once (founder 2026-10-03)", async () => {
  const tracking = await readFile(new URL("../src/error-tracking.js", import.meta.url), "utf8");
  const beta = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(tracking, /AUTO_RESOLVE_QUIET_DAYS = 3/);
  assert.match(tracking, /where resolved_at is null and last_seen_at < now\(\) - make_interval\(days => \$2\)/);
  assert.match(tracking, /const cameBack = !row\.inserted && row\.resolved_at;/);
  assert.match(beta, /feed\.errors=feed\.errors\.filter\(function\(e\)\{ return String\(e\.id\)!==String\(id\); \}\)/);
});
