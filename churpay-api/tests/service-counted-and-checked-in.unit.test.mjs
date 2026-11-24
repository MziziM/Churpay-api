// Founder 2026-11-24: "the number is not changing after check in". The Great Commission's 22 Nov service showed 100 (a
// head count) while 53 had checked in, so a new check-in moved nothing on screen. Both figures are shown now.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const app = read("public/admin/beta-app.js");
const sunset = read("public/admin/beta-sunset.js");

const num = (v) => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
const src = app.slice(app.indexOf("function serviceTotalWords(row){"), app.indexOf("window.betaServiceTotalWords"));
const words = new Function("firstNumberOrNull", "formatCount", "attendanceRowTotal", src + "; return serviceTotalWords;")(
  (list) => { for (const v of list) if (num(v) !== null) return num(v); return null; }, (n) => String(n ?? 0), (r) => Math.max(num(r.attendanceTotal) || 0, num(r.totalCheckInsCount) || 0));

test("a counted service shows the count and the people checked in", () => {
  assert.equal(words({ attendanceTotal: 100, totalCheckInsCount: 53 }), "100 counted · 53 checked in");
  assert.equal(words({ attendanceTotal: 100, totalCheckInsCount: 54 }), "100 counted · 54 checked in");
  assert.equal(words({ attendanceTotal: 81, totalCheckInsCount: 0 }), "81 counted · 0 checked in");
});

test("a service whose number is its check-ins shows the one number", () => {
  assert.equal(words({ attendanceTotal: 53, totalCheckInsCount: 53 }), "53");
  assert.equal(words({ attendanceTotal: 0, totalCheckInsCount: 0 }), "0");
  assert.equal(words({ attendanceTotal: 40 }), "40");
});

test("every Total column for services uses it, and the Attendance overview says the same", () => {
  assert.equal((app.match(/\{label:'Total', align:'right', render:function\(row\)\{ return serviceTotalWords\(row\); \}\},/g) || []).length, 3);
  assert.match(sunset, /\(t \? ' · ' \+ attWords\(s, t\) : ' · no attendance yet'\)/);
  assert.match(sunset, /c \+ ' counted · ' \+ k \+ ' checked in' : t \+ ' attended'/);
});
