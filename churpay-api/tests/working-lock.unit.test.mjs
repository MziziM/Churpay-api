// Founder 2026-11-28: "we need measures that will help us to not break as we fix and that will protect what is
// working". The working lock (scripts/working-lock.mjs) compares the live code with the new code. These guard the
// comparison itself, and that the deploy script still asks for a pass.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { digest, difference, unordered, skeleton, parseExpected, judge } from "./working-lock/compare.mjs";
import { screenChanges } from "./working-lock/screens.mjs";
import { flows } from "./working-lock/flows.mjs";

const json = (status, body) => digest({ status, type: "application/json; charset=utf-8", text: JSON.stringify(body) });
const read = (p) => fs.readFileSync(new URL(p, import.meta.url), "utf8");

test("a different answer code, a missing field and a different figure are each seen", () => {
  const ok = json(200, { total: 1500.5, rows: [{ id: 1, name: "A" }] });
  assert.equal(difference(ok, json(200, { total: 1500.5, rows: [{ id: 1, name: "A" }] })), null);
  assert.equal(difference(ok, json(500, { error: "Internal server error" })), "code");
  assert.equal(difference(ok, json(403, { error: "Not allowed" })), "code");
  assert.equal(difference(ok, json(200, { total: 1500.5, rows: [{ id: 1 }] })), "fields");
  assert.equal(difference(ok, json(200, { total: 1.5, rows: [{ id: 1, name: "A" }] })), "content");
  assert.equal(difference(ok, json(200, { total: 1.5, rows: [{ id: 1, name: "A" }] }), { values: false }), null, "saves compare the code and the fields only");
});

test("an empty list against a full one is a change of content, not of fields", () => {
  assert.equal(difference(json(200, { rows: [] }), json(200, { rows: [{ id: 1 }] })), "content");
  assert.equal(difference(json(200, { note: null }), json(200, { note: "x" })), "content");
});

test("after the saves, new ids and times are not a change but a figure or a missing record is", () => {
  const masked = (body) => digest({ status: 200, type: "application/json", text: JSON.stringify(body) }, { masked: true });
  const a = masked({ rows: [{ id: "0b0e7f0a-1111-4222-8333-444455556666", at: "2026-11-28T03:00:00.000Z", amount: 100, name: "Lock" }] });
  const b = masked({ rows: [{ id: "9c1d2e3f-aaaa-4bbb-8ccc-ddddeeeeffff", at: "2026-11-28T03:00:07.120Z", amount: 100, name: "Other" }] });
  assert.equal(difference(a, b), null);
  assert.equal(difference(a, masked({ rows: [{ id: "x", at: "y", amount: 150, name: "Lock" }] })), "content");
  assert.equal(difference(a, masked({ rows: [] })), "content");
  assert.deepEqual(skeleton({ n: "12,50", when: 1795000000000, word: "abc", code: "4821" }), { n: "12,50", when: "t", word: "s", code: "s" });
});

test("the same records in another order are equal once sorted", () => {
  assert.equal(unordered('{"rows":[{"a":1},{"a":2}]}'), unordered('{"rows":[{"a":2},{"a":1}]}'));
  assert.notEqual(unordered('{"rows":[{"a":1},{"a":2}]}'), unordered('{"rows":[{"a":1},{"a":3}]}'));
  assert.equal(unordered("h\nb\na"), unordered("a\nb\nh"));
});

test("a difference passes only when the file names it, and a line that names nothing is reported", () => {
  const lines = parseExpected("# note\nadmin GET /api/admin/statements*   # month ends at midnight\n* SCREEN church/finance/reports@1440\nusher POST /api/x  # never happens\n");
  const out = judge([
    { who: "admin", method: "GET", address: "/api/admin/statements/:id" },
    { who: "pastor", method: "GET", address: "/api/admin/statements/:id" },
    { who: "screen", method: "SCREEN", address: "church/finance/reports@1440" },
  ], lines);
  assert.deepEqual(out.surprise.map((x) => x.who), ["pastor"]);
  assert.equal(out.expected.length, 2);
  assert.deepEqual(out.stale.map((l) => l.line), [4]);
  assert.throws(() => parseExpected("admin GET"));
});

test("a screen that gains an error, a failed request or sideways scrolling has changed; a clock has not", () => {
  const base = { text: "Giving\nR 1 500,50\nUpdated 10:42", bad: [], log: [], sideways: false };
  assert.deepEqual(screenChanges(base, { ...base, text: "Giving\nR 1 500,50\nUpdated 10:43" }), []);
  assert.match(screenChanges(base, { ...base, text: "Giving\nR 1,50\nUpdated 10:42" })[0], /words changed; gone: "R 1 500,50"; new: "R 1,50"/);
  assert.deepEqual(screenChanges(base, { ...base, bad: ["Internal server error"], log: ["POST /api/x -> 500"], sideways: true }),
    ['now shows "Internal server error"', "new failure: POST /api/x -> 500", "now scrolls sideways"]);
  assert.deepEqual(screenChanges(undefined, base), ["the screen is new"]);
  assert.deepEqual(screenChanges(base, undefined), ["the screen is gone"]);
});

test("the Sunday flows are there, and the deploy script asks for a pass", () => {
  assert.ok(flows.length >= 1 && flows.every((f) => f.name && typeof f.run === "function"));
  const deploy = read("../scripts/deploy-prod-from-mac.sh");
  assert.match(deploy, /\.working-lock\/pass/);
  assert.match(deploy, /refusing deploy: the working lock has not passed for this commit/);
  const lock = read("../scripts/working-lock.mjs");
  assert.match(lock, /endsWith\("_test"\)/, "the lock only copies a local test database");
  assert.match(lock, /like 'churpay\\\\_lock\\\\_%'/, "and only ever drops databases it made");
});

// Found 2026-11-28: portal child check-in failed for every child the church had not saved yet (live since 21 Nov).
test("child check-in always saves a yes or no for 'came alone', and still saves yes for a saved child who came alone", () => {
  const payments = read("../src/routes.payments.js");
  assert.match(payments, /Boolean\(householdChildId && !droppedOffByMemberPk && toBoolean\(req\.body\?\.cameAlone\) === true\),/);
  assert.doesNotMatch(payments, /\n\s+householdChildId && !droppedOffByMemberPk && toBoolean\(req\.body\?\.cameAlone\) === true,/);
  assert.ok(flows.some((f) => /child check-in/.test(f.name)), "the working lock makes the real save");
});

// Founder 2026-12-02: "do 3". The screen walk (about 5 minutes) runs only when a file that can change a screen differs
// from live; the reads, the saves and the lists after the saves always run, and the pass still unlocks a deploy.
test("the screen walk is skipped only when every changed file is server-only", () => {
  const lock = read("../scripts/working-lock.mjs");
  const src = lock.match(/const SERVER_ONLY = (\/.*\/);/)[1];
  const serverOnly = new RegExp(src.slice(1, -1));
  for (const f of ["src/routes.payments.js", "src/payment-notification-email.js", "migrations/20261201_0900__x.sql", "tests/a.unit.test.mjs", "scripts/ops/x.mjs", "package-lock.json"]) assert.ok(serverOnly.test(f), f);
  for (const f of ["public/admin/beta-app.js", "public/give.html", "public/assets/brand/give-sunset.css", "src/index.js", "src/portal-asset-stamp.js", "package.json", "deploy/nginx.churpay-api.conf"]) assert.ok(!serverOnly.test(f), f);
  assert.match(lock, /const walkScreens = FORCE_SCREENS \|\| screenFiles\.length > 0;/);
  assert.match(lock, /if \(!QUICK && walkScreens\) \{/);
  assert.match(lock, /const screensOk = screens\.includes\("screens,"\) \|\| !walkScreens;/);
});
