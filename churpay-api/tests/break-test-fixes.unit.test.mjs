// Founder 2026-11-27: "fix all 12" after the break-the-site test. Each test names the failure it guards.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { cleanCashAmount, cashTapKey, claimCashGiftTap, answerRepeatedCashTap } from "../src/cash-gift-taps.js";
import { cleanImageDataUrl, looksLikePicture } from "../src/church-look.js";

const read = (p) => fs.readFileSync(new URL(p, import.meta.url), "utf8");

test("a cash amount is rands and cents: R0.001 and a 15-digit figure are refused", () => {
  assert.equal(cleanCashAmount(0.001), null);
  assert.equal(cleanCashAmount(0.004), null);
  assert.equal(cleanCashAmount(0), null);
  assert.equal(cleanCashAmount(-5), null);
  assert.equal(cleanCashAmount(1e15), null);
  assert.equal(cleanCashAmount("10; drop table members"), null);
  assert.equal(cleanCashAmount(0.01), 0.01);
  assert.equal(cleanCashAmount("50"), 50);
  assert.equal(cleanCashAmount(19.999), 20);
  assert.equal(cleanCashAmount(1_000_000), 1_000_000);
});

test("two taps for the same cash gift save one gift; the second gets the first back", async () => {
  const taps = new Map();
  const db = {
    none: async (sql, args) => { if (/update cash_gift_taps/.test(sql)) taps.set(args[0], args[1]); },
    oneOrNone: async (sql, args) => {
      if (/insert into cash_gift_taps/.test(sql)) { if (taps.has(args[0])) return null; taps.set(args[0], null); return { tap_key: args[0] }; }
      const intent = taps.get(args[0]);
      return intent ? { paymentIntentId: intent, transactionId: "tx-1", reference: "CASH-1", status: "RECORDED", amount: "50.00", serviceDate: "2026-11-29" } : null;
    },
  };
  const parts = ["member", "m1", "c1", "f1", 50, "2026-11-29", "RECORDED", false];
  const first = await claimCashGiftTap(db, parts);
  const second = await claimCashGiftTap(db, parts);
  assert.deepEqual([first.first, second.first], [true, false]);
  assert.equal((await claimCashGiftTap(db, ["member", "m1", "c1", "f1", 20, "2026-11-29", "RECORDED", false])).first, true, "a different amount is its own gift");
  assert.notEqual(cashTapKey(["a", "b"]), cashTapKey(["a", "c"]));
  await first.done("intent-1");
  let answered = null;
  const res = { status: (s) => ({ json: (d) => { answered = { s, d }; } }) };
  await answerRepeatedCashTap(db, res, second, { wait: async () => {} });
  assert.deepEqual([answered.s, answered.d.reference, answered.d.repeated, answered.d.amount], [200, "CASH-1", true, 50]);

  // the first never finished: the repeat is told so, and no second gift is made
  const stuck = { oneOrNone: async () => null };
  await answerRepeatedCashTap(stuck, res, { key: "x" }, { wait: async () => {} });
  assert.deepEqual([answered.s, answered.d.code], [409, "CASH_GIFT_REPEATED"]);

  // the guard never stops a gift when its own table is missing
  const broken = { none: async () => { throw Object.assign(new Error("no table"), { code: "42P01" }); }, oneOrNone: async () => null };
  assert.equal((await claimCashGiftTap(broken, parts)).first, true);

  for (const [file, route] of [["../src/routes.payments.js", 'router.post("/cash-givings", requireAuth'], ["../src/routes.payments.js", 'router.post("/external-giving/cash-givings", requireAuth'], ["../src/routes.public.js", 'router.post("/give/cash-givings"']]) {
    const src = read(file);
    const body = src.slice(src.indexOf(route), src.indexOf(route) + 9000);
    assert.match(body, /cleanCashAmount\(/, route);
    assert.match(body, /const tap = await claimCashGiftTap\(db, \[/, route);
    assert.match(body, /if \(!tap\.first\) return answerRepeatedCashTap\(db, res, tap\);/, route);
    assert.match(body, /await tap\.done\(intent\.id\);/, route);
  }
});

test("signing out ends that sign-in on the server, and every portal asks for it", () => {
  const auth = read("../src/auth.js");
  assert.match(auth, /export async function signOutToken\(token\)/);
  assert.match(auth, /export async function loadValidSessionMember\(payload, token = ""\) \{\s+if \(token && \(await isTokenSignedOut\(token\)\)\) return null;/);
  assert.match(auth, /const activeMember = await loadValidSessionMember\(payload, token\);/);
  assert.ok(auth.includes("return isTokenSignedOut(token).catch(() => false).then((out) => {"), "the owner portal's key too");
  const routes = read("../src/routes.auth.js");
  assert.match(routes, /router\.post\("\/logout"/);
  assert.match(routes, /loadValidSessionMember\(payload, presented\)/, "a signed-out key cannot be renewed");
  for (const f of ["../public/admin/app.js", "../public/admin/beta-app.js", "../public/super/app.js", "../public/member/member.js"]) {
    assert.match(read(f), /fetch\("\/api\/auth\/logout", \{ method: "POST"/, f);
  }
  assert.match(read("../migrations/20261127_0900__signed_out_tokens.sql"), /create table if not exists signed_out_tokens/);
});

test("a name has a length, and a picture is a picture", () => {
  const routes = read("../src/routes.auth.js");
  assert.equal((routes.match(/That name is too long\. Use 120 characters or fewer\./g) || []).length, 2);
  const b64 = (bytes) => "data:image/jpeg;base64," + Buffer.from(bytes).toString("base64");
  assert.equal(looksLikePicture(b64("this is not a picture at all")), false);
  assert.throws(() => cleanImageDataUrl(b64("this is not a picture at all")), /Use a JPG, PNG or WebP picture/);
  const jpeg = Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe0]), Buffer.alloc(20)]);
  const png = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.alloc(20)]);
  const webp = Buffer.concat([Buffer.from("RIFF"), Buffer.alloc(4), Buffer.from("WEBP"), Buffer.alloc(12)]);
  for (const ok of [jpeg, png, webp]) assert.equal(looksLikePicture(b64(ok)), true);
  assert.equal(cleanImageDataUrl(b64(jpeg)), b64(jpeg));
});

test("a page that is not there is a page; a broken address is not a crash; sign-up names the first box first", () => {
  const index = read("../src/index.js");
  assert.match(index, /app\.use\(answerNotFound\);/);
  assert.match(index, /if \(err instanceof URIError \|\| \/Failed to decode param\/i\.test\(String\(err\?\.message \|\| ""\)\)\) return answerNotFound\(req, res\);/);
  assert.match(read("../public/not-found.html"), /<h1>This page <b>cannot be found<\/b><\/h1>/);
  const routes = read("../src/routes.auth.js");
  const reg = routes.slice(routes.indexOf('router.post("/register"'), routes.indexOf('router.post("/register"') + 6000);
  assert.ok(reg.indexOf('"Phone is required"') < reg.indexOf('"Password must be at least 6 characters"'), "an empty form is told about the first box first");
});

test("the give page says a wrong church code where the church's name would be, in plain words", () => {
  const give = read("../public/give.html");
  assert.match(give, /function pageUnavailable\(message\) \{\s+showError\(message\);\s+setStatus\(""\);\s+if \(subtitleNode\) subtitleNode\.textContent = message;\s+if \(typeof payBtn !== "undefined" && payBtn\) payBtn\.disabled = true;/);
  assert.match(give, /return "No internet connection";/);
  assert.match(give, /showError\(plainFailure\(err, "Could not confirm payment"\) \+ "\. If you already approved a payment/);
});

// Founder 2026-11-27: "yes build it and show me". The app's Log out button ends the sign-in on the server and removes
// the key from the phone; being away too long still only locks behind Face ID / fingerprint (founder 2026-10-12).
test("the app's Log out signs out for real; the away-timeout still locks behind fingerprint", () => {
  const api = read("../../src/api.js");
  assert.match(api, /export async function logout\(\) \{\s+const ending = String\(cachedToken \|\| ""\)\.trim\(\);\s+if \(ending\) \{\s+try \{\s+await request\("\/auth\/logout", \{ method: "POST", auth: false, timeoutMs: 5000, headers: \{ Authorization: `Bearer \$\{ending\}` \} \}\);/);
  assert.match(api, /\} catch \(_err\) \{[\s\S]{0,120}\}\s+\}\s+await setSessionToken\(null\);/, "the phone is signed out even when the server cannot be reached");
  assert.match(api, /if \(!biometricOn\) return false;/);
  const app = read("../../App.js");
  assert.match(app, /const onLogout = async \(\) => \{\s+await logout\(\);\s+navigation\.reset/);
  assert.match(app, /const handleAutoLogout = useCallback\(async \(\) => \{[\s\S]{0,500}await logout\(\{ keepBiometricSession: true \}\);/);
});
