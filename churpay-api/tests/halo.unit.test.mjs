import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { HALO_INTENT_ACTION, createHaloTransaction, getHaloStatus, haloConfig, readHaloAnswer, readHaloStatus } from "../src/halo.js";

// Founder 2026-11-06 "Build it now": Tap on Phone through Halo Dot (WAPPoint's SoftPOS). The phone's answer is never
// trusted; Churpay's server asks Halo for the outcome before a gift is recorded.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("Halo is ready only with an environment and an API key", () => {
  assert.equal(haloConfig({}).ready, false);
  assert.equal(haloConfig({ HALO_ENV: "prod" }).ready, false);
  assert.equal(haloConfig({ HALO_ENV: "live", HALO_API_KEY: "abcdefgh12" }).ready, false);
  const c = haloConfig({ HALO_ENV: "QA", HALO_API_KEY: "abcdefgh12" });
  assert.equal(c.ready, true);
  assert.equal(c.base, "https://kernelserver.qa.haloplus.io");
  assert.equal(HALO_INTENT_ACTION, "za.co.synthesis.halo.transaction");
});

test("starting a Halo transaction sends our reference, rand amount and key; returns id and token", async () => {
  const config = haloConfig({ HALO_ENV: "qa", HALO_API_KEY: "key-123456" });
  let seen = null;
  const fetchImpl = async (url, init) => {
    seen = { url, init };
    return { ok: true, status: 200, text: async () => JSON.stringify({ id: "tx-1", token: "jwt.a.b" }) };
  };
  const out = await createHaloTransaction({ config, merchantId: "317", reference: "CPM1", amountRand: 1200, now: new Date("2026-11-06T10:00:00Z"), fetchImpl });
  assert.deepEqual(out, { id: "tx-1", token: "jwt.a.b" });
  assert.equal(seen.url, "https://kernelserver.qa.haloplus.io/consumer/intentTransaction");
  assert.equal(seen.init.headers["x-api-key"], "key-123456");
  const body = JSON.parse(seen.init.body);
  assert.deepEqual({ merchantId: body.merchantId, paymentReference: body.paymentReference, amount: body.amount, currencyCode: body.currencyCode },
    { merchantId: 317, paymentReference: "CPM1", amount: 1200, currencyCode: "ZAR" });
  const bad = async () => ({ ok: false, status: 401, text: async () => '{"message":"bad key"}' });
  await assert.rejects(createHaloTransaction({ config, merchantId: 1, reference: "x", amountRand: 1, fetchImpl: bad }), /Halo 401/);
  const empty = async () => ({ ok: true, status: 200, text: async () => "{}" });
  await assert.rejects(createHaloTransaction({ config, merchantId: 1, reference: "x", amountRand: 1, fetchImpl: empty }), /did not return/);
});

test("Halo's status: only Approved pays; declines close; Indeterminate waits", async () => {
  assert.equal(readHaloStatus({ disposition: "Approved", amount: "500.00", paymentReference: "CPM1" }).status, "PAID");
  for (const d of ["Declined", "UnableToGoOnline", "Voided"]) assert.equal(readHaloStatus({ disposition: d }).status, "FAILED", d);
  for (const d of ["Indeterminate", "", undefined]) assert.equal(readHaloStatus({ disposition: d }).status, "WAITING", String(d));
  assert.equal(readHaloStatus({ disposition: "Approved", amount: "0.01" }).amountRand, 0.01);
  const config = haloConfig({ HALO_ENV: "prod", HALO_API_KEY: "key-123456" });
  let url = null;
  const s = await getHaloStatus({ config, id: "tx 1", fetchImpl: async (u) => { url = u; return { ok: true, status: 200, text: async () => '{"disposition":"Approved","amount":"5.00","paymentReference":"CPM9","transactionId":"t9"}' }; } });
  assert.equal(url, "https://kernelserver.go.prod.haloplus.io/consumer/QRCode/tx%201");
  assert.deepEqual([s.status, s.amountRand, s.paymentReference, s.transactionId], ["PAID", 5, "CPM9", "t9"]);
});

test("the phone's answer: approved, cancelled and unclear are told apart", () => {
  assert.equal(readHaloAnswer({ type: "Approved" }).approved, true);
  assert.equal(readHaloAnswer({ resultCode: -1 }).approved, true);
  assert.equal(readHaloAnswer({ type: "Cancelled" }).cancelled, true);
  assert.equal(readHaloAnswer({ type: "CardTapTimeOutExpired" }).cancelled, true);
  for (const t of ["NetworkError", "ProcessingError", "Indeterminate", ""]) assert.equal(readHaloAnswer({ type: t, resultCode: 0 }).unclear, true, t);
  const d = readHaloAnswer({ type: "Declined" });
  assert.deepEqual([d.approved, d.cancelled, d.unclear], [false, false, false]);
});

test("Halo gifts are recorded only from Halo's own status, with our reference and amount", async () => {
  const src = await read("../src/routes.card-machine.js");
  const settle = src.slice(src.indexOf("async function settleHaloGift"), src.indexOf("router.post(\"/gifts/:id/terminal-result\""));
  assert.match(settle, /getHaloStatus\(/);
  assert.match(settle, /!haloRefMatches\(row\.m_payment_id, s\.paymentReference\)/);
  assert.match(settle, /money\(s\.amountRand\) !== expected/);
  assert.match(settle, /providerEventId: `halo:\$\{haloId\}:PAID`/);
  const result = src.slice(src.indexOf("router.post(\"/gifts/:id/terminal-result\""));
  assert.ok(result.indexOf("settleHaloGift(") > 0, "the phone's answer goes through Halo's status");
  assert.doesNotMatch(settle, /answer\.approved\s*\?\s*"PAID"/, "the phone's 'Approved' never pays by itself");
});

test("Halo's reference with a try number on the end still matches ours; anything else does not", async () => {
  const { haloRefMatches } = await import("../src/halo.js");
  assert.equal(haloRefMatches("CPMMWATFOFQE8AA6C7152", "CPMMWATFOFQE8AA6C7152-1"), true);
  assert.equal(haloRefMatches("CPMMWATFOFQE8AA6C7152", "CPMMWATFOFQE8AA6C7152"), true);
  assert.equal(haloRefMatches("CPMMWATFOFQE8AA6C7152", "CPMMWATFOFQE8AA6C7152-12"), true);
  assert.equal(haloRefMatches("CPMMWATFOFQE8AA6C7152", "CPMMWATFOFQE8AA6C7153-1"), false);
  assert.equal(haloRefMatches("CPMMWATFOFQE8AA6C7152", "CPMMWATFOFQE8AA6C7152-x"), false);
  assert.equal(haloRefMatches("CPM1", "CPM12"), false);
});

test("the server asks Halo itself about waiting Tap on Phone gifts every minute", async () => {
  const { readFile } = await import("node:fs/promises");
  const r = await readFile(new URL("../src/routes.card-machine.js", import.meta.url), "utf8");
  assert.match(r, /export async function sweepHaloGifts/);
  assert.match(r, /!haloRefMatches\(row\.m_payment_id, s\.paymentReference\)/);
  const i = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(i, /startHaloSweepLoop\(\);/);
  assert.match(i, /setInterval\(run, 60 \* 1000\)/);
});
