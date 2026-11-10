import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import { readFile } from "node:fs/promises";
import {
  buildPaycloudSignContent,
  cardMachinePaymentConfig,
  fromPaycloudAmt,
  initialsFor,
  isCardMachineEnabled,
  loadCardGiving,
  checkNoticeMerchant,
  makeBusinessOrderNo,
  maskPhone,
  parsePaycloudNoticeBody,
  readPaycloudNotice,
  summarizeTerminalResult,
  isUnclearTerminalResult,
  toPaycloudAmt,
  verifyPaycloudSignature,
} from "../src/card-machine.js";

// Founder 2026-11-05: build the card-machine app on WAPPoint's terminals now, so it only needs their keys when they
// are ready. A gift is recorded only from WAPPoint's signed notice, never from the terminal's own answer.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const CHURCH = "003757e6-16e8-4bf4-9c78-9edb10cebc47";

test("card machines are off until switched on for every church or a pilot list", () => {
  assert.equal(isCardMachineEnabled(CHURCH, {}), false);
  assert.equal(isCardMachineEnabled(CHURCH, { CARD_MACHINE_ENABLED: "0" }), false);
  assert.equal(isCardMachineEnabled(CHURCH, { CARD_MACHINE_ENABLED: "1" }), true);
  assert.equal(isCardMachineEnabled(CHURCH, { CARD_MACHINE_CHURCH_IDS: `other, ${CHURCH.toUpperCase()}` }), true);
  assert.equal(isCardMachineEnabled("another", { CARD_MACHINE_CHURCH_IDS: CHURCH }), false);
});

test("the terminal amount is cents as 12 digits, and back", () => {
  assert.equal(toPaycloudAmt(500), "000000050000");
  assert.equal(toPaycloudAmt("10.5"), "000000001050");
  assert.equal(toPaycloudAmt(0.1 + 0.2), "000000000030");
  assert.equal(toPaycloudAmt(0), null);
  assert.equal(toPaycloudAmt(-5), null);
  assert.equal(fromPaycloudAmt("000000050000"), 500);
  assert.equal(fromPaycloudAmt("1050"), 10.5);
  assert.equal(fromPaycloudAmt("12.00"), null);
});

test("order numbers are short, unique and letters/digits only", () => {
  const a = makeBusinessOrderNo();
  const b = makeBusinessOrderNo();
  assert.match(a, /^CPM[A-Z0-9]{10,29}$/);
  assert.ok(a.length <= 32);
  assert.notEqual(a, b);
});

test("givers see only the last 4 digits of a phone number", () => {
  assert.equal(maskPhone("0824414471"), "082 ••• 4471");
  assert.equal(maskPhone("+27 82 441 4471"), "082 ••• 4471");
  assert.equal(maskPhone("12"), "");
  assert.equal(initialsFor("Grace Chapel Soweto"), "GS");
  assert.equal(initialsFor("Thabo"), "TH");
});

test("the terminal's answer keeps only the last 4 card digits and never counts as paid on its own", () => {
  const ok = summarizeTerminalResult({
    result: "00",
    transData: JSON.stringify({ transactionID: "T1", authCode: "123456", cardNo: "430277****5723", refNo: "000000000001" }),
  });
  assert.equal(ok.approved, true);
  assert.equal(ok.cardLast4, "5723");
  assert.equal(ok.transactionId, "T1");
  const declined = summarizeTerminalResult({ result: "A008", resultMsg: "Transaction has been rejected", transData: "not json" });
  assert.equal(declined.approved, false);
  assert.equal(declined.unclear, false);
  assert.equal(declined.cardLast4, null);
});

test("an unclear machine answer never closes the gift (the card may have been charged)", () => {
  for (const code of ["J002", "J006", "K027", "K037", "N002", "Z000", ""]) {
    assert.equal(isUnclearTerminalResult(code), true, code);
    assert.equal(summarizeTerminalResult({ result: code }).unclear, true, code);
  }
  for (const code of ["00", "G003", "K026", "A008", "C009"]) assert.equal(isUnclearTerminalResult(code), false, code);
  assert.equal(summarizeTerminalResult({ result: "PRACTICE" }).unclear, false);
  assert.equal(summarizeTerminalResult({ result: "00" }).unclear, false);
});

test("PayCloud sign content: sorted, without sign or empty values", () => {
  assert.equal(
    buildPaycloudSignContent({ b: "2", sign: "x", a: "1", empty: "", nil: null, obj: { z: 1 } }),
    'a=1&b=2&obj={"z":1}'
  );
});

test("a notice signed by the gateway key passes; a changed amount or another key fails", () => {
  const gateway = crypto.generateKeyPairSync("rsa", { modulusLength: 2048 });
  const other = crypto.generateKeyPairSync("rsa", { modulusLength: 2048 });
  const params = { businessOrderNo: "CPMABC123", transactionID: "PC778", trans_status: "2", order_amount: "500.00" };
  const sign = crypto.sign("sha256", Buffer.from(buildPaycloudSignContent(params)), gateway.privateKey).toString("base64");
  const pem = gateway.publicKey.export({ type: "spki", format: "pem" });
  const bare = gateway.publicKey.export({ type: "spki", format: "der" }).toString("base64");

  assert.equal(verifyPaycloudSignature({ ...params, sign }, pem), true);
  assert.equal(verifyPaycloudSignature({ ...params, sign }, bare), true, "bare base64 key as pasted from their portal");
  assert.equal(verifyPaycloudSignature({ ...params, sign: sign.replace(/\+/g, "-").replace(/\//g, "_") }, pem), true, "base64url");
  assert.equal(verifyPaycloudSignature({ ...params, order_amount: "5000.00", sign }, pem), false);
  assert.equal(verifyPaycloudSignature({ ...params, sign }, other.publicKey.export({ type: "spki", format: "pem" })), false);
  assert.equal(verifyPaycloudSignature(params, pem), false, "no sign");
  assert.equal(verifyPaycloudSignature({ ...params, sign }, "not a key"), false);
});

test("a notice is read from JSON or a form, with the amount in rand or cents", () => {
  const json = parsePaycloudNoticeBody(Buffer.from('{"businessOrderNo":"CPM1","transactionID":"T9","trans_status":"2","order_amount":"500.00"}'), "application/json");
  assert.deepEqual(readPaycloudNotice(json), {
    businessOrderNo: "CPM1",
    transactionId: "T9",
    status: "PAID",
    statusRaw: "2",
    transType: null,
    merchantNo: null,
    amountRand: 500,
    cardLast4: null,
  });
  const form = parsePaycloudNoticeBody("out_trade_no=CPM2&status=FAIL&amt=000000001000", "application/x-www-form-urlencoded");
  const notice = readPaycloudNotice(form);
  assert.equal(notice.businessOrderNo, "CPM2");
  assert.equal(notice.status, "FAILED");
  assert.equal(notice.amountRand, 10);
  const nested = readPaycloudNotice({ sign: "s", data: '{"businessOrderNo":"CPM3","result":"00","amt":"000000002000"}' });
  assert.equal(nested.businessOrderNo, "CPM3");
  assert.equal(nested.status, "PAID");
  assert.equal(nested.amountRand, 20);
  assert.equal(readPaycloudNotice({ businessOrderNo: "CPM4", status: "PROCESSING" }).status, "UNKNOWN");
});

test("WAPPoint's documented notice: purchase paid, closed, and refunds never read as a payment", () => {
  // shape of the example on gw.paycloud.world/docs/#/paymentResultNotify (read 2026-11-06)
  const doc = { method: "payment.result.notify", merchant_order_no: "CPM5", trans_no: "51220064312303280787009", trans_type: 1, trans_status: 2,
    order_amount: "10", trans_amount: "10", price_currency: "ZAR", pay_scenario: "SWIPE_CARD", pay_method_id: "Visa", sign_type: "RSA2", sign: "x" };
  const paid = readPaycloudNotice(doc);
  assert.equal(paid.status, "PAID");
  assert.equal(paid.businessOrderNo, "CPM5");
  assert.equal(paid.transactionId, "51220064312303280787009");
  assert.equal(paid.amountRand, 10);
  assert.equal(readPaycloudNotice({ ...doc, trans_status: 1 }).status, "FAILED", "1 = closed");
  assert.equal(readPaycloudNotice({ ...doc, trans_status: 3 }).status, "FAILED", "3 = cancelled");
  assert.equal(readPaycloudNotice({ ...doc, trans_status: 0 }).status, "UNKNOWN", "0 = still paying");
  for (const type of [2, 3, 11]) assert.equal(readPaycloudNotice({ ...doc, trans_type: type }).status, "NOT_A_PAYMENT", `trans_type ${type}`);
});

test("the machine is told exactly how to call WiseCashier", () => {
  const cfg = cardMachinePaymentConfig({ PUBLIC_BASE_URL: "https://api.churpay.com/", PAYCLOUD_APP_ID: "wz715fc0d10ee9d156" });
  assert.equal(cfg.intentAction, "com.wiseasy.transaction.call");
  assert.equal(cfg.version, "A01");
  assert.equal(cfg.notifyUrl, "https://api.churpay.com/webhooks/paycloud");
  assert.equal(cfg.ready, true);
  assert.equal(cardMachinePaymentConfig({}).ready, false);
});

test("wiring: a gift is only PAID through WAPPoint's signed notice, with no Churpay fee and no payout", async () => {
  const routes = await read("../src/routes.card-machine.js");
  const webhooks = await read("../src/routes.webhooks.js");
  const index = await read("../src/index.js");
  const apply = await read("../src/payments/apply-payment-event.js");
  const payouts = await read("../src/payouts.js");
  const migration = await read("../migrations/20261105_1500__card_machine.sql");
  assert.match(webhooks, /router\.post\("\/paycloud", paycloudRawParser, handlePaycloudNotice\)/);
  assert.match(index, /startsWith\("\/webhooks\/paycloud"\)\) return next\(\);\n  return express\.json/);
  assert.match(index, /startsWith\("\/webhooks\/paycloud"\)\) return next\(\);\n  return express\.urlencoded/);
  assert.match(index, /app\.use\("\/api\/card-machine", cardMachineRoutes\)/);
  assert.match(apply, /\["payfast", "paystack", "wappoint"\]/);
  // the terminal's answer can close a gift but never mark it PAID
  const terminalRoute = routes.slice(routes.indexOf('"/gifts/:id/terminal-result"'), routes.indexOf('router.get("/gifts/:id"'));
  assert.doesNotMatch(terminalRoute, /PAID|applyPaymentEvent/);
  assert.match(routes, /verifyPaycloudSignature\(params, publicKey\)/);
  assert.match(routes, /0,0,0,\$3,0,0/, "no platform fee on card-machine gifts");
  assert.match(payouts, /= 'paystack'/, "payouts only pay out Paystack money, never card-machine gifts");
  assert.match(migration, /'VISITOR', 'CARD'/);
  assert.match(migration, /'CARD_MACHINE'/);
});

test("card giving: the owner's switch or the env pilot list turns it on; a missing table means env only", async () => {
  const id = CHURCH;
  const dbWith = (row) => ({ oneOrNone: async () => row });
  assert.deepEqual(await loadCardGiving(dbWith(null), id, {}), { enabled: false, merchantNo: null, haloMerchantId: null });
  assert.deepEqual(await loadCardGiving(dbWith({ enabled: true, merchantNo: "317700643123" }), id, {}), { enabled: true, merchantNo: "317700643123", haloMerchantId: null });
  assert.deepEqual(await loadCardGiving(dbWith({ enabled: false, merchantNo: "1234" }), id, { CARD_MACHINE_CHURCH_IDS: id }), { enabled: true, merchantNo: "1234", haloMerchantId: null });
  const noTable = { oneOrNone: async () => { throw Object.assign(new Error("relation does not exist"), { code: "42P01" }); } };
  assert.deepEqual(await loadCardGiving(noTable, id, {}), { enabled: false, merchantNo: null, haloMerchantId: null });
  const broken = { oneOrNone: async () => { throw new Error("db down"); } };
  await assert.rejects(loadCardGiving(broken, id, {}), /db down/);
});

test("a WAPPoint notice must come from the church's own merchant number", () => {
  assert.equal(checkNoticeMerchant({ expected: "317700643123", received: "317700643123", production: true }).ok, true);
  assert.equal(checkNoticeMerchant({ expected: "317700643123", received: "999999999999", production: true }).ok, false);
  assert.equal(checkNoticeMerchant({ expected: "317700643123", received: "", production: false }).ok, false);
  assert.equal(checkNoticeMerchant({ expected: "", received: "317700643123", production: true }).ok, false, "production needs a stored number");
  assert.equal(checkNoticeMerchant({ expected: "", received: "317700643123", production: false }).ok, true, "local tests");
});

test("owner card giving routes are owner-only and mounted; the notice checks the merchant before anything else", async () => {
  const routes = await read("../src/routes.super-card-giving.js");
  assert.match(routes, /const requireOwner = requireSuperRole\("OWNER"\)/);
  for (const m of routes.matchAll(/r\.(get|post|put|delete)\("[^"]+",\s*(\w+)/g)) assert.equal(m[2], "requireOwner", m[0]);
  assert.match(await read("../src/routes.super.js"), /createCardGivingRouter\(\{ db, requireSuperRole \}\)/);
  const hook = await read("../src/routes.card-machine.js");
  const handler = hook.slice(hook.indexOf("export async function handlePaycloudNotice"));
  assert.ok(handler.indexOf("checkNoticeMerchant") > 0 && handler.indexOf("checkNoticeMerchant") < handler.indexOf('notice.status === "NOT_A_PAYMENT"'), "merchant check first");
});

test("hand-made ids like Demo Church's General Offering (11111111-1111-…) pass the card machine's id check", async () => {
  const { readFile } = await import("node:fs/promises");
  const src = await readFile(new URL("../src/routes.card-machine.js", import.meta.url), "utf8");
  const m = src.match(/export const UUID_REGEX = (\/.*\/i);/);
  assert.ok(m, "UUID_REGEX is defined");
  const re = eval(m[1]);
  assert.equal(re.test("11111111-1111-1111-1111-111111111111"), true);
  assert.equal(re.test("3fb2221b-6f1e-4b8c-9d2a-0c3e5f7a9b1d"), true);
  assert.equal(re.test("not-a-uuid"), false);
  assert.equal(re.test("11111111-1111-1111-1111-11111111111"), false);
});
