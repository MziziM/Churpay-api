// Nightly WAPPoint check (2026-11-09): reading WAPPoint's rows, matching sales to card gifts, paging, and the wiring.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import {
  matchSale, readAmount, readPaidIds, readWappointRow, syncTransactions, wappointCheckConfig, runWappointCheck,
} from "../src/wappoint-check.js";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("WAPPoint rows are read whatever the field names", () => {
  const a = readWappointRow({ Transaction_ID: 9911, Amount: "150,00", Transaction_Date: "2026-11-08", Transaction_Time: "10:15:00", Response_Code: "00", Card_Number: "4111********1234", Merchant_Reference: "CM-ABC" });
  assert.equal(a.wappointId, "9911");
  assert.equal(a.amount, 150);
  assert.equal(a.approved, true);
  assert.equal(a.cardLast4, "1234");
  assert.equal(a.reference, "CM-ABC");
  assert.equal(a.occurredAt.toISOString(), "2026-11-08T08:15:00.000Z"); // South African time
  const b = readWappointRow({ unique_id: "u-1", amount: 50, status: "Declined", created_at: "2026-11-08T10:00:00Z" });
  assert.equal(b.wappointId, "u-1");
  assert.equal(b.approved, false);
  const refund = readWappointRow({ Transaction_ID: 3, Amount: 20, Status: "Approved", Transaction_Type: "Refund" });
  assert.equal(refund.approved, false, "a refund is never a gift");
  assert.equal(readAmount("1,234.50"), 1234.5);
  assert.equal(readAmount("R 75,25"), 75.25);
});

test("a sale matches its gift: our order number, then WAPPoint's number, then amount and time", () => {
  const at = new Date("2026-11-08T08:00:00Z");
  const gifts = [
    { id: "g1", reference: "CM-1", providerRef: null, amount: 100, createdAt: new Date(at.getTime() - 3 * 60000), cardLast4: null },
    { id: "g2", reference: "CM-2", providerRef: "W-7", amount: 100, createdAt: new Date(at.getTime() + 60000), cardLast4: "9999" },
    { id: "g3", reference: "CM-3", providerRef: null, amount: 100, createdAt: new Date(at.getTime() + 30 * 60000), cardLast4: null },
  ];
  assert.equal(matchSale({ reference: "CM-3", amount: 5, occurredAt: at }, gifts).gift.id, "g3");
  assert.equal(matchSale({ wappointId: "W-7", amount: 5, occurredAt: at }, gifts).by, "transaction");
  // nearest within ten minutes; g2's card differs, g3 is too far
  const m = matchSale({ wappointId: "X", amount: 100, occurredAt: at, cardLast4: "1234" }, gifts);
  assert.equal(m.gift.id, "g1");
  assert.equal(m.by, "amount-time");
  assert.equal(matchSale({ wappointId: "X", amount: 100, occurredAt: at }, gifts, new Set(["g1", "g2"])), null, "a gift is matched once");
  assert.equal(matchSale({ wappointId: "X", amount: 99, occurredAt: at }, gifts), null);
});

test("sync follows every page and keeps the watermark; paid-out ids are read", async () => {
  const calls = [];
  const pages = [
    { data: [{ Transaction_ID: 1 }], has_more: true, next_cursor: "c2" },
    { data: [{ Transaction_ID: 2 }], has_more: false, watermark: "2026-11-09T00:00:00Z" },
  ];
  const fetchImpl = async (url, opts) => {
    calls.push({ url: String(url), auth: opts.headers.Authorization });
    return { ok: true, status: 200, text: async () => JSON.stringify(pages[calls.length - 1]) };
  };
  const config = { base: "https://wappoint.test/v1", token: "t0k" };
  const out = await syncTransactions({ config, ckey: "WH1", updatedSince: "2026-11-01T00:00:00Z", fetchImpl });
  assert.equal(out.rows.length, 2);
  assert.equal(out.watermark, "2026-11-09T00:00:00Z");
  assert.match(calls[0].url, /\/transactions\/sync\?ckey=WH1&updated_since=/);
  assert.match(calls[1].url, /cursor=c2/);
  assert.equal(calls[0].auth, "Bearer t0k");
  assert.deepEqual(readPaidIds({ data: { transactions: [{ Transaction_ID: 5 }, { Unique_ID: "u6" }] } }), ["5", "u6"]);
});

test("the check is off until switched on with a token, and does nothing then", async () => {
  assert.equal(wappointCheckConfig({}).ready, false);
  assert.equal(wappointCheckConfig({ WAPPOINT_CHECK_ENABLED: "1" }).ready, false);
  assert.equal(wappointCheckConfig({ WAPPOINT_CHECK_ENABLED: "1", WAPPOINT_API_TOKEN: "x" }).ready, true);
  const db = { any: async () => { throw new Error("must not read"); } };
  assert.deepEqual(await runWappointCheck({ db, env: {} }), { ran: false, reason: "switched off" });
});

test("wiring: owner-only routes, nightly job, church payout date, alerts", async () => {
  const routes = await src("src/routes.super-card-giving.js");
  for (const path of ["/card-giving/check-issues\"", "/card-giving/check/run", "/check-issues/:id/record", "/check-issues/:kind/:id/dismiss"]) {
    assert.match(routes, new RegExp(`r\\.(get|post)\\("[^"]*${path.replace(/[/:]/g, (c) => `\\${c}`).replace('"', "")}[^"]*", requireOwner`), path);
  }
  assert.match(routes, /row\.status === "PAID"\) throw fail\(409/, "Record it never touches a paid gift");
  assert.match(routes, /Math\.round\(row\.amount \* 100\) !== Math\.round\(row\.giftAmount \* 100\)/, "amounts must agree");
  const index = await src("src/index.js");
  assert.match(index, /scheduleDailySast\(run, 2, 15\)/);
  assert.match(index, /startWappointCheckLoop\(\);/);
  const pay = await src("src/routes.payments.js");
  assert.match(pay, /as "cardPaidOutOn"/);
  assert.match(await src("public/admin/beta-sunset.js"), /paid out ' \+ dayShort\(t\.cardPaidOutOn\)/);
  assert.match(await src("public/super/super-sunset.js"), /rule: 'WAPPoint check'[^;]*go: \['money', 'Card giving'\]/);
  assert.match(await src("public/super/beta.html"), /\/api\/super\/card-giving\/check-issues/);
  const mig = await src("migrations/20261109_1000__wappoint_check.sql");
  assert.match(mig, /create table if not exists wappoint_transactions/);
  assert.match(mig, /unique \(ckey, wappoint_id\)/);
});

// The first real rows from WAPPoint (2026-11-21, The Great Commission): read as declined with no time, so six approved
// sales showed as "Declined at WAPPoint" and none matched its gift.
test("WAPPoint's real rows: BankResponse, a time ending in a full stop, CardNum; matched to gifts by amount and time", () => {
  const real = (id, amount, at, card) => ({ CKEY: "WH2654", Paid: "", Amount: amount, CardNum: card, Settled: "Yes", Terminal: "37036407", Unique_ID: "098836", PaidAmount: amount, BankResponse: "Approved", BankReference: "SjV9DH009183", UserReference: "ABSA AP5L0050 37036407B009", Transaction_ID: id, Transaction_Date: at });
  const a = readWappointRow(real("23604837", 5, "2026-11-20 11:32:54.", "541340******8603"));
  assert.equal(a.wappointId, "23604837");
  assert.equal(a.amount, 5);
  assert.equal(a.approved, true);
  assert.equal(a.statusRaw, "Approved");
  assert.equal(a.cardLast4, "8603");
  assert.equal(a.reference, null, "the terminal's own note is not our order number");
  assert.equal(a.occurredAt.toISOString(), "2026-11-20T09:32:54.000Z");
  assert.equal(readWappointRow({ ...real("1", 5, "2026-11-20 11:32:54.", ""), BankResponse: "Declined" }).approved, false);

  // four gifts of the same amount within two minutes: each sale takes its own gift
  const gifts = [["g1", "09:42:49"], ["g2", "09:43:15"], ["g3", "09:43:45"], ["g4", "09:44:09"]].map(([id, t]) => ({ id, amount: 1280, createdAt: `2026-11-20T${t}Z`, reference: "CPM" + id, providerRef: "5442" + id }));
  const sales = [["23604835", "11:42:56."], ["23604834", "11:43:21."], ["23604836", "11:43:50."], ["23604833", "11:44:21."]].map(([id, t]) => readWappointRow(real(id, 1280, `2026-11-20 ${t}`, "461243******1825")));
  const taken = new Set();
  const got = sales.map((s) => { const m = matchSale(s, gifts, taken); taken.add(String(m.gift.id)); return [m.gift.id, m.by]; });
  assert.deepEqual(got, [["g1", "amount-time"], ["g2", "amount-time"], ["g3", "amount-time"], ["g4", "amount-time"]]);
});

test("sales saved before a field was known are read again from WAPPoint's own copy", async () => {
  const source = await src("src/wappoint-check.js");
  assert.match(source, /payment_intent_id is null and \(occurred_at is null or status_raw is null\)/);
  assert.match(source, /readWappointRow\(u\.raw \|\| \{\}\)/);
});

// WAPPoint, 2026-11-23: sales reach its API "the following business day, around 11am".
test("Not at WAPPoint counts business days from WAPPoint's 11:00 load, and the check also runs at midday", async () => {
  const { wappointLoadsBy, wappointMissingFrom, isBusinessDay } = await import("../src/wappoint-check.js");
  const iso = (d) => d.toISOString();
  // Sunday 22 Nov 2026 09:44 SAST: loaded Monday 11:00, flagged from Tuesday 11:00
  assert.equal(iso(wappointLoadsBy("2026-11-22T07:44:11Z")), "2026-11-23T09:00:00.000Z");
  assert.equal(iso(wappointMissingFrom("2026-11-22T07:44:11Z")), "2026-11-24T09:00:00.000Z");
  // Friday evening 20 Nov: loaded Monday 11:00 (two calendar days would have flagged it on Monday at 02:15)
  assert.equal(iso(wappointLoadsBy("2026-11-20T17:00:00Z")), "2026-11-23T09:00:00.000Z");
  assert.equal(iso(wappointMissingFrom("2026-11-20T17:00:00Z")), "2026-11-24T09:00:00.000Z");
  // a gift at 23:30 SAST belongs to that South African day, not the next
  assert.equal(iso(wappointLoadsBy("2026-11-24T21:30:00Z")), "2026-11-25T09:00:00.000Z");
  // public holidays are not business days: Tuesday 15 Dec 2026 → Thursday 17 Dec (the 16th is a holiday)
  assert.equal(isBusinessDay("2026-12-16"), false);
  assert.equal(iso(wappointLoadsBy("2026-12-15T08:00:00Z")), "2026-12-17T09:00:00.000Z");
  // Thursday before Easter 2027 (25 March): Good Friday and Family Day are off → Tuesday 30 March
  assert.equal(iso(wappointLoadsBy("2027-03-25T16:00:00Z")), "2027-03-30T09:00:00.000Z");

  const source = await src("src/wappoint-check.js");
  assert.match(source, /missing\.filter\(\(g\) => now\.getTime\(\) >= wappointMissingFrom\(g\.at\)\.getTime\(\)\)/);
  const index = await src("src/index.js");
  assert.match(index, /scheduleDailySast\(run, 2, 15\);\s+scheduleDailySast\(run, 12, 30\);/);
});

// The first real payout (2026-11-23, The Great Commission): the paid-out list has no Transaction_ID, so no payout date
// was ever stamped, and the fee WAPPoint kept was shown nowhere.
test("a payout is read from WAPPoint's real answer: gifts, fee, what reached the bank, and the sales by Unique_ID + BankReference", async () => {
  const { readPaidBatch, rereadFrom } = await import("../src/wappoint-check.js");
  const body = {
    success: true, payment_date: "2026-11-23", payment_reference: "20261123 WH2654",
    transactions: [
      { Transaction_Date: "2026-11-20 11:32", UserReference: "ABSA AP5L0050 37036407B009", BankReference: "SjV9DH009183", Unique_ID: "098836", Amount: "5.00", TransactionAmount: "R 5.00" },
      { Transaction_Date: "2026-11-20 11:42", UserReference: "ABSA AP5L0050 37036407B009", BankReference: "SjV9Wg009187", Unique_ID: "010627", Amount: "1280.00", TransactionAmount: "R 1,280.00" },
    ],
    statements: [
      { StatementDate: "2026-11-23 13:22", Reference: "27321560", StatementAmount: "- R 5.00", Balance: "- R 5.00", TXRate: "2.95%", Type: "Transaction" },
      { StatementDate: "2026-11-23 13:22", Reference: "27321561", StatementAmount: "- R 1,280.00", Balance: "- R 1,285.00", TXRate: "2.95%", Type: "Transaction" },
      { StatementDate: "2026-11-23 13:22", Reference: "27321566", Description: "Cycle:Transaction Fee AB", StatementAmount: "R 43.59", TXRate: "0.00%", Type: "TX Fee" },
      { StatementDate: "2026-11-23 13:22", Reference: "27321567", Description: "Cycle:WAPPoint-MobileCash Payment", StatementAmount: "R 1,241.41", TXRate: "0.00%", Type: "Payment" },
    ],
  };
  const b = readPaidBatch(body);
  assert.equal(b.reference, "20261123 WH2654");
  assert.deepEqual([b.gross, b.fee, b.net, b.rate, b.settled], [1285, 43.59, 1241.41, 2.95, true]);
  assert.deepEqual(b.sales.map((x) => [x.wappointId, x.uniqueId, x.bankReference, x.amount]), [[null, "098836", "SjV9DH009183", 5], [null, "010627", "SjV9Wg009187", 1280]]);
  // a day with no payout
  assert.deepEqual([readPaidBatch({ success: true, transactions: [], statements: [] }).settled, readPaidBatch(null).sales.length], [false, 0]);

  // the sale's own row once paid: the day, the rate and what reached the church; nothing before the payout
  const paid = readWappointRow({ Transaction_ID: "23604835", Amount: 1280, BankResponse: "Approved", Paid: "2026-11-23", TXRate: 2.95, PaidAmount: 1236.576, Transaction_Date: "2026-11-20 11:42:56." });
  assert.deepEqual([paid.paidOn, paid.txRate, paid.netAmount], ["2026-11-23", 2.95, 1236.58]);
  const open = readWappointRow({ Transaction_ID: "23615296", Amount: 10, BankResponse: "Approved", Paid: "", TXRate: 0, PaidAmount: 10, Transaction_Date: "2026-11-21 19:06:12." });
  assert.deepEqual([open.paidOn, open.txRate, open.netAmount], [null, null, null]);

  // each run reads two weeks back, so a row changed by a payout is read again
  assert.equal(rereadFrom("2026-11-21 19:06:12.000"), "2026-11-07T19:06:12.000Z");
  assert.equal(rereadFrom("cursor-abc"), "cursor-abc");

  const source = await src("src/wappoint-check.js");
  assert.match(source, /p\.unique_id = w\.raw->>'Unique_ID' and p\.bank_ref = w\.raw->>'BankReference'/);
  assert.match(source, /insert into wappoint_payouts \(ckey, church_id, paid_on, reference, gross, fee, net, rate, sales, lines\)/);
  assert.match(source, /state\.watermark \? rereadFrom\(state\.watermark\)/);
});

test("both portals show a WAPPoint payout with its fee", async () => {
  assert.match(await src("src/routes.super-card-giving.js"), /payouts: await listCardPayouts\(db, \{ limit: 30 \}\)/);
  assert.match(await src("migrations/20261123_1500__wappoint_payouts.sql"), /create table if not exists wappoint_payouts/);
});

// Live, 2026-11-23: WAPPoint's statement for 17 November held one R287.50 line and no sales; it showed as a payout.
test("a statement day with no card gifts in it is not listed as a payout", async () => {
  assert.match(await src("src/card-giving-payments.js"), /and p\.gross > 0/);
});

// Founder 2026-11-23, on the owner's Payouts page (Paystack rows only): "why and churches should see the also".
test("a WAPPoint payout sits in the Payouts lists of both portals, and its Details open", async () => {
  const { cardPayoutRow, mergePayoutRows, CARD_PAYOUT_ID } = await import("../src/card-giving-payments.js");
  const row = cardPayoutRow({ id: "7", churchId: "c1", churchName: "Church", paidOn: "2026-11-23", reference: "20261123 WH2654", gross: 5130, fee: 174.04, net: 4955.96, rate: 2.95, sales: 6 }, new Date("2026-11-30T10:00:00Z"));
  assert.deepEqual([row.id, row.provider, row.status, row.grossProcessedAmount, row.providerFeeAmount, row.netToChurchAmount, row.settlementDate, row.paystackTransferCode, row.transactionCount, row.feeBreakdownPending],
    ["wp-7", "WAPPoint", "SUCCESS", 5130, 174.04, 4955.96, "2026-11-23", "20261123 WH2654", 6, false]);
  assert.equal(CARD_PAYOUT_ID.exec("wp-7")[1], "7");
  assert.equal(CARD_PAYOUT_ID.test("3f2c9a1e-0000-4000-8000-000000000000"), false);
  // newest first across both kinds; nothing changes for a church with no card payouts
  const paystack = [{ id: "a", settlementDate: "2026-11-24" }, { id: "b", settlementDate: new Date("2026-11-10T00:00:00Z") }];
  assert.deepEqual(mergePayoutRows(paystack, [row]).map((r) => r.id), ["a", "wp-7", "b"]);
  assert.equal(mergePayoutRows(paystack, []), paystack);

  const church = await src("src/routes.payments.js");
  assert.match(church, /payouts: mergePayoutRows\(rows\.map\(serializePayoutRow\), cardRows\.map\(cardPayoutRow\)\)/);
  assert.match(church, /const cardId = CARD_PAYOUT_ID\.exec\(payoutId\);/);
  assert.match(await src("src/routes.super.js"), /payouts: mergePayoutRows\(rows\.map\(serializeSuperPayout\), cardRows\.map\(cardPayoutRow\)\)/);
  assert.match(await src("public/super/beta.html"), /\/\^wappoint\$\/i\.test\(String\(pick\(p,'provider','channel'\)\|\|''\)\)\?'WAPPoint'/);
  const app = await src("public/admin/beta-app.js");
  assert.match(app, /var feeName = viaWappoint \? 'WAPPoint fees' : 'Paystack fees';/);
});

// Founder 2026-12-09: "WAPPoint payment says on its way even paid" -> received on the day WAPPoint pays it.
test("a WAPPoint payout is received on the day it is paid", async () => {
  const { cardPayoutRow, cardPayoutStatus } = await import("../src/card-giving-payments.js");
  assert.equal(cardPayoutStatus("2026-11-23", new Date("2026-11-22T21:59:00Z")), "PENDING"); // 23:59 the day before, in South Africa
  assert.equal(cardPayoutStatus("2026-11-23", new Date("2026-11-22T22:01:00Z")), "SUCCESS"); // 00:01 on the 23rd
  assert.equal(cardPayoutStatus("2026-11-23", new Date("2026-11-23T11:22:00Z")), "SUCCESS");
  const p = { id: "7", paidOn: "2026-11-23", gross: 5130, fee: 174.04, net: 4955.96, sales: 6 };
  const row = cardPayoutRow(p, new Date("2026-11-23T14:00:00Z"));
  assert.deepEqual([row.status, row.settlementDate, row.settledAt], ["SUCCESS", "2026-11-23", "2026-11-23"]);
});

// Founder 2026-11-23: the three figures over the owner's Payouts list still counted Paystack only.
test("the owner's Payouts figures count WAPPoint: payouts on their way and card gifts not paid out yet", async () => {
  const api = await src("src/routes.super.js");
  assert.match(api, /const cardOnWay = cardEvery\.filter\(\(p\) => cardPayoutStatus\(p\.paidOn\) === "PENDING"\);/);
  assert.match(api, /count: summary\.pending\.count \+ cardOnWay\.length,/);
  assert.match(api, /cardWaiting,/);
  assert.match(await src("public/super/super-sunset.js"), /money\(num\(s\.providerPayoutNetPayable\) \+ num\(cw\.total\)\)/);
  assert.match(await src("src/card-giving-payments.js"), /w\.payment_intent_id = p\.id and w\.paid_out_on is not null/);
});

// Founder 2026-11-23: "card giving cant we incoroperate if with money?", then "why card payment is hidden".
test("Card giving shows its payments on the page, not behind a button; card gifts read Card machine in Transactions", async () => {
  const js = await src("public/super/card-giving.js");
  assert.doesNotMatch(js, /Show card payments|data-cg-more|moreOpen/);
  assert.match(js, /U\.card\('Every card payment',''\)/);
  assert.doesNotMatch(js, /Paid out by WAPPoint/, "payouts live in Money, Payouts now");
  assert.match(await src("public/super/beta.html"), /String\(pick\(t,'channel'\)\|\|''\)==='card_machine'\?'Card machine'/);
});

// Founder 2026-12-09: "WAPPoint payment says on its way even paid" (all of them: payouts and card gifts).
test("a card gift WAPPoint approved and paid out is recorded as given, only for its exact amount", async () => {
  const { paidOutGiftConfirms } = await import("../src/wappoint-check.js");
  assert.equal(paidOutGiftConfirms({ amount: 150, expected: 150 }), true);
  assert.equal(paidOutGiftConfirms({ amount: 150.004, expected: 150 }), true);
  assert.equal(paidOutGiftConfirms({ amount: 150, expected: 200 }), false);
  assert.equal(paidOutGiftConfirms({ amount: null, expected: 150 }), false);
  assert.equal(paidOutGiftConfirms({ amount: 0, expected: 0 }), false);
  const check = await src("src/wappoint-check.js");
  assert.match(check, /where w\.ckey = \$1 and w\.approved and w\.paid_out_on is not null and pi\.status = 'PENDING' and pi\.channel = 'card_machine'/);
  assert.match(check, /if \(paidOutGiftConfirms\(g\)\) \{ await confirmGift\(g\);/);
});

test("a WAPPoint payout in a list is Received, not On its way: rows.map(cardPayoutRow) passes the row's place, not a date", async () => {
  const { cardPayoutRow } = await import("../src/card-giving-payments.js");
  const rows = [{ id: "1", paidOn: "2026-11-23", gross: 10, fee: 1, net: 9 }, { id: "2", paidOn: "2026-12-01", gross: 10, fee: 1, net: 9 }].map(cardPayoutRow);
  assert.deepEqual(rows.map((r) => r.status), ["SUCCESS", "SUCCESS"]);
});
