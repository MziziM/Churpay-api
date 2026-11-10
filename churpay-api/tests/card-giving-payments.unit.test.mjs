// Owner › Growth › Card giving › Every card payment (2026-11-10): days, what each status means, WAPPoint-only sales,
// and the wiring (owner-only route, live trigger only for card-machine rows, the page's filters and CSV).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { giftPaymentRow, paymentState, paymentsCsv, rangeDays, salePaymentRow, searchWords } from "../src/card-giving-payments.js";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("ranges are South African days", () => {
  const now = new Date("2026-11-10T23:30:00Z"); // already 11 Nov in South Africa
  assert.deepEqual(rangeDays("today", now), { from: "2026-11-11", to: "2026-11-11" });
  assert.deepEqual(rangeDays("yesterday", now), { from: "2026-11-10", to: "2026-11-10" });
  assert.deepEqual(rangeDays("7days", now), { from: "2026-11-05", to: "2026-11-11" });
  assert.deepEqual(rangeDays("month", now), { from: "2026-11-01", to: "2026-11-11" });
  assert.deepEqual(rangeDays("lastmonth", now), { from: "2026-10-01", to: "2026-10-31" });
  assert.deepEqual(rangeDays("nonsense", now), rangeDays("today", now));
});

test("a waiting gift is never shown as declined, and an unclear one says don't take the card again", () => {
  const now = new Date("2026-11-10T10:00:00Z");
  const at = (mins) => new Date(now.getTime() - mins * 60000).toISOString();
  assert.equal(paymentState({ status: "PAID" }, now).state, "approved");
  assert.equal(paymentState({ status: "FAILED" }, now).state, "declined");
  assert.equal(paymentState({ status: "CANCELLED" }, now).state, "cancelled");
  assert.equal(paymentState({ status: "PENDING", created_at: at(2), metadata: { terminal: { approved: true } } }, now).word, "Approved, waiting for WAPPoint");
  assert.match(paymentState({ status: "PENDING", created_at: at(2), metadata: { terminal: { unclear: true, result: "J001" } } }, now).word, /don't take the card again/);
  assert.equal(paymentState({ status: "PENDING", created_at: at(5), metadata: {} }, now).word, "On the machine");
  assert.equal(paymentState({ status: "PENDING", created_at: at(45), metadata: {} }, now).state, "noanswer");
});

test("rows: a gift keeps only the card's last four, a nameless gift says so, Tap on Phone is named", () => {
  const g = giftPaymentRow({
    id: "g1", church_id: "c1", church_name: "Hope", is_demo: false, status: "PAID", amount: "150.00", created_at: new Date("2026-11-10T08:00:00Z"),
    payer_name: "Card machine gift", payer_type: "visitor", fund_name: "Tithe", m_payment_id: "CP1", device_name: null, paid_out_on: "2026-11-12",
    metadata: { withoutName: true, usherName: "Lerato", route: "halo", terminal: { approved: true, cardLast4: "7014" } },
  });
  assert.equal(g.giver, "Without a name");
  assert.equal(g.route, "phone");
  assert.equal(g.cardLast4, "7014");
  assert.equal(g.amount, 150);
  assert.equal(g.paidOutOn, "2026-11-12");
  const s = salePaymentRow({ id: 9, ckey: "WH1", church_id: null, amount: "5.00", occurred_at: "2026-11-10T08:51:00Z", approved: true, reviewed_at: null, wappoint_id: "W9" });
  assert.equal(s.state, "notin");
  assert.equal(s.word, "Not in Churpay");
  assert.equal(salePaymentRow({ id: 10, approved: true, reviewed_at: new Date() }).state, "setaside");
  assert.equal(salePaymentRow({ id: 11, approved: false }).state, "declined");
});

test("wiring: owner-only route, live trigger only on card-machine gifts, the page's list, filters and CSV", async () => {
  const routes = await src("src/routes.super-card-giving.js");
  assert.match(routes, /r\.get\("\/card-giving\/payments", requireOwner/);
  const mig = await src("migrations/20261110_1200__card_giving_live.sql");
  assert.match(mig, /on payment_intents for each row when \(NEW\.channel = ''card_machine''\)/);
  assert.match(mig, /on wappoint_transactions for each row execute function churpay_live_notify\(\)/);
  const page = await src("public/super/card-giving.js");
  assert.match(page, /'\/card-giving\/payments'\+\(csv\?'\.csv':''\)\+'\?range='/);
  assert.match(page, /btn\('Show more'/);
  assert.match(routes, /r\.get\("\/card-giving\/payments\.csv", requireOwner/);
  assert.match(page, /ev\.t==='payment_intents'\|\|ev\.t==='wappoint_transactions'/);
  assert.match(page, /Download CSV/);
  assert.match(page, /'Every card payment'/);
});

test("search words are cleaned and capped; the CSV keeps only the card's last four and quotes commas", () => {
  assert.deepEqual(searchWords("  Sipho  100%  tithe_ "), ["sipho", "100", "tithe"]);
  assert.equal(searchWords("a b c d e f g").length, 5);
  const csv = paymentsCsv([{ at: "2026-11-10T08:15:00Z", churchName: "Hope, Tembisa", isDemo: false, giver: "Sipho", visitor: false, fund: "Tithe",
    amount: 500, cardLast4: "7014", word: "Approved", usher: "Lerato", route: "machine", device: null, reference: "CP1", paidOutOn: null }]);
  const lines = csv.replace(/^\ufeff/, "").trim().split("\r\n");
  assert.equal(lines[0], "Date,Time,Church,Giver,Fund,Amount,Card,Status,Usher,Taken on,Reference,Paid out on");
  assert.equal(lines[1], '2026-11-10,10:15,"Hope, Tembisa",Sipho,Tithe,500.00,**7014,Approved,Lerato,Card machine,CP1,');
});
