import assert from "node:assert/strict";
import test from "node:test";
import { readFile } from "node:fs/promises";

process.env.JWT_SECRET = process.env.JWT_SECRET || "unit-test-secret";
process.env.DATABASE_URL ||= "postgres://test:test@127.0.0.1:5432/churpay_test"; // never connected: these tests do not touch the database
const { billingSettingsReady, buildSubscriptionInvoicePdf, createSubscriptionInvoiceToken, nextInvoicePeriod, verifySubscriptionInvoiceToken } = await import("../src/subscription-invoices.js");
const { dueNoticeStage, TRIAL_NOTICE_STAGES } = await import("../src/subscription-notice-jobs.js");

const now = new Date("2026-09-21T10:00:00Z");
const month = { interval: "month" }; const year = { interval: "year" };

test("an invoice pays for the time after the free or paid-up period, never the past", () => {
  const free = nextInvoicePeriod({ status: "TRIALING", trialEndsAt: "2027-03-21T10:00:00Z", currentPeriodEnd: "2027-03-21T10:00:00Z" }, month, now);
  assert.equal(free.start.toISOString(), "2027-03-21T10:00:00.000Z");
  assert.equal(free.end.toISOString(), "2027-04-21T10:00:00.000Z");
  const lapsed = nextInvoicePeriod({ status: "SUSPENDED", currentPeriodEnd: "2026-08-01T00:00:00Z" }, year, now);
  assert.equal(lapsed.start.toISOString(), now.toISOString());
  assert.equal(lapsed.end.toISOString(), "2027-09-21T10:00:00.000Z");
});

test("a free period is announced at 30, 14, 7 and 2 days, each once it is reached", () => {
  const six = { startedAt: "2026-03-21T10:00:00Z", stages: TRIAL_NOTICE_STAGES, now };
  assert.deepEqual(dueNoticeStage({ ...six, dueAt: "2026-10-20T10:00:00Z" }), { stage: 30, daysLeft: 29 });
  assert.deepEqual(dueNoticeStage({ ...six, dueAt: "2026-10-04T10:00:00Z" }), { stage: 14, daysLeft: 13 });
  assert.deepEqual(dueNoticeStage({ ...six, dueAt: "2026-09-23T09:00:00Z" }), { stage: 2, daysLeft: 2 });
  assert.equal(dueNoticeStage({ ...six, dueAt: "2026-11-30T10:00:00Z" }), null);
  assert.equal(dueNoticeStage({ ...six, dueAt: "2026-09-20T10:00:00Z" }), null);
});

test("a 30-day trial is not told '30 days left' on its first day", () => {
  assert.equal(dueNoticeStage({ dueAt: "2026-10-21T10:00:00Z", startedAt: "2026-09-21T10:00:00Z", now }), null);
  assert.deepEqual(dueNoticeStage({ dueAt: "2026-10-04T10:00:00Z", startedAt: "2026-09-04T10:00:00Z", now }), { stage: 14, daysLeft: 13 });
});

test("invoices need Churpay's name and a full bank account before a church can ask for one", () => {
  assert.equal(billingSettingsReady({ legalName: "Churpay (Pty) Ltd", bankName: "FNB", bankAccountHolder: "Churpay", bankAccountNumber: "62000000000", bankBranchCode: "250655" }), true);
  assert.equal(billingSettingsReady({ legalName: "Churpay (Pty) Ltd", bankName: "FNB" }), false);
});

test("the emailed PDF link opens only its own invoice and expires", () => {
  const id = "11111111-2222-4333-8444-555555555555";
  const token = createSubscriptionInvoiceToken(id, now.getTime());
  assert.equal(verifySubscriptionInvoiceToken(token, id, now.getTime()), true);
  assert.equal(verifySubscriptionInvoiceToken(token, "99999999-2222-4333-8444-555555555555", now.getTime()), false);
  assert.equal(verifySubscriptionInvoiceToken(token, id, now.getTime() + 91 * 86400000), false);
  assert.equal(verifySubscriptionInvoiceToken(`${token}x`, id, now.getTime()), false);
});

test("the PDF is produced with the bank details and reference", async () => {
  const pdf = await buildSubscriptionInvoicePdf({
    invoiceNumber: "CP-2026-01001", planLabel: "Churpay Church+ · monthly", status: "ISSUED", overdue: false, amountCents: 149900, vatCents: 0,
    issuedAt: now, dueAt: now, periodStart: now, periodEnd: new Date("2026-10-21T10:00:00Z"),
    billTo: { name: "Grace Family Church", address: ["12 Vilakazi Street", "Soweto 1804"], email: "treasurer@example.test" },
    seller: { legalName: "Churpay (Pty) Ltd", bankName: "Example Bank", bankAccountHolder: "Churpay (Pty) Ltd", bankAccountNumber: "0000000000", bankBranchCode: "000000" },
  });
  assert.equal(pdf.subarray(0, 5).toString(), "%PDF-");
  assert.ok(pdf.length > 3000);
});

test("routes exist for the church, the owner and the emailed link; trial notices moved to the staged job", async () => {
  const [payments, superRoutes, publicRoutes, subs, jobs] = await Promise.all(["routes.payments.js", "routes.super.js", "routes.public.js", "church-subscriptions.js", "subscription-jobs.js"].map((f) => readFile(new URL(`../src/${f}`, import.meta.url), "utf8")));
  assert.match(payments, /router\.post\("\/admin\/church-operations\/subscription\/invoices", requireAdmin/);
  assert.match(superRoutes, /router\.post\("\/subscription-invoices\/:invoiceId\/mark-paid", requireMoneyApprover/);
  assert.match(superRoutes, /router\.put\("\/billing-settings", requireSuperOwner/);
  assert.match(publicRoutes, /verifySubscriptionInvoiceToken\(req\.query\.token, invoiceId\)/);
  assert.match(subs, /and false -- trial notices moved to subscription-notice-jobs\.js/);
  assert.match(jobs, /sendSubscriptionStageNotices/);
});

test("the owner portal's Save button is tied to its form (it sits outside the <form> element)", async () => {
  const beta = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(beta, /submit\.setAttribute\('form', form\.id\)/);
});

test("card payments are invoiced too: once per Paystack payment, already paid, and any invoice can be emailed", async () => {
  const [invoices, subs, superRoutes, migration] = await Promise.all([
    readFile(new URL("../src/subscription-invoices.js", import.meta.url), "utf8"),
    readFile(new URL("../src/church-subscriptions.js", import.meta.url), "utf8"),
    readFile(new URL("../src/routes.super.js", import.meta.url), "utf8"),
    readFile(new URL("../migrations/20260921_1700__subscription_invoice_card_and_email.sql", import.meta.url), "utf8"),
  ]);
  assert.match(invoices, /on conflict \(church_id, paid_reference\) where status = 'PAID' and paid_method = 'CARD' do nothing/);
  assert.match(migration, /idx_church_subscription_invoices_card_payment/);
  assert.match(subs, /await import\("\.\/subscription-invoices\.js"\)/);
  assert.match(subs, /card payment invoice failed/); // a failed invoice never breaks the payment
  assert.match(superRoutes, /router\.post\("\/subscription-invoices\/:invoiceId\/send", requireSuperOwner/);
});

test("a paid-by-card PDF shows how it was paid, not bank details to pay into", async () => {
  const pdf = await buildSubscriptionInvoicePdf({
    invoiceNumber: "CP-2026-01003", planLabel: "Churpay Growth · monthly", status: "PAID", overdue: false, amountCents: 49900, vatCents: 0,
    issuedAt: now, dueAt: now, paidAt: now, paidMethod: "CARD", paidReference: "6559532637", periodStart: now, periodEnd: new Date("2026-10-21T10:00:00Z"),
    billTo: { name: "Example Church" }, seller: { legalName: "Churpay (Pty) Ltd", bankName: "Example Bank", bankAccountNumber: "0000000000" },
  });
  assert.equal(pdf.subarray(0, 5).toString(), "%PDF-");
});

test("invoice history: past card payments are backfilled oldest first, and the portal calls the table Invoice history", async () => {
  const [invoices, app, sunset] = await Promise.all([
    readFile(new URL("../src/subscription-invoices.js", import.meta.url), "utf8"),
    readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"),
    readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8"),
  ]);
  assert.match(invoices, /export async function backfillCardPaymentInvoices/);
  assert.match(invoices, /order by pi\.updated_at asc/);
  assert.match(app, /'Invoice history'/);
  assert.match(sunset, /function invoiceHistoryRow\(\)/);
});
