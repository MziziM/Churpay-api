import assert from "node:assert/strict";
import test from "node:test";
import { buildSubscriptionFailureEmail, subscriptionFailureEmailKey } from "../src/subscription-failure-email.js";
import { sendSubscriptionFailureEmails } from "../src/subscription-failure-jobs.js";
import { isSubscriptionRecovery, subscriptionRecoveryMetadata } from "../src/subscription-recovery.js";

const fixture = { id: "sub1", church_id: "church1", church_name: "Great Commission", email: "admin@example.com", audience: "church", past_due_at: "2026-09-14T12:31:00Z", current_period_end: "2026-09-14T12:26:00Z", renewal_retry_count: 0, renewal_next_retry_at: "2026-09-17T12:31:00Z", grace_ends_at: "2026-10-14T12:31:00Z", renewal_last_retry_error: "Insufficient funds", amount_cents: 49900, currency: "ZAR" };

function fakeDatabase(rows, { active = false, locked = true } = {}) {
  const receipts = new Map();
  const db = {
    manyOrNone: async () => rows,
    one: async () => ({ locked }),
    oneOrNone: async (sql, params) => sql.includes("church_subscriptions") ? active ? null : { id: "sub1" } : receipts.get(params[0]) || null,
    none: async (_sql, params) => receipts.set(params[1], { id: "receipt", payload: JSON.parse(params[2]) }),
    tx: async (fn) => fn(db),
  };
  return { db, receipts };
}

test("church failure notice includes amount, reason, retry and authenticated payment link", () => {
  const email = buildSubscriptionFailureEmail(fixture);
  assert.match(email.text, /499/);
  assert.match(email.text, /Insufficient funds/);
  assert.match(email.text, /17 Sept 2026/);
  assert.match(email.text, /Pay subscription/);
  // the portal's Plan page (founder 2026-12-02): the old /admin/setup address opened the portal's Admin › Church page
  assert.match(email.text, /https:\/\/api.churpay.com\/admin\/portal#admin\/subscription/);
  assert.doesNotMatch(email.text, /authorization_code|token=/);
});

test("super admin notice links to the affected church", () => {
  const email = buildSubscriptionFailureEmail({ ...fixture, audience: "super" });
  // the owner portal opens the church from #church-<id> (2026-12-02); /super/churches/<id> opened Pulse
  assert.match(email.text, /\/super\/portal#church-church1/);
  assert.match(email.text, /Review failed subscription/);
});

test("one receipt per recipient and attempt prevents duplicate sends", async () => {
  const { db, receipts } = fakeDatabase([fixture, { ...fixture, email: "super@example.com", audience: "super" }]);
  let sends = 0;
  const deliver = async () => { sends++; return { ok: true, provider: "resend" }; };
  assert.equal((await sendSubscriptionFailureEmails({ database: db, deliver })).sent, 2);
  assert.equal((await sendSubscriptionFailureEmails({ database: db, deliver })).sent, 0);
  assert.equal(sends, 2);
  assert.equal(receipts.size, 2);
  assert.notEqual(subscriptionFailureEmailKey(fixture), subscriptionFailureEmailKey({ ...fixture, renewal_retry_count: 1 }));
});

test("a delivery failure or log fallback stays eligible for retry", async () => {
  for (const deliver of [async () => { throw new Error("mail unavailable"); }, async () => ({ ok: true, provider: "log" })]) {
    const { db, receipts } = fakeDatabase([fixture]);
    assert.equal((await sendSubscriptionFailureEmails({ database: db, deliver })).failed, 1);
    assert.equal(receipts.size, 0);
    assert.equal((await sendSubscriptionFailureEmails({ database: db, deliver: async () => ({ ok: true, provider: "resend" }) })).sent, 1);
  }
});

test("recovered subscriptions and concurrently claimed notices do not send", async () => {
  for (const options of [{ active: true }, { locked: false }]) {
    const { db } = fakeDatabase([fixture], options);
    const result = await sendSubscriptionFailureEmails({ database: db, deliver: async () => { assert.fail("must not send"); } });
    assert.equal(result.skipped, 1);
  }
});

test("recovery preserves the existing subscription and provider billing period", () => {
  const subscription = { status: "GRACE", provider: "paystack", providerSubscriptionId: "SUB_existing", pastDueAt: fixture.past_due_at, currentPeriodEnd: fixture.current_period_end };
  const nextPaymentDate = "2099-10-14T12:26:00Z";
  const metadata = subscriptionRecoveryMetadata(subscription, { nextPaymentDate });
  assert.equal(metadata.providerSubscriptionId, "SUB_existing");
  assert.equal(metadata.providerNextPaymentDate, nextPaymentDate);
  assert.equal(metadata.retryCycleAt, "2026-09-14T12:26:00.000Z");
  assert.equal(isSubscriptionRecovery({ ...subscription, status: "ACTIVE" }), false);
  assert.equal(isSubscriptionRecovery({ ...subscription, providerSubscriptionId: null }), false);
  assert.throws(() => subscriptionRecoveryMetadata(subscription, { nextPaymentDate: "2020-01-01" }), /needs review/);
});
