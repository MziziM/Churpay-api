import assert from "node:assert/strict";
import test from "node:test";
process.env.DATABASE_URL ||= "postgres://test:test@127.0.0.1:5432/test";
process.env.JWT_SECRET ||= "subscription-recovery-test-secret";
const { db } = await import("../src/db.js");
const { PaymentGatewayFactory, PaystackGateway } = await import("../src/payments/index.js");
const { runGrowthSubscriptionRetryJobs } = await import("../src/growth-subscription-retry-jobs.js");
const { applySubscriptionPaymentEvent } = await import("../src/church-subscriptions.js");

test("another failure webhook keeps the original failure date used to deduplicate notices", async (t) => {
  const originalFailure = "2026-09-14T12:31:00.000Z";
  const current = { id: "sub", churchId: "church", status: "GRACE", planCode: "GROWTH_MONTHLY", pastDueAt: originalFailure, graceEndsAt: "2026-10-14T12:31:00.000Z", provider: "paystack", renewalRetryCount: 1 };
  let update;
  t.mock.method(db, "tx", async (fn) => fn({
    none: async () => {},
    oneOrNone: async () => current,
    one: async (_sql, params) => { update = params; return { ...current, pastDueAt: params[8], graceEndsAt: params[9] }; },
  }));
  const result = await applySubscriptionPaymentEvent({ churchId: "church", eventType: "PAYMENT_FAILED", provider: "paystack" });
  assert.equal(result.subscription.pastDueAt, originalFailure);
  assert.equal(update[9], current.graceEndsAt);
});

test("automatic collection does not charge alongside an unresolved admin checkout", async (t) => {
  let charges = 0;
  const writes = [];
  t.mock.method(db, "manyOrNone", async () => [{ id: "sub", churchId: "church", pastDueAt: "2026-09-14T12:31:00Z", retryCount: 0 }]);
  t.mock.method(db, "tx", async (fn) => fn({ one: async () => ({ locked: true }) }));
  t.mock.method(db, "oneOrNone", async (sql) => sql.includes("update church_subscriptions") ? { id: "sub" } : { id: "intent", m_payment_id: "recovery-reference" });
  t.mock.method(db, "none", async (_sql, params) => writes.push(params));
  const gateway = { verifyIntent: async () => ({ status: "pending" }), chargeAuthorization: async () => { charges++; } };
  t.mock.method(PaymentGatewayFactory, "getByProvider", () => gateway);
  assert.equal((await runGrowthSubscriptionRetryJobs()).deferred, 1);
  assert.equal(charges, 0);
  assert.match(writes[0][1], /checkout already opened/);
  gateway.verifyIntent = async () => { throw new Error("provider timeout"); };
  assert.equal((await runGrowthSubscriptionRetryJobs()).deferred, 1);
  assert.equal(charges, 0);
});

test("another collection holding the church lock prevents an overlapping retry", async (t) => {
  t.mock.method(db, "manyOrNone", async () => [{ id: "sub", churchId: "church" }]);
  t.mock.method(db, "tx", async (fn) => fn({ one: async () => ({ locked: false }) }));
  t.mock.method(db, "oneOrNone", async () => assert.fail("must not claim"));
  t.mock.method(PaymentGatewayFactory, "getByProvider", () => ({}));
  assert.deepEqual(await runGrowthSubscriptionRetryJobs(), { processed: 0, charged: 0, failed: 0, deferred: 0 });
});

test("one-time recovery checkout keeps recovery metadata and does not create a new provider plan", async (t) => {
  const previous = process.env.PAYSTACK_SECRET_KEY;
  process.env.PAYSTACK_SECRET_KEY = "sk_test_subscription_recovery";
  t.after(() => { if (previous === undefined) delete process.env.PAYSTACK_SECRET_KEY; else process.env.PAYSTACK_SECRET_KEY = previous; });
  let requestBody;
  t.mock.method(globalThis, "fetch", async (_url, options) => {
    requestBody = JSON.parse(options.body);
    return new Response(JSON.stringify({ status: true, data: { authorization_url: "https://checkout.paystack.com/test", access_code: "test", reference: "recovery-reference" } }), { status: 200 });
  });
  await new PaystackGateway().createIntent({ churchId: "church", amount: 499, currency: "ZAR", payerEmail: "admin@example.com", providerIntentRef: "recovery-reference", useMainAccount: true, allowMainAccountSettlement: true, paystackPlanCode: null, metadata: { subscriptionRecovery: true, providerSubscriptionId: "SUB_existing", planCode: "GROWTH_MONTHLY" } });
  assert.equal(requestBody.amount, 49900);
  assert.equal(requestBody.plan, undefined);
  assert.equal(requestBody.metadata.providerSubscriptionId, "SUB_existing");
  assert.equal(requestBody.metadata.subscriptionRecovery, true);
});
