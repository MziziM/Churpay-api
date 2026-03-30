import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";

const SUBSCRIPTION_DB_TESTS_ENABLED =
  String(process.env.TEST_SUBSCRIPTION_INTEGRATION_ENABLED || "0") === "1" && !!process.env.DATABASE_URL;

let db = null;
let ensureChurchTrialSubscription = null;
let applySubscriptionPaymentEvent = null;
let loadChurchSubscription = null;
let reconcileSubscriptions = null;

if (SUBSCRIPTION_DB_TESTS_ENABLED) {
  ({ db } = await import("../src/db.js"));
  ({
    ensureChurchTrialSubscription,
    applySubscriptionPaymentEvent,
    loadChurchSubscription,
    reconcileSubscriptions,
  } = await import("../src/church-subscriptions.js"));
  test.after(async () => {
    await db.close();
  });
}

async function createChurchFixture(prefix) {
  const joinCode = `TS${crypto.randomBytes(4).toString("hex").toUpperCase()}`;
  const name = `${prefix}-${Date.now()}`;
  try {
    return await db.one(
      `
      insert into churches (name, join_code, active, created_at)
      values ($1,$2,true,now())
      returning id
      `,
      [name, joinCode]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    return db.one(
      `
      insert into churches (name, join_code, created_at)
      values ($1,$2,now())
      returning id
      `,
      [name, joinCode]
    );
  }
}

async function cleanupChurchFixture(churchId) {
  const id = String(churchId || "").trim();
  if (!id) return;
  await db.none("delete from church_subscription_webhook_events where church_id=$1", [id]);
  await db.none("delete from church_subscription_audit_logs where church_id=$1", [id]);
  await db.none("delete from church_subscriptions where church_id=$1", [id]);
  await db.none("delete from churches where id=$1", [id]);
}

if (!SUBSCRIPTION_DB_TESTS_ENABLED) {
  test("subscription hardening DB integration skipped (set TEST_SUBSCRIPTION_INTEGRATION_ENABLED=1 and DATABASE_URL)", { skip: true }, () => {});
} else {
  test("trial starts with access and suspends after trial expires", async () => {
    const church = await createChurchFixture("subscription-trial");
    const churchId = church.id;

    try {
      const started = await ensureChurchTrialSubscription({
        churchId,
        planCode: "GROWTH_MONTHLY",
        actorType: "SYSTEM",
        source: "test",
      });
      assert.equal(started.status, "TRIALING");
      assert.equal(started.hasAccess, true);
      assert.ok(started.trialEndsAt);

      await db.none(
        `
        update church_subscriptions
        set
          status='TRIALING',
          has_access=true,
          trial_ends_at=now() - interval '1 day',
          updated_at=now()
        where church_id=$1
        `,
        [churchId]
      );

      await reconcileSubscriptions({ limit: 5000 });
      const after = await loadChurchSubscription(churchId);
      assert.equal(after.status, "SUSPENDED");
      assert.equal(after.hasAccess, false);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("active payment failure flows to past_due -> grace -> suspended", async () => {
    const church = await createChurchFixture("subscription-grace");
    const churchId = church.id;

    try {
      await db.none(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          current_period_start, current_period_end,
          provider, created_at, updated_at
        )
        values (
          $1,'GROWTH_MONTHLY','ACTIVE',true,
          now() - interval '30 day',
          now() + interval '2 day',
          'payfast',now(),now()
        )
        `,
        [churchId]
      );

      const eventKey = `PAYMENT_FAILED:${churchId}:A`;
      const failed = await applySubscriptionPaymentEvent({
        churchId,
        eventType: "PAYMENT_FAILED",
        eventKey,
        provider: "payfast",
        providerPaymentId: `pf-${crypto.randomBytes(4).toString("hex")}`,
      });
      assert.equal(failed.ok, true);
      const afterFailed = await loadChurchSubscription(churchId);
      assert.equal(afterFailed.status, "PAST_DUE");
      assert.equal(afterFailed.hasAccess, true);
      assert.ok(afterFailed.graceEndsAt);

      await reconcileSubscriptions({ limit: 5000 });
      const afterGrace = await loadChurchSubscription(churchId);
      assert.equal(afterGrace.status, "GRACE");
      assert.equal(afterGrace.hasAccess, true);

      await db.none(
        `
        update church_subscriptions
        set grace_ends_at = now() - interval '1 day', updated_at=now()
        where church_id=$1
        `,
        [churchId]
      );

      await reconcileSubscriptions({ limit: 5000 });
      const afterSuspend = await loadChurchSubscription(churchId);
      assert.equal(afterSuspend.status, "SUSPENDED");
      assert.equal(afterSuspend.hasAccess, false);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("past_due payment success reactivates and clears delinquency flags", async () => {
    const church = await createChurchFixture("subscription-reactivate");
    const churchId = church.id;

    try {
      await db.none(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          past_due_at, grace_ends_at,
          provider, created_at, updated_at
        )
        values (
          $1,'GROWTH_MONTHLY','PAST_DUE',true,
          now() - interval '1 day',
          now() + interval '6 day',
          'payfast',now(),now()
        )
        `,
        [churchId]
      );

      const ok = await applySubscriptionPaymentEvent({
        churchId,
        eventType: "PAYMENT_OK",
        planCode: "GROWTH_ANNUAL",
        eventKey: `PAYMENT_OK:${churchId}:A`,
        provider: "payfast",
        providerPaymentId: `pf-${crypto.randomBytes(4).toString("hex")}`,
      });
      assert.equal(ok.ok, true);

      const active = await loadChurchSubscription(churchId);
      assert.equal(active.status, "ACTIVE");
      assert.equal(active.hasAccess, true);
      assert.equal(active.planCode, "GROWTH_ANNUAL");
      assert.equal(active.pastDueAt, null);
      assert.equal(active.graceEndsAt, null);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("idempotent webhook event does not duplicate state transitions/audit", async () => {
    const church = await createChurchFixture("subscription-idempotent");
    const churchId = church.id;

    try {
      await db.none(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          current_period_start, current_period_end,
          provider, created_at, updated_at
        )
        values (
          $1,'GROWTH_MONTHLY','ACTIVE',true,
          now() - interval '15 day',
          now() + interval '15 day',
          'payfast',now(),now()
        )
        `,
        [churchId]
      );

      const eventKey = `PAYMENT_FAILED:${churchId}:DUP`;
      const first = await applySubscriptionPaymentEvent({
        churchId,
        eventType: "PAYMENT_FAILED",
        eventKey,
        provider: "payfast",
        providerPaymentId: `pf-${crypto.randomBytes(4).toString("hex")}`,
      });
      const second = await applySubscriptionPaymentEvent({
        churchId,
        eventType: "PAYMENT_FAILED",
        eventKey,
        provider: "payfast",
        providerPaymentId: `pf-${crypto.randomBytes(4).toString("hex")}`,
      });

      assert.equal(first.ok, true);
      assert.equal(second.ok, true);
      assert.equal(second.duplicate, true);

      const auditCount = await db.one(
        `
        select count(*)::int as count
        from church_subscription_audit_logs
        where church_id = $1
          and event_key in ($2, $3)
        `,
        [churchId, eventKey, `${eventKey}:GRACE`]
      );
      assert.equal(Number(auditCount.count || 0), 2);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });
}

const SUBSCRIPTION_API_TESTS_ENABLED =
  String(process.env.TEST_SUBSCRIPTION_API_ENABLED || "0") === "1" &&
  !!process.env.TEST_BASE_URL &&
  !!process.env.TEST_LOCKED_MEMBER_TOKEN &&
  !!process.env.TEST_JOIN_CODE &&
  !!process.env.TEST_FUND_CODE;

if (!SUBSCRIPTION_API_TESTS_ENABLED) {
  test(
    "subscription hardening API integration skipped (set TEST_SUBSCRIPTION_API_ENABLED=1 with TEST_BASE_URL/TEST_LOCKED_MEMBER_TOKEN/TEST_JOIN_CODE/TEST_FUND_CODE)",
    { skip: true },
    () => {}
  );
} else {
  test("locked church-life endpoints return 403 while public giving still works", async () => {
    const baseUrl = String(process.env.TEST_BASE_URL || "").trim().replace(/\/+$/, "");
    const memberToken = String(process.env.TEST_LOCKED_MEMBER_TOKEN || "").trim();
    const joinCode = String(process.env.TEST_JOIN_CODE || "").trim();
    const fundCode = String(process.env.TEST_FUND_CODE || "").trim();

    const lockedRes = await fetch(`${baseUrl}/api/church-life/services?limit=1`, {
      headers: { Authorization: `Bearer ${memberToken}` },
    });
    assert.equal(lockedRes.status, 403);

    const giveRes = await fetch(`${baseUrl}/api/public/give/payment-intents`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        joinCode,
        fundCode,
        amount: 10,
        payerName: "Subscription Test Visitor",
        payerPhone: `07${Math.floor(Math.random() * 1_000_000_000)
          .toString()
          .padStart(9, "0")}`,
        payerEmail: `subscription-test-${Date.now()}@example.com`,
      }),
    });
    assert.equal(giveRes.status, 201);
  });
}
