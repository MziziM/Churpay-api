import crypto from "node:crypto";
import { buildSubscriptionFailureEmail, subscriptionFailureEmailKey } from "./subscription-failure-email.js";

// The audit record is the durable delivery receipt. Failed deliveries remain eligible
// on the next worker run; each recipient and retry attempt has its own receipt.
export async function sendSubscriptionFailureEmails({ limit = 250, database, deliver, verifyFailure, env = process.env } = {}) {
  const db = database || (await import("./db.js")).db;
  const sendEmail = deliver || (await import("./email-delivery.js")).sendEmail;
  const superEmails = [...new Set(String(env.SUBSCRIPTION_NOTIFICATION_SUPER_ADMIN_EMAILS || env.SUPER_ADMIN_EMAIL || "").toLowerCase().split(/[,;\s]+/).filter((email) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)))];
  const rows = await db.manyOrNone(`
    with recipients as (
      select distinct church_id, lower(trim(email)) as email, 'church'::text as audience
      from members where lower(role) = 'admin' and email like '%@%'
      union all
      select s.church_id, email, 'super'::text from church_subscriptions s cross join unnest($2::text[]) as email
    )
    select s.*, c.name as church_name, r.email, r.audience,
      coalesce(case when s.price_override_ends_at is null or s.price_override_ends_at >= now() then s.price_cents end,
        case s.plan_code when 'CHURCH_PLUS_ANNUAL' then 1499900 when 'CHURCH_PLUS_MONTHLY' then 149900 when 'GROWTH_ANNUAL' then 499900 else 49900 end) as amount_cents
    from church_subscriptions s join churches c on c.id=s.church_id join recipients r on r.church_id=s.church_id
    where s.status in ('PAST_DUE','GRACE','SUSPENDED') and s.past_due_at is not null
      and coalesce(s.provider_subscription_id,'') <> ''
      and not exists (
        select 1 from church_subscription_audit_logs a
        where a.church_id=s.church_id and a.action='PAYMENT_FAILED_EMAIL_SENT'
          and a.after_json->>'recipientEmail'=r.email and a.after_json->>'audience'=r.audience
          and (a.after_json->>'pastDueAt')::timestamptz=s.past_due_at
          and (a.after_json->>'retryCount')::int=s.renewal_retry_count
      )
    order by s.past_due_at desc, r.email limit $1
  `, [Math.min(Math.max(Number(limit) || 250, 1), 1000), superEmails]);
  const result = { sent: 0, failed: 0, skipped: 0 };
  const reasons = new Map();
  for (const row of rows) {
    const key = subscriptionFailureEmailKey(row);
    try {
      if (!row.renewal_last_retry_error && row.provider === "paystack" && row.provider_last_payment_id) {
        if (!reasons.has(row.church_id)) {
          let reason = null;
          try {
            const verify = verifyFailure || (async (reference) => {
              const { PaymentGatewayFactory } = await import("./payments/index.js");
              return PaymentGatewayFactory.getByProvider("paystack", { strict: true }).fetchPaymentFailureSummary({ reference });
            });
            const failure = await verify(row.provider_last_payment_id);
            if (failure?.status === "failed" && failure.amountCents === Number(row.amount_cents)) reason = failure.reason || null;
          } catch (_) { /* The notice still goes out when the provider cannot supply a reason. */ }
          reasons.set(row.church_id, reason);
          if (reason) await db.none("update church_subscriptions set renewal_last_retry_error=$3 where id=$1 and past_due_at=$2 and renewal_retry_count=$4 and renewal_last_retry_error is null", [row.id, row.past_due_at, reason, row.renewal_retry_count]);
        }
        row.renewal_last_retry_error = reasons.get(row.church_id);
      }
      await db.tx(async (t) => {
        const lock = await t.one("select pg_try_advisory_xact_lock(hashtext($1)) as locked", [key]);
        if (!lock.locked) { result.skipped++; return; }
        const current = await t.oneOrNone(`select id from church_subscriptions where id=$1 and status in ('PAST_DUE','GRACE','SUSPENDED') and past_due_at=$2 and renewal_retry_count=$3`, [row.id, row.past_due_at, row.renewal_retry_count]);
        const existing = await t.oneOrNone("select id from church_subscription_audit_logs where event_key=$1", [key]);
        if (!current || existing) { result.skipped++; return; }
        const payload = buildSubscriptionFailureEmail(row, { portalBase: env.PUBLIC_BASE_URL || "https://api.churpay.com" });
        const delivery = await sendEmail({ ...payload, idempotencyKey: crypto.createHash("sha256").update(key).digest("hex") });
        if (!delivery?.ok || delivery.provider === "log") throw new Error("Subscription failure email was not accepted by a delivery provider");
        await t.none(`insert into church_subscription_audit_logs (church_id,actor_type,action,event_key,after_json) values ($1,'SYSTEM','PAYMENT_FAILED_EMAIL_SENT',$2,$3::jsonb)`, [row.church_id, key, JSON.stringify({ recipientEmail: row.email, audience: row.audience, pastDueAt: row.past_due_at, retryCount: row.renewal_retry_count, provider: delivery.provider })]);
        result.sent++;
      });
    } catch (err) {
      result.failed++;
      console.error("[subscription-failure-email] delivery failed", { churchId: row.church_id, audience: row.audience, error: err?.message });
    }
  }
  return result;
}
