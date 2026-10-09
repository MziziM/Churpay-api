// A church that stops paying (founder 2026-10-09, the money batch). Suspended churches used to sit for months with
// nothing happening: production had three, 61 to 227 days. Now, from the day a paying church's subscription goes
// PAST_DUE, GRACE or SUSPENDED: day 1 its rep gets "Call: payment stopped" on their CRM list; day 30 a second step and
// the owner is emailed; day 90, still SUSPENDED, the subscription is cancelled (features were already off) and the
// owner is told, so Finance counts it as lost instead of pending forever. Each step is keyed in
// church_subscription_audit_logs so it happens once per stoppage. Demo churches are left out.
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

export const WINBACK_STEPS = Object.freeze([
  { day: 1, key: "D1", step: "Call: their Churpay payment stopped. Help them pay, or hear what is wrong" },
  { day: 30, key: "D30", step: "Visit or call: still not paying after 30 days. Win them back, or let them go" },
]);
export const AUTO_CANCEL_DAYS = 90;
const TZ = "Africa/Johannesburg";
const owners = () => String(process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || "super@churpay.com")
  .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
const day = (v) => new Intl.DateTimeFormat("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: TZ }).format(new Date(v));

// which step a stoppage of `daysUnpaid` days is due, if any
export function winbackStage(daysUnpaid) {
  if (!Number.isFinite(daysUnpaid) || daysUnpaid < 1) return null;
  if (daysUnpaid >= AUTO_CANCEL_DAYS) return { key: "CANCEL", day: AUTO_CANCEL_DAYS };
  return [...WINBACK_STEPS].reverse().find((s) => daysUnpaid >= s.day) || null;
}

async function once(key) {
  const row = await db.oneOrNone(`select 1 from church_subscription_audit_logs where event_key = $1`, [key]);
  return !row;
}
async function mark(churchId, action, key, after) {
  await db.none(
    `insert into church_subscription_audit_logs (church_id, actor_type, action, event_key, before_json, after_json, created_at)
     values ($1, 'SYSTEM', $2, $3, '{}'::jsonb, $4::jsonb, now())
     on conflict (event_key) where event_key is not null and btrim(event_key) <> '' do nothing`, [churchId, action, key, JSON.stringify(after)]);
}

export async function runWinBack({ now = new Date(), limit = 200 } = {}) {
  const result = { checked: 0, steps: 0, cancelled: 0, skipped: 0, failed: 0, errors: [] };
  let rows;
  try {
    rows = await db.manyOrNone(
      `select s.church_id as "churchId", c.name as "churchName", s.status, s.plan_code as "planCode",
              coalesce(s.past_due_at, s.suspended_at, s.updated_at) as "since",
              l.id as "leadId", lower(l.owner_email) as "repEmail", l.next_step as "nextStep",
              (select m.email from members m where m.church_id = s.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as "adminEmail"
       from church_subscriptions s join churches c on c.id = s.church_id
       left join lateral (select id, owner_email, next_step from sales_leads where church_id = s.church_id and owner_email is not null order by (stage = 'WON') desc, updated_at desc limit 1) l on true
       where upper(s.status) in ('PAST_DUE', 'GRACE', 'SUSPENDED') and coalesce(c.is_demo, false) = false
         and s.plan_code ~ '^(GROWTH|CHURCH_PLUS)'
         and exists (select 1 from church_subscription_invoices i where i.church_id = s.church_id and i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN')
       order by "since" limit $1`, [Math.min(Math.max(Number(limit) || 200, 1), 1000)]);
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ...result, skipped: true, reason: "subscription_schema_missing" };
    throw err;
  }
  for (const r of rows) {
    result.checked += 1;
    const daysUnpaid = Math.floor((now.getTime() - new Date(r.since).getTime()) / 864e5);
    const stage = winbackStage(daysUnpaid);
    if (!stage) { result.skipped += 1; continue; }
    const sinceKey = new Date(r.since).toISOString().slice(0, 10);
    const key = `WINBACK:${r.churchId}:${sinceKey}:${stage.key}`;
    try {
      if (!(await once(key))) { result.skipped += 1; continue; }
      if (stage.key === "CANCEL") {
        if (String(r.status).toUpperCase() !== "SUSPENDED") { result.skipped += 1; continue; } // still in grace: not yet
        await db.none(`update church_subscriptions set status = 'CANCELED', has_access = false, canceled_at = coalesce(canceled_at, now()),
                         note = coalesce(note || ' · ', '') || $2, updated_at = now(), last_event_at = now() where church_id = $1`,
          [r.churchId, `Cancelled after ${AUTO_CANCEL_DAYS} days unpaid (automatic, ${now.toISOString().slice(0, 10)})`]);
        if (r.leadId) await db.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'STAGE', $2, 'system')`,
          [r.leadId, `Subscription cancelled: ${daysUnpaid} days unpaid. The church keeps giving on Starter; a new sale starts it again.`]);
        const mail = buildBrandedInfoEmail({ subject: `${r.churchName}: subscription cancelled after ${daysUnpaid} days unpaid`, recipientName: "Churpay", headline: r.churchName,
          intro: `Their ${String(r.planCode).replace(/_/g, " ").toLowerCase()} stopped paying on ${day(r.since)}. The rep was asked to call on day 1 and day 30. It is now cancelled; giving keeps working on Starter.`,
          statusPill: "LOST", notes: ["Finance counts it as a lost paying church this month. A new payment starts a new subscription."] });
        for (const to of owners()) await sendEmail({ to, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `${key}:${to}` }).catch(() => {});
        await mark(r.churchId, "SUBSCRIPTION_AUTO_CANCELLED", key, { daysUnpaid, since: r.since });
        result.cancelled += 1;
        continue;
      }
      // a win-back step on the rep's list
      if (r.leadId && r.repEmail) {
        await db.none(`update sales_leads set next_step = $2, next_step_at = now(), updated_at = now() where id = $1`, [r.leadId, stage.step]);
        await db.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'STAGE', $2, 'system')`,
          [r.leadId, `Payment stopped ${daysUnpaid} day${daysUnpaid === 1 ? "" : "s"} ago (${String(r.status).toLowerCase()}). Step set: ${stage.step}`]);
        await db.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body) values ($1, 'WINBACK', $2, $3, $4)`,
          [r.repEmail, r.leadId, `${r.churchName}: payment stopped`, `${stage.step}. ${daysUnpaid >= 30 ? `After ${AUTO_CANCEL_DAYS} days unpaid the subscription is cancelled.` : "Most are a failed card or a treasurer who did not see the invoice."}`]).catch(() => {});
        result.steps += 1;
      }
      if (stage.key === "D30" || !r.repEmail) {
        const mail = buildBrandedInfoEmail({ subject: `${r.churchName}: not paying for ${daysUnpaid} days`, recipientName: "Churpay", headline: r.churchName,
          intro: `${r.churchName}'s ${String(r.planCode).replace(/_/g, " ").toLowerCase()} has not been paid since ${day(r.since)}. ${r.repEmail ? `${r.repEmail} has a win-back step on their list.` : "No rep is linked to this church: call them yourself."}`,
          statusPill: `${daysUnpaid} DAYS`, notes: [`Unpaid for ${AUTO_CANCEL_DAYS} days, it is cancelled by itself and counted as lost.`, r.adminEmail ? `Church admin: ${r.adminEmail}` : "No admin email on file."] });
        for (const to of owners()) await sendEmail({ to, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `${key}:${to}` }).catch(() => {});
      }
      await mark(r.churchId, "SUBSCRIPTION_WINBACK_STEP", key, { stage: stage.key, daysUnpaid, repEmail: r.repEmail });
    } catch (err) {
      result.failed += 1; result.errors.push({ churchId: r.churchId, error: err?.message || String(err) });
      console.error("[winback] failed", r.churchId, err?.message || err);
    }
  }
  result.errors = result.errors.slice(0, 10);
  return result;
}
