// Subscription notices with enough warning for a treasurer to act.
//
// A free period or trial ending is announced 30, 14, 7 and 2 days ahead, to the church admin and to Churpay's owner.
// A church that pays by invoice and EFT gets its next invoice 14 days before the paid period ends, then reminders at 7
// and 2 days. (A church paying by card is charged by Paystack and keeps the single renewal notice in
// church-subscriptions.js.) Each notice is written to church_subscription_audit_logs by its event key, so it goes once.
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { churchSubscriptionPlanConfig } from "./church-subscriptions.js";
import { billingSettingsReady, issueSubscriptionInvoice, loadBillingSettings, subscriptionInvoicePdfUrl } from "./subscription-invoices.js";

export const TRIAL_NOTICE_STAGES = Object.freeze([30, 14, 7, 2]);
export const EFT_RENEWAL_NOTICE_STAGES = Object.freeze([14, 7, 2]);
const DAY = 86400000;
const PLAN_WORDS = { GROWTH_MONTHLY: "Growth, monthly", GROWTH_ANNUAL: "Growth, annual", CHURCH_PLUS_MONTHLY: "Church+, monthly", CHURCH_PLUS_ANNUAL: "Church+, annual" };

export function subscriptionPortalUrl(base = process.env.PUBLIC_BASE_URL || "https://api.churpay.com") {
  return `${String(base).replace(/\/+$/, "")}/admin/portal#admin/subscription`;
}

/**
 * Which notice is due now: the nearest stage the church has reached. A stage is skipped when the whole free period was
 * barely longer than it (nobody wants "30 days left" on the first day of a 30-day trial).
 */
export function dueNoticeStage({ dueAt, startedAt = null, stages = TRIAL_NOTICE_STAGES, now = new Date() } = {}) {
  const due = new Date(dueAt); if (!Number.isFinite(due.getTime())) return null;
  const daysLeft = Math.ceil((due.getTime() - now.getTime()) / DAY);
  if (daysLeft < 0) return null;
  const start = startedAt ? new Date(startedAt) : null;
  const lengthDays = start && Number.isFinite(start.getTime()) ? Math.round((due.getTime() - start.getTime()) / DAY) : Infinity;
  const reached = [...stages].sort((a, b) => a - b).find((stage) => daysLeft <= stage);
  if (!reached || lengthDays < reached + 5) return null;
  return { stage: reached, daysLeft };
}

function ownerRecipients() {
  return String(process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "super@churpay.com")
    .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
}
const rand = (cents) => { const [whole, dec] = (Math.round(Number(cents)) / 100).toFixed(2).split("."); return `R ${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${dec}`; };
const day = (value) => new Intl.DateTimeFormat("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: "Africa/Johannesburg" }).format(new Date(value));
const daysWords = (n) => (n <= 0 ? "today" : n === 1 ? "tomorrow" : `in ${n} days`);

async function alreadySent(keys) {
  const row = await db.oneOrNone("select 1 from church_subscription_audit_logs where event_key = any($1::text[]) limit 1", [keys]);
  return !!row;
}
async function logSent(churchId, action, eventKey, after) {
  await db.none(
    `insert into church_subscription_audit_logs (church_id, actor_type, action, event_key, before_json, after_json, created_at)
     values ($1, 'SYSTEM', $2, $3, '{}'::jsonb, $4::jsonb, now())
     on conflict (event_key) where event_key is not null and btrim(event_key) <> '' do nothing`,
    [churchId, action, eventKey, JSON.stringify(after)]
  );
}

const PRICE_SQL = `coalesce(
  case when s.price_cents is not null and (s.price_override_ends_at is null or s.price_override_ends_at >= now()) then s.price_cents end,
  case s.plan_code when 'CHURCH_PLUS_ANNUAL' then 1499900 when 'CHURCH_PLUS_MONTHLY' then 149900 when 'GROWTH_ANNUAL' then 499900 else 49900 end)::int`;
const ADMIN_SQL = `(select m.email from members m where m.church_id = s.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1)`;
const ADMIN_NAME_SQL = `(select m.full_name from members m where m.church_id = s.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1)`;

export async function sendSubscriptionStageNotices({ limit = 250, now = new Date() } = {}) {
  const result = { checked: 0, sent: 0, ownerSent: 0, invoicesIssued: 0, skipped: 0, failed: 0, errors: [] };
  let rows;
  try {
    rows = await db.manyOrNone(
      `select 'TRIAL_ENDING' as kind, s.church_id as "churchId", c.name as "churchName", s.plan_code as "planCode", s.trial_ends_at as "dueAt",
              s.trial_starts_at as "startedAt", ${PRICE_SQL} as "amountCents", ${ADMIN_SQL} as "adminEmail", ${ADMIN_NAME_SQL} as "adminName"
       from church_subscriptions s join churches c on c.id = s.church_id
       where s.status = 'TRIALING' and s.trial_ends_at >= $1 and s.trial_ends_at <= $1 + interval '31 days'
       union all
       select 'EFT_RENEWAL', s.church_id, c.name, s.plan_code, s.current_period_end, s.current_period_start, ${PRICE_SQL}, ${ADMIN_SQL}, ${ADMIN_NAME_SQL}
       from church_subscriptions s join churches c on c.id = s.church_id
       where s.status = 'ACTIVE' and lower(coalesce(s.provider,'')) = 'eft' and s.current_period_end >= $1 and s.current_period_end <= $1 + interval '15 days'
       order by 5 limit $2`,
      [now, Math.min(Math.max(Math.trunc(Number(limit) || 250), 1), 1000)]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ...result, skipped: true, reason: "subscription_schema_missing" };
    throw err;
  }
  const settings = await loadBillingSettings().catch(() => null);
  const invoicing = billingSettingsReady(settings);
  const owners = ownerRecipients();

  for (const row of rows) {
    result.checked += 1;
    const trial = row.kind === "TRIAL_ENDING";
    const due = dueNoticeStage({ dueAt: row.dueAt, startedAt: row.startedAt, stages: trial ? TRIAL_NOTICE_STAGES : EFT_RENEWAL_NOTICE_STAGES, now });
    if (!due) { result.skipped += 1; continue; }
    const dateKey = new Date(row.dueAt).toISOString().slice(0, 10);
    const eventKey = `EMAIL:${row.kind}:${row.churchId}:${dateKey}:D${due.stage}`;
    // The two-day trial notice used to be keyed without a stage; a church that already got it is not told twice.
    const keys = trial && due.stage === 2 ? [eventKey, `EMAIL:TRIAL_ENDING:${row.churchId}:${dateKey}`] : [eventKey];
    try {
      if (await alreadySent(keys)) { result.skipped += 1; continue; }
      const plan = churchSubscriptionPlanConfig(row.planCode);
      const planWords = PLAN_WORDS[plan.code] || plan.code;
      const per = plan.interval === "year" ? "a year" : "a month";
      let invoice = null;
      if (!trial && invoicing) {
        const issued = await issueSubscriptionInvoice({ churchId: row.churchId, planCode: plan.code, actorType: "SYSTEM", actor: "renewal notice" });
        invoice = issued.invoice; if (!issued.reused) result.invoicesIssued += 1;
      }

      if (row.adminEmail) {
        const message = buildBrandedInfoEmail({
          subject: trial ? `Your free time on Churpay ends ${daysWords(due.daysLeft)}` : `Your Churpay invoice · due ${day(row.dueAt)}`,
          recipientName: row.adminName || "Church admin",
          headline: trial ? `Free until ${day(row.dueAt)}` : "Your next invoice",
          intro: trial
            ? `${row.churchName} has full use of Churpay ${planWords} at no subscription fee until ${day(row.dueAt)}. To keep the church's tools on after that, choose how the church will pay.`
            : `${row.churchName} is paid up on Churpay ${planWords} until ${day(row.dueAt)}. ${invoice ? `Invoice ${invoice.invoiceNumber} covers the next period.` : "Please arrange the next payment."}`,
          statusPill: trial ? `${due.daysLeft} DAY${due.daysLeft === 1 ? "" : "S"} LEFT` : "INVOICE",
          details: [
            ["Church", row.churchName],
            ["Plan", `${planWords} · ${rand(row.amountCents)} ${per}`],
            [trial ? "Free until" : "Paid until", day(row.dueAt)],
            invoice ? ["Invoice", `${invoice.invoiceNumber} · ${rand(invoice.amountCents)} · use the number as your EFT reference`] : null,
            invoice ? ["Invoice PDF", subscriptionInvoicePdfUrl(invoice)] : null,
          ].filter(Boolean),
          notes: [
            trial ? "Pay by card: open Subscription in the portal and choose your plan. It renews by itself and you can cancel any time." : "Pay by EFT with the invoice number as the reference. Your plan is extended when Churpay confirms the money arrived.",
            trial ? (invoicing ? "Pay by invoice and EFT: on the same page choose Get an invoice. Your treasurer gets a PDF with our bank details." : "Need an invoice to pay by EFT? Reply to this email and we will send one.") : "Prefer a card? You can switch to card in the portal under Admin, Subscription.",
            trial ? "Nothing is charged during the free period, and giving keeps working whatever you decide." : "",
          ].filter(Boolean),
          actionLabel: trial ? "Choose how to pay" : invoice ? "Open the invoice" : "Open Subscription",
          actionUrl: !trial && invoice ? subscriptionInvoicePdfUrl(invoice) : subscriptionPortalUrl(),
        });
        await sendEmail({ to: row.adminEmail, subject: message.subject, text: message.text, html: message.html, idempotencyKey: eventKey });
        result.sent += 1;
      }
      if (owners.length) {
        const note = buildBrandedInfoEmail({
          subject: trial ? `${row.churchName}: free period ends ${daysWords(due.daysLeft)}` : `${row.churchName}: EFT renewal due ${daysWords(due.daysLeft)}`,
          recipientName: "Churpay",
          headline: row.churchName,
          intro: trial
            ? `Their free time on ${planWords} ends on ${day(row.dueAt)} (${rand(row.amountCents)} ${per} after that). ${row.adminEmail ? `The admin (${row.adminEmail}) has been told.` : "No admin email is on file, so the church has NOT been told."}`
            : `They pay by EFT and are paid up until ${day(row.dueAt)}. ${invoice ? `Invoice ${invoice.invoiceNumber} has been sent.` : "No invoice could be issued: fill in the billing details in the owner portal."}`,
          statusPill: `${due.daysLeft} DAY${due.daysLeft === 1 ? "" : "S"}`,
          details: [["Plan", planWords], ["Amount", `${rand(row.amountCents)} ${per}`], [trial ? "Free until" : "Paid until", day(row.dueAt)]],
          notes: [trial ? "A call now is worth more than an email later. You can issue their invoice from the church's page in the owner portal." : "Mark the invoice paid in the owner portal when the money arrives."],
        });
        for (const owner of owners) await sendEmail({ to: owner, subject: note.subject, text: note.text, html: note.html, idempotencyKey: `${eventKey}:owner:${owner}` });
        result.ownerSent += 1;
      }
      await logSent(row.churchId, trial ? "TRIAL_ENDING_EMAIL_SENT" : "EFT_RENEWAL_EMAIL_SENT", eventKey, { stage: due.stage, daysLeft: due.daysLeft, dueAt: new Date(row.dueAt).toISOString(), recipientEmail: row.adminEmail || null, invoiceNumber: invoice?.invoiceNumber || null });
    } catch (err) {
      result.failed += 1; result.errors.push({ churchId: row.churchId, kind: row.kind, error: err?.message || String(err) });
      console.error("[subscription-notices] failed", { churchId: row.churchId, kind: row.kind, error: err?.message || err });
    }
  }
  result.errors = result.errors.slice(0, 10);
  return result;
}

// ── Chasing a late invoice (founder 2026-10-08: "Build all") ─────────────────────────────────────────────────────────
// An invoice still unpaid after its due date is chased 3, 7 and 14 days late: the church admin gets a reminder with the
// PDF each time. At 14 days the church's rep (the lead that won the church) gets a call on their CRM list and the owner
// is told. Only the latest stage reached is sent, so a church is never sent three emails in one morning. An invoice
// more than 60 days late is left to the owner (void it as a write-off, or call). Demo churches are never chased.
export const OVERDUE_CHASE_STAGES = Object.freeze([3, 7, 14]);

export function overdueChaseStage({ dueAt, now = new Date() } = {}) {
  const due = new Date(dueAt); if (!Number.isFinite(due.getTime())) return null;
  const daysLate = Math.floor((now.getTime() - due.getTime()) / DAY);
  if (daysLate < OVERDUE_CHASE_STAGES[0] || daysLate > 60) return null;
  const stage = [...OVERDUE_CHASE_STAGES].reverse().find((s) => daysLate >= s);
  return { stage, daysLate };
}

export async function sendOverdueInvoiceChasers({ limit = 250, now = new Date() } = {}) {
  const result = { checked: 0, sent: 0, callsPlanned: 0, skipped: 0, failed: 0, errors: [] };
  let rows;
  try {
    rows = await db.manyOrNone(
      `select i.id, i.church_id as "churchId", c.name as "churchName", i.invoice_number as "invoiceNumber", i.amount_cents as "amountCents",
              i.due_at as "dueAt", coalesce(i.kind, 'PLAN') as kind,
              (select m.email from members m where m.church_id = i.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as "adminEmail",
              (select m.full_name from members m where m.church_id = i.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as "adminName"
       from church_subscription_invoices i join churches c on c.id = i.church_id
       where i.status = 'ISSUED' and i.voided_at is null and coalesce(c.is_demo, false) = false
         and i.due_at <= $1::timestamptz - interval '3 days' and i.due_at >= $1::timestamptz - interval '61 days'
       order by i.due_at limit $2`,
      [now, Math.min(Math.max(Math.trunc(Number(limit) || 250), 1), 1000)]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ...result, skipped: true, reason: "invoice_schema_missing" };
    throw err;
  }
  const owners = ownerRecipients();
  for (const row of rows) {
    result.checked += 1;
    const due = overdueChaseStage({ dueAt: row.dueAt, now });
    if (!due) { result.skipped += 1; continue; }
    const eventKey = `EMAIL:INVOICE_OVERDUE:${row.id}:D${due.stage}`;
    // a later stage already sent means this one is past
    const later = OVERDUE_CHASE_STAGES.filter((s) => s >= due.stage).map((s) => `EMAIL:INVOICE_OVERDUE:${row.id}:D${s}`);
    try {
      if (await alreadySent(later)) { result.skipped += 1; continue; }
      const pdf = subscriptionInvoicePdfUrl(row);
      const what = row.kind === "MESSAGE_PACK" ? "message pack" : row.kind === "ADDON" ? "Purchase add-on" : "subscription";
      if (row.adminEmail) {
        const message = buildBrandedInfoEmail({
          subject: `Reminder: Churpay invoice ${row.invoiceNumber} is ${due.daysLate} days late`,
          recipientName: row.adminName || "Church admin",
          headline: "Your invoice is still open",
          intro: `Invoice ${row.invoiceNumber} for ${row.churchName}'s Churpay ${what} was due on ${day(row.dueAt)} and we have not received the payment yet.`,
          statusPill: `${due.daysLate} DAYS LATE`,
          details: [["Church", row.churchName], ["Invoice", row.invoiceNumber], ["Amount", rand(row.amountCents)], ["Was due", day(row.dueAt)], ["Invoice PDF", pdf]],
          notes: [
            "Pay by EFT with the invoice number as the reference; the bank details are on the PDF.",
            "Already paid? Reply to this email with the proof of payment and we will mark it paid.",
            "Giving to the church keeps working either way.",
          ],
          actionLabel: "Open the invoice",
          actionUrl: pdf,
        });
        await sendEmail({ to: row.adminEmail, subject: message.subject, text: message.text, html: message.html, idempotencyKey: eventKey });
        result.sent += 1;
      }
      if (due.stage === 14) {
        // the rep who won the church calls; the call lands on their CRM list today
        const lead = await db.oneOrNone(
          `select id, owner_email as "ownerEmail" from sales_leads where church_id = $1 and owner_email is not null order by (stage = 'WON') desc, updated_at desc limit 1`,
          [row.churchId]
        ).catch(() => null);
        if (lead) {
          const step = `Call about unpaid invoice ${row.invoiceNumber} (${rand(row.amountCents)}, ${due.daysLate} days late)`;
          await db.none(`update sales_leads set next_step = $2, next_step_at = $3, updated_at = now() where id = $1`, [lead.id, step, now]);
          await db.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body) values (lower($1), 'INVOICE_LATE', $2, $3, $4)`,
            [lead.ownerEmail, lead.id, `${row.churchName}: invoice ${due.daysLate} days late`, `${step}. If they have paid, ask for the proof and tell the owner.`]).catch(() => {});
          result.callsPlanned += 1;
        }
        if (owners.length) {
          const note = buildBrandedInfoEmail({
            subject: `${row.churchName}: invoice ${row.invoiceNumber} is ${due.daysLate} days late`,
            recipientName: "Churpay",
            headline: row.churchName,
            intro: `Invoice ${row.invoiceNumber} (${rand(row.amountCents)}) was due on ${day(row.dueAt)}. The admin has been reminded at 3, 7 and 14 days. ${lead ? `A call is on ${lead.ownerEmail}'s CRM list today.` : "No rep is linked to this church: call them yourself."}`,
            statusPill: `${due.daysLate} DAYS LATE`,
            details: [["Invoice", row.invoiceNumber], ["Amount", rand(row.amountCents)], ["Admin", row.adminEmail || "no email on file"]],
            notes: ["If the money arrived, mark the invoice paid on the church's page. If it will not come, void it there with the reason (a write-off or a credit)."],
          });
          for (const owner of owners) await sendEmail({ to: owner, subject: note.subject, text: note.text, html: note.html, idempotencyKey: `${eventKey}:owner:${owner}` });
        }
      }
      await logSent(row.churchId, "INVOICE_OVERDUE_REMINDER_SENT", eventKey, { invoiceId: row.id, invoiceNumber: row.invoiceNumber, stage: due.stage, daysLate: due.daysLate, recipientEmail: row.adminEmail || null });
    } catch (err) {
      result.failed += 1; result.errors.push({ invoiceId: row.id, error: err?.message || String(err) });
      console.error("[subscription-notices] overdue chase failed", { invoiceId: row.id, error: err?.message || err });
    }
  }
  result.errors = result.errors.slice(0, 10);
  return result;
}
