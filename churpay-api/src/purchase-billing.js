// Purchase add-on billing (founder 2026-10-27: "add it as add on but allow free trial for a month").
// Growth: one free month the church starts itself, then R199 a month or R1 990 a year on a Churpay invoice (kind
// ADDON) that renews before the paid time runs out. Church+ has Purchase included and is never billed for it.
import { db } from "./db.js";
import { PURCHASE_ADDON } from "./purchase-rules.js";
import { issueAddonInvoice, sendSubscriptionInvoiceEmail } from "./subscription-invoices.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const DAY = 86400000;
const GRACE_DAYS = 14; // an unpaid add-on invoice keeps Purchase open this long past its due date
export const ADDON_PLAN_CODES = Object.freeze({ MONTHLY: "PURCHASE_MONTHLY", ANNUAL: "PURCHASE_ANNUAL" });
const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const day = (d) => new Date(d).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });

function addPeriod(from, billing) {
  const d = new Date(from);
  if (billing === "ANNUAL") d.setFullYear(d.getFullYear() + 1);
  else d.setMonth(d.getMonth() + 1);
  return d;
}

/** Start the free month. Once per church. */
export async function startPurchaseTrial(churchId, memberId) {
  const now = new Date();
  const ends = addPeriod(now, "MONTHLY");
  const row = await db.oneOrNone(
    `insert into church_addons (church_id, code, status, billing, trial_started_at, trial_ends_at, requested_by, updated_at)
     values ($1, 'PURCHASE', 'TRIAL', 'MONTHLY', $2, $3, $4, now())
     on conflict (church_id, code) do update set status='TRIAL', trial_started_at=excluded.trial_started_at, trial_ends_at=excluded.trial_ends_at,
       requested_by=excluded.requested_by, updated_at=now()
       where church_addons.trial_started_at is null and church_addons.status <> 'ACTIVE'
     returning trial_ends_at`,
    [churchId, now, ends, memberId]
  );
  if (!row) throw fail(409, "Your church has already had its free month of Purchase.", "TRIAL_USED");
  return { trialEndsAt: row.trial_ends_at };
}

/**
 * Keep Purchase: the first invoice covers the period starting when the free month (or today) ends, and Purchase stays
 * open until that invoice is GRACE_DAYS past due.
 */
export async function keepPurchase(churchId, { billing = "MONTHLY", memberId = null } = {}) {
  const plan = billing === "ANNUAL" ? "ANNUAL" : "MONTHLY";
  const addon = await db.oneOrNone("select * from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  const now = new Date();
  // a renewal starts where the paid time ends; the first invoice where the free month (or today) ends
  const start = addon?.paid_until ? new Date(addon.paid_until) : new Date(Math.max(now.getTime(), new Date(addon?.trial_ends_at || 0).getTime()));
  const end = addPeriod(start, plan);
  const { invoice, reused } = await issueAddonInvoice({
    churchId,
    planCode: ADDON_PLAN_CODES[plan],
    amountCents: plan === "ANNUAL" ? PURCHASE_ADDON.annualCents : PURCHASE_ADDON.monthlyCents,
    periodStart: start,
    periodEnd: end,
    actor: memberId ? `church member ${memberId}` : "church",
  });
  const grace = new Date(Math.max(new Date(invoice.dueAt).getTime(), start.getTime()) + GRACE_DAYS * DAY);
  await db.none(
    `insert into church_addons (church_id, code, status, billing, grace_until, requested_at, requested_by, updated_at)
     values ($1,'PURCHASE','ACTIVE',$2,$3,now(),$4,now())
     on conflict (church_id, code) do update set status='ACTIVE', billing=excluded.billing, grace_until=greatest(coalesce(church_addons.grace_until, excluded.grace_until), excluded.grace_until),
       requested_at=now(), requested_by=excluded.requested_by, ended_at=null, updated_at=now()`,
    [churchId, plan, grace, memberId]
  );
  if (!reused) await sendSubscriptionInvoiceEmail({ invoiceId: invoice.id, actor: "Purchase add-on" }).catch((e) => console.error("[purchase-billing] invoice email failed", e?.message || e));
  return { invoice, reused };
}

/** Called when an ADDON invoice is paid (EFT marked by the owner): Purchase is paid up to the invoice's period end. */
export async function applyAddonInvoicePaid(invoiceRow, client = db) {
  const billing = invoiceRow.plan_code === ADDON_PLAN_CODES.ANNUAL ? "ANNUAL" : "MONTHLY";
  await client.none(
    `insert into church_addons (church_id, code, status, billing, paid_until, started_at, updated_at) values ($1,'PURCHASE','ACTIVE',$2,$3,now(),now())
     on conflict (church_id, code) do update set status='ACTIVE', billing=excluded.billing,
       paid_until=greatest(coalesce(church_addons.paid_until, excluded.paid_until), excluded.paid_until), grace_until=null,
       started_at=coalesce(church_addons.started_at, now()), ended_at=null, updated_at=now()`,
    [invoiceRow.church_id, billing, invoiceRow.period_end]
  );
}

/** Whether a Growth church's add-on row keeps Purchase open right now, and why. */
export function addonState(addon, now = new Date()) {
  if (!addon) return { state: "ADDON_AVAILABLE", trialUsed: false };
  const t = now.getTime();
  const at = (v) => (v ? new Date(v).getTime() : 0);
  const trialUsed = !!addon.trial_started_at;
  if (addon.status === "ACTIVE" && (addon.owner_granted || at(addon.paid_until) > t || at(addon.grace_until) > t)) {
    return { state: "ADDON", billing: addon.billing, paidUntil: addon.paid_until, graceUntil: addon.paid_until && at(addon.paid_until) > t ? null : addon.grace_until, ownerGranted: !!addon.owner_granted, trialUsed };
  }
  if (addon.status === "TRIAL" && at(addon.trial_ends_at) > t) return { state: "TRIAL", trialEndsAt: addon.trial_ends_at, trialUsed: true };
  if (addon.status === "ACTIVE") return { state: "LAPSED", billing: addon.billing, trialUsed };
  if (trialUsed) return { state: "TRIAL_ENDED", trialEndsAt: addon.trial_ends_at, trialUsed: true };
  return { state: addon.status === "REQUESTED" ? "ADDON_REQUESTED" : "ADDON_AVAILABLE", trialUsed };
}

/**
 * Daily: the next invoice a week before paid time runs out, and a note five days before a free month ends.
 * Owner-granted add-ons are never billed here.
 */
export async function runPurchaseAddonJobs({ now = new Date() } = {}) {
  const out = { renewed: 0, trialReminders: 0, errors: 0 };
  const due = await db.any(
    `select a.church_id, a.billing, a.paid_until from church_addons a
      where a.code='PURCHASE' and a.status='ACTIVE' and not a.owner_granted and a.paid_until is not null and a.paid_until < $1::timestamptz + interval '7 days'
        and not exists (select 1 from church_subscription_invoices i where i.church_id=a.church_id and i.kind='ADDON' and i.status='ISSUED')`,
    [now]
  ).catch((e) => (e?.code === "42P01" || e?.code === "42703" ? [] : Promise.reject(e)));
  for (const a of due) {
    try { await keepPurchase(a.church_id, { billing: a.billing }); out.renewed += 1; } catch (e) { out.errors += 1; console.error("[purchase-billing] renewal failed", a.church_id, e?.message || e); }
  }
  const ending = await db.any(
    `select a.church_id, a.trial_ends_at, c.name, c.contact_email,
            (select m.email from members m where m.church_id=a.church_id and lower(m.role)='admin' and coalesce(m.email,'')<>'' and m.deleted_at is null order by m.created_at limit 1) as admin_email
       from church_addons a join churches c on c.id=a.church_id
      where a.code='PURCHASE' and a.status='TRIAL' and a.trial_reminded_at is null and a.trial_ends_at between $1::timestamptz and $1::timestamptz + interval '5 days'`,
    [now]
  ).catch(() => []);
  for (const a of ending) {
    const to = a.admin_email || a.contact_email;
    try {
      if (to) {
        const mail = buildBrandedInfoEmail({
          subject: `Your free month of Purchase ends on ${day(a.trial_ends_at)}`,
          recipientName: "Church admin",
          headline: "Keep Purchase?",
          intro: `${a.name}'s free month of Purchase ends on ${day(a.trial_ends_at)}. To keep asking, quoting, approving and ordering on Churpay, keep it for R199 a month or R1 990 a year.`,
          statusPill: "Free month",
          details: [["Ends", day(a.trial_ends_at)], ["Then", "R199 a month, or R1 990 a year"]],
          notes: ["Keep it in the portal under Money › Purchase. If you do not, Purchase closes and everything you entered is kept."],
          actionLabel: "Open Purchase",
          actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/portal#giving/purchase`,
        });
        await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, idempotencyKey: `purchase-trial-ending-${a.church_id}` });
      }
      await db.none("update church_addons set trial_reminded_at=now() where church_id=$1 and code='PURCHASE'", [a.church_id]);
      out.trialReminders += 1;
    } catch (e) { out.errors += 1; console.error("[purchase-billing] trial reminder failed", a.church_id, e?.message || e); }
  }
  return out;
}
