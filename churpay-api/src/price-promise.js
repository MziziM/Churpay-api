// New prices (founder 2026-10-27: Growth R749, Church+ R2 249, members pay nothing on either). Churches that were
// told the old prices keep them for six months, then pay the new prices (founder 2026-10-27: "they should pay new
// prices next year after 6 months"; the founding price first proposed was dropped). A church is promised when it
// existed before the change, or applied before it and was approved later, or the owner promised it on its page (a
// lead that was quoted the old price).
//
// The promise is carried out through the subscription's own price override (price_cents + price_override_ends_at),
// which every bill, invoice, card plan and report already reads. syncPricePromises writes the right stage's price for
// the church's current plan; an override the owner set by hand is left alone until it ends.
import { db } from "./db.js";

export const PRICING_CHANGED_AT = new Date("2026-10-28T00:00:00+02:00");
export const OLD_PRICE_UNTIL = new Date("2027-04-30T23:59:59+02:00");

export const OLD_PRICE_CENTS = Object.freeze({
  GROWTH_MONTHLY: 49900,
  GROWTH_ANNUAL: 499900,
  CHURCH_PLUS_MONTHLY: 149900,
  CHURCH_PLUS_ANNUAL: 1499900,
});

/** Old prices chosen at approval run this long from the day of approval (founder 2026-12-02: "for a year"). */
export const APPROVAL_PROMISE_MONTHS = 12;

/** The last moment of the day twelve months after `from`, in South Africa: the promise's own end. */
export function approvalPromiseUntil(from = new Date(), months = APPROVAL_PROMISE_MONTHS) {
  const sa = new Date(new Date(from).getTime() + 2 * 3600e3);
  const end = new Date(Date.UTC(sa.getUTCFullYear(), sa.getUTCMonth() + months, sa.getUTCDate(), 23, 59, 59));
  return new Date(end.getTime() - 2 * 3600e3);
}

/**
 * Which part of the promise applies on a date: the old price, or none (the new price). A promise chosen at approval
 * carries its own end (`untilAt`); the ones made before end on 30 April 2027.
 */
export function promiseStage(now = new Date(), untilAt = null) {
  const until = untilAt ? new Date(untilAt) : OLD_PRICE_UNTIL;
  const t = new Date(now).getTime();
  if (t <= until.getTime()) return { stage: "OLD", until, prices: OLD_PRICE_CENTS };
  return null;
}

export function promisedPriceCents(planCode, now = new Date(), untilAt = null) {
  const s = promiseStage(now, untilAt);
  const cents = s ? s.prices[String(planCode || "").toUpperCase()] : null;
  return cents ? { cents, until: s.until, stage: s.stage } : null;
}

function sameTime(a, b) {
  if (!a || !b) return !a && !b;
  return new Date(a).getTime() === new Date(b).getTime();
}

/**
 * Write each promised church's price for its current plan onto its subscription. Skips a church whose subscription
 * carries the owner's own price that is still running (it is not the price this promise last wrote).
 */
export async function syncPricePromises({ churchId = null, now = new Date(), client = db } = {}) {
  const rows = await client.any(
    `select p.church_id, p.applied_cents, p.applied_until, p.until_at, s.plan_code, s.price_cents, s.price_override_ends_at
       from church_price_promises p join church_subscriptions s on s.church_id = p.church_id
      where ($1::uuid is null or p.church_id = $1::uuid)`,
    [churchId]
  );
  let changed = 0;
  for (const r of rows) {
    const want = promisedPriceCents(r.plan_code, now, r.until_at);
    if (!want) continue; // the promise has ended: the override it wrote has ended with it
    const current = r.price_cents == null ? null : Number(r.price_cents);
    // ours: the price this promise last wrote, or the old list price stored with no end (older subscriptions)
    const ours = current != null && ((current === Number(r.applied_cents) && sameTime(r.price_override_ends_at, r.applied_until))
      || (!r.price_override_ends_at && current === OLD_PRICE_CENTS[String(r.plan_code || "").toUpperCase()]));
    const ownerPriceRunning = current != null && !ours && (!r.price_override_ends_at || new Date(r.price_override_ends_at) >= new Date(now));
    if (ownerPriceRunning) continue;
    if (current === want.cents && sameTime(r.price_override_ends_at, want.until)) continue;
    await client.tx(async (t) => {
      await t.none(
        `update church_subscriptions set price_cents = $2, price_override_ends_at = $3, price_override_cycle_limit = null, updated_at = now()
          where church_id = $1`,
        [r.church_id, want.cents, want.until]
      );
      await t.none(
        "update church_price_promises set applied_cents = $2, applied_until = $3, applied_stage = $4, updated_at = now() where church_id = $1",
        [r.church_id, want.cents, want.until, want.stage]
      );
    });
    changed += 1;
  }
  return { checked: rows.length, changed };
}

/**
 * Promise a church the old prices (approval of a request sent before the change, the owner's button, or the owner's
 * choice at approval). `untilAt` gives the promise its own end; without it the promise ends on 30 April 2027.
 */
export async function promiseOldPrice(churchId, { source = "OWNER", note = null, actor = null, untilAt = null, client = db } = {}) {
  await client.none(
    `insert into church_price_promises (church_id, source, note, created_by, until_at) values ($1, $2, $3, $4, $5)
     on conflict (church_id) do nothing`,
    [churchId, source, note, actor, untilAt]
  );
  return syncPricePromises({ churchId, client });
}

/** At approval, the owner's choice: the old prices for twelve months from today, then the new prices. */
export async function promiseOldPriceForAYear(churchId, { actor = null, now = new Date(), client = db } = {}) {
  return promiseOldPrice(churchId, {
    source: "APPROVAL", note: "Chosen at approval: the old prices for 12 months", actor, untilAt: approvalPromiseUntil(now), client,
  });
}

/** At approval: a church that applied before the prices changed keeps the old prices. */
export async function promiseOldPriceIfAppliedBefore(churchId, { client = db } = {}) {
  const req = await client.oneOrNone(
    "select created_at from church_onboarding_requests where approved_church_id = $1 order by created_at limit 1",
    [churchId]
  );
  if (!req?.created_at || new Date(req.created_at) >= PRICING_CHANGED_AT) return null;
  return promiseOldPrice(churchId, { source: "APPLIED_BEFORE", note: "Applied before the prices changed", client });
}

export async function loadPricePromise(churchId, { client = db } = {}) {
  const row = await client.oneOrNone("select * from church_price_promises where church_id = $1", [churchId]);
  if (!row) return null;
  const s = promiseStage(new Date(), row.until_at);
  return {
    source: row.source,
    note: row.note,
    createdAt: row.created_at,
    stage: s?.stage || "ENDED",
    oldUntil: (row.until_at ? new Date(row.until_at) : OLD_PRICE_UNTIL).toISOString(),
  };
}

// ── The notice before the old price ends (founder 2026-10-27: "yes schedule the reminder") ─────────────────────────────
// The terms promise 30 days' notice of a price increase. From 1 March 2027 each church still on the old price gets one
// email with its own new price from 1 May 2027; Churpay's owner gets one list, with the churches paying by card whose
// Paystack subscription must be moved to the new amount (it renews at a fixed amount). Sent once (notice_sent_at).
export const PRICE_NOTICE_FROM = new Date("2027-03-01T08:00:00+02:00");
const PLAN_WORDS = { GROWTH_MONTHLY: "Growth, monthly", GROWTH_ANNUAL: "Growth, annual", CHURCH_PLUS_MONTHLY: "Church+, monthly", CHURCH_PLUS_ANNUAL: "Church+, annual" };
const rand = (cents) => { const [whole, dec] = (Math.round(Number(cents)) / 100).toFixed(2).split("."); return `R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${dec}`; };

export function priceNoticeDue(now = new Date()) {
  const t = new Date(now).getTime();
  return t >= PRICE_NOTICE_FROM.getTime() && t <= OLD_PRICE_UNTIL.getTime();
}

// A promise with its own end (chosen at approval) gets the same notice 30 days before its own end.
export const PRICE_NOTICE_DAYS = 30;
const SA_DAY = (d) => new Date(new Date(d).getTime() + 2 * 3600e3);
const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
/** "30 April 2027" for the South African day of `d`. */
export function dayWords(d) { const x = SA_DAY(d); return `${x.getUTCDate()} ${MONTHS[x.getUTCMonth()]} ${x.getUTCFullYear()}`; }
/** The day after the promise ends, when the new price starts: "1 May 2027". */
export function newPriceFromWords(until) { return dayWords(new Date(new Date(until).getTime() + 1000)); }

export async function sendPriceChangeNotices({ now = new Date(), client = db, limit = 500 } = {}) {
  // due 30 days before a promise's own end; the promises made before 2 December 2026 from 1 March 2027, as planned
  const [{ sendEmail }, { buildBrandedInfoEmail }, { PLAN_PRICE_CENTS }] = await Promise.all([
    import("./email-delivery.js"), import("./email-branding.js"), import("./plan-prices.js"),
  ]);
  const rows = await client.any(
    `select p.church_id, c.name as church_name, s.plan_code, s.price_cents, s.provider, s.provider_subscription_id, p.source,
            coalesce(p.until_at, $2::timestamptz) as until_at,
            (select m.email from members m where m.church_id = s.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_email,
            (select m.full_name from members m where m.church_id = s.church_id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_name
       from church_price_promises p
       join church_subscriptions s on s.church_id = p.church_id
       join churches c on c.id = p.church_id
      where p.notice_sent_at is null and coalesce(c.is_demo, false) = false
        and s.status in ('ACTIVE', 'TRIALING', 'PAST_DUE', 'GRACE')
        and s.price_cents = p.applied_cents
        and $3::timestamptz >= coalesce(p.until_at - make_interval(days => $4), $5::timestamptz)
        and $3::timestamptz <= coalesce(p.until_at, $2::timestamptz)
      order by c.name limit $1`,
    [limit, OLD_PRICE_UNTIL, new Date(now), PRICE_NOTICE_DAYS, PRICE_NOTICE_FROM]
  );
  const result = { checked: rows.length, sent: 0, noEmail: 0, failed: 0 };
  const listed = [];
  for (const r of rows) {
    const code = String(r.plan_code || "").toUpperCase();
    const next = PLAN_PRICE_CENTS[code];
    if (!next) continue;
    const per = /ANNUAL/.test(code) ? "a year" : "a month";
    const card = String(r.provider || "").toLowerCase() === "paystack" && String(r.provider_subscription_id || "").startsWith("SUB_");
    const until = dayWords(r.until_at), from = newPriceFromWords(r.until_at);
    // a church that joined after the change was quoted the old price before it joined; the rest had it before October
    const kept = r.source === "APPROVAL" ? `${r.church_name} has had the price it was quoted before the prices changed` : `Since October 2026 your members have given without a Churpay fee, and ${r.church_name} has kept the price it had before`;
    try {
      if (r.admin_email) {
        const message = buildBrandedInfoEmail({
          subject: `Your Churpay price from ${from}`,
          recipientName: r.admin_name || "Church admin",
          headline: `Your price from ${from}`,
          intro: `${kept}. That price ends on ${until}. From ${from} ${PLAN_WORDS[code] || "your plan"} is ${rand(next)} ${per}.`,
          statusPill: "PRICE NOTICE",
          details: [["Church", r.church_name], ["Plan", PLAN_WORDS[code] || code], [`Until ${until}`, `${rand(r.price_cents)} ${per}`], [`From ${from}`, `${rand(next)} ${per}`]],
          notes: [
            "Members keep giving without a Churpay fee. Paystack's card fee still comes off each payout, and members can choose to add it.",
            card ? `You pay by card: the new amount is charged from your first renewal after ${until}.` : `Your invoices from ${from} show the new amount.`,
            "Questions? Reply to this email or WhatsApp us on 060 870 6840.",
          ],
        });
        await sendEmail({ to: r.admin_email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `EMAIL:PRICE_NOTICE:${r.church_id}:${new Date(r.until_at).toISOString().slice(0, 10)}` });
        result.sent += 1;
      } else {
        result.noEmail += 1;
      }
      await client.none("update church_price_promises set notice_sent_at = now(), updated_at = now() where church_id = $1", [r.church_id]);
      listed.push(`${r.church_name}: ${rand(r.price_cents)} → ${rand(next)} ${per} from ${from}${card ? " · CARD: move the Paystack subscription" : ""}${r.admin_email ? "" : " · NO ADMIN EMAIL, not told"}`);
    } catch (err) {
      result.failed += 1;
      console.error("[price-notice] failed", { churchId: r.church_id, error: err?.message || err });
    }
  }
  if (listed.length) {
    const owners = String(process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "super@churpay.com")
      .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
    const note = buildBrandedInfoEmail({
      subject: `Price notices sent to ${listed.length} church${listed.length === 1 ? "" : "es"}`,
      recipientName: "Churpay",
      headline: "Old prices are ending",
      intro: "These churches were told their new price and the day it starts. Churches paying by card renew at a fixed amount in Paystack: move each one to the new amount from its page in the owner portal before its first renewal after that day.",
      statusPill: "PRICE NOTICE",
      details: listed.map((line, i) => [`${i + 1}`, line]),
      notes: [],
    });
    for (const owner of owners) await sendEmail({ to: owner, subject: note.subject, text: note.text, html: note.html, idempotencyKey: `EMAIL:PRICE_NOTICE_2027:owner:${owner}:${listed.length}` }).catch(() => {});
  }
  return result;
}

// ── A year more on the old price (founder 2026-12-08: "i want to be able to give these churches a year and as i do
// that it must send them an email telling them that") ───────────────────────────────────────────────────────────────
// From the church's page (Price › Old price for a year): the old price runs twelve months from the day the church
// starts paying (founder 2026-12-08: "their subscription will be starting in january 2027 it should be until january
// 2028"): the end of its free period when that is still ahead, otherwise today. A promise already running longer is
// never shortened. The notice that the old price is ending is sent again before the new end. The admin gets an email.
export async function oldPriceYearUntil(churchId, { now = new Date(), client = db } = {}) {
  const row = await client.oneOrNone("select until_at from church_price_promises where church_id = $1", [churchId]);
  const sub = await client.oneOrNone("select trial_ends_at from church_subscriptions where church_id = $1", [churchId]);
  const t = new Date(now).getTime();
  const paysFrom = sub?.trial_ends_at && new Date(sub.trial_ends_at).getTime() > t ? new Date(sub.trial_ends_at) : new Date(now);
  const currentEnd = row ? new Date(row.until_at || OLD_PRICE_UNTIL) : null;
  let untilAt = approvalPromiseUntil(paysFrom, 12);
  if (currentEnd && currentEnd.getTime() > untilAt.getTime()) untilAt = currentEnd;
  return { row, currentEnd, paysFrom, untilAt };
}

export async function extendOldPriceByAYear(churchId, { actor = null, note = null, now = new Date(), client = db, send = true } = {}) {
  const { row, currentEnd, untilAt } = await oldPriceYearUntil(churchId, { now, client });
  const why = String(note || "").trim().slice(0, 300) || "Given by Churpay: the old price for a year";
  if (row) {
    await client.none(
      `update church_price_promises set until_at = $2, notice_sent_at = null,
              note = left(concat_ws(' · ', nullif(note, ''), $3::text), 500), updated_at = now() where church_id = $1`,
      [churchId, untilAt, `${why} (to ${dayWords(untilAt)})`]
    );
  } else {
    await client.none(
      `insert into church_price_promises (church_id, source, note, created_by, until_at) values ($1, 'OWNER', $2, $3, $4)`,
      [churchId, `${why} (to ${dayWords(untilAt)})`, actor, untilAt]
    );
  }
  await syncPricePromises({ churchId, now, client });
  const email = send ? await sendOldPriceYearEmail(churchId, { untilAt, client }) : { sent: false, reason: "not sent" };
  return { untilAt: untilAt.toISOString(), untilWords: dayWords(untilAt), previousUntil: currentEnd ? currentEnd.toISOString() : null, email };
}

async function sendOldPriceYearEmail(churchId, { untilAt, client = db } = {}) {
  const r = await client.oneOrNone(
    `select c.name as church_name, coalesce(c.is_demo, false) as is_demo, s.plan_code,
            (select m.email from members m where m.church_id = c.id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_email,
            (select m.full_name from members m where m.church_id = c.id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_name
       from churches c left join church_subscriptions s on s.church_id = c.id where c.id = $1`,
    [churchId]
  );
  if (!r) return { sent: false, reason: "church not found" };
  if (r.is_demo) return { sent: false, reason: "demo church" };
  if (!r.admin_email) return { sent: false, reason: "no admin email" };
  const [{ sendEmail }, { buildBrandedInfoEmail }] = await Promise.all([import("./email-delivery.js"), import("./email-branding.js")]);
  const code = String(r.plan_code || "").toUpperCase();
  const old = OLD_PRICE_CENTS[code];
  const per = /ANNUAL/.test(code) ? "a year" : "a month";
  const until = dayWords(untilAt);
  const message = buildBrandedInfoEmail({
    subject: `${r.church_name} keeps its Churpay price until ${until}`,
    recipientName: r.admin_name || "Church admin",
    headline: `Your price stays the same until ${until}`,
    intro: `Churpay has given ${r.church_name} a year on the price you were quoted. ${old ? `${PLAN_WORDS[code] || "Your plan"} stays ${rand(old)} ${per}` : "Your plan stays at the old price"} until ${until}. You do not need to do anything.`,
    statusPill: "A YEAR MORE",
    details: [["Church", r.church_name], ...(old ? [["Plan", PLAN_WORDS[code] || code], ["Price", `${rand(old)} ${per}`]] : []), ["Until", until]],
    notes: [
      "We will email you 30 days before this price ends, with the price after it.",
      "Members keep giving without a Churpay fee.",
      "Questions? Reply to this email or WhatsApp us on 060 870 6840.",
    ],
  });
  await sendEmail({ to: r.admin_email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `EMAIL:PRICE_YEAR:${churchId}:${new Date(untilAt).toISOString().slice(0, 10)}` });
  return { sent: true, to: r.admin_email };
}
