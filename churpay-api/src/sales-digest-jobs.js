// The sales team's morning email: what is due today, what has slipped, what arrived overnight. One per person per
// day (sales_digest_log), sent at DIGEST hour church time by the worker. Quiet days send nothing.
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { sendProviderSms, smsEnabled } from "./messaging-router.js";
import { resolveTwilioContentSid, sendWhatsAppContentViaTwilio } from "./messaging-twilio.js";
import { churchHealth } from "./sales-church-health.js";
import { planFirstStepsForEveryone, leadScore } from "./routes.super-sales.js";
import { balanceRepWeek, notifyRep, DAY_CAP } from "./sales-rep-tools.js";
import { repReview, salesReps, lastWeekKey, reviewEmailRows } from "./sales-rep-review.js";
import { buildLeadHealth, LEAK_KINDS } from "./sales-lead-health.js";

const TZ = "Africa/Johannesburg";
const portalBase = () => String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
const when = (v) => (v ? new Date(v).toLocaleTimeString("en-ZA", { timeZone: TZ, hour: "2-digit", minute: "2-digit", hour12: false }) : "");
const day = (v) => (v ? new Date(v).toLocaleDateString("en-ZA", { timeZone: TZ, day: "numeric", month: "short" }) : "");
const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;

export async function buildSalesDigest(recipient) {
  const isOwner = !recipient.canSignIn;
  const scope = isOwner ? "" : "and lower(l.owner_email) = lower($1)";
  const params = isOwner ? [] : [recipient.email];
  const open = `l.stage not in ('WON','LOST')`;
  const [due, overdue, fresh, unowned] = await Promise.all([
    db.manyOrNone(`select l.church_name as church, l.next_step as step, l.next_step_at as at, l.stage from sales_leads l where ${open} and (l.next_step_at at time zone '${TZ}')::date = (now() at time zone '${TZ}')::date ${scope} order by l.next_step_at`, params),
    db.manyOrNone(`select l.church_name as church, l.next_step as step, l.next_step_at as at, l.stage from sales_leads l where ${open} and l.next_step_at < date_trunc('day', now() at time zone '${TZ}') at time zone '${TZ}' ${scope} order by l.next_step_at limit 8`, params),
    db.manyOrNone(`select l.church_name as church, l.source, l.stage, l.created_at as at from sales_leads l where l.created_at >= now() - interval '1 day' ${scope} order by l.created_at desc limit 8`, params),
    isOwner ? db.manyOrNone(`select l.church_name as church, l.source, l.created_at as at from sales_leads l where ${open} and l.owner_email is null order by l.created_at desc limit 8`) : Promise.resolve([]),
  ]);
  // after the sale: a church that went quiet, or one that signed two weeks ago and has not taken a gift
  const health = await churchHealth(db, isOwner ? "true" : "lower(l.owner_email) = lower($1)", params).catch(() => []);
  const stopped = health.filter((h) => h.status.key === "STOPPED").slice(0, 8);
  const notLive = health.filter((h) => (h.status.key === "NOT_LIVE" || h.status.key === "NO_PAYSTACK") && h.approvedAt && Date.now() - new Date(h.approvedAt).getTime() > 14 * 864e5).slice(0, 8);
  // churches waiting in Found (founder 2026-10-17: given to a rep, who chooses when to start): the rep's own, or all for the owner
  const found = await db.oneOrNone(
    `select count(*)::int as n, min(coalesce(f.given_at, f.created_at)) as oldest from sales_found f where f.status in ('WAITING','FAILED')
       ${isOwner ? "and not exists (select 1 from super_admin_credentials c where lower(c.email) = lower(f.owner_email) and upper(coalesce(c.super_role, '')) = 'SALES')" /* the owner's own; reps' are in their emails */
         : "and (lower(f.owner_email) = lower($1) or (f.owner_email is null and lower(f.created_by) = lower($1)))"}`, params).catch(() => null);
  const foundN = found?.n || 0;
  const foundDays = foundN && found.oldest ? Math.floor((Date.now() - new Date(found.oldest).getTime()) / 864e5) : 0;
  const items = due.length + overdue.length + fresh.length + unowned.length + stopped.length + notLive.length + foundN;
  if (!items) return null;

  const rows = [];
  due.forEach((r) => rows.push([`Due today · ${r.church}`, `${r.step || "Next step"}${r.at ? " · " + when(r.at) : ""}`]));
  overdue.forEach((r) => rows.push([`Overdue · ${r.church}`, `${r.step || "Next step"} · was ${day(r.at)}`]));
  fresh.forEach((r) => rows.push([`New · ${r.church}`, `${String(r.source || "").replace(/_/g, " ").toLowerCase()} · ${r.stage.toLowerCase()}`]));
  unowned.forEach((r) => rows.push([`Nobody owns · ${r.church}`, `${String(r.source || "").replace(/_/g, " ").toLowerCase()} · ${day(r.at)}`]));
  if (foundN) rows.push([`Found · ${plural(foundN, "church", "churches")} waiting`, `${foundDays >= 2 ? `oldest ${foundDays} days · ` : ""}check them, then move them to the pipeline on the day you choose`]);
  stopped.forEach((h) => rows.push([`Stopped giving · ${h.churchName}`, `last online gift ${day(h.lastGiftAt)}${isOwner && h.ownerName ? " · " + h.ownerName : ""} · call the pastor this week`]));
  notLive.forEach((h) => rows.push([`Not live yet · ${h.churchName}`, `${h.status.key === "NO_PAYSTACK" ? "Paystack not connected" : "no online gift yet"}${isOwner && h.ownerName ? " · " + h.ownerName : ""}`]));

  const headline = stopped.length && !due.length ? `${plural(stopped.length, "church has", "churches have")} stopped giving` : due.length ? `${plural(due.length, "step", "steps")} due today` : overdue.length ? `${plural(overdue.length, "step has", "steps have")} slipped` : fresh.length + unowned.length ? `${plural(fresh.length + unowned.length, "new lead", "new leads")}` : notLive.length ? `${plural(notLive.length, "church is", "churches are")} not live yet` : `${plural(foundN, "church", "churches")} waiting in Found`;
  const intro = [
    due.length ? `${plural(due.length, "step", "steps")} due today` : null,
    overdue.length ? `${plural(overdue.length, "overdue", "overdue")}` : null,
    fresh.length ? `${plural(fresh.length, "new lead", "new leads")} since yesterday` : null,
    unowned.length ? `${plural(unowned.length, "lead", "leads")} with no rep` : null,
    stopped.length ? `${plural(stopped.length, "church has", "churches have")} stopped giving` : null,
    notLive.length ? `${plural(notLive.length, "church is", "churches are")} not live yet` : null,
    foundN ? `${plural(foundN, "church", "churches")} waiting in Found` : null,
  ].filter(Boolean).join(" · ") + ".";
  const path = isOwner ? "/super/portal#crm/pipeline" : "/super/sales";
  // the phone nudge only speaks of what needs doing today: due steps and slipped ones
  const sms = due.length + overdue.length
    ? { summary: [due.length ? `${plural(due.length, "step", "steps")} due today` : null, overdue.length ? `${overdue.length} overdue` : null].filter(Boolean).join(", "), link: `${portalBase().replace(/^https?:\/\//, "")}${path}` }
    : null;
  return {
    items,
    sms,
    mail: buildBrandedInfoEmail({
      subject: `Your pipeline today · ${headline}`,
      recipientName: String(recipient.fullName || "").split(" ")[0] || "there",
      headline: "Your pipeline today",
      intro,
      statusPill: "SALES · " + new Date().toLocaleDateString("en-ZA", { timeZone: TZ, weekday: "long" }).toUpperCase(),
      details: rows.slice(0, 24),
      notes: ["Log each call, visit or WhatsApp on the lead and it sets the next step in the same move."],
      actionLabel: "Open the pipeline",
      actionUrl: `${portalBase()}${path}`,
      webBaseUrl: "https://churpay.com",
    }),
  };
}

// every rep's coming days, balanced each morning; the rep is told what moved, in one notification
async function balanceEveryone() {
  const reps = await db.any(`select distinct lower(owner_email) as email from sales_leads where owner_email is not null and next_step_at >= now() and stage <> 'LOST'`);
  let moved = 0;
  for (const r of reps) {
    const moves = await balanceRepWeek(db, r.email, { score: (l) => leadScore(l) || 0 });
    if (!moves.length) continue;
    moved += moves.length;
    const days = [...new Set(moves.map((m) => new Date(m.from).toLocaleDateString("en-ZA", { timeZone: TZ, weekday: "short", day: "numeric", month: "short" })))];
    await notifyRep(db, { to: r.email, kind: "CALENDAR", title: `${moves.length} step${moves.length === 1 ? "" : "s"} moved to keep each day to ${DAY_CAP} calls and messages`,
      body: `From ${days.join(", ")}. Demos, visits and churches in Demo or marked promising stayed; the rest went to the next day with room.` });
  }
  return moved;
}

export async function runSalesDailyDigest() {
  if (["0", "false", "no", "off"].includes(String(process.env.SALES_DIGEST_ENABLED || "true").toLowerCase())) return { ok: true, skipped: true, sent: 0 };
  let recipients = [];
  try {
    recipients = await db.manyOrNone(
      `select lower(r.email) as email, r.full_name as "fullName", r.phone, coalesce(r.digest_sms_enabled, true) as "smsEnabled",
              exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES') as "canSignIn"
       from sales_reps r where r.active and r.digest_enabled`
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, reason: "not_migrated", sent: 0 };
    throw err;
  }
  // churches with nothing planned get a first step before the digest is built, so the digest already lists them
  const planned = await planFirstStepsForEveryone().catch((err) => { console.error("[sales-digest] plan first steps", err?.message || err); return 0; });
  // a day a rep can do (founder 2026-10-25: days of 40 steps): at most 20 calls and messages a day, the rest moved on
  const balanced = await balanceEveryone().catch((err) => { console.error("[sales-digest] balance days", err?.message || err); return 0; });
  let sent = 0;
  let smsSent = 0;
  for (const recipient of recipients) {
    const claimed = await db.oneOrNone(
      `insert into sales_digest_log (recipient_email, digest_date, items) values ($1, (now() at time zone '${TZ}')::date, 0)
       on conflict (lower(recipient_email), digest_date) do nothing returning id`,
      [recipient.email]
    );
    if (!claimed) continue;
    try {
      let digest;
      try {
        digest = await buildSalesDigest(recipient);
        if (!digest) continue;
        await sendEmail({ to: recipient.email, ...digest.mail, idempotencyKey: `sales-digest:${recipient.email}:${claimed.id}` });
      } catch (err) {
        // the email did not go: give the day back so the next run tries again instead of the rep getting nothing
        await db.none(`delete from sales_digest_log where id = $1`, [claimed.id]).catch(() => {});
        throw err;
      }
      await db.none(`update sales_digest_log set items = $2 where id = $1`, [claimed.id, digest.items]);
      sent += 1;
      // A message to the same person when something is due: a rep in the field sees it before an email. WhatsApp
      // first (the template was approved 2026-09-23); an SMS, four times the cost, only when WhatsApp did not go.
      if (digest.sms && recipient.smsEnabled && recipient.phone && !["0", "false", "no", "off"].includes(String(process.env.SALES_DIGEST_SMS_ENABLED || "true").toLowerCase())) {
        const vars = { firstName: String(recipient.fullName || "").split(" ")[0] || "there", ...digest.sms };
        let result = { ok: false };
        if (resolveTwilioContentSid("sales_pipeline_reminder")) {
          result = await sendWhatsAppContentViaTwilio({ to: recipient.phone, templateKey: "sales_pipeline_reminder", vars }).catch((err) => ({ ok: false, error: err?.message }));
        }
        // SMS only while it is switched on (off since 2026-09-29); with WhatsApp not set up either, the email is enough
        if (!result?.ok && smsEnabled()) result = await sendProviderSms({ to: recipient.phone, templateKey: "sales_pipeline_reminder", vars }).catch((err) => ({ ok: false, error: err?.message }));
        if (result?.ok) { smsSent += 1; await db.none(`update sales_digest_log set sms_sent = true where id = $1`, [claimed.id]); }
        else if (result?.error && !result?.skipped) console.error("[sales-digest] message failed for", recipient.email, result.error);
      }
    } catch (err) {
      console.error("[sales-digest] failed for", recipient.email, err?.message || err);
    }
  }
  return { ok: true, planned, balanced, sent, smsSent, recipients: recipients.length };
}

// The owner's Monday Lead health email (founder 2026-10-17: 'can we get reports of where we need to improve'): the
// leaks by kind with the first churches named, who has too much, speed to first contact, calls answered and what is
// missing. Monday 07:30, once (claimed in sales_digest_log under "health:<email>").
export async function buildLeadHealthEmail(recipient, health) {
  const h = health || (await buildLeadHealth(db, {}));
  const names = (list) => list.slice(0, 3).map((l) => l.churchName).join(", ") + (list.length > 3 ? ` and ${list.length - 3} more` : "");
  const rows = [];
  for (const [key, label] of LEAK_KINDS) {
    const list = h.leaks[key] || [];
    rows.push([`${label} · ${list.length}`, list.length ? names(list) : "None"]);
  }
  const pct = (a, b) => (b ? `${Math.round((a / b) * 100)}%` : "—");
  const c = h.cohort;
  rows.push(["Last 90 days", `${c.added} added → ${c.tried} tried (${pct(c.tried, c.added)}) → ${c.demo} demo → ${c.won} won`]);
  const added = h.speed.bySource.reduce((n, x) => n + x.leads, 0), fast = h.speed.bySource.reduce((n, x) => n + x.within48h, 0);
  rows.push(["First contact in 48 hours", `${pct(fast, added)} of churches added in 90 days`]);
  for (const p of h.pickup) rows.push([`Calls answered · ${p.rep}`, `${p.reached} of ${p.calls} (${p.rate}%) in 30 days`]);
  for (const x of h.capacity) rows.push([`${x.overloaded ? "Too many · " : ""}${x.rep}`, `${x.open} open · ${x.dueWeek} steps due this week · ${x.doneWeek} done last week`]);
  const g = h.gaps;
  rows.push(["Missing information", `size ${g.noSize}, plan interest ${g.unsureInterest}, phone and email ${g.noContact}, province ${g.noRegion} (of ${g.open} open)`]);
  const leaks = Object.values(h.leakCount).reduce((n, v) => n + v, 0);
  const overloaded = h.capacity.filter((x) => x.overloaded).map((x) => x.rep.split(" ")[0]);
  const intro = [leaks ? `${plural(leaks, "church needs", "churches need")} attention` : "Nothing is leaking", overloaded.length ? `${overloaded.join(" and ")} ${overloaded.length === 1 ? "has" : "have"} more than they can work` : null].filter(Boolean).join(" · ") + ".";
  return buildBrandedInfoEmail({
    subject: `Lead health · ${leaks ? plural(leaks, "church", "churches") + " to fix" : "nothing leaking"}`,
    recipientName: String(recipient.fullName || "").split(" ")[0] || "there",
    headline: "Lead health this week",
    intro,
    statusPill: "SALES · MONDAY",
    details: rows.slice(0, 30),
    notes: ["Every open church should have a rep, a next step and a recent try. The full list, by name, is on CRM › Pipeline › Lead health."],
    actionLabel: "Open Lead health",
    actionUrl: `${portalBase()}/super/portal#crm/pipeline`,
    webBaseUrl: "https://churpay.com",
  });
}

export async function runLeadHealthWeekly({ force = false } = {}) {
  const day = new Date().toLocaleDateString("en-ZA", { timeZone: TZ, weekday: "long" });
  if (!force && day !== "Monday") return { ok: true, skipped: true, sent: 0 };
  const owners = await db.manyOrNone(
    `select lower(r.email) as email, r.full_name as "fullName" from sales_reps r
      where r.active and r.digest_enabled and not exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`).catch(() => []);
  if (!owners.length) return { ok: true, sent: 0 };
  const health = await buildLeadHealth(db, {});
  let sent = 0;
  for (const o of owners) {
    const claimed = await db.oneOrNone(
      `insert into sales_digest_log (recipient_email, digest_date, items) values ($1, (now() at time zone '${TZ}')::date, $2)
       on conflict (lower(recipient_email), digest_date) do nothing returning id`, [`health:${o.email}`, Object.values(health.leakCount).reduce((n, v) => n + v, 0)]);
    if (!claimed) continue;
    await sendEmail({ to: o.email, ...(await buildLeadHealthEmail(o, health)), idempotencyKey: `lead-health:${o.email}:${claimed.id}` });
    sent += 1;
  }
  return { ok: true, sent };
}

// Every Monday 07:15 (founder 2026-10-25: 'yes build it'): each sales rep gets their last week, and the owner the team's,
// with CHUR AI's reading and three moves for the week. Once a Monday each (claimed in sales_digest_log as review:<email>).
export async function runRepReviewWeekly({ force = false, now = new Date() } = {}) {
  const day = now.toLocaleDateString("en-ZA", { timeZone: TZ, weekday: "long" });
  if (!force && day !== "Monday") return { ok: true, skipped: true, sent: 0 };
  const period = lastWeekKey(now);
  const reps = await salesReps(db).catch(() => []);
  const owners = await db.manyOrNone(
    `select lower(r.email) as email, r.full_name as "fullName" from sales_reps r
      where r.active and r.digest_enabled and not exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`).catch(() => []);
  const people = [...reps.map((r) => ({ email: r.email, fullName: r.name, rep: r.email })), ...owners.map((o) => ({ email: o.email, fullName: o.fullName, rep: null }))];
  let sent = 0;
  const written = new Map(); // the team's review is written once and sent to every owner
  for (const person of people) {
    const claimed = await db.oneOrNone(
      `insert into sales_digest_log (recipient_email, digest_date, items) values ($1, (now() at time zone '${TZ}')::date, 0)
       on conflict (lower(recipient_email), digest_date) do nothing returning id`, [`review:${person.email}`]);
    if (!claimed) continue;
    try {
      const key = person.rep || "";
      if (!written.has(key)) written.set(key, await repReview(db, { periodKey: period, repEmail: person.rep, write: true, actor: "system" }));
      const review = written.get(key);
      const n = review.numbers;
      const first = String(person.fullName || "").split(" ")[0] || "there";
      const rows = reviewEmailRows(n);
      if (!person.rep) for (const r of review.perRep) rows.push([r.name, `${r.entries} entries · calls ${r.callRate ?? "—"}% · ${r.demosBooked} demos booked, ${r.demosDone} done · ${r.signingUp} signing up`]);
      const reading = review.reading;
      await sendEmail({ to: person.email, idempotencyKey: `rep-review:${person.email}:${claimed.id}`, ...buildBrandedInfoEmail({
        subject: person.rep ? `Your week · ${n.period.label}` : `The team's week · ${n.period.label}`,
        recipientName: first,
        headline: person.rep ? "Your week in the CRM" : "The team's week in the CRM",
        intro: reading?.said || `${n.effort.entries} entries, ${n.demos.booked} demos booked and ${n.result.signingUp} churches signing up.`,
        statusPill: "SALES · MONDAY",
        details: rows.slice(0, 24),
        notes: [...(reading?.week || []).map((w) => `This week: ${w}`), ...(reading?.workOn || []).slice(0, 2).map((w) => `Work on: ${w}`)].slice(0, 6),
        actionLabel: "Open Coaching",
        actionUrl: `${portalBase()}${person.rep ? "/super/sales" : "/super/portal#crm/activity"}`,
        webBaseUrl: "https://churpay.com",
      }) });
      sent += 1;
    } catch (err) {
      await db.none(`delete from sales_digest_log where id = $1`, [claimed.id]).catch(() => {});
      console.error("[rep-review] failed for", person.email, err?.message || err);
    }
  }
  return { ok: true, sent, period };
}
