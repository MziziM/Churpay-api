// The owner's ops reports, run by the workers on Churpay's own servers (founder 2026-10-05: "move them to cloud" →
// "on Churpay's own servers"). Three emails, read-only by design: they never change data, restart or message churches.
//   daily   07:00  morning health: errors, payouts, messages, webhooks, server room
//   sunday  07/09/11/13 on Sundays: check-ins, children, cash counts, problems as they happen
//   weekly  Monday 08:00: sign-ups and what each still lacks, giving, payouts, plans, CRM, "waiting for you"
// Each report is sent once per slot even with several worker processes: a row in ops_report_log claims the slot.
import fs from "node:fs/promises";
import { db } from "./db.js";
import { onboardingReadiness } from "./onboarding-checks.js";

const TZ = "Africa/Johannesburg";
const NOT_DEMO = "(select id from churches where coalesce(is_demo, false) = true)";
// church giving only: event tickets and Churpay's own plan payments are not gifts
const GIFT_SOURCE_SQL = `upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) not in ('EVENT_TICKET', 'CHURPAY_GROWTH_SUBSCRIPTION')`;
const GIFT_OK_SQL = `upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED', 'COMPLETED')`;

export const money = (n) => {
  const v = Number(n || 0);
  const [r, c] = Math.abs(v).toFixed(2).split(".");
  return `${v < 0 ? "-" : ""}R${r.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${c}`;
};
const plural = (n, one, many = `${one}s`) => `${n} ${Number(n) === 1 ? one : many}`;
const clip = (s, n) => { const t = String(s || "").replace(/\s+/g, " ").trim(); return t.length > n ? `${t.slice(0, n - 1)}…` : t; };
const safe = async (fn, fallback) => { try { return await fn(); } catch (err) { if (err?.code === "42P01" || err?.code === "42703") return fallback; throw err; } };

export function sastParts(date = new Date()) {
  const parts = Object.fromEntries(new Intl.DateTimeFormat("en-ZA", { timeZone: TZ, year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", weekday: "short", hourCycle: "h23" })
    .formatToParts(date).map((p) => [p.type, p.value]));
  const day = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"].indexOf(String(parts.weekday).slice(0, 3));
  return { date: `${parts.year}-${parts.month}-${parts.day}`, hour: Number(parts.hour), day };
}

/* ---------------- daily: morning health ---------------- */
export async function buildDailyHealth() {
  const problems = [];
  const errors = await safe(() => db.manyOrNone(
    `select tag, message, occurrences, route from app_error_events
      where resolved_at is null and last_seen_at > now() - interval '24 hours'
      order by last_seen_at desc limit 8`), []);
  for (const e of errors) problems.push(`Error: ${clip(e.tag || "error", 60)}, ${clip(e.message, 90)} (${plural(e.occurrences, "time")})`);
  const failedPayouts = await safe(() => db.manyOrNone(
    `select c.name, p.net_to_church_amount as amount, p.failure_reason as reason from church_payouts p join churches c on c.id = p.church_id
      where upper(p.status) = 'FAILED' and p.created_at > now() - interval '7 days' and p.church_id not in ${NOT_DEMO} order by p.created_at desc limit 5`), []);
  for (const p of failedPayouts) problems.push(`Payout failed: ${p.name}, ${money(p.amount)}${p.reason ? `, ${clip(p.reason, 60)}` : ""}`);
  const stuckPayouts = await safe(() => db.manyOrNone(
    `select c.name, p.net_to_church_amount as amount, p.status from church_payouts p join churches c on c.id = p.church_id
      where upper(p.status) not in ('SUCCESS', 'FAILED', 'REVERSED', 'REPLACED') and p.created_at < now() - interval '3 days' and p.church_id not in ${NOT_DEMO} limit 5`), []);
  for (const p of stuckPayouts) problems.push(`Payout stuck for 3+ days: ${p.name}, ${money(p.amount)} (${String(p.status).toLowerCase()})`);
  const outbox = await safe(() => db.manyOrNone(
    `select channel, count(*)::int as n, max(last_error) as err from notification_outbox
      where upper(status) = 'FAILED' and updated_at > now() - interval '24 hours' group by channel`), []);
  for (const o of outbox) if (o.n >= 5) problems.push(`${o.n} ${String(o.channel).toLowerCase()} messages did not send${o.err ? `: ${clip(o.err, 70)}` : ""}`);
  const webhooks = await safe(() => db.one(`select count(*)::int as n from webhook_inbox where upper(status) = 'FAILED' and updated_at > now() - interval '24 hours'`), { n: 0 });
  if (webhooks.n) problems.push(`${plural(webhooks.n, "payment notice")} from Paystack could not be processed`);
  const incidents = await safe(() => db.one(`select count(*)::int as n from webhook_alert_incidents where resolved_at is null`), { n: 0 });
  if (incidents.n) problems.push(`${plural(incidents.n, "open payment alert")}`);

  let diskPct = null;
  try { const st = await fs.statfs("/"); diskPct = Math.round((1 - st.bavail / st.blocks) * 100); } catch { /* not on this platform */ }
  if (diskPct !== null && diskPct >= 80) problems.push(`Server disk is ${diskPct}% full`);
  // MemAvailable counts the file cache as free, the way Linux itself does; os.freemem() would look nearly full
  let memPct = null;
  try { const mi = await fs.readFile("/proc/meminfo", "utf8"); const kb = (k) => Number((mi.match(new RegExp(`^${k}:\\s+(\\d+)`, "m")) || [])[1]); memPct = Math.round((1 - kb("MemAvailable") / kb("MemTotal")) * 100); } catch { /* not Linux */ }
  if (memPct !== null && memPct >= 92) problems.push(`Server memory is ${memPct}% used`);
  const conn = await safe(() => db.one(`select (select count(*) from pg_stat_activity)::int as used, current_setting('max_connections')::int as max`), { used: 0, max: 0 });
  if (conn.max && conn.used / conn.max >= 0.8) problems.push(`Database connections ${conn.used} of ${conn.max}`);

  const gifts = await safe(() => db.one(
    `select count(*)::int as n, coalesce(sum(t.amount), 0)::numeric as total from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
      where t.created_at > now() - interval '24 hours' and t.church_id not in ${NOT_DEMO} and lower(coalesce(t.provider, '')) = 'paystack' and ${GIFT_OK_SQL} and ${GIFT_SOURCE_SQL}`), { n: 0, total: 0 });

  const ok = problems.length === 0;
  return {
    subject: ok ? "Churpay this morning: all clear" : `Churpay this morning: ${plural(problems.length, "thing needs", "things need")} you`,
    headline: ok ? "All clear" : `Needs you: ${problems.length}`,
    intro: ok ? "Nothing went wrong in the last 24 hours." : "These came up in the last 24 hours.",
    lines: problems,
    visual: [
      { type: "tiles", items: [{ label: "Card gifts, 24 hours", value: money(gifts.total), sub: plural(gifts.n, "gift") }, { label: "Open errors", value: String(errors.length), tone: errors.length ? "bad" : "" }, { label: "Server disk", value: diskPct === null ? "unknown" : `${diskPct}%`, pct: diskPct, tone: diskPct >= 80 ? "bad" : "" }, { label: "Server memory", value: memPct === null ? "unknown" : `${memPct}%`, pct: memPct, tone: memPct >= 92 ? "bad" : "" }, { label: "Database connections", value: conn.max ? `${conn.used} of ${conn.max}` : "unknown", pct: conn.max ? Math.round((conn.used / conn.max) * 100) : null, tone: conn.max && conn.used / conn.max >= 0.8 ? "bad" : "" }] },
      problems.length ? { type: "list", title: "Needs you", items: problems, tone: "bad" } : null,
    ].filter(Boolean),
    facts: [["Card gifts, 24 hours", `${gifts.n} · ${money(gifts.total)}`], ["Open errors", String(errors.length)], ["Server disk", diskPct === null ? "unknown" : `${diskPct}%`], ["Server memory", memPct === null ? "unknown" : `${memPct}%`], ["Database connections", conn.max ? `${conn.used} of ${conn.max}` : "unknown"]],
    needsAttention: !ok,
  };
}

/* ---------------- sunday: services ---------------- */
export async function buildSundayWatch(now = new Date()) {
  const { date, hour } = sastParts(now);
  const churches = await safe(() => db.manyOrNone(
    `with today as (select $1::date as d)
     select c.id, c.name,
       (select count(*)::int from church_checkins x where x.church_id = c.id and (x.checked_in_at at time zone '${TZ}')::date = (select d from today)) as checkins,
       (select count(*)::int from church_children_checkins k where k.church_id = c.id and (k.checked_in_at at time zone '${TZ}')::date = (select d from today)) as kids,
       (select count(*)::int from church_children_checkins k where k.church_id = c.id and (k.checked_in_at at time zone '${TZ}')::date = (select d from today) and k.checked_out_at is null) as kids_waiting,
       (select count(*)::int from church_cash_counts cc where cc.church_id = c.id and (cc.submitted_at at time zone '${TZ}')::date = (select d from today)) as counts,
       (select coalesce(sum(e.amount_cents), 0)::bigint from church_cash_counts cc join church_cash_count_entries e on e.cash_count_id = cc.id
          where cc.church_id = c.id and (cc.submitted_at at time zone '${TZ}')::date = (select d from today)) as counted_cents,
       (select string_agg(distinct lower(cc.status), ', ') from church_cash_counts cc where cc.church_id = c.id and (cc.submitted_at at time zone '${TZ}')::date = (select d from today)) as count_status,
       (select count(*)::int from church_services s where s.church_id = c.id and s.service_date = (select d from today)) as services
     from churches c
     where coalesce(c.is_demo, false) = false
     order by c.name`, [date]), []);
  const active = churches.filter((c) => c.services || c.checkins || c.kids || c.counts);
  const problems = [];
  const errors = await safe(() => db.manyOrNone(
    `select tag, message, occurrences from app_error_events where resolved_at is null and (last_seen_at at time zone '${TZ}')::date = $1::date order by last_seen_at desc limit 6`, [date]), []);
  for (const e of errors) problems.push(`Error: ${clip(e.tag || "error", 60)}, ${clip(e.message, 80)} (${plural(e.occurrences, "time")})`);
  const outbox = await safe(() => db.manyOrNone(
    `select channel, count(*)::int as n, max(last_error) as err from notification_outbox where upper(status) = 'FAILED' and (updated_at at time zone '${TZ}')::date = $1::date group by channel`, [date]), []);
  for (const o of outbox) if (o.n >= 3) problems.push(`${o.n} ${String(o.channel).toLowerCase()} messages did not send today${o.err ? `: ${clip(o.err, 60)}` : ""}`);
  const lines = active.map((c) => `${c.name}: ${plural(c.checkins, "check-in")}, ${plural(c.kids, "child", "children")} in${c.kids_waiting ? ` (${c.kids_waiting} still to collect)` : ""}, ${c.counts ? `cash count ${money(Number(c.counted_cents) / 100)} (${c.count_status})` : "no cash count yet"}`);
  const ok = problems.length === 0;
  return {
    subject: ok ? `Sunday at ${String(hour).padStart(2, "0")}:00: running smoothly` : `Sunday at ${String(hour).padStart(2, "0")}:00: needs you now`,
    headline: ok ? "Sunday running smoothly" : `Needs you now: ${problems.length}`,
    intro: active.length ? `${plural(active.length, "church", "churches")} with services or activity today.` : "No services or check-ins yet today.",
    lines: [...problems, ...lines],
    visual: [
      { type: "tiles", items: [{ label: "Check-ins today", value: String(active.reduce((t, c) => t + c.checkins, 0)) }, { label: "Children in", value: String(active.reduce((t, c) => t + c.kids, 0)) }, { label: "Still to collect", value: String(active.reduce((t, c) => t + c.kids_waiting, 0)), tone: active.some((c) => c.kids_waiting) ? "bad" : "" }, { label: "Cash counted", value: money(active.reduce((t, c) => t + Number(c.counted_cents), 0) / 100) }] },
      problems.length ? { type: "list", title: "Needs you now", items: problems, tone: "bad" } : null,
      active.length ? { type: "bars", title: "Churches today", items: active.map((c) => ({ label: c.name, value: `${plural(c.checkins, "check-in")}, ${plural(c.kids, "child", "children")} in${c.kids_waiting ? ` (${c.kids_waiting} still to collect)` : ""}, ${c.counts ? `cash ${money(Number(c.counted_cents) / 100)} (${c.count_status})` : "no cash count yet"}`, pct: Math.max(2, Math.round((c.checkins / Math.max(1, ...active.map((a) => a.checkins))) * 100)) })) } : null,
    ].filter(Boolean),
    facts: [["Check-ins today", String(active.reduce((t, c) => t + c.checkins, 0))], ["Children in", String(active.reduce((t, c) => t + c.kids, 0))], ["Still to collect", String(active.reduce((t, c) => t + c.kids_waiting, 0))], ["Cash counted", money(active.reduce((t, c) => t + Number(c.counted_cents), 0) / 100)]],
    needsAttention: !ok,
  };
}

/* ---------------- weekly: Monday report ---------------- */
export async function buildWeeklyReport() {
  const week = `now() - interval '7 days'`, prev = `now() - interval '14 days'`;
  const signups = await safe(() => db.manyOrNone(
    `select church_name, verification_status as status, approved_church_id is not null as approved from church_onboarding_requests
      where created_at > ${week} and lower(coalesce(admin_email, '')) not like '%@example.com' order by created_at`), []);
  const waitingRows = await safe(() => db.manyOrNone(
    `select * from church_onboarding_requests where approved_church_id is null and lower(coalesce(verification_status, 'pending')) = 'pending'
      and lower(coalesce(admin_email, '')) not like '%@example.com' order by created_at limit 20`), []);
  const waiting = [];
  for (const r of waitingRows) {
    const banks = await safe(() => db.manyOrNone(`select * from church_onboarding_bank_accounts where request_id = $1`, [r.id]), []);
    const ready = onboardingReadiness(r, banks);
    waiting.push(ready.ready ? `${r.church_name}: ready to approve` : `${r.church_name}: still needs ${ready.checks.filter((c) => !c.ok).map((c) => c.label.toLowerCase()).join(", ")}`);
  }
  const approved = await safe(() => db.manyOrNone(`select church_name from church_onboarding_requests where approved_church_id is not null and verified_at > ${week}`), []);
  const giving = await safe(() => db.one(
    `select
       coalesce(sum(t.amount) filter (where t.created_at > ${week}), 0)::numeric as this_week,
       coalesce(sum(t.amount) filter (where t.created_at <= ${week} and t.created_at > ${prev}), 0)::numeric as last_week,
       count(*) filter (where t.created_at > ${week})::int as gifts,
       coalesce(sum(t.amount) filter (where t.created_at > ${week} and lower(coalesce(t.provider, '')) = 'paystack'), 0)::numeric as card,
       coalesce(sum(t.amount) filter (where t.created_at > ${week} and lower(coalesce(t.provider, '')) = 'cash'), 0)::numeric as cash
     from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
     where t.created_at > ${prev} and t.church_id not in ${NOT_DEMO} and ${GIFT_OK_SQL} and ${GIFT_SOURCE_SQL}`), { this_week: 0, last_week: 0, gifts: 0, card: 0, cash: 0 });
  const topChurches = await safe(() => db.manyOrNone(
    `select c.name, coalesce(sum(t.amount), 0)::numeric as total from transactions t join churches c on c.id = t.church_id left join payment_intents pi on pi.id = t.payment_intent_id
      where t.created_at > ${week} and t.church_id not in ${NOT_DEMO} and ${GIFT_OK_SQL} and ${GIFT_SOURCE_SQL} group by c.name order by total desc limit 5`), []);
  const payouts = await safe(() => db.one(
    `select count(*) filter (where upper(status) = 'SUCCESS')::int as ok, coalesce(sum(net_to_church_amount) filter (where upper(status) = 'SUCCESS'), 0)::numeric as net,
            count(*) filter (where upper(status) = 'FAILED')::int as failed
     from church_payouts where created_at > ${week} and church_id not in ${NOT_DEMO}`), { ok: 0, net: 0, failed: 0 });
  const trials = await safe(() => db.manyOrNone(
    `with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
     select c.name, s.plan_code, (s.trial_ends_at at time zone '${TZ}')::date::text as ends from latest s join churches c on c.id = s.church_id
      where s.trial_ends_at between now() and now() + interval '14 days' and c.id not in ${NOT_DEMO} order by s.trial_ends_at`), []);
  const unpaidPlans = await safe(() => db.manyOrNone(
    // each church's current plan only: older rows of a church keep the status they ended with
    `with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
     select c.name, s.status from latest s join churches c on c.id = s.church_id
      where upper(s.status) in ('PAST_DUE', 'GRACE', 'SUSPENDED') and coalesce(c.active, true) and c.id not in ${NOT_DEMO}`), []);
  const invoices = await safe(() => db.one(
    `select count(*)::int as n, coalesce(sum(amount_cents), 0)::bigint as cents from church_subscription_invoices
      where upper(status) not in ('PAID', 'VOID', 'VOIDED', 'CANCELLED', 'CANCELED') and church_id not in ${NOT_DEMO}`), { n: 0, cents: 0 });
  const crm = await safe(() => db.one(
    `select (select count(*)::int from sales_leads where created_at > ${week}) as new_leads,
            (select count(*)::int from sales_leads where stage = 'WON' and won_at > ${week}) as won,
            (select count(*)::int from sales_leads where stage not in ('WON', 'LOST') and next_step_at < now()) as overdue,
            (select coalesce(sum(amount_cents), 0)::bigint from sales_commissions where earned_at > ${week} and status in ('EARNED', 'PAID')) as commission_cents`), { new_leads: 0, won: 0, overdue: 0, commission_cents: 0 });
  const reps = await safe(() => db.manyOrNone(
    `select coalesce(r.full_name, a.actor_email) as name, count(*)::int as n,
            count(*) filter (where a.kind = 'VISIT')::int as visits, count(*) filter (where a.kind = 'DEMO')::int as demos
     from sales_activities a left join sales_reps r on lower(r.email) = lower(a.actor_email)
     where a.created_at > ${week} and a.kind <> 'STAGE' and a.actor_email <> 'system' group by 1 order by n desc`), []);
  const errors = await safe(() => db.one(`select count(*)::int as n from app_error_events where resolved_at is null`), { n: 0 });

  const change = Number(giving.last_week) ? Math.round(((Number(giving.this_week) - Number(giving.last_week)) / Number(giving.last_week)) * 100) : null;
  const ready = waiting.filter((w) => / ready to approve$/.test(w));
  const waitingForYou = [
    ...ready.map((w) => `Approve ${w.replace(/: ready to approve$/, "")}`),
    payouts.failed ? `${plural(payouts.failed, "failed payout")} to check` : null,
    invoices.n ? `${plural(invoices.n, "unpaid plan invoice")} (${money(Number(invoices.cents) / 100)})` : null,
    // a plan late or in grace can still be saved; a suspended one is already on Starter pricing (decided)
    ...unpaidPlans.filter((p) => /PAST_DUE|GRACE/i.test(p.status)).map((p) => `${p.name}: plan ${String(p.status).toLowerCase().replace("_", " ")}, call them`),
  ].filter(Boolean);
  const win = approved.length ? `${plural(approved.length, "church", "churches")} approved: ${approved.map((a) => a.church_name).join(", ")}`
    : crm.won ? `${plural(crm.won, "lead")} won in the CRM`
      : Number(giving.this_week) ? `${money(giving.this_week)} given through Churpay` : "A quiet week";
  const worry = payouts.failed ? `${plural(payouts.failed, "payout")} failed`
    : change !== null && change < -20 ? `Giving down ${Math.abs(change)}% on last week`
      : crm.overdue ? `${plural(crm.overdue, "lead")} with an overdue next step` : "Nothing serious";
  const lines = [
    `Biggest win: ${win}.`,
    `Biggest worry: ${worry}.`,
    `This week: ${waitingForYou[0] || (crm.overdue ? "follow up the overdue leads" : "keep going")}.`,
    "",
    `Churches: ${plural(signups.length, "new sign-up")}${signups.length ? ` (${signups.map((s) => s.church_name).join(", ")})` : ""}; ${approved.length} approved.`,
    ...waiting.map((w) => `  · ${w}`),
    `Giving: ${money(giving.this_week)} from ${plural(giving.gifts, "gift")}${change === null ? "" : `, ${change >= 0 ? "up" : "down"} ${Math.abs(change)}% on last week`}. Card ${money(giving.card)}, cash ${money(giving.cash)}.`,
    ...topChurches.map((c) => `  · ${c.name}: ${money(c.total)}`),
    `Payouts: ${payouts.ok} paid out (${money(payouts.net)} to churches)${payouts.failed ? `, ${payouts.failed} failed` : ""}.`,
    `Plans: ${trials.length ? `trials ending soon: ${trials.map((t) => `${t.name} (${t.ends})`).join(", ")}` : "no trials ending in the next two weeks"}${unpaidPlans.length ? `; not paying: ${unpaidPlans.map((p) => `${p.name} (${String(p.status).toLowerCase().replace("_", " ")})`).join(", ")}` : ""}.`,
    `CRM: ${plural(crm.new_leads, "new lead")}, ${crm.won} won, ${plural(crm.overdue, "overdue next step")}, commission earned ${money(Number(crm.commission_cents) / 100)}.`,
    ...reps.map((r) => `  · ${r.name}: ${plural(r.n, "action")} (${r.visits} visits, ${r.demos} demos)`),
    `Platform: ${plural(errors.n, "open error")}.`,
    "",
    waitingForYou.length ? `Waiting for you: ${waitingForYou.join("; ")}.` : "Nothing waiting for you.",
  ];
  const pct = (a, b) => (Number(b) ? Math.max(2, Math.round((Number(a) / Number(b)) * 100)) : 0);
  const topMax = Math.max(0, ...topChurches.map((c) => Number(c.total)));
  const repMax = Math.max(0, ...reps.map((r) => r.n));
  const weekMax = Math.max(Number(giving.this_week), Number(giving.last_week));
  const visual = [
    { type: "tiles", items: [
      { label: "Given", value: money(giving.this_week), sub: change === null ? "" : `${change >= 0 ? "up" : "down"} ${Math.abs(change)}% on last week`, tone: change !== null && change < -20 ? "bad" : "" },
      { label: "Gifts", value: String(giving.gifts), sub: `Card ${money(giving.card)}, cash ${money(giving.cash)}` },
      { label: "Paid out", value: money(payouts.net), sub: `${plural(payouts.ok, "payout")}${payouts.failed ? `, ${payouts.failed} failed` : ""}`, tone: payouts.failed ? "bad" : "" },
      { label: "New leads", value: String(crm.new_leads), sub: `${crm.won} won` },
    ] },
    { type: "rows", items: [["Biggest win", `${win}.`], ["Biggest worry", `${worry}.`], ["This week", `${waitingForYou[0] || (crm.overdue ? "follow up the overdue leads" : "keep going")}.`]] },
    { type: "bars", title: "Giving", items: [
      { label: "This week", value: money(giving.this_week), pct: pct(giving.this_week, weekMax) },
      { label: "Last week", value: money(giving.last_week), pct: pct(giving.last_week, weekMax), soft: true },
    ] },
    Number(giving.card) + Number(giving.cash) ? { type: "split", title: "Card and cash", items: [{ label: "Card", value: money(giving.card), amount: Number(giving.card) }, { label: "Cash", value: money(giving.cash), amount: Number(giving.cash) }] } : null,
    topChurches.length ? { type: "bars", title: "By church", items: topChurches.map((c) => ({ label: c.name, value: money(c.total), pct: pct(c.total, topMax) })) } : null,
    { type: "rows", title: "Churches", items: [["New sign-ups", `${signups.length}${signups.length ? ` (${signups.map((x) => x.church_name).join(", ")})` : ""}`], ["Approved", String(approved.length)], ...waiting.map((w) => { const i = w.indexOf(": "); return [w.slice(0, i), w.slice(i + 2)]; })] },
    { type: "rows", title: "Plans", items: [["Trials ending", trials.length ? trials.map((t) => `${t.name} (${t.ends})`).join(", ") : "None in the next two weeks"], ...(unpaidPlans.length ? [["Not paying", unpaidPlans.map((x) => `${x.name} (${String(x.status).toLowerCase().replace("_", " ")})`).join(", ")]] : [])] },
    { type: "tiles", title: "CRM", items: [
      { label: "Won", value: String(crm.won) },
      { label: "Overdue next steps", value: String(crm.overdue), tone: crm.overdue ? "bad" : "" },
      { label: "Commission earned", value: money(Number(crm.commission_cents) / 100) },
      { label: "Open errors", value: String(errors.n), tone: errors.n ? "bad" : "" },
    ] },
    reps.length ? { type: "bars", title: "Reps this week", items: reps.map((r) => ({ label: r.name, value: `${plural(r.n, "action")} (${r.visits} visits, ${r.demos} demos)`, pct: pct(r.n, repMax) })) } : null,
    { type: "list", title: "Waiting for you", items: waitingForYou, empty: "Nothing waiting for you." },
  ].filter(Boolean);
  return {
    visual,
    subject: `Churpay this week: ${money(giving.this_week)} given${approved.length ? `, ${plural(approved.length, "church", "churches")} approved` : ""}${waitingForYou.length ? `, ${waitingForYou.length} waiting for you` : ""}`,
    headline: "Your Monday report",
    intro: "The last seven days on Churpay.",
    lines,
    facts: [],
    needsAttention: waitingForYou.length > 0,
  };
}

/* ---------------- the email's pictures ---------------- */
// Email-safe: tables and inline styles only (no SVG or scripts, which mail apps strip). Ink figures, teal bars on a
// soft track, red only for what is wrong; the class names pick up the shell's dark-mode colours.
const C = { ink: "#121514", muted: "#5B6360", line: "#E1E4E1", paper: "#F4F5F3", track: "#F0F2F0", teal: "#09A895", tealMid: "#9ED9CF", tealDark: "#067A6C", red: "#B3261E" };
const F = "Figtree, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Arial, sans-serif";
const esc = (v) => String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
const sectionTitle = (t) => (t ? `<div class="email-note" style="font-family:${F};font-size:12px;letter-spacing:0.08em;text-transform:uppercase;color:${C.muted};margin:22px 0 8px;">${esc(t)}</div>` : "");
const track = (pct, colour = C.teal) => {
  const w = Math.max(0, Math.min(100, Number(pct) || 0));
  return `<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:separate;margin:6px 0 0;"><tr>${w ? `<td width="${w}%" bgcolor="${colour}" style="background:${colour};height:8px;line-height:8px;font-size:0;border-radius:4px;">&nbsp;</td>` : ""}${w < 100 ? `<td class="email-track" bgcolor="${C.track}" style="background:${C.track};height:8px;line-height:8px;font-size:0;border-radius:4px;">&nbsp;</td>` : ""}</tr></table>`;
};
function renderTiles(b) {
  const cells = b.items.map((t) => {
    const bad = t.tone === "bad";
    return `<td class="email-tile" width="25%" valign="top" style="padding:5px;"><table role="presentation" cellpadding="0" cellspacing="0" width="100%" class="email-panel" bgcolor="${C.paper}" style="border-collapse:separate;background:${C.paper};border-radius:16px;"><tr><td style="padding:14px 16px 15px;font-family:${F};">
      <div class="email-note" style="font-size:12px;letter-spacing:0.06em;text-transform:uppercase;color:${C.muted};margin:0 0 6px;">${esc(t.label)}</div>
      <div class="email-heading" style="font-size:24px;font-weight:600;letter-spacing:-0.02em;line-height:1.15;color:${bad ? C.red : C.ink};font-variant-numeric:tabular-nums;">${esc(t.value)}</div>
      ${t.sub ? `<div class="email-note" style="font-size:13px;line-height:1.4;color:${bad ? C.red : C.muted};margin:4px 0 0;">${esc(t.sub)}</div>` : ""}
      ${t.pct !== undefined && t.pct !== null ? track(t.pct, bad ? C.red : C.teal) : ""}
    </td></tr></table></td>`;
  });
  // four across on a wide screen; the shell's phone rule (.email-tile) folds them to two across
  const rows = [];
  for (let i = 0; i < cells.length; i += 4) {
    const row = cells.slice(i, i + 4);
    while (row.length < 4) row.push(`<td class="email-tile-gap" width="25%" style="padding:5px;"></td>`);
    rows.push(`<tr>${row.join("")}</tr>`);
  }
  return `${sectionTitle(b.title)}<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;margin:0 -5px;width:calc(100% + 10px);">${rows.join("")}</table>`;
}
function renderRows(b) {
  return `${sectionTitle(b.title)}<table role="presentation" cellpadding="0" cellspacing="0" width="100%" class="email-rows" style="border-collapse:collapse;font-family:${F};margin:${b.title ? "0" : "14px 0 0"};">${b.items.map(([k, v], i) => `<tr>
    <td class="email-detail-label" valign="top" style="padding:11px 12px 11px 0;${i ? `border-top:1px solid ${C.line};` : ""}color:${C.muted};font-size:14px;width:36%;">${esc(k)}</td>
    <td class="email-detail-value" valign="top" style="padding:11px 0;${i ? `border-top:1px solid ${C.line};` : ""}color:${C.ink};font-size:14px;font-weight:500;line-height:1.45;">${esc(cap(v))}</td></tr>`).join("")}</table>`;
}
function renderBars(b) {
  return `${sectionTitle(b.title)}<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;font-family:${F};">${b.items.map((r) => `<tr><td style="padding:0 0 12px;">
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;"><tr>
      <td class="email-detail-value" style="font-size:14px;font-weight:500;color:${C.ink};">${esc(r.label)}</td>
      <td class="email-detail-label" align="right" style="font-size:14px;color:${C.muted};font-variant-numeric:tabular-nums;padding-left:12px;">${esc(r.value)}</td></tr></table>
    ${track(r.pct, r.soft ? C.tealMid : C.teal)}</td></tr>`).join("")}</table>`;
}
function renderSplit(b) {
  const total = b.items.reduce((t, x) => t + x.amount, 0) || 1;
  const colours = [C.teal, C.tealMid];
  const segs = b.items.map((x, i) => ({ ...x, w: Math.round((x.amount / total) * 100), c: colours[i % 2] })).filter((x) => x.w > 0);
  return `${sectionTitle(b.title)}<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:separate;border-spacing:2px 0;margin:2px 0 0;"><tr>${segs.map((x) => `<td width="${x.w}%" bgcolor="${x.c}" style="background:${x.c};height:8px;line-height:8px;font-size:0;border-radius:4px;">&nbsp;</td>`).join("")}</tr></table>
  <div class="email-note" style="font-family:${F};font-size:13px;color:${C.muted};margin:8px 0 4px;">${b.items.map((x, i) => `<span style="display:inline-block;width:8px;height:8px;border-radius:4px;background:${colours[i % 2]};margin-right:6px;"></span>${esc(x.label)} ${esc(x.value)}`).join(`&nbsp;&nbsp;&nbsp;`)}</div>`;
}
function renderList(b) {
  if (!b.items.length) return `${sectionTitle(b.title)}<div class="email-note" style="font-family:${F};font-size:14px;color:${C.muted};">${esc(b.empty || "")}</div>`;
  return `${sectionTitle(b.title)}<table role="presentation" cellpadding="0" cellspacing="0" width="100%" class="email-rows" style="border-collapse:collapse;font-family:${F};">${b.items.map((t, i) => `<tr><td class="email-detail-value" style="padding:10px 0;${i ? `border-top:1px solid ${C.line};` : ""}font-size:14px;line-height:1.45;color:${b.tone === "bad" ? C.red : C.ink};font-weight:500;">${esc(t)}</td></tr>`).join("")}</table>`;
}
const cap = (t) => { const v = String(t || ""); return v.charAt(0).toUpperCase() + v.slice(1); };
const RENDER = { tiles: renderTiles, rows: renderRows, bars: renderBars, split: renderSplit, list: renderList };
export function renderReportVisual(blocks = []) {
  return blocks.map((b) => (RENDER[b.type] ? RENDER[b.type](b) : "")).join("");
}

/* ---------------- sending ---------------- */
export function opsRecipients() {
  return String(process.env.OPS_REPORT_EMAILS || process.env.ERROR_ALERT_EMAILS || process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "")
    .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
}

const BUILDERS = { daily: buildDailyHealth, sunday: buildSundayWatch, weekly: buildWeeklyReport };

/** Build and email one report, once per slot. Returns what happened; never throws into the job loop. */
export async function runOpsReport(kind, { now = new Date(), force = false } = {}) {
  if (!force && process.env.NODE_ENV !== "production" && process.env.OPS_REPORTS !== "on") return { ok: true, skipped: true, reason: "not_production" };
  const build = BUILDERS[kind]; if (!build) return { ok: false, reason: "unknown_kind" };
  const { date, hour } = sastParts(now);
  const slot = kind === "sunday" ? `${date}T${String(hour).padStart(2, "0")}` : date;
  const claimed = await safe(() => db.oneOrNone(
    `insert into ops_report_log (kind, slot) values ($1, $2) on conflict (kind, slot) do nothing returning id`, [kind, slot]), null);
  if (!claimed) return { ok: true, skipped: true, reason: "already_sent", slot };
  try {
    const report = await build(now);
    const to = opsRecipients();
    if (!to.length) return { ok: true, skipped: true, reason: "no_recipients" };
    const [{ sendEmail }, { buildBrandedInfoEmail }] = await Promise.all([import("./email-delivery.js"), import("./email-branding.js")]);
    // the email shows the report as tiles, bars and rows; the plain-text part keeps every line as before
    const notes = report.lines.length ? report.lines : ["Nothing to report."];
    const message = buildBrandedInfoEmail({
      subject: report.subject,
      recipientName: "Churpay",
      headline: report.headline,
      intro: report.intro,
      statusPill: report.needsAttention ? "Needs you" : "All good",
      details: report.visual ? [] : report.facts,
      notes: report.visual ? [] : notes,
      extraText: report.visual ? [...report.facts.map(([k, v]) => `${k}: ${v}`), ...notes] : [],
      extraHtml: report.visual ? renderReportVisual(report.visual) : "",
      wide: !!report.visual,
      actionLabel: "Open the owner portal",
      actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/portal`,
    });
    for (const address of to) await sendEmail({ to: address, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `ops-report:${kind}:${slot}:${address}` });
    await db.none(`update ops_report_log set sent_at = now(), needs_attention = $2 where id = $1`, [claimed.id, !!report.needsAttention]);
    return { ok: true, kind, slot, sent: to.length, needsAttention: !!report.needsAttention };
  } catch (err) {
    // free the slot so the next run can try again
    await db.none(`delete from ops_report_log where id = $1`, [claimed.id]).catch(() => {});
    console.error(`[ops-reports] ${kind} failed`, err?.message || err);
    return { ok: false, kind, slot, error: err?.message || String(err) };
  }
}
