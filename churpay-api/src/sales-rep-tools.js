// Sales rep tools (founder 2026-10-25: 'yes build them all', from Sine's October: 14 demos booked, 4 done, none signing
// up; 4 demos moved; days of 40 steps; 105 emails for 1 reply; notes on 38% of contacts; 4 of 7 lost had a system).
//   1 Sign up together   a one-time code fills in the church's sign-up on churpay.com and ties the application to the lead
//   2 Demo reminder      a WhatsApp the day before ("Reply YES"), the answer on the lead, an alert when nobody confirmed
//   3 A doable day       at most DAY_CAP calls and messages a day, the most important kept, the rest moved to the next day;
//                        planned calls go into the hours this rep's churches answer best
import crypto from "node:crypto";
import { repEvents, eventOf, freeTimes, isAppointment, stepKind } from "./sales-calendar.js";

const TZ = "Africa/Johannesburg";
const SAST = 2 * 3600e3;
const fmt = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: TZ, weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", hour12: false });
const hm = (d) => new Date(d).toLocaleTimeString("en-ZA", { timeZone: TZ, hour: "2-digit", minute: "2-digit", hour12: false });
const localDay = (d) => new Date(new Date(d).getTime() + SAST).toISOString().slice(0, 10);
const clip = (v, n) => (v == null ? "" : String(v).replace(/\s+/g, " ").trim().slice(0, n));
const digits = (v) => String(v || "").replace(/\D/g, "");
const last9 = (v) => digits(v).slice(-9);
// The number to WhatsApp from a lead's phone field, which can hold more than one (2026-10-26: House Of Faith's
// "0113150020;+27787189649WhatsApp" was sent as one number and Twilio refused it): the part marked WhatsApp, else the
// first cellphone, else the first number. South African numbers only, as +27…; "" when there is none.
const phoneParts = (v) => String(v || "").split(/[;,/|\n]|\s(?:or|and|&)\s/i).map((part) => {
  const d = digits(part);
  const local = /^0[1-9]\d{8}$/.test(d) ? d.slice(1) : /^27[1-9]\d{8}$/.test(d) ? d.slice(2) : /^0027[1-9]\d{8}$/.test(d) ? d.slice(4) : /^[1-9]\d{8}$/.test(d) ? d : "";
  return local ? { e164: `+27${local}`, mobile: /^[678]/.test(local), marked: /whats\s*app|\bwa\b/i.test(part) } : null;
}).filter(Boolean);
export function whatsappNumber(v) {
  const parts = phoneParts(v);
  return (parts.find((p) => p.marked) || parts.find((p) => p.mobile) || parts[0] || {}).e164 || "";
}
// a line on the church's timeline written by Churpay itself (it counts as a touch on the lead)
export async function logSystem(db, leadId, { kind = "STAGE", note }) {
  await db.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, $2, $3, 'system')`, [leadId, kind, clip(note, 2000)]);
  await db.none(`update sales_leads set last_activity_at = now(), updated_at = now() where id = $1`, [leadId]);
}
// a CRM notification for a rep (the bell in the CRM)
export async function notifyRep(db, { to, leadId = null, kind, title, body = null }) {
  if (!to) return;
  await db.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body, actor_email) values ($1, $2, $3, $4, $5, 'system')`, [String(to).toLowerCase(), kind, leadId, clip(title, 200), clip(body, 600) || null]);
}

// ---- 1 Sign up together ---------------------------------------------------------------------------------------------
export const SIGNUP_BASE = "https://churpay.com/onboarding";
/** A new code for this lead, with what the sign-up form can fill in from the CRM. Never a password or bank detail. */
export async function createSignupHandoff(db, { lead, repEmail, repCode }) {
  const token = crypto.randomBytes(18).toString("base64url");
  const fields = {
    churchName: clip(lead.churchName, 160), churchContactName: clip(lead.contactName, 120), churchContactPhone: clip(lead.phone, 40), churchContactEmail: clip(lead.email, 200),
    pastorFullName: /pastor|bishop|apostle|rev|prophet/i.test(String(lead.contactRole || "")) ? clip(lead.contactName, 120) : "",
    churchSizeCategory: { SMALL: "0_99", MEDIUM: "100_499", LARGE: "500_PLUS" }[lead.sizeBand] || "", // the sign-up form's size codes
    churchCity: clip(lead.town || lead.city || lead.area, 120),
  };
  await db.none(`insert into sales_signup_handoffs (token, lead_id, rep_email, fields) values ($1, $2, $3, $4::jsonb)`, [token, lead.id, repEmail || null, JSON.stringify(fields)]);
  const url = `${SIGNUP_BASE}?${repCode ? `rep=${encodeURIComponent(repCode)}&` : ""}signup=${token}`;
  return { token, url, fields };
}
/** The sign-up page asks for its fields; the first time marks it opened. Unknown or expired codes give nothing. */
export async function openSignupHandoff(db, token) {
  const t = String(token || "").trim();
  if (!/^[A-Za-z0-9_-]{16,40}$/.test(t)) return null;
  const row = await db.oneOrNone(`update sales_signup_handoffs set opened_at = coalesce(opened_at, now()) where token = $1 and expires_at > now() returning fields`, [t]);
  return row ? row.fields : null;
}
/** Where each of a lead's sign-up codes stands, newest first: sent, opened, applied. */
export async function signupStatus(db, leadId) {
  const row = await db.oneOrNone(`select created_at as "createdAt", opened_at as "openedAt", applied_at as "appliedAt" from sales_signup_handoffs where lead_id = $1 order by created_at desc limit 1`, [leadId]);
  if (!row) return null;
  return { ...row, state: row.appliedAt ? "APPLIED" : row.openedAt ? "OPENED" : "SENT" };
}
/**
 * After the CRM sync: an application that came with a code is tied to its lead and marked applied; a code opened a few
 * hours ago with no application gives the rep a same-day step to help them finish (once).
 */
export async function settleSignupHandoffs(db, { now = new Date() } = {}) {
  const applied = await db.any(
    `update sales_signup_handoffs h set applied_at = coalesce(h.applied_at, o.created_at), onboarding_request_id = o.id
       from church_onboarding_requests o
      where o.sales_signup_ref = h.token and h.onboarding_request_id is null
      returning h.lead_id as "leadId", o.id as "requestId"`);
  for (const a of applied) {
    await db.none(`update sales_leads set onboarding_request_id = coalesce(onboarding_request_id, $2),
                     stage = case when stage in ('NEW','CONTACTED','DEMO') then 'ONBOARDING' else stage end, updated_at = now() where id = $1`, [a.leadId, a.requestId]);
    await logSystem(db, a.leadId, { note: "Applied on churpay.com with the sign-up started together" });
  }
  const stalled = await db.any(
    `select h.id, h.lead_id as "leadId", l.church_name as "churchName", l.next_step as "nextStep", l.next_step_at as "nextStepAt", lower(l.owner_email) as "ownerEmail"
       from sales_signup_handoffs h join sales_leads l on l.id = h.lead_id
      where h.opened_at is not null and h.applied_at is null and h.followed_up_at is null and h.opened_at < $1::timestamptz - interval '3 hours'
        and l.stage in ('NEW','CONTACTED','DEMO')`, [now]);
  for (const s of stalled) {
    // a booked demo or visit stays the next step: the rep is told instead
    if (s.nextStepAt && new Date(s.nextStepAt) > now && isAppointment(stepKind(s.nextStep))) {
      await db.none(`update sales_signup_handoffs set followed_up_at = now() where id = $1`, [s.id]);
      await notifyRep(db, { to: s.ownerEmail, leadId: s.leadId, kind: "SIGNUP_STALLED", title: `${s.churchName} opened the sign-up but did not send it`, body: `Help them finish it at the ${stepKind(s.nextStep) === "VISIT" ? "visit" : "demo"} (${fmt(s.nextStepAt)}), or call before.` });
      await logSystem(db, s.leadId, { note: "Opened the sign-up but did not send it" });
      continue;
    }
    // today at 16:00, or now when that has passed
    const at16 = new Date(`${localDay(now)}T16:00:00+02:00`);
    const at = at16 > now ? at16 : now;
    await db.none(`update sales_leads set next_step = 'Help them finish signing up: they opened the sign-up but did not send it', next_step_at = $2, updated_at = now() where id = $1`, [s.leadId, at]);
    await db.none(`update sales_signup_handoffs set followed_up_at = now() where id = $1`, [s.id]);
    await logSystem(db, s.leadId, { note: "Opened the sign-up but did not send it: a step to help them finish was planned" });
  }
  return { applied: applied.length, stalled: stalled.length };
}

// ---- 2 Demo reminder --------------------------------------------------------------------------------------------------
export const DEMO_REMINDER_TEMPLATE = "churpay_demo_reminder";
export const DEMO_REMINDER_BODY = "Hi {{1}}, a reminder of the Churpay demo for {{2}} tomorrow at {{3}} with {{4}}. Reply YES to confirm, or MOVE and we will find another time.";
// the reply buttons' words and payloads, and what a typed reply means
export const DEMO_YES = "DEMO_YES";
// the template's Content SID, found by its name in Twilio (no server setting to add), kept for an hour
let sidCache = { at: 0, sid: null };
export async function demoReminderSid({ env = process.env, fetchImpl = fetch } = {}) {
  if (Date.now() - sidCache.at < 3600e3) return sidCache.sid;
  const sid = String(env.TWILIO_ACCOUNT_SID || "").trim(), token = String(env.TWILIO_AUTH_TOKEN || "").trim();
  if (!sid || !token) return null;
  try {
    const res = await fetchImpl("https://content.twilio.com/v1/Content?PageSize=200", { headers: { Authorization: `Basic ${Buffer.from(`${sid}:${token}`).toString("base64")}` } });
    const data = await res.json();
    const hit = (data?.contents || []).find((c) => c.friendly_name === DEMO_REMINDER_TEMPLATE);
    sidCache = { at: Date.now(), sid: hit?.sid || null };
  } catch { sidCache = { at: Date.now() - 3000e3, sid: null }; }
  return sidCache.sid;
}
export const DEMO_MOVE = "DEMO_MOVE";
export function demoReplyMeaning(text, payload) {
  const p = String(payload || "").toUpperCase();
  if (p === DEMO_YES) return "YES";
  if (p === DEMO_MOVE) return "MOVE";
  const t = String(text || "").trim().toLowerCase();
  if (/^(yes|y|yebo|ee|ja|confirm(ed)?|ok(ay)?|sure|see you|👍)/.test(t)) return "YES";
  if (/^(move|no|cancel|reschedule|change|later|can'?t|cannot|not)\b|please move/.test(t)) return "MOVE";
  return "OTHER";
}
/** Demos tomorrow (church time) that have not had their reminder, with what the message needs. */
export async function demosDueReminder(db, now = new Date()) {
  const tomorrow = localDay(new Date(now.getTime() + 864e5));
  const rows = await db.any(
    `select l.id, l.church_name as "churchName", l.contact_name as "contactName", l.phone, l.next_step as "nextStep", l.next_step_at as "nextStepAt",
            l.owner_email as "ownerEmail", r.full_name as "repName"
       from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)
      where l.stage = 'DEMO' and l.next_step_at >= $1::timestamptz and l.next_step_at < $1::timestamptz + interval '1 day'
        and (l.demo_reminder_for is null or l.demo_reminder_for <> l.next_step_at)`, [`${tomorrow}T00:00:00+02:00`]);
  return rows.map((l) => ({ ...l, whatsapp: whatsappNumber(l.phone) })).filter((l) => stepKind(l.nextStep) === "DEMO" && l.whatsapp);
}
/**
 * The day before each demo, from 10:00: the WhatsApp reminder to the church's contact, once for that demo time (a moved
 * demo gets its own). Waits quietly until Meta has approved the template. The morning of the demo, the rep is told about
 * any that nobody confirmed.
 */
export async function runDemoReminders(db, { send, contentSid, approved, now = new Date() } = {}) {
  const hour = Number(hm(now).slice(0, 2));
  const out = { sent: 0, failed: 0, waiting: false, alerts: 0 };
  if (hour >= 10 && hour < 19) {
    const sid = contentSid ? await contentSid() : null;
    if (!sid || (approved && !(await approved(sid)))) out.waiting = true;
    else {
      for (const l of await demosDueReminder(db, now)) {
        const claimed = await db.oneOrNone(`update sales_leads set demo_reminder_for = next_step_at, demo_reminder_sent_at = now(), demo_confirmed_at = null, demo_move_asked_at = null
                                             where id = $1 and next_step_at = $2 and (demo_reminder_for is null or demo_reminder_for <> next_step_at) returning id`, [l.id, l.nextStepAt]);
        if (!claimed) continue;
        const vars = { 1: clip(String(l.contactName || "Pastor").split(/\s+/)[0], 20) || "Pastor", 2: clip(l.churchName, 40), 3: hm(l.nextStepAt), 4: clip(String(l.repName || "Churpay").split(/\s+/)[0], 20) };
        const r = await send({ to: l.whatsapp, contentSid: sid, vars }).catch((e) => ({ ok: false, error: e?.message }));
        if (r && r.ok === false) {
          out.failed += 1;
          console.error("[sales] demo reminder not sent", l.id, r.error);
          if (/not a valid phone number|not a valid whatsapp|not.*whatsapp user|63003|21211|21614/i.test(String(r.error || ""))) {
            // a number WhatsApp will never take: not tried again for this demo time; the rep is told to call instead
            await db.none(`update sales_leads set demo_reminder_sent_at = null where id = $1`, [l.id]);
            await notifyRep(db, { to: l.ownerEmail, leadId: l.id, kind: "DEMO_UNCONFIRMED", title: `Reminder not sent: ${l.churchName} at ${hm(l.nextStepAt)}`, body: `WhatsApp would not take ${l.whatsapp}. Call them to check the demo is still on, and fix the number on the church.` });
          } else await db.none(`update sales_leads set demo_reminder_for = null, demo_reminder_sent_at = null where id = $1`, [l.id]); // tried again next run
        } else out.sent += 1;
      }
    }
  }
  // the morning of the demo: reminders nobody answered
  if (hour >= 7 && hour < 10) {
    const today = localDay(now);
    const open = await db.any(
      `select l.id, l.church_name as "churchName", l.next_step_at as "nextStepAt", lower(l.owner_email) as "ownerEmail" from sales_leads l
        where l.stage = 'DEMO' and l.demo_reminder_for = l.next_step_at and l.demo_reminder_sent_at is not null and l.demo_confirmed_at is null and l.demo_move_asked_at is null
          and l.next_step_at >= $1::timestamptz and l.next_step_at < $1::timestamptz + interval '1 day' and l.owner_email is not null
          and not exists (select 1 from sales_notifications n where n.lead_id = l.id and n.kind = 'DEMO_UNCONFIRMED' and n.created_at >= $1::timestamptz)`,
      [`${today}T00:00:00+02:00`]);
    for (const l of open) {
      await notifyRep(db, { to: l.ownerEmail, leadId: l.id, kind: "DEMO_UNCONFIRMED", title: `Not confirmed yet: ${l.churchName} at ${hm(l.nextStepAt)}`, body: "They did not answer yesterday's WhatsApp reminder. Call them this morning to check the demo is still on." });
      out.alerts += 1;
    }
  }
  return out;
}
/**
 * A WhatsApp reply from a church that had a demo reminder (in the last two days): YES confirms it, MOVE asks for another
 * time, anything else is filed on the lead. The rep is told each time. Returns the words to answer with, or null when
 * the number has no reminder (the reply is not ours).
 */
export async function handleDemoReply(db, { phone, text, payload }) {
  const p9 = last9(phone);
  if (p9.length !== 9) return null;
  const lead = await db.oneOrNone(
    `select id, church_name as "churchName", next_step_at as "nextStepAt", lower(owner_email) as "ownerEmail" from sales_leads
      where exists (select 1 from regexp_split_to_table(coalesce(phone, ''), '[;,/|\\n]') part where right(regexp_replace(part, '\\D', '', 'g'), 9) = $1)
        and demo_reminder_sent_at > now() - interval '2 days'
      order by demo_reminder_sent_at desc limit 1`, [p9]);
  if (!lead) return null;
  const meaning = demoReplyMeaning(text, payload);
  const said = clip(text, 300);
  const tell = (title, body) => notifyRep(db, { to: lead.ownerEmail, leadId: lead.id, kind: "DEMO_REPLY", title, body });
  if (meaning === "YES") {
    await db.none(`update sales_leads set demo_confirmed_at = now(), demo_move_asked_at = null, updated_at = now() where id = $1`, [lead.id]);
    await logSystem(db, lead.id, { note: `Confirmed the demo on WhatsApp (${fmt(lead.nextStepAt)})` });
    await tell(`${lead.churchName} confirmed the demo`, `${fmt(lead.nextStepAt)} is on.`);
    return "Thank you. See you then.";
  }
  if (meaning === "MOVE") {
    await db.none(`update sales_leads set demo_move_asked_at = now(), next_step = 'Call: they asked to move the demo, book a new time', next_step_at = now(), updated_at = now() where id = $1`, [lead.id]);
    await logSystem(db, lead.id, { note: `Asked on WhatsApp to move the demo of ${fmt(lead.nextStepAt)}${said && said.toUpperCase() !== "MOVE" ? `: "${said}"` : ""}` });
    await tell(`${lead.churchName} asked to move the demo`, `Call them to book a new time. Their message: ${said || "MOVE"}`);
    return "Thank you. We will call you to find another time.";
  }
  await logSystem(db, lead.id, { kind: "NOTE", note: `WhatsApp reply to the demo reminder: "${said}"` });
  await tell(`${lead.churchName} replied to the demo reminder`, said);
  return null;
}

// ---- 3 A doable day ---------------------------------------------------------------------------------------------------
export const DAY_CAP = 20; // calls, messages and reminders a day; demos and visits are not counted or moved
export const DEFAULT_HOURS = [13, 14, 16, 9, 8, 10, 11, 15, 12];
/** This rep's hours, best-answered first (from the last 60 days, hours with 8 calls or more), else the team's default. */
export async function repBestHours(db, ownerEmail) {
  const rows = await db.any(
    `select extract(hour from created_at at time zone '${TZ}')::int as h, count(*)::int as calls, count(*) filter (where outcome = 'REACHED')::int as reached
       from sales_activities where lower(actor_email) = lower($1) and kind = 'CALL' and created_at >= now() - interval '60 days' group by 1`, [ownerEmail]).catch(() => []);
  const good = rows.filter((r) => r.calls >= 8 && r.h >= 8 && r.h <= 16).sort((a, b) => b.reached / b.calls - a.reached / a.calls).map((r) => r.h);
  if (good.length < 4) return DEFAULT_HOURS;
  return [...good, ...DEFAULT_HOURS.filter((h) => !good.includes(h))];
}
// what is kept on a full day, most important first: a church in Demo, one marked promising or scoring high, one never
// reached, then everything else; the earlier time first within each
export function keepRank(lead) {
  if (String(lead.stage || "").toUpperCase() === "DEMO") return 0;
  if (lead.promisingAt || Number(lead.score || 0) >= 40) return 1;
  if (!lead.lastActivityAt) return 2;
  return 3;
}
/**
 * Each morning: for today and the next two weeks, a day with more than DAY_CAP to-dos keeps the most important and moves
 * the rest to the next day that has room, at a free time. Returns the moves (none when every day fits).
 */
export function balanceDays(todos, appointments, { cap = DAY_CAP, now = new Date() } = {}) {
  const byDay = new Map();
  for (const t of todos) { const k = localDay(t.start); if (!byDay.has(k)) byDay.set(k, []); byDay.get(k).push(t); }
  const placed = [...appointments, ...todos];
  const count = (k) => (byDay.get(k) || []).length;
  const moves = [];
  const days = [...byDay.keys()].sort();
  for (const day of days) {
    const list = byDay.get(day);
    if (list.length <= cap) continue;
    list.sort((a, b) => a.rank - b.rank || a.start - b.start);
    const over = list.splice(cap);
    for (const t of over) {
      const i = placed.indexOf(t); if (i >= 0) placed.splice(i, 1);
      // the next working day with room, at the same time of day or the first free time after it
      let d = new Date(`${day}T00:00:00+02:00`); let at = null;
      for (let step = 0; step < 30 && !at; step += 1) {
        d = new Date(d.getTime() + 864e5);
        const k = localDay(d); const dow = new Date(`${k}T12:00:00Z`).getUTCDay();
        if (dow === 0 || dow === 6 || count(k) >= cap) continue;
        const sameTime = new Date(`${k}T${hm(t.start)}:00+02:00`);
        const [free] = freeTimes({ ...t, start: sameTime, end: new Date(sameTime.getTime() + t.minutes * 60000) }, placed, { from: sameTime, count: 1, days: 1, now });
        if (free && localDay(free) === k) at = free;
      }
      if (!at) continue;
      const moved = { ...t, start: at, end: new Date(at.getTime() + t.minutes * 60000) };
      placed.push(moved);
      const k = localDay(at); if (!byDay.has(k)) { byDay.set(k, []); }
      byDay.get(k).push(moved);
      moves.push({ leadId: t.leadId, churchName: t.churchName, step: t.step, from: t.start.toISOString(), to: at.toISOString() });
    }
  }
  return moves;
}
/** The morning run for one rep: their to-dos from today on, balanced, saved. */
export async function balanceRepWeek(db, ownerEmail, { cap = DAY_CAP, now = new Date(), score = () => 0 } = {}) {
  const from = new Date(`${localDay(now)}T00:00:00+02:00`);
  const to = new Date(from.getTime() + 21 * 864e5);
  const rows = await db.any(
    `select id, church_name as "churchName", next_step as "nextStep", next_step_at as "nextStepAt", stage, area, town, city, drive_minutes as "driveMinutes",
            promising_at as "promisingAt", last_activity_at as "lastActivityAt", size_band as "sizeBand", source, no_answer_count as "noAnswerCount"
       from sales_leads where lower(owner_email) = lower($1) and next_step_at >= $2 and next_step_at < $3 and stage <> 'LOST' and next_step is not null`, [ownerEmail, from, to]);
  const events = rows.map((r) => { const e = eventOf(r); if (e) e.rank = keepRank({ ...r, score: score(r) }); return e; }).filter(Boolean);
  const appointments = events.filter((e) => isAppointment(e.kind));
  const todos = events.filter((e) => !isAppointment(e.kind) && e.start >= now);
  const moves = balanceDays(todos, appointments, { cap, now });
  for (const m of moves) await db.none(`update sales_leads set next_step_at = $3, updated_at = now() where id = $1 and next_step_at = $2`, [m.leadId, new Date(m.from), new Date(m.to)]);
  return moves;
}
export { repEvents };
