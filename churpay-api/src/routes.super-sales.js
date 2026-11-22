// Growth › CRM: Churpay's own sales pipeline.
//
// Two roles reach these routes. OWNER sees every lead and manages the reps. SALES (a sales rep) sees and edits
// only the leads they own, and can reach nothing else under /api/super (see requireSuperAdmin in auth.js).
import { mountSalesAi } from "./routes.super-sales-ai.js";
import { loadTeamActivity, todayInJohannesburg, REACTION_EMOJI, REACTIONS_JSON } from "./sales-team-activity.js";
import express from "express";
import { delegatedApproval } from "./approvals.js";
import { replyAddressFor } from "./crm-mail-inbox.js";
import crypto from "node:crypto";
import { readFile } from "node:fs/promises";
import { planResponse } from "./plan-fragment.js";
import bcrypt from "bcryptjs";
import { sendEmail } from "./email-delivery.js";
import { buildTeamPayslipsPdf, payslipFileName, taxYearOf } from "./team-payslip-pdf.js";
import { buildBrandedInfoEmail, buildRatingAskEmail } from "./email-branding.js";
import { churchHealth } from "./sales-church-health.js";
import { normalizeLink, nameFromLink, linksFromText } from "./sales-lead-links.js";
import { finderConfig, searchGoogle, searchFacebook, regionByGoogle } from "./church-finder.js";
import { readChurchScreenshot, readerConfigured } from "./screenshot-reader.js";
import { regionFromText, normalizeProvince, citiesByProvince, regionMatch, PROVINCES as PROVINCE_NAMES } from "./sa-regions.js";
import { buildLeadHealth } from "./sales-lead-health.js";
import { db as defaultDb } from "./db.js"; // the router gets its db handed in; the morning planner runs outside it
import { createSignupHandoff, signupStatus, settleSignupHandoffs, repBestHours, notifyRep } from "./sales-rep-tools.js";
import { repSignupEmailParts, salesSignupHook } from "./sales-signup-email.js";
import { recordPromise, promiseScore, unresolvedAppointments } from "./sales-promises.js";
import { IDEA_AREAS, IDEA_STATUSES, IDEA_COLUMNS, IDEA_FROM, ideaInput, insertIdea } from "./sales-ideas.js";
import { eventOf, repEvents, guardBooking, forcedNote, planFreeSlots, freeTimes, repsFreeForLead, stepKind, drivingBlocks, clashesFor, isAppointment } from "./sales-calendar.js";


const failure = (status, message) => Object.assign(new Error(message), { status });
const text = (v, max = 300) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
const email = (v) => text(v, 200).toLowerCase();
const uuid = (v) => {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || "")))
    throw failure(400, "Invalid record reference.");
  return v;
};
const wrap = (fn) => async (req, res) => {
  try {
    await fn(req, res);
  } catch (e) {
    if (e?.code === "42P01") {
      return res.status(503).json({ error: "Sales CRM upgrade in progress. Run migrations and retry." });
    }
    if (!e.status) console.error("[super/sales]", e?.message || e, e?.stack);
    // a refused booking carries what it ran into and the free times to offer (sales-calendar.js)
    res.status(e.status || 500).json({ error: e.status ? e.message : "Could not complete this request. Please retry.", ...(e.status && e.details ? e.details : {}) });
  }
};
// a booking the calendar refused, as an error the CRM shows with its free times
// the driving time a rep set for a church: whole minutes, 0 to 4 hours; empty means the usual 30
const driveMinutesOf = (v) => (v === null || v === undefined || String(v).trim() === "" ? null : Math.max(0, Math.min(240, Math.round(Number(v) || 0))));
const refusedBooking = (refused) => Object.assign(failure(409, refused.error), { details: refused });

export const LEAD_STAGES = ["NEW", "CONTACTED", "DEMO", "ONBOARDING", "TRIAL", "WON", "LOST"];
const OPEN_STAGES = ["NEW", "CONTACTED", "DEMO", "ONBOARDING", "TRIAL"];
const LEAD_SOURCES = ["BOOK_DEMO", "WEBSITE", "REP_LINK", "REFERRAL", "APP_STORE", "CONFERENCE", "NETWORK", "WALK_IN", "RESEARCH", "OTHER"];
// sign-ups and bookings that arrive by themselves: given to a rep who takes them as they come (founder 2026-10-12)
const INBOUND_SOURCES = ["WEBSITE", "BOOK_DEMO", "APP_STORE"];
const LEAD_INTERESTS = ["STARTER", "GROWTH", "CHURCH_PLUS", "UNSURE"];
const SIZE_BANDS = ["SMALL", "MEDIUM", "LARGE"];
const ACTIVITY_KINDS = ["CALL", "WHATSAPP", "VISIT", "DEMO", "EMAIL", "NOTE"];
// VOICEMAIL: a message left on the answering machine (founder 2026-10-12); like no answer, they were not reached
const ACTIVITY_OUTCOMES = ["REACHED", "NO_ANSWER", "VOICEMAIL"];
/** True when a call's note says only that nobody picked up ("No answer", "didn't pick up", "not answered."). */
export function saysNoAnswer(note) {
  return /^\s*(no answer(ed)?|not answered|unanswered|did ?n[o']?t (answer|pick up)|didnt (answer|pick up)|no pick ?up|not picking up|no reply|rang out|phone (is )?off)\s*[.!]*\s*$/i.test(String(note || ""));
}
const NOT_REACHED = ["NO_ANSWER", "VOICEMAIL"];
// why a church was lost, as choices that can be counted (founder 2026-10-17); the rep's words stay in lost_reason
export const LOST_CATEGORIES = { HAS_SYSTEM: "Already has a system", TOO_SMALL: "Too small for now", NOT_INTERESTED: "Not interested", NO_ANSWER: "Could not reach them", LATER: "Not now, try later", OTHER: "Other" };
// A WhatsApp chat pasted as text (founder 2026-10-13): each message is from the rep or from the church, with the
// sender's name and the time as WhatsApp printed it. Up to 100 messages; the client parses the paste.
function cleanChat(raw) {
  if (!Array.isArray(raw)) return null;
  let total = 0; const out = [];
  for (const m of raw.slice(0, 100)) {
    if (!m || typeof m !== "object") continue;
    const body = String(m.text == null ? "" : m.text).replace(/\r\n?/g, "\n").trim().slice(0, 4000);
    if (!body) continue;
    total += body.length; if (total > 40000) throw failure(400, "That chat is too long. Paste the messages about this church only.");
    out.push({ from: m.from === "REP" ? "REP" : "CHURCH", name: String(m.name || "").trim().slice(0, 80), at: String(m.at || "").trim().slice(0, 40), text: body });
  }
  return out.length ? out : null;
}
const chatSummary = (chat) => { const theirs = (chat || []).filter((m) => m.from === "CHURCH"); const all = chat || []; const last = theirs[theirs.length - 1] || all[all.length - 1]; return last ? (theirs.length ? "Reply: " : "") + last.text.slice(0, 300) : ""; };
const LEAD_VIEWS = ["week", "booked", "followup", "promising", "won", "lost", "all"];
const SALES_TIMEZONE = "Africa/Johannesburg";
// Card giving commission (founder 2026-11-20): what a rep earns once a church they brought in has taken its first
// R1 000 by card. WAPPoint pays Churpay R500 for a machine and R200 for Tap on Phone at that same point.
export const CARD_COMMISSION_AFTER_RAND = 1000;
export const CARD_COMMISSION = Object.freeze({
  CARD_MACHINE: { cents: 20000, label: "Card machine (card giving)", word: "card machine" },
  TAP_ON_PHONE: { cents: 10000, label: "Tap on Phone (card giving)", word: "Tap on Phone" },
});

const oneOf = (value, allowed, fallback) => {
  const key = text(value, 40).toUpperCase().replace(/[\s+-]+/g, "_");
  return allowed.includes(key) ? key : fallback;
};

// The town or suburb in an address, for grouping visits and reports (founder 2026-10-12: the area field held whole
// street addresses, so every church was its own "area"). Street parts (a number, "Street", "Unit", "Block"…), postcodes,
// provinces and the church's own name are dropped; the first place left is the suburb ("Phase 3, 14754 Amanda Street,
// Protea Glen, Johannesburg 1818" → Protea Glen). The rep can always correct it on the lead.
const PROVINCES = /^(gauteng|kwazulu[- ]?natal|kzn|limpopo|mpumalanga|north[- ]?west|free state|eastern cape|western cape|northern cape|south africa|rsa|za)$/i;
const STREET_WORDS = /\b(street|str|st|road|rd|avenue|ave|drive|dr|boulevard|blvd|lane|crescent|cres|close|way|corner|cnr|block|unit|stand|erf|section|phase|extension|ext|plot|farm|no|number|building|complex|centre|center|mall|stadium|hall|department|licen[cs]e)\b\.?/i;
const CHURCH_WORDS = /\b(church|ministr(y|ies)|tabernacle|chapel|assembly|fellowship|cathedral|temple|mission)\b/i;
export function townFromArea(area) {
  const raw = String(area || "").replace(/\([^)]*\)/g, " ").trim();
  if (!raw) return "";
  const parts = raw.split(/[,;\n]|\.\s+/).map((x) => x.replace(/\s+\d{4}\s*$/, "").replace(/\s+/g, " ").trim()).filter(Boolean);
  const clean = parts.filter((x) => !/\d/.test(x) && !PROVINCES.test(x) && !STREET_WORDS.test(x) && !CHURCH_WORDS.test(x) && x.length >= 3);
  const pick = clean[0] || parts.filter((x) => !PROVINCES.test(x)).pop() || "";
  return pick.replace(/\b\w/g, (c) => c.toUpperCase()).slice(0, 80);
}

// City and province (founder 2026-10-17: 'filter churches in crm with city and provinces'): what was typed or came from
// Google Maps wins; otherwise they are read from the town and the address. Marked read either way.
export async function fillRegion(t, leadId, { town = "", area = "", city = "", province = "", name = "" } = {}) {
  const read = await readRegion({ town, area, name, province });
  // Google could not answer: leave it unread so the next CRM sync asks again
  await t.none(`update sales_leads set city = $2, province = $3, region_read_at = case when $4 then null else now() end where id = $1`,
    [leadId, text(city, 80) || read.city || null, normalizeProvince(province) || read.province || null, Boolean(read.retry)]);
}

// City and province from the town and address, else the church's name ("Rhema Tembisa", "Zion Pimville"); when the
// town list does not know the place, Google Maps is asked for the address (founder 2026-10-26: provinces filled in by
// themselves when churches are uploaded).
export async function readRegion({ town = "", area = "", name = "", province = "" } = {}, { google = regionByGoogle } = {}) {
  const hasPlace = String(town || "").trim() || String(area || "").trim();
  let read = hasPlace ? regionFromText(town, area) : regionFromText(name);
  // an address the list does not know, on a church whose name carries a known place ("Shalom Tabernacle Orange Farm")
  if (!read.province && hasPlace && String(name || "").trim()) { const byName = regionFromText(name); if (byName.province) read = byName; }
  if (read.province || normalizeProvince(province)) return read;
  // only an address or a town is looked up: a church's name alone could match a church of that name in another province
  const ask = hasPlace ? [area, town].map((x) => String(x || "").trim()).filter(Boolean).join(", ") : "";
  let g = null;
  try { g = ask ? await google(ask) : null; } catch { return { ...read, retry: true }; }
  return g ? { city: read.city || g.city || null, province: g.province } : read;
}

function parseWhen(value) {
  if (value === null || value === "" || typeof value === "undefined") return null;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) throw failure(400, "Next step date is not a valid date.");
  return date.toISOString();
}

// What the Status column says. Derived, never stored, so it cannot drift from the facts on the lead.
/* The planned step a logged action finishes ("Visit church" is finished by a visit). Booking is never finished by
   the demo itself: "Call to book a demo" is a call that books one. Same words as the CRM's Done buttons. */
const STEP_FINISHED_BY = [
  ["VISIT", null, /visit|\bmeet|go to|pop in/i],
  ["DEMO", null, /demo|present/i],
  ["EMAIL", null, /e-?mail|\bmail\b/i],
  ["WHATSAPP", "REACHED", /whatsapp|message|\bsms\b|\bsend\b|\blink\b/i],
  ["CALL", "REACHED", /\b(call|phone|ring|follow ?up)/i],
];
// The rep "left the planned step as it was" only when both its words and its time are unchanged. The same words with a
// new time is the step planned again (founder 2026-11-17, a rep's report: logging a WhatsApp to Lighthouse Community
// Centre with next step "Demo" and a new date was refused with "Say what happens next and when", because the church's
// planned step was already called Demo, so the new date was thrown away with the finished step).
export function keptPlannedStep(lead, body, now = new Date()) {
  const has = (key) => Object.prototype.hasOwnProperty.call(body || {}, key);
  const sameWords = !has("nextStep") || text(body.nextStep, 160) === text(lead?.nextStep, 160);
  if (!sameWords) return false;
  if (!has("nextStepAt") || body.nextStepAt === null || body.nextStepAt === "") return true;
  const asked = new Date(body.nextStepAt).getTime();
  if (Number.isNaN(asked)) return true;
  // a step the rep wrote down again for a time that has not come yet still stands, even with the same time: a demo at
  // 14:00 today is not finished by the reminder WhatsApp sent at 08:20 (the same rep's report: it "is not working"
  // after the first fix, because she kept the demo's own date and time)
  if (asked > now.getTime()) return false;
  const planned = lead?.nextStepAt ? new Date(lead.nextStepAt).getTime() : NaN;
  return !Number.isNaN(planned) && Math.abs(asked - planned) < 60000;
}

export function stepFinishedBy(step, kind, outcome, { booked = false } = {}) {
  const text = String(step || "");
  if (!text.trim()) return false;
  // "Call to book a demo" is finished only by booking it, not by any call or by the demo
  if (/\bbook/i.test(text)) return booked;
  return STEP_FINISHED_BY.some(([k, o, re]) => k === kind && (!o || o === outcome) && re.test(text));
}

// Reaching the church (an answered call, a WhatsApp or email sent, a visit or a demo) on a step that was due today or
// earlier finishes that step, whatever it was called (founder 2026-10-06: "when the churches have contacted it still
// say follow up or overdue or tomorrow"). A step planned for a later day stays.
export function contactFinishesStep(lead, kind, outcome, now = new Date()) {
  if (!lead || !lead.nextStepAt) return false;
  const reached = outcome === "REACHED" || ["VISIT", "DEMO", "EMAIL"].includes(kind) || (kind === "WHATSAPP" && outcome !== "NO_ANSWER");
  if (!reached) return false;
  // end of today in South Africa (UTC+2 all year)
  const sast = new Date(now.getTime() + 2 * 3600 * 1000);
  const endOfToday = Date.UTC(sast.getUTCFullYear(), sast.getUTCMonth(), sast.getUTCDate(), 23, 59, 59, 999) - 2 * 3600 * 1000;
  return new Date(lead.nextStepAt).getTime() <= endOfToday;
}

const RECENT_CONTACT_MS = 7 * 24 * 3600 * 1000;

export function leadStatus(lead, now = new Date()) {
  const stage = String(lead.stage || "NEW").toUpperCase();
  if (stage === "WON") return { label: "Won", tone: "ok" };
  if (stage === "LOST") return { label: "Lost", tone: "off" };
  const due = lead.nextStepAt ? new Date(lead.nextStepAt) : null;
  const overdue = due && due.getTime() < now.getTime();
  if (stage === "DEMO" && due && !overdue) return { label: "Booked", tone: "new" };
  // the demo's time has passed and nobody said what happened (founder 2026-10-08): done, postponed or no-show?
  if (stage === "DEMO" && overdue && demoAwaiting(lead)) return { label: "Did it happen?", tone: "late" };
  if (Number(lead.noAnswerCount || 0) >= 2) return { label: `No answer ×${Number(lead.noAnswerCount)}`, tone: "late" };
  if (overdue) return { label: "Overdue", tone: "late" };
  if (stage === "TRIAL") return { label: "Nudge", tone: "wait" };
  if (stage === "ONBOARDING") return { label: "Onboarding", tone: "wait" };
  // reached recently and nothing planned yet: say so, not "Follow up" (the follow-up just happened)
  const last = lead.lastActivityAt ? new Date(lead.lastActivityAt).getTime() : 0;
  if (!due && stage !== "NEW" && last && now.getTime() - last < RECENT_CONTACT_MS) return { label: "Contacted", tone: "ok" };
  if (stage === "NEW") return { label: "New", tone: "new" };
  return { label: "Follow up", tone: "wait" };
}

const LEAD_COLUMNS = `
  l.id,
  l.church_name as "churchName",
  l.contact_name as "contactName",
  l.contact_role as "contactRole",
  l.phone,
  l.email,
  l.area,
  l.size_band as "sizeBand",
  l.town,
  l.city,
  l.province,
  l.link,
  l.source,
  l.source_detail as "sourceDetail",
  l.interest,
  l.stage,
  l.next_step as "nextStep",
  l.next_step_at as "nextStepAt",
  l.lost_reason as "lostReason",
  lower(l.owner_email) as "ownerEmail",
  coalesce(r.full_name, l.owner_email) as "ownerName",
  l.contact_message_id as "contactMessageId",
  l.onboarding_request_id as "onboardingRequestId",
  l.church_id as "churchId",
  l.account_id as "accountId",
  l.no_answer_count as "noAnswerCount",
  l.lost_category as "lostCategory",
  l.last_activity_at as "lastActivityAt",
  l.won_at as "wonAt",
  l.lost_at as "lostAt",
  l.created_at as "createdAt",
  l.updated_at as "updatedAt",
  l.sequence,
  l.sequence_step as "sequenceStep",
  l.handover,
  l.postponed_count as "postponedCount",
  l.drive_minutes as "driveMinutes",
  l.current_system as "currentSystem",
  l.decision_maker as "decisionMaker",
  l.demo_reminder_for as "demoReminderFor",
  l.demo_confirmed_at as "demoConfirmedAt",
  l.demo_move_asked_at as "demoMoveAskedAt",
  l.promising_at as "promisingAt",
  l.promising_by as "promisingBy",
  l.ai_warmth as "aiWarmth",
  l.ai_warmth_reason as "aiWarmthReason"
`;
const LEAD_FROM = `from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)`;
// a demo booking or website message (m) from someone the pipeline already has: same email, or same phone (last nine digits)
const MESSAGE_MATCH_SQL = `select 1 from sales_leads l where l.stage <> 'LOST' and l.contact_message_id is distinct from m.id and (
    (nullif(lower(trim(coalesce(m.email, ''))), '') is not null and lower(coalesce(l.email, '')) = lower(trim(m.email)))
    or (length(regexp_replace(coalesce(m.phone, ''), '\\D', '', 'g')) >= 9
        and right(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g'), 9) = right(regexp_replace(m.phone, '\\D', '', 'g'), 9)))`;

// SQL for each pill. "This week" is what needs doing now: due this week, overdue, or newly arrived.
const VIEW_SQL = {
  week: `l.stage in ('NEW','CONTACTED','DEMO','ONBOARDING','TRIAL') and (
      l.next_step_at < date_trunc('week', now() at time zone '${SALES_TIMEZONE}') at time zone '${SALES_TIMEZONE}' + interval '7 days'
      or l.created_at >= date_trunc('week', now() at time zone '${SALES_TIMEZONE}') at time zone '${SALES_TIMEZONE}'
    )`,
  booked: `l.stage = 'DEMO' and l.next_step_at >= now()`,
  followup: `l.stage in ('NEW','CONTACTED','DEMO','ONBOARDING','TRIAL') and not (l.stage = 'DEMO' and l.next_step_at >= now())`,
  // the open churches; which of them are promising is the score's call (promisingLeads below)
  promising: `l.stage in ('NEW','CONTACTED','DEMO','ONBOARDING','TRIAL')`,
  won: `l.stage = 'WON' and l.won_at >= now() - interval '30 days'`,
  lost: `l.stage = 'LOST'`,
  all: `true`,
};

const PAID_SUBSCRIPTION_SQL = `
  upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
  and upper(coalesce(pi.status, '')) in ('PAID', 'COMPLETE', 'COMPLETED', 'CONFIRMED', 'SUCCESS', 'SUCCESSFUL')`;

// Which of the three commissions a plan earns. Annual wins over tier: the workbook pays R1,000 for any annual plan.
// How promising a lead is, 0–100 (founder 2026-10-08): how far along it is, how big the church is, how it came in,
// whether they answered lately; three unanswered tries in a row count against it. "Hot" from 70, "Warm" from 40.
export function leadScore(lead, now = new Date()) {
  const stage = { NEW: 10, CONTACTED: 30, DEMO: 60, ONBOARDING: 80, TRIAL: 85 }[String(lead.stage || "").toUpperCase()];
  if (stage == null) return null; // won or lost
  let score = stage;
  score += { LARGE: 15, MEDIUM: 8 }[String(lead.sizeBand || "").toUpperCase()] || 0;
  if (["REFERRAL", "BOOK_DEMO", "WEBSITE", "REP_LINK", "NETWORK"].includes(String(lead.source || "").toUpperCase())) score += 10;
  const last = lead.lastActivityAt ? new Date(lead.lastActivityAt) : null;
  if (last && now - last < 7 * 864e5 && !Number(lead.noAnswerCount || 0)) score += 10;
  if (Number(lead.noAnswerCount || 0) >= 3) score -= 15;
  if (isCooling(lead)) score -= 25; // moved their demo twice or more
  if (lead.promisingAt) score += 15; // a rep marked it promising after talking to them (founder 2026-10-19)
  // what the church said in the notes, as the AI reads them: −10 to +15 (founder 2026-10-19: 'build all')
  if (Number.isFinite(Number(lead.aiWarmth)) && lead.aiWarmth !== null) score += Math.max(-10, Math.min(15, Math.round(Number(lead.aiWarmth))));
  return Math.max(0, Math.min(100, score));
}
// A demo is booked and not yet held: the lead is at Demo, the after-demo follow-ups have not started, and the planned
// step is the demo itself (booking writes "Demo"; a Demo-stage lead whose step is "Call again" is not waiting on one)
export function demoAwaiting(lead) {
  return String(lead.stage || "").toUpperCase() === "DEMO" && lead.sequence !== "AFTER_DEMO" && /\bdemo\b/i.test(String(lead.nextStep || ""));
}
// Promising (founder 2026-10-19: 'we dont have promising on our crm?'): Hot or Warm by the score, or marked by a rep;
// the most promising first
export const PROMISING_FROM = 40;
export function promisingLeads(leads, now = new Date()) {
  return leads
    .map((l) => ({ l, s: leadScore(l, now) }))
    .filter(({ l, s }) => s != null && (s >= PROMISING_FROM || l.promisingAt))
    .sort((a, b) => b.s - a.s || String(a.l.churchName || "").localeCompare(String(b.l.churchName || "")))
    .map(({ l }) => l);
}
// a church that moved its demo twice or more is cooling (founder 2026-10-08)
export function isCooling(lead) {
  return demoAwaiting(lead) && Number(lead.postponedCount || 0) >= 2;
}
export const POSTPONE_REASONS = Object.freeze({ CHURCH: "the church asked", REP: "the rep could not make it", NO_SHOW: "nobody was there at the time" });
// After a demo the next steps come by themselves, each when the one before is done (founder 2026-10-08)
export const AFTER_DEMO_SEQUENCE = Object.freeze([
  { step: "WhatsApp: thank them and send the sign-up link", days: 2 },
  { step: "Call: answer their questions and help them sign up", days: 3 },
  { step: "Send the sign-up link again by WhatsApp or email, and offer to fill it in together", days: 2 },
]);
// The next working-day slots for a rep, at most `perDay` steps a day from 09:00, half an hour apart, after what they
// already have planned. Dates are church time (SAST, UTC+2 all year).
export function planSlots(count, taken = {}, { perDay = 10, from = new Date() } = {}) {
  const out = []; const day = new Date(from.getTime() + 2 * 3600e3); // SAST wall clock
  day.setUTCHours(0, 0, 0, 0);
  while (out.length < count) {
    day.setUTCDate(day.getUTCDate() + 1);
    const dow = day.getUTCDay(); if (dow === 0 || dow === 6) continue;
    const key = day.toISOString().slice(0, 10);
    for (let i = Number(taken[key] || 0); i < perDay && out.length < count; i += 1) {
      const minutes = 9 * 60 + i * 30; // 09:00, 09:30 … 13:30
      out.push(new Date(Date.UTC(day.getUTCFullYear(), day.getUTCMonth(), day.getUTCDate(), Math.floor(minutes / 60) - 2, minutes % 60)));
    }
  }
  return out;
}

// Give churches with no next step a first one, spread over the rep's coming working days, ten a day (founder
// 2026-10-08: an import of 82 churches left 77 with nothing planned, so they never showed in This week; 2026-10-09:
// 80 open leads had no step again, so this now also runs for every rep each morning): a call when there is a phone,
// an email when there is only an email, a visit when there is neither.
export async function planFirstStepsFor(t, ownerEmail, leadIds = null) {
  if (!ownerEmail) return 0;
  const leads = await t.any(
    `select id, phone, email from sales_leads
      where lower(owner_email) = lower($1) and next_step_at is null and stage in ('NEW','CONTACTED')
        and ($2::uuid[] is null or id = any($2::uuid[]))
      order by case size_band when 'LARGE' then 0 when 'MEDIUM' then 1 when 'SMALL' then 3 else 2 end, created_at, church_name`, // big churches first (founder 2026-10-12)
    [ownerEmail, leadIds && leadIds.length ? leadIds : null]
  );
  if (!leads.length) return 0;
  // ten a day around what is already booked: never on a demo or a visit, nor on another call (sales-calendar.js)
  const events = await repEvents(t, ownerEmail, new Date(), new Date(Date.now() + 90 * 864e5));
  const steps = leads.map((l) => (String(l.phone || "").replace(/\D/g, "").length >= 9 ? "First call: introduce Churpay and book a demo" : l.email ? "Email: introduce Churpay and ask for a call" : "Visit the church: introduce Churpay"));
  // calls go into the hours this rep's churches answer best (founder 2026-10-25)
  const slots = planFreeSlots(steps.map(stepKind), events, { hours: await repBestHours(t, ownerEmail) });
  for (let i = 0; i < leads.length; i += 1) {
    await t.none(`update sales_leads set next_step = $2, next_step_at = $3, updated_at = now() where id = $1`, [leads[i].id, steps[i], slots[i] || null]);
  }
  return leads.length;
}

// Every active rep's unplanned churches, each morning before the digest (so the digest already shows them).
export async function planFirstStepsForEveryone(dbLike = defaultDb) {
  const reps = await dbLike.any(`select distinct lower(owner_email) as email from sales_leads where owner_email is not null and next_step_at is null and stage in ('NEW','CONTACTED')`);
  let planned = 0;
  for (const r of reps) planned += await dbLike.tx((t) => planFirstStepsFor(t, r.email));
  return planned;
}

export function commissionKind(planCode) {
  const code = String(planCode || "").toUpperCase();
  if (/ANNUAL|YEAR/.test(code)) return "ANNUAL";
  if (/CHURCH_PLUS/.test(code)) return "CHURCH_PLUS_MONTHLY";
  if (/GROWTH/.test(code)) return "GROWTH_MONTHLY";
  return null;
}

// The church kit reps sell on site (brand/documents church-kit, 29 Sep 2026). Prices are what the church pays and
// costs what Churpay pays the supplier, both per unit in cents and without VAT (Churpay is not VAT-registered).
export const HARDWARE_ITEMS = [
  { code: "QR_STANDS", label: "Giving QR stands (5)", priceCents: 79000, costCents: 40000 },
  { code: "KIOSK_FLOOR_IPAD10", label: "Kiosk check-in, floor · iPad 10th gen", priceCents: 1690000, costCents: 1370000 },
  { code: "KIOSK_FLOOR_IPAD", label: "Kiosk check-in, floor · latest iPad", priceCents: 1890000, costCents: 1600000 },
  { code: "KIOSK_DESK_IPAD10", label: "Kiosk check-in, desk · iPad 10th gen", priceCents: 1590000, costCents: 1295000 },
  { code: "KIOSK_DESK_IPAD", label: "Kiosk check-in, desk · latest iPad", priceCents: 1790000, costCents: 1525000 },
  { code: "KIOSK_SAMSUNG", label: "Kiosk check-in, Samsung", priceCents: 1490000, costCents: 1170000 },
  { code: "FOYER_IPAD10", label: "Foyer giving tablet · iPad 10th gen", priceCents: 1090000, costCents: 820000 },
  { code: "FOYER_IPAD", label: "Foyer giving tablet · latest iPad", priceCents: 1290000, costCents: 1050000 },
  { code: "PRINTER_KIT", label: "Printer kit (printer + 2 label rolls)", priceCents: 690000, costCents: 552500 },
  { code: "LABEL_ROLL", label: "Label roll DK-11209", priceCents: 39000, costCents: 29000 },
  { code: "SETUP_VISIT", label: "On-site setup visit", priceCents: 95000, costCents: 0 },
];

// The rep's share of what Churpay keeps on a sale: never negative, so a free QR pack earns nothing.
export function hardwareCommissionCents({ priceCents, costCents, quantity = 1, commissionBp = 1000 }) {
  const kept = Math.max(0, Number(priceCents || 0) - Number(costCents || 0)) * Math.max(0, Number(quantity || 0));
  return Math.round((kept * Number(commissionBp || 0)) / 10000);
}

// "2026-09" → the first of that month; anything else → this month in church time.
export function statementMonth(value, now = new Date()) {
  const match = /^(\d{4})-(\d{2})$/.exec(String(value || ""));
  if (match && Number(match[2]) >= 1 && Number(match[2]) <= 12) return `${match[1]}-${match[2]}-01`;
  const local = now.toLocaleDateString("en-CA", { timeZone: SALES_TIMEZONE });
  return `${local.slice(0, 7)}-01`;
}

const csvCell = (v) => {
  const t = v instanceof Date ? v.toLocaleString("en-CA", { timeZone: "Africa/Johannesburg", hour12: false }).replace(",", "").slice(0, 16) : String(v == null ? "" : v);
  // a cell that starts like a formula (=, +, -, @) is kept as text: Excel would run it, and lead names come from public forms
  const safe = /^[=+\-@\t\r]/.test(t) ? `'${t}` : t;
  return /[",\n\r]/.test(safe) ? `"${safe.replace(/"/g, '""')}"` : safe;
};
const csv = (headers, rows) => [headers, ...rows].map((r) => r.map(csvCell).join(",")).join("\r\n") + "\r\n";
// How likely an open lead is to become a paid church, by stage. Used for the month's forecast only.
export const STAGE_PROBABILITY = Object.freeze({ NEW: 0.05, CONTACTED: 0.1, DEMO: 0.3, ONBOARDING: 0.6, TRIAL: 0.8 });
export function forecastChurches(stageCounts = {}) {
  return Object.entries(STAGE_PROBABILITY).reduce((sum, [stage, p]) => sum + Number(stageCounts[stage] || 0) * p, 0);
}

// ---- calendar (RFC 5545). Times go out in UTC; text is escaped and lines folded at 75 octets.
const icsText = (v) => String(v ?? "").replace(/\\/g, "\\\\").replace(/\r?\n/g, "\\n").replace(/([,;])/g, "\\$1");
const icsStamp = (d) => new Date(d).toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
const icsFold = (line) => { const out = []; let rest = line; while (Buffer.byteLength(rest) > 74) { let cut = 74; while (Buffer.byteLength(rest.slice(0, cut)) > 74) cut -= 1; out.push(rest.slice(0, cut)); rest = " " + rest.slice(cut); } out.push(rest); return out.join("\r\n"); };
export function leadEvent(lead, now = new Date()) {
  const start = new Date(lead.nextStepAt);
  const minutes = String(lead.stage).toUpperCase() === "DEMO" ? 45 : 30;
  const end = new Date(start.getTime() + minutes * 60000);
  const who = [lead.contactName, lead.contactRole].filter(Boolean).join(", ");
  const description = [lead.nextStep ? `Next step: ${lead.nextStep}` : "", who ? `Contact: ${who}` : "", lead.phone ? `Phone: ${lead.phone}` : "", lead.email ? `Email: ${lead.email}` : "", lead.ownerName ? `Owner: ${lead.ownerName}` : ""].filter(Boolean).join("\n");
  return ["BEGIN:VEVENT", `UID:lead-${lead.id}@churpay.com`, `DTSTAMP:${icsStamp(now)}`, `DTSTART:${icsStamp(start)}`, `DTEND:${icsStamp(end)}`,
    `SUMMARY:${icsText(`${lead.nextStep || "Follow up"} · ${lead.churchName}`)}`, lead.area ? `LOCATION:${icsText(lead.area)}` : null, description ? `DESCRIPTION:${icsText(description)}` : null,
    "BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Churpay sales", "TRIGGER:-PT30M", "END:VALARM", "END:VEVENT"].filter(Boolean);
}
export function calendarFile(name, leads, now = new Date()) {
  const lines = ["BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//Churpay//Sales CRM//EN", "CALSCALE:GREGORIAN", "METHOD:PUBLISH", `X-WR-CALNAME:${icsText(name)}`, "X-WR-TIMEZONE:Africa/Johannesburg", "REFRESH-INTERVAL;VALUE=DURATION:PT30M", "X-PUBLISHED-TTL:PT30M"];
  leads.filter((l) => l.nextStepAt).forEach((l) => lines.push(...leadEvent(l, now)));
  lines.push("END:VCALENDAR");
  return lines.map(icsFold).join("\r\n") + "\r\n";
}
const TEMPLATE_CHANNELS = ["WHATSAPP", "EMAIL"];

const digits = (v) => String(v || "").replace(/\D/g, "").slice(-9);
const FILE_KINDS = { PHOTO: /^image\/(jpeg|png|webp|heic|heif)$/i, VOICE: /^audio\/(webm|ogg|mp4|mpeg|aac|m4a|x-m4a|wav)$/i };
const MAX_FILE_BYTES = 6 * 1024 * 1024;
export function sniffImage(head) {
  if (!head || head.length < 12) return null;
  if (head[0] === 0xff && head[1] === 0xd8 && head[2] === 0xff) return "image/jpeg";
  if (head[0] === 0x89 && head.toString("ascii", 1, 4) === "PNG") return "image/png";
  if (head.toString("ascii", 0, 4) === "RIFF" && head.toString("ascii", 8, 12) === "WEBP") return "image/webp";
  if (head.toString("ascii", 4, 8) === "ftyp" && /^(heic|heix|hevc|mif1|msf1)$/.test(head.toString("ascii", 8, 12))) return "image/heic";
  return null;
}

// a photo or voice note arrives as a data URL or plain base64 with its mime; only the kinds a visit produces
function decodeActivityFile(input) {
  if (!input || typeof input !== "object") return null;
  const kind = String(input.kind || "").toUpperCase();
  if (!FILE_KINDS[kind]) throw failure(400, "Attachments are a photo or a voice note.");
  let mime = text(input.mime, 80).toLowerCase().split(";")[0].trim(); let raw = String(input.data || "");
  const m = /^data:([^;,]+)(?:;[^,]*?)?;base64,(.+)$/s.exec(raw); // "data:audio/webm;codecs=opus;base64,…" too
  if (m) { mime = mime || m[1].toLowerCase(); raw = m[2]; }
  // phones sometimes send a photo with no type (application/octet-stream): read the first bytes instead
  if (kind === "PHOTO" && !FILE_KINDS.PHOTO.test(mime)) mime = sniffImage(Buffer.from(raw.slice(0, 64), "base64")) || mime;
  if (!FILE_KINDS[kind].test(mime)) throw failure(400, kind === "PHOTO" ? "That file is not a photo we can read. Take the photo again with the camera." : "Voice notes must be an audio recording.");
  const bytes = Buffer.from(raw, "base64");
  if (!bytes.length) throw failure(400, "The attachment is empty.");
  if (bytes.length > MAX_FILE_BYTES) throw failure(400, "Each attachment must be 6 MB or smaller.");
  return { kind, mime, bytes, filename: text(input.name, 120) || (kind === "PHOTO" ? "photo" : "voice-note") };
}

export function createSalesCrmRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireSales = requireSuperRole("OWNER", "SALES");
  const requireOwner = requireSuperRole("OWNER");
  // Team pay: the HR person keeps the team list and prepares the pay runs; approving and paying stay the owner's
  const requireOwnPassword = requireSuperRole("SALES", "ACCOUNTANT", "HR", "STANDBY"); // staff are handed a temporary password too
  const requireHr = requireSuperRole("OWNER", "HR");
  const requireApprover = requireSuperRole("OWNER", "STANDBY", "ACCOUNTANT", "HR"); // staff within their approval limit (batch 3)

  const actor = (req) => email(req.superAdmin?.email);
  const isRep = (req) => String(req.superAdmin?.superRole || "").toUpperCase() === "SALES";

  // A rep's token lives 12 hours. Deactivating them has to bite at once, so every request re-checks the row.
  async function loadActor(req) {
    const me = actor(req);
    let rep = await db.oneOrNone(
      `select id, lower(email) as email, full_name as "fullName", phone, active, earns_commission as "earnsCommission",
              referral_code as "referralCode", calendar_token as "calendarToken", monthly_target as "monthlyTarget", contact_email as "contactEmail"
       from sales_reps where lower(email) = $1 limit 1`,
      [me]
    );
    if (isRep(req)) {
      if (!rep?.active) throw failure(403, "This sales account is no longer active.");
      return rep;
    }
    if (!rep && String(req.superAdmin?.superRole || "").toUpperCase() !== "OWNER") return { email: me, fullName: "", active: true }; // HR and other staff are not on the sales team
    if (!rep) {
      // the owner has more than one sign-in email; they are one person on the sales team (2026-10-09: a second
      // "Owner" row appeared for the Gmail address)
      rep = await db.oneOrNone(
        `select r.id, lower(r.email) as email, r.full_name as "fullName", r.phone, r.active, r.earns_commission as "earnsCommission",
                r.referral_code as "referralCode", r.calendar_token as "calendarToken", r.monthly_target as "monthlyTarget", r.contact_email as "contactEmail"
           from sales_reps r join super_admin_credentials c on lower(c.email) = lower(r.email)
          where coalesce(c.super_role, 'OWNER') = 'OWNER' and r.active order by r.created_at limit 1`
      );
    }
    if (!rep) {
      rep = await db.one(
        `insert into sales_reps (email, full_name, earns_commission, referral_code)
         values ($1, $2, false, $3)
         on conflict (lower(email)) do update set updated_at = now()
         returning id, lower(email) as email, full_name as "fullName", phone, active, earns_commission as "earnsCommission",
                   referral_code as "referralCode", calendar_token as "calendarToken", monthly_target as "monthlyTarget", contact_email as "contactEmail"`,
        [me, text(process.env.SUPER_ADMIN_NAME, 80) || "Owner", newReferralCode(text(process.env.SUPER_ADMIN_NAME, 80) || "owner")]
      );
    }
    if (!rep.calendarToken) rep.calendarToken = (await db.one(`update sales_reps set calendar_token = $2 where id = $1 returning calendar_token as token`, [rep.id, newCalendarToken()])).token;
    return rep;
  }
  const newCalendarToken = () => crypto.randomBytes(32).toString("hex");
  const apiBase = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  const calendarUrl = (token) => `${apiBase()}/api/super/sales/calendar/${token}.ics`;
  // the private calendar address is the key: no sign-in, so it answers 404 for anything it does not know
  async function requireCalendarToken(req, res, next) {
    try {
      const token = String(req.params.token || "");
      const rep = /^[0-9a-f]{64}$/.test(token) ? await db.oneOrNone(
        `select r.id, lower(r.email) as email, r.full_name as "fullName",
                exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES') as "canSignIn"
         from sales_reps r where r.calendar_token = $1 and r.active`, [token]) : null;
      if (!rep) return res.status(404).type("text/plain").send("Not found");
      req.calendarRep = rep; next();
    } catch (err) { console.error("[super/sales] calendar", err?.message || err); res.status(500).type("text/plain").send("Try again"); }
  }
  async function calendarLeads(rep, leadId = null) {
    const params = []; const where = [`l.next_step_at is not null`];
    if (rep.canSignIn) { params.push(rep.email); where.push(`lower(l.owner_email) = $${params.length}`); }
    if (leadId) { params.push(leadId); where.push(`l.id = $${params.length}`); }
    else where.push(`l.stage not in ('WON','LOST') and l.next_step_at between now() - interval '14 days' and now() + interval '180 days'`);
    return db.any(`select ${LEAD_COLUMNS} ${LEAD_FROM} where ${where.join(" and ")} order by l.next_step_at limit 500`, params);
  }
  const sendCalendar = (res, name, body) => { res.setHeader("Content-Type", "text/calendar; charset=utf-8"); res.setHeader("Cache-Control", "private, max-age=300"); res.setHeader("Content-Disposition", `inline; filename="${name}.ics"`); res.send(body); };

  function newReferralCode(fullName) {
    const first = String(fullName || "").trim().split(/\s+/)[0].toLowerCase().replace(/[^a-z]/g, "") || "rep";
    return `${first.slice(0, 16)}-${crypto.randomBytes(2).toString("hex")}`;
  }

  // Every activity is a touch on the lead, including the ones the system writes for itself — a lead that applied
  // through a rep's link has been worked. Without this the pipeline shows "Last activity: -" on a lead whose own
  // history says otherwise, which is the column you read to decide who to chase.
  async function logActivity(t, leadId, { kind, outcome = null, note = null, actorEmail }) {
    const row = await t.one(
      `insert into sales_activities (lead_id, kind, outcome, note, actor_email) values ($1,$2,$3,nullif($4,''),$5) returning id`,
      [leadId, kind, outcome, text(note, 2000), actorEmail]
    );
    await t.none(`update sales_leads set last_activity_at = now(), updated_at = now() where id = $1`, [leadId]);
    await notifyOwnersOfRepActivity(t, leadId, { id: row.id, kind, outcome, note, actorEmail }).catch((err) => console.error("[sales] owner notification", err?.message || err));
  }

  // Every update a rep logs reaches the owner as a notification (founder 2026-10-09: "any update we get from Sine
  // should be on notification, then open her team activity"). Only reps' own entries: the owner's and Churpay's are
  // not news to the owner.
  const OUTCOME_WORDS = { REACHED: "answered", REPLIED: "they replied", NO_ANSWER: "no answer", VOICEMAIL: "voicemail", BUSY: "busy", CALLBACK: "call back", WRONG_NUMBER: "wrong number" };
  async function notifyOwnersOfRepActivity(t, leadId, { id, kind, outcome, note, actorEmail, replied = false }) {
    const rep = await t.oneOrNone(
      `select coalesce(r.full_name, c.email) as name from super_admin_credentials c left join sales_reps r on lower(r.email) = lower(c.email)
        where lower(c.email) = lower($1) and upper(coalesce(c.super_role, '')) = 'SALES'`, [actorEmail || ""]);
    if (!rep) return;
    const lead = await t.oneOrNone(`select church_name as "churchName" from sales_leads where id = $1`, [leadId]);
    const owners = (await t.any(`select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'`)).map((r) => r.email).filter((e) => e !== String(actorEmail || "").toLowerCase());
    if (!owners.length) return;
    const first = String(rep.name || "").split(" ")[0] || rep.name;
    const verb = { CALL: "called", WHATSAPP: "WhatsApped", EMAIL: "emailed", VISIT: "visited", NOTE: "left a note on", STAGE: "moved", DEMO: "had a demo with", SMS: "texted" }[kind] || String(kind || "").toLowerCase();
    // only a call is "answered": a WhatsApp or email was sent, or the church replied (founder 2026-10-16: 'notifications
    // on crm says answerd to email or whatsapp sent')
    const word = replied ? "they replied" : outcome === "REACHED" && kind !== "CALL" ? "sent" : outcome ? OUTCOME_WORDS[outcome] || String(outcome).toLowerCase().replace(/_/g, " ") : "";
    const title = `${first} ${verb} ${lead?.churchName || "a church"}${word ? " · " + word : ""}`;
    for (const to of owners) {
      await t.none(
        `insert into sales_notifications (recipient_email, kind, lead_id, activity_id, actor_email, title, body) values ($1, 'TEAM', $2, $3, $4, $5, $6)`,
        [to, leadId, id || null, actorEmail, text(title, 200), note ? text(note, 500) : null]
      ).catch((err) => { if (err?.code !== "42P01") throw err; });
    }
  }

  // Keeps the pipeline honest without anyone typing: demo bookings and church enquiries become leads, a lead whose
  // contact starts onboarding moves to ONBOARDING, and an approved church moves to TRIAL or WON.
  let lastSyncAt = 0;
  async function syncLeads({ force = false } = {}) {
    const now = Date.now();
    if (!force && now - lastSyncAt < 60_000) return;
    lastSyncAt = now;
    // the API runs several processes; two syncs at once could each make the same rep-link lead
    const lock = await db.one(`select pg_try_advisory_lock(hashtext('churpay_sales_sync')) as ok`);
    if (!lock.ok) return;
    try {
      await syncLeadsOnce();
    } finally {
      await db.none(`select pg_advisory_unlock(hashtext('churpay_sales_sync'))`).catch(() => {});
    }
  }
  async function syncLeadsOnce() {
    // a sign-up started together in the CRM ties itself to its lead first (founder 2026-10-25)
    await settleSignupHandoffs(db).catch((err) => { if (err?.code !== "42P01") console.error("[sales] signup handoffs", err?.message || err); });

    await db.none(
      `
      insert into sales_leads (
        church_name, contact_name, phone, email, source, source_detail, interest, stage,
        next_step, next_step_at, contact_message_id, created_by, created_at
      )
      select
        coalesce(nullif(trim(m.church_name), ''), m.full_name),
        m.full_name,
        nullif(trim(m.phone), ''),
        lower(m.email),
        case when m.source = 'book-demo' then 'BOOK_DEMO' else 'WEBSITE' end,
        case when m.source = 'book-demo' then 'Demo booking' else 'Website message' end,
        'UNSURE',
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            and upper(coalesce(m.booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED') then 'DEMO'
          else 'NEW'
        end,
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            and upper(coalesce(m.booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED')
            -- an online demo says so, so the calendar adds no driving around it (founder 2026-10-22)
            then 'Demo' || case when m.meeting_type ~* 'meet|zoom|teams|online|video|whatsapp' then ' online · ' || m.meeting_type else '' end
          else 'First call'
        end,
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            then (m.preferred_date + coalesce(m.preferred_time, time '09:00')) at time zone '${SALES_TIMEZONE}'
          else null
        end,
        m.id,
        'system',
        m.created_at
      from public_contact_messages m
      where (m.source = 'book-demo' or nullif(trim(m.church_name), '') is not null)
        and not exists (select 1 from sales_leads l where l.contact_message_id = m.id)
        and not exists (select 1 from sales_activities a where a.client_ref = 'msg:' || m.id::text)
        and not exists (${MESSAGE_MATCH_SQL})
      `
    );
    // ...and the message goes on the lead that already has this contact (once: client_ref msg:<id>)
    const onExisting = await db.any(
      `
      insert into sales_activities (lead_id, kind, note, actor_email, client_ref, created_at)
      select distinct on (m.id) l.id, 'NOTE',
             case when m.source = 'book-demo' then 'Booked a demo on churpay.com' || coalesce(' for ' || to_char(m.preferred_date, 'DD Mon') || coalesce(' ' || to_char(m.preferred_time, 'HH24:MI'), ''), '')
                  else 'Sent a message on churpay.com' end
               || coalesce(': ' || nullif(left(trim(m.message), 400), ''), ''),
             'system', 'msg:' || m.id::text, m.created_at
      from public_contact_messages m
      join sales_leads l on ${MESSAGE_MATCH_SQL.replace("select 1 from sales_leads l where ", "")}
      where (m.source = 'book-demo' or nullif(trim(m.church_name), '') is not null)
        and not exists (select 1 from sales_leads x where x.contact_message_id = m.id)
      order by m.id, l.created_at desc
      on conflict (client_ref) where client_ref is not null do nothing
      returning lead_id as "leadId", (select source from public_contact_messages where 'msg:' || id::text = client_ref) as source,
                (select (preferred_date + coalesce(preferred_time, time '09:00')) at time zone '${SALES_TIMEZONE}' from public_contact_messages where 'msg:' || id::text = client_ref) as "demoAt"
      `
    );
    for (const row of onExisting) {
      await db.none(
        `update sales_leads set last_activity_at = now(), updated_at = now(),
           stage = case when $2 and stage in ('NEW', 'CONTACTED') then 'DEMO' else stage end,
           next_step = case when $2 and stage in ('NEW', 'CONTACTED', 'DEMO') then 'Demo' else next_step end,
           next_step_at = case when $2 and stage in ('NEW', 'CONTACTED', 'DEMO') then $3 else next_step_at end
         where id = $1`,
        [row.leadId, row.source === "book-demo" && Boolean(row.demoAt), row.demoAt || null]
      );
    }

    const linked = await db.any(
      `
      with pick as (
        select distinct on (o.id) o.id as request_id, l.id as lead_id
        from church_onboarding_requests o
        left join sales_reps lr on lower(lr.referral_code) = lower(o.sales_rep_code) and lr.active
        join sales_leads l on l.onboarding_request_id is null
          and l.stage not in ('WON', 'LOST')
          and o.created_at >= l.created_at - interval '1 day'
          and (
            (l.email is not null and lower(l.email) in (lower(o.admin_email), lower(o.church_contact_email), lower(o.pastor_email)))
            or (
              length(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g')) >= 9
              and right(regexp_replace(l.phone, '\\D', '', 'g'), 9) in (
                right(regexp_replace(coalesce(o.admin_phone, ''), '\\D', '', 'g'), 9),
                right(regexp_replace(coalesce(o.church_contact_phone, ''), '\\D', '', 'g'), 9),
                right(regexp_replace(coalesce(o.pastor_phone, ''), '\\D', '', 'g'), 9)
              )
            )
          )
          -- signed up with a rep's link: only that rep's lead (or one nobody owns) may claim it
          and (lr.email is null or l.owner_email is null or lower(l.owner_email) = lower(lr.email))
        where not exists (select 1 from sales_leads x where x.onboarding_request_id = o.id)
        order by o.id, (lower(coalesce(l.owner_email, '')) = lower(coalesce(lr.email, '-'))) desc, l.created_at asc
      )
      update sales_leads l
      set
        onboarding_request_id = p.request_id,
        stage = case when l.stage in ('NEW', 'CONTACTED', 'DEMO') then 'ONBOARDING' else l.stage end,
        updated_at = now()
      from pick p
      where l.id = p.lead_id and l.onboarding_request_id is null
      returning l.id
      `
    );
    for (const row of linked) {
      await logActivity(db, row.id, { kind: "STAGE", note: "Started onboarding on churpay.com", actorEmail: "system" });
    }

    // A church marked Lost that signs up within 6 months of it comes back to the rep who worked it, history and all,
    // so the sale is theirs (founder 2026-10-07: "if the church we said is lost joins us later on, can the sale go to
    // the rep that initially contacted them" -> yes, for 6 months). After 6 months it is a new church. Signing up with
    // another rep's link leaves it to that rep (the lead below is made for them); a rep who has left hands it back
    // to the owner to assign.
    const revived = await db.any(
      `
      with pick as (
        select distinct on (o.id) o.id as request_id, l.id as lead_id, l.lost_at, l.lost_reason
        from church_onboarding_requests o
        left join sales_reps lr on lower(lr.referral_code) = lower(o.sales_rep_code) and lr.active
        join sales_leads l on l.onboarding_request_id is null
          and l.stage = 'LOST' and l.lost_at is not null
          and o.created_at >= l.lost_at and o.created_at < l.lost_at + interval '6 months'
          and (
            (l.email is not null and lower(l.email) in (lower(o.admin_email), lower(o.church_contact_email), lower(o.pastor_email)))
            or (
              length(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g')) >= 9
              and right(regexp_replace(l.phone, '\\D', '', 'g'), 9) in (
                right(regexp_replace(coalesce(o.admin_phone, ''), '\\D', '', 'g'), 9),
                right(regexp_replace(coalesce(o.church_contact_phone, ''), '\\D', '', 'g'), 9),
                right(regexp_replace(coalesce(o.pastor_phone, ''), '\\D', '', 'g'), 9)
              )
            )
          )
          and (lr.email is null or lower(coalesce(l.owner_email, '')) = lower(lr.email))
        where not exists (select 1 from sales_leads x where x.onboarding_request_id = o.id)
          and lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined')
          and lower(coalesce(o.admin_email, '')) not like '%@example.com'
        order by o.id, l.lost_at desc
      )
      update sales_leads l
      set
        onboarding_request_id = p.request_id,
        stage = 'ONBOARDING',
        lost_at = null,
        lost_reason = null,
        owner_email = case when exists (select 1 from sales_reps r where lower(r.email) = lower(l.owner_email) and not r.active)
                           then null else l.owner_email end,
        next_step = 'They came back: call to welcome them',
        next_step_at = now(),
        updated_at = now()
      from pick p
      where l.id = p.lead_id and l.onboarding_request_id is null
      returning l.id, l.church_name as "churchName", lower(l.owner_email) as "ownerEmail", p.lost_at as "lostAt", p.lost_reason as "lostReason"
      `
    );
    for (const row of revived) {
      const months = Math.max(0, Math.round((Date.now() - new Date(row.lostAt).getTime()) / (30.44 * 864e5)));
      await logActivity(db, row.id, {
        kind: "STAGE",
        note: `Came back: signed up on churpay.com ${months < 1 ? "within a month" : `${months} month${months === 1 ? "" : "s"}`} after being marked lost${row.lostReason ? ` (${row.lostReason})` : ""}`,
        actorEmail: "system",
      });
      if (row.ownerEmail) await notifyAssigned(row.ownerEmail, [row.churchName], "system");
    }

    // A church that applied through a rep's link (churpay.com/onboarding?rep=code). If the contact match above
    // already tied it to a lead nobody owns, the rep gets that lead; if no lead exists at all, one is made for them.
    await db.none(
      `
      update sales_leads l
      set owner_email = lower(r.email), updated_at = now()
      from church_onboarding_requests o
      join sales_reps r on lower(r.referral_code) = lower(o.sales_rep_code) and r.active
      where l.onboarding_request_id = o.id and l.owner_email is null
      `
    );
    const viaLink = await db.any(
      `
      insert into sales_leads (
        church_name, contact_name, phone, email, area, source, source_detail, interest, stage,
        owner_email, onboarding_request_id, created_by, created_at
      )
      select
        o.church_name, o.admin_full_name, o.admin_phone, lower(o.admin_email), o.church_city, 'REP_LINK', 'Signed up with ' || r.full_name || '''s link',
        case when upper(coalesce(o.subscription_plan_code, '')) like '%CHURCH_PLUS%' then 'CHURCH_PLUS'
             when upper(coalesce(o.subscription_plan_code, '')) like '%GROWTH%' then 'GROWTH' else 'STARTER' end,
        'ONBOARDING', lower(r.email), o.id, 'system', o.created_at
      from church_onboarding_requests o
      join sales_reps r on lower(r.referral_code) = lower(o.sales_rep_code) and r.active
      where o.sales_rep_code is not null
        and not exists (select 1 from sales_leads l where l.onboarding_request_id = o.id)
      returning id
      `
    );
    for (const row of viaLink) {
      await logActivity(db, row.id, { kind: "STAGE", note: "Applied through the rep's signup link", actorEmail: "system" });
    }

    // Every other church that signs up on churpay.com is a lead too, nobody's until it is given to a rep (founder
    // 2026-10-03: Raise Tabernacle signed up from a link the founder sent the pastor and never reached the CRM).
    // Since the CRM went live; refused requests and test sign-ups stay out.
    const signedUp = await db.any(
      `
      insert into sales_leads (
        church_name, contact_name, phone, email, area, source, source_detail, interest, stage,
        onboarding_request_id, created_by, created_at
      )
      select
        o.church_name, o.admin_full_name, o.admin_phone, lower(o.admin_email), o.church_city, 'WEBSITE', 'Signed up on churpay.com',
        case when upper(coalesce(o.subscription_plan_code, '')) like '%CHURCH_PLUS%' then 'CHURCH_PLUS'
             when upper(coalesce(o.subscription_plan_code, '')) like '%GROWTH%' then 'GROWTH' else 'STARTER' end,
        'ONBOARDING', o.id, 'system', o.created_at
      from church_onboarding_requests o
      where o.created_at >= '2026-09-17'
        and lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined')
        and lower(coalesce(o.admin_email, '')) not like '%@example.com'
        and not exists (select 1 from sales_leads l where l.onboarding_request_id = o.id)
      returning id
      `
    );
    for (const row of signedUp) {
      await logActivity(db, row.id, { kind: "STAGE", note: "Signed up on churpay.com", actorEmail: "system" });
    }

    const moved = await db.any(
      `
      with facts as (
        select
          l.id,
          o.approved_church_id as church_id,
          (select s.status from church_subscriptions s where s.church_id = o.approved_church_id order by s.updated_at desc limit 1) as sub_status,
          (select s.trial_ends_at from church_subscriptions s where s.church_id = o.approved_church_id order by s.updated_at desc limit 1) as trial_ends_at
        from sales_leads l
        join church_onboarding_requests o on o.id = l.onboarding_request_id
        where l.stage in ('NEW', 'CONTACTED', 'DEMO', 'ONBOARDING', 'TRIAL')
          and o.approved_church_id is not null
      )
      update sales_leads l
      set
        church_id = f.church_id,
        stage = f.target,
        won_at = case when f.target = 'WON' then coalesce(l.won_at, now()) else l.won_at end,
        -- a trial gets its own next step (the day it ends); a plan that did not pay is a call to make; won is done
        next_step = case when f.target = 'WON' then null when f.trialing then 'Trial ends' else 'Plan not paid · call them' end,
        next_step_at = case when f.target = 'WON' then null when f.trialing then f.trial_ends_at else now() end,
        updated_at = now()
      from (
        select facts.*, upper(coalesce(sub_status, '')) = 'TRIALING' as trialing,
               -- won = paying (ACTIVE) or a free Starter church (no paid plan at all); late, suspended or cancelled is not won
               case when sub_status is null or upper(sub_status) = 'ACTIVE' then 'WON' else 'TRIAL' end as target
        from facts
      ) f
      where f.id = l.id and l.stage <> f.target
      returning l.id, l.stage, f.trialing
      `
    );
    for (const row of moved) {
      await logActivity(db, row.id, {
        kind: "STAGE",
        note: row.stage === "WON" ? "Church is live on Churpay" : row.trialing ? "Church approved; paid plan trial started" : "Church approved, but its plan is not paid",
        actorEmail: "system",
      });
    }

    // A town for every lead that has an address but none yet (founder 2026-10-12)
    const noTown = await db.any(`select id, area from sales_leads where town is null and coalesce(trim(area), '') <> '' limit 500`);
    for (const row of noTown) { const town = townFromArea(row.area); if (town) await db.none(`update sales_leads set town = $2 where id = $1 and town is null`, [row.id, town]); }
    // and a city and province for every lead not read yet (founder 2026-10-17)
    // never read, or read before Google Maps could help (2026-10-26; billing paid 16:20) and still with no province: read once more
    const unread = await db.any(`select id, church_name as name, town, area, city, province from sales_leads
      where region_read_at is null or (province is null and region_read_at < '2026-10-26T17:00:00+02:00')
      limit 500`).catch(() => []);
    for (const row of unread) await fillRegion(db, row.id, { name: row.name, town: row.town, area: row.area, city: row.city, province: row.province });

    // Onboarding that cannot finish (founder 2026-10-12: two churches sat in Onboarding for three weeks). A sign-up that
    // no longer exists on churpay.com sends the lead back to Contacted with a call to help them sign up; a sign-up still
    // waiting after three quiet days gets a step to help them finish, so it shows in the rep's list.
    const orphaned = await db.any(
      `update sales_leads l set onboarding_request_id = null, stage = 'CONTACTED',
              next_step = 'Their sign-up did not go through: call and help them sign up', next_step_at = now(), updated_at = now()
        where l.stage = 'ONBOARDING' and l.church_id is null and l.onboarding_request_id is not null
          and not exists (select 1 from church_onboarding_requests o where o.id = l.onboarding_request_id)
        returning l.id`);
    for (const row of orphaned) await logActivity(db, row.id, { kind: "STAGE", note: "Their sign-up is no longer on churpay.com: back to Contacted to help them sign up", actorEmail: "system" });
    await db.none(
      `update sales_leads l set next_step = 'Help them finish signing up', next_step_at = now(), updated_at = now()
        where l.stage = 'ONBOARDING' and l.church_id is null and l.next_step_at is null
          and coalesce(l.last_activity_at, l.created_at) < now() - interval '3 days'`);

    await assignInbound();
    await accrueCommissions();
    await accrueCardCommissions().catch((err) => console.error("[sales] card giving commission", err?.message || err));
    await sendRepSignupEmails().catch((err) => { if (err?.code !== "42703") console.error("[super/sales] sign-up emails failed", err?.message || err); });
  }

  // Card giving commission (founder 2026-11-20: "the machine sold by sales rep will they get a commission"; R200 a
  // machine, R100 a Tap on Phone). WAPPoint pays Churpay a once-off per church after the church's first R1 000 of card
  // giving; the rep earns their share at the same moment, so nothing is paid for a machine that is never used.
  //   - once per church and per way of taking cards (the card machine, Tap on Phone), when that way's paid card gifts
  //     first add up to R1 000;
  //   - to whoever owned the lead at that moment (sales_lead_owners), if they are on commission;
  //   - a church that reached it before the lead existed earns nothing (nobody sold it); demo churches never earn.
  // It is kept as a paid line beside church kit (sales_hardware_sales, price R0, commission fixed), so it is on the
  // rep's statement, in the month it was earned, and in the pay run without anything else having to know about it.
  // A month already paid is closed: a line that lands in it late goes on this month's statement instead.
  async function accrueCardCommissions() {
    const due = await db.any(
      `
      with gifts as (
        select p.church_id as church_id,
               case when p.metadata->>'route' = 'halo' then 'TAP_ON_PHONE' else 'CARD_MACHINE' end as code,
               p.created_at as at,
               sum(p.amount) over (partition by p.church_id, (p.metadata->>'route' = 'halo') order by p.created_at, p.id) as running
        from payment_intents p
        where p.channel = 'card_machine' and p.status = 'PAID'
      ), reached as (
        select church_id, code, min(at) as at from gifts where running >= $1 group by church_id, code
      )
      select distinct on (l.church_id, r.code)
        l.id as "leadId", l.church_id as "churchId", r.code, r.at as "reachedAt",
        own.owner_email as "repEmail", rp.earns_commission as earns
      from reached r
      join sales_leads l on l.church_id = r.church_id and r.at >= l.created_at
      join churches ch on ch.id = l.church_id and not coalesce(ch.is_demo, false)
      left join lateral (
        select lower(h.owner_email) as owner_email from sales_lead_owners h
        where h.lead_id = l.id and h.from_at <= r.at order by h.from_at desc limit 1
      ) own on true
      left join sales_reps rp on lower(rp.email) = own.owner_email
      where not exists (
        select 1 from sales_hardware_sales x join sales_leads lx on lx.id = x.lead_id
        where lx.church_id = r.church_id and x.item_code = r.code
      )
      order by l.church_id, r.code, (l.source = 'REP_LINK') desc, l.created_at asc
      `,
      [CARD_COMMISSION_AFTER_RAND]
    );
    for (const row of due) {
      const terms = CARD_COMMISSION[row.code];
      if (!terms) continue;
      const earns = Boolean(row.repEmail && row.earns);
      const amount = earns ? terms.cents : 0;
      const why = earns ? `Card giving passed R${CARD_COMMISSION_AFTER_RAND} (${terms.word})` : row.repEmail ? "The lead's owner then does not earn commission" : "Nobody owned the lead when card giving passed the mark";
      await db.none(
        `insert into sales_hardware_sales (lead_id, rep_email, item_code, item_label, quantity, price_cents, cost_cents, commission_bp, status,
                                           paid_at, marked_paid_by, commission_cents, commission_status, note, created_by, delivery_status, delivered_at)
         select $1, $2, $3, $4, 1, 0, 0, 0, 'PAID',
                case when exists (select 1 from sales_commission_statements st where lower(st.rep_email) = $2
                                   and st.month = date_trunc('month', $5::timestamptz at time zone '${SALES_TIMEZONE}')::date)
                     then now() else $5::timestamptz end,
                'system', $6, 'EARNED', $7, 'system', 'DELIVERED', now()
         where not exists (select 1 from sales_hardware_sales x join sales_leads lx on lx.id = x.lead_id
                            where lx.church_id = $8 and x.item_code = $3)`,
        [row.leadId, row.repEmail || "", row.code, terms.label, row.reachedAt, amount, why, row.churchId]
      );
      await logActivity(db, row.leadId, {
        kind: "NOTE",
        note: earns ? `Card giving passed R${CARD_COMMISSION_AFTER_RAND} on the ${terms.word} · commission R${(amount / 100).toFixed(0)} earned`
                    : `Card giving passed R${CARD_COMMISSION_AFTER_RAND} on the ${terms.word} · no commission (nobody on commission owned the lead then)`,
        actorEmail: "system",
      });
    }
    return due.length;
  }

  // A sign-up is the rep's win (founder 2026-11-20): the rep whose church just signed up gets a congratulation email
  // and a line under the CRM bell. Once per sign-up (rep_signup_email_at), claimed before sending so two processes
  // never both send. A church nobody owns sends nothing; if it is given to a rep within two days, that rep gets it.
  async function sendRepSignupEmails() {
    const rows = await db.any(
      `select o.id, o.church_name as "churchName", o.church_city as town, o.subscription_plan_code as "planCode",
              o.admin_full_name as "contactName", o.created_at as "signedUpAt", l.id as "leadId",
              lower(r.email) as "repEmail", r.full_name as "repFullName"
         from church_onboarding_requests o
         join sales_leads l on l.onboarding_request_id = o.id and l.owner_email is not null
         join sales_reps r on lower(r.email) = lower(l.owner_email) and r.active
        where o.rep_signup_email_at is null and o.created_at >= now() - interval '2 days'
          and lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined')
          and lower(coalesce(o.admin_email, '')) not like '%@example.com'
        order by o.created_at asc limit 25`
    );
    const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
    for (const row of rows) {
      const claimed = await db.oneOrNone(`update church_onboarding_requests set rep_signup_email_at = now() where id = $1 and rep_signup_email_at is null returning id`, [row.id]);
      if (!claimed) continue;
      try {
        const month = await db.one(
          `select count(*)::int as n, trim(to_char(($2::timestamptz at time zone '${SALES_TIMEZONE}'), 'Month')) as name
             from sales_leads l join church_onboarding_requests o on o.id = l.onboarding_request_id
            where lower(l.owner_email) = $1
              and lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined')
              and date_trunc('month', o.created_at at time zone '${SALES_TIMEZONE}') = date_trunc('month', $2::timestamptz at time zone '${SALES_TIMEZONE}')
              and o.created_at <= $2::timestamptz`,
          [row.repEmail, row.signedUpAt]
        );
        // every church of theirs that has signed up, this one included, and their target for a month
        const career = await db.one(
          `select count(*)::int as n, coalesce((select monthly_target from sales_reps where lower(email) = $1), 0)::int as target
             from sales_leads l join church_onboarding_requests o on o.id = l.onboarding_request_id
            where lower(l.owner_email) = $1
              and lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined')
              and lower(coalesce(o.admin_email, '')) not like '%@example.com'
              and o.created_at <= $2::timestamptz`,
          [row.repEmail, row.signedUpAt]
        ).catch(() => ({ n: 0, target: 0 }));
        const figures = { monthCount: month.n, monthName: month.name, totalCount: career.n, monthlyTarget: career.target };
        const parts = repSignupEmailParts({ ...row, ...figures, crmUrl: `${base}/super/sales` });
        await sendEmail({ to: row.repEmail, ...buildBrandedInfoEmail(parts) });
        await notifyRep(db, { to: row.repEmail, leadId: row.leadId, kind: "SIGNUP", title: parts.headline, body: parts.intro }).catch(() => {});
        // the owner's copy (founder 2026-11-20: "copy me always"): every portal owner, unless the owner is the rep.
        // A copy that fails never sends the rep's email a second time.
        const owners = await db.any(
          `select lower(c.email) as email, coalesce((select r.full_name from sales_reps r where lower(r.email) = lower(c.email) limit 1), '') as name
             from super_admin_credentials c
            where upper(coalesce(c.super_role, '')) = 'OWNER' and lower(c.email) <> $1`, [row.repEmail]).catch(() => []);
        for (const owner of owners) {
          await sendEmail({ to: owner.email, ...buildBrandedInfoEmail(repSignupEmailParts({ ...row, ...figures, crmUrl: `${base}/super/sales`, copyFor: owner.name })) })
            .catch((err) => console.error("[super/sales] sign-up copy failed", err?.message || err));
        }
      } catch (err) {
        // not sent: free it so the next sync tries again
        await db.none(`update church_onboarding_requests set rep_signup_email_at = null where id = $1`, [row.id]).catch(() => {});
        console.error("[super/sales] sign-up email failed", err?.message || err);
      }
    }
  }
  // the public sign-up route calls this, so the email goes within seconds of the sign-up
  salesSignupHook.run = () => syncLeads({ force: true });

  // Website sign-ups, demo bookings and app-store enquiries go to the reps marked "Gets website sign-ups", the one
  // with the fewest open churches first (founder 2026-10-12: a church was won with no rep on it, so nobody followed it
  // or earned on it). With no such rep they wait for the owner under Assign leads, as before.
  // A rep with regions gets the new ones in their regions first (founder 2026-10-17: 'yes build regions'): a rep named
  // for the city before one covering the whole province; anything outside every region goes to the "Gets website
  // sign-ups" reps as before.
  async function assignInbound() {
    const reps = await db.any(
      `select lower(r.email) as email, r.full_name as name, r.takes_inbound as "takesInbound", r.regions,
              (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage not in ('WON','LOST')) as open
         from sales_reps r where r.active and (r.takes_inbound or jsonb_array_length(r.regions) > 0)
          and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
        order by 5, r.created_at`);
    if (!reps.length) return;
    const leads = await db.any(
      `select id, church_name as "churchName", source, city, province, next_step as "nextStep", next_step_at as "nextStepAt" from sales_leads
        where owner_email is null and stage not in ('WON','LOST') and source = any($1) and created_at >= now() - interval '30 days'
        order by created_at`, [INBOUND_SOURCES]);
    const given = new Map();
    for (const lead of leads) {
      const byCity = reps.filter((r) => regionMatch(r.regions, lead) === "city");
      const byProvince = reps.filter((r) => regionMatch(r.regions, lead) === "province");
      const pool = byCity.length ? byCity : byProvince.length ? byProvince : reps.filter((r) => r.takesInbound);
      if (!pool.length) continue; // outside every region and nobody takes the rest: it waits under Assign leads
      pool.sort((a, b) => a.open - b.open);
      // a demo booked on the website goes to a rep who is free at that time (founder 2026-10-22)
      const free = await repsFreeForLead(db, pool.map((r) => r.email), lead).catch(() => pool.map((r) => r.email));
      const rep = pool.find((r) => free.includes(r.email)) || pool[0];
      const row = await db.oneOrNone(`update sales_leads set owner_email = $2, updated_at = now() where id = $1 and owner_email is null returning id`, [lead.id, rep.email]);
      if (!row) continue;
      rep.open += 1;
      const where = byCity.includes(rep) ? ` in ${lead.city}` : byProvince.includes(rep) ? ` in ${lead.province}` : "";
      await logActivity(db, lead.id, { kind: "STAGE", note: `Given to ${rep.name}: a new ${lead.source === "BOOK_DEMO" ? "demo booking" : lead.source === "APP_STORE" ? "app enquiry" : "sign-up on churpay.com"}${where}`, actorEmail: "system" });
      if (!given.has(rep.email)) given.set(rep.email, []);
      given.get(rep.email).push(lead.churchName);
    }
    for (const [repEmail, names] of given) {
      // a first step at once, so the new church is in the rep's call list today or tomorrow
      await db.tx((t) => planFirstStepsFor(t, repEmail)).catch((err) => console.error("[sales] inbound first steps", err?.message || err));
      await notifyAssigned(repEmail, names, "system").catch(() => {});
    }
  }

  // One commission per church, earned when its first paid plan payment clears (card or EFT invoice) and the free
  // trial is over, for whoever owned the lead at the moment it was paid (sales_lead_owners). A church that was
  // already paying before the lead existed earns nothing: nobody sold it. Demo churches never earn.
  async function accrueCommissions() {
    const due = await db.any(
      `
      select distinct on (l.church_id)
        l.id as "leadId", l.church_id as "churchId", p.at as "paidAt", p.plan_code as "paidPlan",
        greatest(p.at, coalesce(sub.trial_ends_at, p.at)) as "earnedAt",
        sub.plan_code as "planCode",
        own.owner_email as "repEmail", r.earns_commission as "earns",
        r.commission_growth_cents as growth, r.commission_church_plus_cents as plus, r.commission_annual_cents as annual
      from sales_leads l
      join churches ch on ch.id = l.church_id and not coalesce(ch.is_demo, false)
      join lateral (
        select x.at, x.plan_code from (
          select i.paid_at as at, i.plan_code
          from church_subscription_invoices i
          where i.church_id = l.church_id and i.status = 'PAID' and i.paid_at is not null and coalesce(i.kind, 'PLAN') = 'PLAN'
          union all
          select pi.created_at, null::text
          from payment_intents pi
          where pi.church_id = l.church_id and ${PAID_SUBSCRIPTION_SQL}
        ) x
        where x.at >= l.created_at
        order by x.at asc limit 1
      ) p on true
      left join lateral (
        select s.plan_code, s.trial_ends_at from church_subscriptions s where s.church_id = l.church_id order by s.updated_at desc limit 1
      ) sub on true
      left join lateral (
        select lower(h.owner_email) as owner_email from sales_lead_owners h
        where h.lead_id = l.id and h.from_at <= p.at order by h.from_at desc limit 1
      ) own on true
      left join sales_reps r on lower(r.email) = own.owner_email
      where l.church_id is not null
        and not exists (select 1 from sales_commissions c where c.church_id = l.church_id)
        and greatest(p.at, coalesce(sub.trial_ends_at, p.at)) <= now()
      order by l.church_id, (l.source = 'REP_LINK') desc, l.created_at asc
      `
    );
    for (const row of due) {
      const kind = commissionKind(row.paidPlan || row.planCode);
      if (!kind) continue;
      const earns = Boolean(row.repEmail && row.earns);
      const amount = !earns ? 0 : kind === "ANNUAL" ? row.annual : kind === "CHURCH_PLUS_MONTHLY" ? row.plus : row.growth;
      // a month already paid is closed: anything that lands in it late goes on this month's statement instead
      const inserted = await db.oneOrNone(
        `insert into sales_commissions (rep_email, church_id, lead_id, plan_code, kind, amount_cents, earned_at, status, note)
         select $1, $2, $3, $4, $5, $6,
                case when exists (select 1 from sales_commission_statements st where lower(st.rep_email) = $1
                                   and st.month = date_trunc('month', $7::timestamptz at time zone '${SALES_TIMEZONE}')::date)
                     then now() else $7::timestamptz end,
                $8, $9
         on conflict (church_id) do nothing returning id`,
        [row.repEmail || "", row.churchId, row.leadId, row.paidPlan || row.planCode, kind, amount, row.earnedAt,
         earns ? "EARNED" : "NONE", earns ? null : row.repEmail ? "The lead's owner then does not earn commission" : "Nobody owned the lead when the church paid"]
      );
      if (inserted) {
        const note = earns ? `First paid invoice cleared · commission R${(amount / 100).toFixed(0)} earned` : "First paid invoice cleared · no commission (nobody on commission owned the lead then)";
        await logActivity(db, row.leadId, { kind: "STAGE", note, actorEmail: "system" });
        await db.none(`update sales_leads set stage = 'WON', won_at = coalesce(won_at, $2), next_step = null, next_step_at = null, updated_at = now() where id = $1 and stage <> 'WON'`, [row.leadId, row.paidAt]);
      }
    }
    // A church refunded before it ever paid again: the commission comes back. Not yet paid out → REVERSED;
    // already paid out → a minus line on this month's statement (reversed_at).
    const reversed = await db.any(
      `update sales_commissions c
          set status = case when c.status = 'EARNED' then 'REVERSED' else c.status end,
              reversed_at = now(), note = 'The church was refunded'
        from sales_leads l
        where l.id = c.lead_id and c.status in ('EARNED', 'PAID') and c.reversed_at is null
          and not exists (select 1 from church_subscription_invoices i where i.church_id = c.church_id and i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at >= l.created_at)
          and not exists (select 1 from payment_intents pi where pi.church_id = c.church_id and ${PAID_SUBSCRIPTION_SQL} and pi.created_at >= l.created_at)
        returning c.lead_id as "leadId", c.amount_cents as "amountCents"`
    );
    for (const row of reversed) {
      await logActivity(db, row.leadId, { kind: "STAGE", note: `The church's plan payment was refunded · commission R${(Number(row.amountCents) / 100).toFixed(0)} taken back`, actorEmail: "system" });
    }
    // Clawback (founder 2026-10-09, the money batch): a church that stops paying within the rep's clawback period
    // (sales_reps.commission_clawback_days, default 90; 0 = never) gives the commission back the same way.
    const clawed = await db.any(
      `update sales_commissions c
          set status = case when c.status = 'EARNED' then 'REVERSED' else c.status end,
              reversed_at = now(), note = 'The church stopped paying within ' || r.commission_clawback_days || ' days'
        from sales_reps r, church_subscriptions s
        where lower(r.email) = lower(c.rep_email) and s.church_id = c.church_id
          and c.status in ('EARNED', 'PAID') and c.reversed_at is null and r.commission_clawback_days > 0
          and upper(s.status) in ('SUSPENDED', 'CANCELED')
          and coalesce(s.canceled_at, s.suspended_at, s.past_due_at) < c.earned_at + (r.commission_clawback_days * interval '1 day')
        returning c.lead_id as "leadId", c.amount_cents as "amountCents", r.commission_clawback_days as days`
    );
    for (const row of clawed) {
      if (row.leadId) await logActivity(db, row.leadId, { kind: "STAGE", note: `The church stopped paying within ${row.days} days · commission R${(Number(row.amountCents) / 100).toFixed(0)} taken back`, actorEmail: "system" });
    }
  }

  function scope(req, params) {
    if (!isRep(req)) return "true";
    params.push(actor(req));
    return `lower(l.owner_email) = $${params.length}`;
  }

  async function loadLead(req, leadId) {
    const params = [uuid(leadId)];
    const lead = await db.oneOrNone(`select ${LEAD_COLUMNS} ${LEAD_FROM} where l.id = $1 and ${scope(req, params)}`, params);
    if (!lead) throw failure(404, "Lead not found.");
    return lead;
  }

  const present = (lead) => ({ ...lead, status: leadStatus(lead), score: leadScore(lead), cooling: isCooling(lead) });

  const planFirstSteps = (t, ownerEmail, leadIds) => planFirstStepsFor(t, ownerEmail, leadIds);

  // an open or won lead that looks like this one: same phone (last nine digits), same email, or the same church name
  async function findDuplicate({ churchName, phone, email: mail, area = "", exceptId = null }) {
    const row = await db.oneOrNone(
      `select l.id, l.church_name as "churchName", l.stage, coalesce(r.full_name, l.owner_email) as "ownerName", lower(l.owner_email) as "ownerEmail"
       ${LEAD_FROM}
       where l.stage <> 'LOST' and (
         ($1 <> '' and right(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g'), 9) = $1)
         or ($2 <> '' and lower(coalesce(l.email, '')) = $2)
         or (lower(l.church_name) = lower($3) and lower(trim(coalesce(l.area, ''))) = lower(trim($4)))
       )
       and ($5::uuid is null or l.id <> $5::uuid)
       order by l.created_at desc limit 1`,
      [digits(phone), email(mail), text(churchName, 160), text(area, 120), exceptId || null]
    );
    return row || null;
  }
  // a rep hears about a lead the moment it becomes theirs; the owner assigning their own leads hears nothing
  async function notifyAssigned(ownerEmail, leadNames, byEmail) {
    try {
      const rep = await db.oneOrNone(`select full_name as "fullName" from sales_reps r where lower(r.email) = $1 and r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`, [ownerEmail]);
      if (!rep || ownerEmail === byEmail) return;
      const names = leadNames.slice(0, 12);
      await sendEmail({ to: ownerEmail, ...buildBrandedInfoEmail({
        subject: names.length === 1 ? `New lead for you · ${names[0]}` : `${names.length} new leads for you`,
        recipientName: String(rep.fullName || "").split(" ")[0] || "there",
        headline: names.length === 1 ? "A church is yours to call" : `${names.length} churches are yours to call`,
        intro: "Assigned to you just now. Each one is in your pipeline with its next step.",
        statusPill: "SALES · ASSIGNED",
        details: names.map((n) => ["Church", n]),
        actionLabel: "Open the pipeline",
        actionUrl: `${String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/sales`,
        webBaseUrl: "https://churpay.com",
      }) });
    } catch (err) { console.error("[super/sales] assignment email failed", err?.message || err); }
  }

  async function resolveOwner(req, requested, fallback) {
    if (isRep(req)) return actor(req);
    if (typeof requested === "undefined") return fallback;
    const wanted = email(requested);
    if (!wanted) return null;
    const rep = await db.oneOrNone(`select lower(email) as email from sales_reps where lower(email) = $1 and active`, [wanted]);
    if (!rep) throw failure(400, "That owner is not an active member of the sales team.");
    return rep.email;
  }

  router.get(
    "/sales/me",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const { calendarToken, ...safe } = me;
      // kept promises (founder 2026-11-16): the rep's week, and a demo or visit whose time passed with nothing said
      const noTable = (err) => { if (err?.code !== "42P01") console.error("[sales] promises", err?.message || err); return null; };
      const promises = isRep(req) ? ((await promiseScore(db, { repEmail: me.email }).catch(noTable)) || {}).mine || null : null;
      const unresolved = isRep(req) ? (await unresolvedAppointments(db, me.email).catch(noTable)) || [] : [];
      res.json({ role: isRep(req) ? "SALES" : "OWNER", me: { ...safe, calendarUrl: calendarUrl(calendarToken) }, plan: isRep(req) ? await repPlan(me.email) : null, promises, unresolved });
    })
  );

  // Kept promises this week (founder 2026-11-16): a rep sees their own, the owner every rep's, with what is not done
  router.get("/sales/promises", requireSales, wrap(async (req, res) => {
    const me = await loadActor(req);
    const data = await promiseScore(db, { repEmail: isRep(req) ? me.email : null }).catch((err) => { if (err?.code === "42P01") return { reps: [], mine: null }; throw err; });
    res.json({ from: data.from || null, to: data.to || null, reps: data.reps, mine: data.mine });
  }));

  // A new rep's first 30 days (founder 2026-10-09, batch 4): what to do, and what the records show done by themselves.
  const PLAN_ITEMS = Object.freeze([
    { key: "manual", title: "Read the sales manual and the brand book", manual: true },
    { key: "policies", title: "Read and accept Churpay's policies" },
    { key: "shadow", title: "Sit in on a demo with the owner", manual: true },
    { key: "firstStep", title: "Log your first call, visit or WhatsApp" },
    { key: "firstDemo", title: "Give your first demo" },
    { key: "firstChurch", title: "First church paying" },
  ]);
  async function repPlan(repEmail) {
    const r = await db.oneOrNone(`select onboarding, created_at as "createdAt" from sales_reps where lower(email) = $1`, [repEmail]);
    if (!r) return null;
    const ticks = r.onboarding || {};
    const [policies, waiting, firstStep, firstDemo, firstChurch] = await Promise.all([
      db.one(`select count(*)::int as n from company_policies where status = 'PUBLISHED'`).catch(() => ({ n: 0 })),
      db.one(`select count(*)::int as n from company_policies p where p.status = 'PUBLISHED' and not exists (select 1 from company_policy_acceptances a where a.policy_id = p.id and a.version = p.version and a.email = $1)`, [repEmail]).catch(() => ({ n: 0 })),
      db.oneOrNone(`select min(created_at) as at from sales_activities where lower(actor_email) = $1 and kind in ('CALL','VISIT','WHATSAPP','EMAIL')`, [repEmail]),
      db.oneOrNone(`select min(created_at) as at from sales_activities where lower(actor_email) = $1 and kind = 'DEMO'`, [repEmail]),
      db.oneOrNone(`select min(earned_at) as at from sales_commissions where lower(rep_email) = $1 and status in ('EARNED','PAID')`, [repEmail]),
    ]);
    const auto = { policies: policies.n > 0 && waiting.n === 0 ? new Date() : null, firstStep: firstStep?.at || null, firstDemo: firstDemo?.at || null, firstChurch: firstChurch?.at || null };
    const items = PLAN_ITEMS.map((i) => ({ ...i, doneAt: i.manual ? ticks[i.key] || null : auto[i.key] }));
    const day = Math.max(1, Math.floor((Date.now() - new Date(r.createdAt).getTime()) / 864e5) + 1);
    return { day, items, done: items.filter((i) => i.doneAt).length, total: items.length };
  }
  router.patch("/sales/me/plan", requireSales, wrap(async (req, res) => {
    const me = await loadActor(req);
    const target = isRep(req) ? me.email : email(req.body?.repEmail || "") || me.email;
    const item = PLAN_ITEMS.find((i) => i.key === String(req.body?.key || "") && i.manual);
    if (!item) throw failure(400, "That step is ticked by the records, not by hand.");
    await db.none(`update sales_reps set onboarding = case when $3 then coalesce(onboarding, '{}'::jsonb) || jsonb_build_object($2::text, now()) else coalesce(onboarding, '{}'::jsonb) - $2::text end, updated_at = now() where lower(email) = $1`,
      [target, item.key, req.body?.done !== false]);
    res.json({ plan: await repPlan(target) });
  }));

  // a leaked calendar address is cured by a new one; the old one stops answering at once
  router.post(
    "/sales/me/calendar/reset",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const row = await db.one(`update sales_reps set calendar_token = $2, updated_at = now() where id = $1 returning calendar_token as token`, [me.id, newCalendarToken()]);
      res.json({ calendarUrl: calendarUrl(row.token) });
    })
  );

  // ---- calendar: a feed to subscribe to once, and a single event a phone can add with one tap ----
  router.get("/sales/calendar/:token.ics", requireCalendarToken, async (req, res) => {
    try { sendCalendar(res, "churpay-sales", calendarFile(`Churpay sales · ${String(req.calendarRep.fullName).split(" ")[0]}`, await calendarLeads(req.calendarRep))); }
    catch (err) { console.error("[super/sales] calendar feed", err?.message || err); res.status(500).type("text/plain").send("Try again"); }
  });
  router.get("/sales/calendar/:token/lead/:leadId.ics", requireCalendarToken, async (req, res) => {
    try {
      const id = String(req.params.leadId || "");
      const leads = /^[0-9a-f-]{36}$/i.test(id) ? await calendarLeads(req.calendarRep, id) : [];
      if (!leads.length) return res.status(404).type("text/plain").send("Nothing is planned for this lead");
      sendCalendar(res, "churpay-next-step", calendarFile("Churpay sales", leads));
    } catch (err) { console.error("[super/sales] calendar event", err?.message || err); res.status(500).type("text/plain").send("Try again"); }
  });

  // ---- message templates: shared ones are the owner's to edit, a rep's own are theirs ----
  const TEMPLATE_COLUMNS = `t.id, t.channel, t.name, t.subject, t.body, t.active, t.sort_order as "sortOrder", (t.owner_email is null) as shared, lower(t.owner_email) as "ownerEmail"`;
  router.get(
    "/sales/templates",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const all = req.query.all === "1";
      const templates = await db.any(
        `select ${TEMPLATE_COLUMNS} from sales_templates t
         where (t.owner_email is null or lower(t.owner_email) = $1) ${all ? "" : "and t.active"}
         order by t.channel desc, (t.owner_email is null) desc, t.sort_order, t.created_at`,
        [actor(req)]
      );
      res.json({ templates: templates.map((t) => ({ ...t, editable: t.shared ? !isRep(req) : true })) });
    })
  );
  function templateInput(body, current = {}) {
    const has = (key) => Object.prototype.hasOwnProperty.call(body, key);
    const channel = has("channel") ? oneOf(body.channel, TEMPLATE_CHANNELS, null) : current.channel;
    if (!channel) throw failure(400, "Choose WhatsApp or email.");
    const name = has("name") ? text(body.name, 80) : current.name;
    const message = has("body") ? text(body.body, 3000) : current.body;
    if (!name) throw failure(400, "Give the template a name.");
    if (!message) throw failure(400, "Write the message.");
    const subject = channel === "EMAIL" ? (has("subject") ? text(body.subject, 160) : current.subject || "") : "";
    return { channel, name, subject, body: message, active: has("active") ? body.active !== false && body.active !== "false" : current.active !== false };
  }
  router.post(
    "/sales/templates",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const input = templateInput(req.body || {});
      const shared = !isRep(req) && req.body?.shared !== false && req.body?.shared !== "false";
      const row = await db.one(
        `insert into sales_templates (channel, name, subject, body, owner_email, active, sort_order, created_by)
         values ($1,$2,nullif($3,''),$4,$5,true,(select coalesce(max(sort_order),0)+10 from sales_templates),$6) returning id`,
        [input.channel, input.name, input.subject, input.body, shared ? null : actor(req), actor(req)]
      );
      res.status(201).json({ id: row.id });
    })
  );
  router.patch(
    "/sales/templates/:templateId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const current = await db.oneOrNone(`select ${TEMPLATE_COLUMNS} from sales_templates t where t.id = $1`, [uuid(req.params.templateId)]);
      if (!current || (current.shared ? isRep(req) : current.ownerEmail !== actor(req))) throw failure(404, "Template not found.");
      const input = templateInput(req.body || {}, current);
      await db.none(`update sales_templates set channel = $2, name = $3, subject = nullif($4,''), body = $5, active = $6, updated_at = now() where id = $1`, [current.id, input.channel, input.name, input.subject, input.body, input.active]);
      res.json({ ok: true });
    })
  );

  // A rep is handed a temporary password by the owner; this is how they replace it with their own.
  router.post(
    "/sales/me/password",
    requireOwnPassword,
    wrap(async (req, res) => {
      await loadActor(req);
      const current = String(req.body?.currentPassword || "");
      const next = String(req.body?.newPassword || "");
      if (next.length < 10) throw failure(400, "Choose a password of at least 10 characters.");
      const row = await db.oneOrNone(
        `select password_hash as "passwordHash" from super_admin_credentials where lower(email) = $1 and super_role = $2`,
        [actor(req), String(req.superAdmin?.superRole || "SALES").toUpperCase()]
      );
      const matches = row ? await bcrypt.compare(current, row.passwordHash).catch(() => false) : false;
      if (!matches) throw failure(422, "Your current password is not right."); // 422, not 401: a 401 signs the person out
      await db.none(`update super_admin_credentials set password_hash = $2, updated_at = now() where lower(email) = $1`, [
        actor(req),
        await bcrypt.hash(next, 10),
      ]);
      res.json({ ok: true });
    })
  );

  // CRM › Card giving (founder 2026-11-09: 'why they are not part of crm have to go other page?'): the reps' WAPPoint
  // price sheet as a portal page (brand/documents/card-giving-price-sheet.src.html → src/data, publish-sales-deck.sh).
  // Read on each request, so a rebuilt sheet shows without a restart. Reps and the owner; never a public page.
  router.get(
    "/sales/card-giving-prices",
    requireSales,
    wrap(async (req, res) => {
      const html = await readFile(new URL("./data/card-giving-prices.html", import.meta.url), "utf8");
      res.json(planResponse(html, req));
    })
  );

  // CRM › Demo done (founder 2026-11-09: 'on crm for reps and me add demo done tab'): churches whose demo is done (a DEMO
  // activity) and that have not signed up yet — not on trial, won or lost. A rep sees only their own; the owner sees all.
  router.get(
    "/sales/demo-done",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [];
      const rows = await db.any(
        `select ${LEAD_COLUMNS}, d.at as "demoDoneAt", d.by as "demoDoneBy"
         ${LEAD_FROM}
         join lateral (
           select max(a.created_at) as at, (array_agg(lower(a.actor_email) order by a.created_at desc))[1] as by
             from sales_activities a where a.lead_id = l.id and a.kind = 'DEMO'
         ) d on d.at is not null
         where ${scope(req, params)} and l.stage not in ('TRIAL','WON','LOST')
         order by d.at desc
         limit 500`,
        params
      );
      res.json({ leads: rows.map(present) });
    })
  );

  router.get(
    "/sales/leads",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      await syncLeads().catch((err) => console.error("[super/sales] sync failed", err?.message || err));

      const view = LEAD_VIEWS.includes(String(req.query.view || "")) ? String(req.query.view) : "week";
      const params = [];
      const where = [scope(req, params)];
      const search = text(req.query.search, 80);
      if (search) {
        params.push(`%${search.toLowerCase()}%`);
        where.push(
          `(lower(l.church_name) like $${params.length} or lower(coalesce(l.contact_name,'')) like $${params.length} or lower(coalesce(l.area,'')) like $${params.length} or coalesce(l.phone,'') like $${params.length} or lower(coalesce(l.email,'')) like $${params.length})`
        );
      }
      if (!isRep(req) && req.query.owner) {
        if (String(req.query.owner) === "unassigned") where.push(`l.owner_email is null`);
        else {
          params.push(email(req.query.owner));
          where.push(`lower(l.owner_email) = $${params.length}`);
        }
      }
      // the regions on offer in the filters: every province and city among the leads this person can see
      const rp = []; const regionScope = where.join(" and "); rp.push(...params);
      const regions = await db.any(
        `select l.province, l.city, count(*)::int as n from sales_leads l where ${regionScope} group by 1, 2 order by 1 nulls last, 2 nulls last`, rp);
      // province and city (founder 2026-10-17); 'none' finds the leads still without one
      for (const [key, col] of [["province", "l.province"], ["city", "l.city"]]) {
        const v = text(req.query[key], 80);
        if (!v) continue;
        if (v === "none") where.push(`${col} is null`);
        else { params.push(v.toLowerCase()); where.push(`lower(${col}) = $${params.length}`); }
      }
      const base = where.join(" and ");

      const counts = await db.one(
        `select
           count(*) filter (where ${VIEW_SQL.week})::int as week,
           count(*) filter (where ${VIEW_SQL.booked})::int as booked,
           count(*) filter (where ${VIEW_SQL.followup})::int as followup,
           count(*) filter (where ${VIEW_SQL.won})::int as won,
           count(*) filter (where ${VIEW_SQL.lost})::int as lost,
           count(*)::int as "all",
           count(*) filter (where l.owner_email is null and l.stage not in ('WON','LOST'))::int as unassigned,
           count(*) filter (where l.owner_email is not null and l.next_step_at is null and l.stage in ('NEW','CONTACTED'))::int as unplanned
         ${LEAD_FROM} where ${base}`,
        params
      );
      // Promising is the score's call, so the open leads are scored here; the count rides along with the others
      const openRows = await db.any(`select ${LEAD_COLUMNS} ${LEAD_FROM} where ${base} and ${VIEW_SQL.promising} limit 3000`, params);
      const promising = promisingLeads(openRows);
      counts.promising = promising.length;
      if (view === "promising") return res.json({ view, counts, leads: promising.slice(0, 500).map(present), regions });
      const leads = await db.any(
        `select ${LEAD_COLUMNS} ${LEAD_FROM}
         where ${base} and ${VIEW_SQL[view]}
         order by
           case when l.stage in ('WON','LOST') then 1 else 0 end,
           l.next_step_at asc nulls last,
           l.created_at desc
         limit 500`,
        params
      );
      res.json({ view, counts, leads: leads.map(present), regions });
    })
  );

  router.post(
    "/sales/leads",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const body = req.body || {};
      const churchName = text(body.churchName, 160);
      if (!churchName) throw failure(400, "Church name is required.");
      const ownerEmail = await resolveOwner(req, body.ownerEmail, actor(req));
      const stage = oneOf(body.stage, OPEN_STAGES, "NEW");
      const clientRef = text(body.clientRef, 80) || null;
      if (clientRef) {
        const params = [clientRef];
        const already = await db.oneOrNone(`select l.id from sales_leads l where l.client_ref = $1 and ${scope(req, params)}`, params);
        if (already) return res.status(200).json({ lead: present(await loadLead(req, already.id)), repeated: true });
      }
      // The same church twice is the usual slip. Same phone, same email or the same name stops it unless forced.
      if (body.force !== true) {
        const twin = await findDuplicate({ churchName, phone: body.phone, email: body.email, area: body.area });
        if (twin) return res.status(409).json({ error: `${twin.churchName} is already in the pipeline${twin.ownerName ? " with " + twin.ownerName : ""}.`, duplicateOf: { id: twin.id, churchName: twin.churchName, stage: twin.stage, ownerName: twin.ownerName } });
      }
      // the first step goes through the calendar like any other booking (founder 2026-10-22)
      const booked = await guardBooking(db, { lead: { id: null, churchName, stage, area: text(body.area, 120), town: text(body.town, 80) || townFromArea(body.area) }, ownerEmail, step: text(body.nextStep, 160), at: parseWhen(body.nextStepAt), bookAnyway: body.bookAnyway === true });
      if (booked.refused) throw refusedBooking(booked.refused);
      const lead = await db.tx(async (t) => {
        const row = await t.one(
          `insert into sales_leads (
             church_name, contact_name, contact_role, phone, email, area, size_band,
             source, source_detail, interest, stage, next_step, next_step_at, owner_email, created_by, client_ref
           ) values (
             $1, nullif($2,''), nullif($3,''), nullif($4,''), nullif($5,''), nullif($6,''), $7,
             $8, nullif($9,''), $10, $11, nullif($12,''), $13, $14, $15, $16
           ) returning id`,
          [
            churchName,
            text(body.contactName, 120),
            text(body.contactRole, 80),
            text(body.phone, 40),
            email(body.email),
            text(body.area, 120),
            oneOf(body.sizeBand, SIZE_BANDS, null),
            oneOf(body.source, LEAD_SOURCES, "OTHER"),
            text(body.sourceDetail, 160),
            oneOf(body.interest, LEAD_INTERESTS, "UNSURE"),
            stage,
            text(body.nextStep, 160),
            booked.at,
            ownerEmail,
            actor(req),
            clientRef,
          ]
        );
        if (text(body.note, 2000)) {
          await logActivity(t, row.id, { kind: "NOTE", note: body.note, actorEmail: actor(req) });
        }
        if (body.accountId) await t.none(`update sales_leads set account_id = (select id from sales_accounts where id = $2) where id = $1`, [row.id, uuid(body.accountId)]);
        const town = text(body.town, 80) || townFromArea(body.area);
        if (town) await t.none(`update sales_leads set town = $2 where id = $1`, [row.id, town]);
        await fillRegion(t, row.id, { name: body.churchName, town, area: body.area, city: body.city, province: body.province });
        const link = normalizeLink(body.link);
        if (link) await t.none(`update sales_leads set link = $2 where id = $1`, [row.id, link]);
        if (driveMinutesOf(body.driveMinutes) != null) await t.none(`update sales_leads set drive_minutes = $2 where id = $1`, [row.id, driveMinutesOf(body.driveMinutes)]);
        if (text(body.currentSystem, 120) || text(body.decisionMaker, 160)) await t.none(`update sales_leads set current_system = nullif($2, ''), decision_maker = nullif($3, '') where id = $1`, [row.id, text(body.currentSystem, 120), text(body.decisionMaker, 160)]);
        if (booked.forced) await logActivity(t, row.id, { kind: "NOTE", note: forcedNote(booked.clashes), actorEmail: actor(req) });
        return row;
      });
      res.status(201).json({ lead: present(await loadLead(req, lead.id)), moved: booked.moved || null });
    })
  );

  // Facebook page links pasted in one go (founder 2026-10-16: 'it seem tedious to her to add all churches on crm'):
  // each new link is a lead named from the page address, with the next step to fill its details from the page. A link
  // already on a lead, or a church already in the pipeline by name, is skipped and named.
  router.post(
    "/sales/leads/from-links",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const body = req.body || {};
      const links = (Array.isArray(body.links) ? body.links.map(normalizeLink).filter(Boolean) : linksFromText(body.text)).slice(0, 100);
      if (!links.length) throw failure(400, "Paste at least one Facebook page link, like facebook.com/GraceFamilyChurch.");
      const ownerEmail = await resolveOwner(req, body.ownerEmail, actor(req));
      // into Found first (founder 2026-10-17): a rep checks each church before it joins the pipeline
      const out = await addToFound(req, links.map((link, i) => ({ source: "FACEBOOK_LINK", name: nameFromLink(link) || `Church on Facebook ${i + 1}`, link })), ownerEmail);
      res.status(201).json(out);
    })
  );

  // ---- find churches by area (founder 2026-10-16) ------------------------------------------------------------------------
  // Google Maps now; Facebook once Meta approves. Each result says whether the church is already in the CRM (same phone,
  // same link or the same name), so a rep never adds it twice.
  async function markInCrm(results) {
    for (const r of results) {
      const nine = String(r.phone || "").replace(/\D/g, "").slice(-9);
      const links = [r.link, r.mapsLink, r.website].map(normalizeLink).filter(Boolean);
      r.inCrm = await db.oneOrNone(
        `select l.id, l.church_name as "churchName", coalesce(r.full_name, l.owner_email) as "ownerName" ${LEAD_FROM}
          where l.stage <> 'LOST' and (
            ($1 <> '' and right(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g'), 9) = $1)
            or (lower(l.link) = any($2::text[]))
            or lower(l.church_name) = lower($3))
          order by l.created_at limit 1`, [nine.length === 9 ? nine : "", links.map((l) => l.toLowerCase()), r.name]);
    }
    return results;
  }
  router.get(
    "/sales/find-churches",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const source = String(req.query.source || "GOOGLE").toUpperCase() === "FACEBOOK" ? "FACEBOOK" : "GOOGLE";
      const q = text(req.query.q, 120);
      const used = await db.one(`select count(*)::int as n from sales_finder_searches where source = 'GOOGLE' and created_at >= date_trunc('month', now() at time zone 'Africa/Johannesburg') at time zone 'Africa/Johannesburg'`).catch(() => ({ n: 0 }));
      const config = finderConfig();
      if (!q) return res.json({ results: [], nextPageToken: null, config, googleThisMonth: used.n });
      let out;
      try { out = await (source === "FACEBOOK" ? searchFacebook : searchGoogle)(q, { pageToken: text(req.query.page, 2000) || null }); }
      catch (err) { throw failure(err.status || 502, err.message); }
      await db.none(`insert into sales_finder_searches (source, query, results, actor_email) values ($1, $2, $3, $4)`, [source, q, out.results.length, actor(req)]).catch(() => {});
      res.json({ results: await markInCrm(out.results), nextPageToken: out.nextPageToken, config, googleThisMonth: used.n + (source === "GOOGLE" ? 1 : 0) });
    })
  );
  router.post(
    "/sales/find-churches/add",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const items = (Array.isArray(req.body?.items) ? req.body.items : []).slice(0, 60);
      if (!items.length) throw failure(400, "Choose at least one church.");
      const ownerEmail = await resolveOwner(req, req.body?.ownerEmail, actor(req));
      const out = await addToFound(req, items.map((it) => ({
        source: String(it.source || "").toUpperCase() === "FACEBOOK" ? "FACEBOOK" : "GOOGLE", name: it.name, phone: it.phone, email: it.email,
        area: it.area, link: it.link || it.website || it.mapsLink, website: it.website, rating: it.rating, ratings: it.ratings,
        city: it.city, province: it.province,
      })), ownerEmail);
      res.status(201).json(out);
    })
  );

  // ---- Found (founder 2026-10-17): churches waiting to be checked before they join the pipeline ----------------------
  // Screenshots of Facebook pages (read by CHUR AI's model), Google Maps results and Facebook links land here. A rep
  // sees what they found or were given; the owner sees everything.
  const FOUND_COLUMNS = `f.id, f.source, f.status, f.church_name as "churchName", f.contact_name as "contactName", f.phone, f.email, f.area, f.link, f.website, f.rating::float as rating,
    f.ratings, f.read_note as "readNote", (f.screenshot is not null) as "hasScreenshot", lower(f.owner_email) as "ownerEmail",
    coalesce(r.full_name, f.owner_email) as "ownerName", f.created_by as "createdBy", f.lead_id as "leadId", f.created_at as "createdAt",
    coalesce(f.given_at, f.created_at) as "waitingSince", f.given_by as "givenBy", f.city, f.province`;
  const foundScope = (req, params) => {
    if (!isRep(req)) return "true";
    params.push(actor(req));
    // a church given to another rep leaves the finder's Found; one with no rep stays with whoever found it
    return `(lower(f.owner_email) = $${params.length} or (f.owner_email is null and lower(f.created_by) = $${params.length}))`;
  };
  // a rep hears about churches put in their Found by someone else, by name (founder 2026-10-17: 'she is going to get
  // notified that sent her churches?' → 'yes add both'): one CRM notification per giver while unread, its count kept
  // current, and an email at the moment of giving with the churches' names (like a lead assigned in the pipeline)
  async function notifyFound(to, byEmail, names = []) {
    try {
      if (!to || to === byEmail) return;
      const rep = await db.oneOrNone(`select full_name as "fullName" from sales_reps r where lower(r.email) = $1 and r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`, [to]);
      if (!rep) return;
      const giver = await db.oneOrNone(`select full_name as "fullName" from sales_reps where lower(email) = $1`, [byEmail]);
      const from = String(giver?.fullName || "").split(" ")[0] || "The office";
      const c = await db.one(
        `select count(*) filter (where lower(coalesce(given_by, created_by)) = $2)::int as mine, count(*)::int as total
           from sales_found where lower(owner_email) = $1 and status in ('READING','WAITING','FAILED')`, [to, byEmail]);
      if (!c.mine) return;
      const title = `${from} gave you ${c.mine} ${c.mine === 1 ? "church" : "churches"} to check`;
      const body = `${c.total > c.mine ? `${c.total} waiting in your Found in all. ` : ""}Check each one, then move it to your pipeline on the day you choose.`;
      const open = await db.oneOrNone(`select id from sales_notifications where lower(recipient_email) = $1 and kind = 'FOUND' and read_at is null and lower(coalesce(actor_email, '')) = $2 order by created_at desc limit 1`, [to, byEmail]);
      if (open) await db.none(`update sales_notifications set title = $2, body = $3, created_at = now() where id = $1`, [open.id, title, body]);
      else await addNotification({ to, kind: "FOUND", actorEmail: byEmail, title, body });
      const list = names.filter(Boolean);
      if (!list.length) return;
      await sendEmail({ to, ...buildBrandedInfoEmail({
        subject: `${from} gave you ${list.length === 1 ? list[0] : `${list.length} churches`} to check`,
        recipientName: String(rep.fullName || "").split(" ")[0] || "there",
        headline: list.length === 1 ? "A church is waiting in your Found" : `${list.length} churches are waiting in your Found`,
        intro: `${from} gave ${list.length === 1 ? "it" : "them"} to you just now. Check each one, then move it to your pipeline on the day you choose.`,
        statusPill: "SALES · FOUND",
        details: list.slice(0, 20).map((n) => ["Church", n]).concat(list.length > 20 ? [["And", `${list.length - 20} more`]] : []),
        actionLabel: "Open Found",
        actionUrl: `${String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/sales`,
        webBaseUrl: "https://churpay.com",
      }) });
    } catch (err) { console.error("[super/sales] found notification failed", err?.message || err); }
  }
  // the owner hears when a rep acts on churches the owner gave them (founder 2026-10-17: 'i want notifications of
  // churches that i gave that have been actioned'): one notification per giver for each move or clear
  async function tellGiver(req, done, verb) {
    try {
      const by = actor(req);
      const groups = {};
      for (const d of done) if (d.givenBy && d.givenBy !== by) (groups[d.givenBy] = groups[d.givenBy] || []).push(d);
      if (!Object.keys(groups).length) return;
      const me = await db.oneOrNone(`select full_name as "fullName" from sales_reps where lower(email) = $1`, [by]);
      const first = String(me?.fullName || by).split(" ")[0];
      for (const [to, list] of Object.entries(groups)) {
        const n = list.length;
        const title = verb === "MOVED"
          ? `${first} moved ${n === 1 ? list[0].churchName : `${n} churches you gave`} to the pipeline`
          : `${first} cleared ${n === 1 ? list[0].churchName : `${n} churches you gave`}`;
        const names = list.slice(0, 8).map((d) => d.churchName).join(", ") + (n > 8 ? ` and ${n - 8} more` : "");
        const day = list[0].when ? new Date(list[0].when).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", weekday: "short", day: "numeric", month: "short" }) : "";
        const body = verb === "MOVED" ? `${n === 1 ? "" : names + ". "}${day ? `First step ${day}` : "Now in their pipeline"}.`
          : `${n === 1 ? "" : names + ". "}${list[0].reason || "Not a church we will contact"}.`;
        await addNotification({ to, kind: "FOUND_DONE", leadId: verb === "MOVED" && n === 1 ? list[0].leadId : null, actorEmail: by, title, body });
      }
    } catch (err) { console.error("[super/sales] found done notification failed", err?.message || err); }
  }
  // a church with a sales rep (given to them, or added for them) is in the owner's Given to reps, not in the owner's
  // Waiting, so each church is counted once (founder 2026-10-19: 'waiting and given to rep should continue to show 103?')
  const REP_OWNED = `exists (select 1 from super_admin_credentials c where lower(c.email) = lower(f.owner_email) and upper(coalesce(c.super_role, '')) = 'SALES')`;
  const ownerWaitingOnly = (req) => (isRep(req) ? "" : `and not ${REP_OWNED}`);
  async function waitingTwin(t, { name, phone, link }) {
    const nine = String(phone || "").replace(/\D/g, "").slice(-9);
    return t.oneOrNone(
      `select id, church_name as "churchName" from sales_found where status in ('READING','WAITING') and (
         ($1 <> '' and right(regexp_replace(coalesce(phone, ''), '\\D', '', 'g'), 9) = $1) or ($2 <> '' and lower(link) = lower($2)) or ($3 <> '' and lower(church_name) = lower($3)))
       limit 1`, [nine.length === 9 ? nine : "", link || "", name || ""]);
  }
  async function addToFound(req, rows, ownerEmail) {
    const added = [], skipped = [];
    for (const it of rows) {
      const r = { name: text(it.name, 160), phone: text(it.phone, 40), email: email(it.email), area: text(it.area, 120), link: normalizeLink(it.link), website: normalizeLink(it.website),
        city: text(it.city, 80) || null, province: normalizeProvince(it.province) };
      if (!r.name) continue;
      const [checked] = await markInCrm([{ ...r, mapsLink: null }]);
      if (checked.inCrm) { skipped.push({ churchName: checked.inCrm.churchName, link: r.link || "", why: `Already in the pipeline${checked.inCrm.ownerName ? " with " + checked.inCrm.ownerName : ""}` }); continue; }
      const twin = await waitingTwin(db, r);
      if (twin) { skipped.push({ churchName: twin.churchName, link: r.link || "", why: "Already waiting in Found" }); continue; }
      const givenTo = ownerEmail && ownerEmail !== actor(req); // added straight into a rep's Found: it counts as given
      const row = await db.one(
        `insert into sales_found (source, church_name, phone, email, area, link, website, rating, ratings, owner_email, created_by, given_at, given_by, city, province)
         values ($1, $2, nullif($3,''), nullif($4,''), nullif($5,''), $6, $7, $8, $9, $10, $11, case when $12 then now() end, case when $12 then $11 end, $13, $14) returning id`,
        [it.source, r.name, r.phone, r.email, r.area, r.link, r.website, Number.isFinite(Number(it.rating)) && it.rating ? Number(it.rating) : null,
          Number.isFinite(Number(it.ratings)) ? Math.trunc(Number(it.ratings)) : null, ownerEmail, actor(req), Boolean(givenTo), r.city, r.province]);
      added.push({ id: row.id, churchName: r.name });
    }
    if (added.length && ownerEmail) await notifyFound(ownerEmail, actor(req), added.map((a) => a.churchName));
    return { added, skipped, found: true };
  }
  async function loadFound(req, id) {
    const params = [uuid(id)];
    const row = await db.oneOrNone(`select ${FOUND_COLUMNS} from sales_found f left join sales_reps r on lower(r.email) = lower(f.owner_email) where f.id = $1 and ${foundScope(req, params)}`, params);
    if (!row) throw failure(404, "That church is not in Found.");
    return row;
  }

  router.get(
    "/sales/found",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      // the pipeline's tab count only (cheap, on every pipeline load)
      if (req.query.count) { const cp0 = []; return res.json({ counts: await db.one(`select count(*) filter (where f.status in ('READING','WAITING','FAILED'))::int as waiting from sales_found f where ${foundScope(req, cp0)} ${ownerWaitingOnly(req)}`, cp0) }); }
      // the owner's Given list: every church given to a rep, waiting or acted on, with what became of it
      if (String(req.query.status || "").toUpperCase() === "GIVEN" && !isRep(req)) {
        const gp = []; let repFilter = "";
        if (req.query.rep) { gp.push(email(req.query.rep)); repFilter = `and lower(f.owner_email) = $${gp.length}`; }
        const [items, reps] = await Promise.all([
          db.any(
            `select ${FOUND_COLUMNS}, f.given_at as "givenAt", f.done_at as "doneAt", f.dismissed_reason as "dismissedReason",
                    l.stage as "leadStage", l.next_step as "leadNextStep", l.next_step_at as "leadNextStepAt"
               from sales_found f left join sales_reps r on lower(r.email) = lower(f.owner_email) left join sales_leads l on l.id = f.lead_id
              where ${REP_OWNED} ${repFilter}
              order by (f.status in ('READING','WAITING','FAILED')) desc, coalesce(f.done_at, f.given_at) desc limit 300`, gp),
          db.any(
            `select lower(f.owner_email) as "ownerEmail", coalesce(max(r.full_name), lower(f.owner_email)) as "ownerName", count(*)::int as given,
                    count(*) filter (where f.status in ('READING','WAITING','FAILED'))::int as waiting,
                    count(*) filter (where f.status = 'MOVED')::int as moved, count(*) filter (where f.status = 'DISMISSED')::int as cleared
               from sales_found f left join sales_reps r on lower(r.email) = lower(f.owner_email)
              where ${REP_OWNED} group by lower(f.owner_email) order by 2`),
        ]);
        const counts = await db.one(`select count(*) filter (where f.status in ('READING','WAITING','FAILED') and not ${REP_OWNED})::int as waiting,
          count(*) filter (where f.status in ('READING','WAITING','FAILED') and ${REP_OWNED})::int as "givenWaiting" from sales_found f`);
        return res.json({ items, reps, counts });
      }
      const done = String(req.query.status || "").toUpperCase() === "DONE";
      const params = [];
      const where = foundScope(req, params);
      const items = await db.any(
        `select ${FOUND_COLUMNS} from sales_found f left join sales_reps r on lower(r.email) = lower(f.owner_email)
          where ${where} ${ownerWaitingOnly(req)} and f.status ${done ? "in ('MOVED','DISMISSED')" : "in ('READING','WAITING','FAILED')"}
          order by ${done ? "f.done_at desc nulls last" : "(f.status = 'FAILED') desc, f.created_at desc"} limit 200`, params);
      if (!done) await markInCrm(items.map((i) => Object.assign(i, { name: i.churchName || "" })));
      // Remove (a picture added by mistake) is the owner's, as every delete in the CRM
      for (const i of items) i.canRemove = !isRep(req);
      const cp = [];
      const c = await db.one(`select count(*) filter (where f.status in ('READING','WAITING','FAILED'))::int as waiting from sales_found f where ${foundScope(req, cp)} ${ownerWaitingOnly(req)}`, cp);
      if (!isRep(req)) c.givenWaiting = (await db.one(`select count(*)::int as n from sales_found f where f.status in ('READING','WAITING','FAILED') and ${REP_OWNED}`)).n;
      res.json({ items, counts: c, reader: readerConfigured() });
    })
  );
  router.get(
    "/sales/found/:id/screenshot",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [uuid(req.params.id)];
      const row = await db.oneOrNone(`select f.screenshot, f.screenshot_mime from sales_found f where f.id = $1 and ${foundScope(req, params)}`, params);
      if (!row?.screenshot) throw failure(404, "No screenshot.");
      res.setHeader("Content-Type", /^image\/(png|jpeg|webp)$/.test(row.screenshot_mime || "") ? row.screenshot_mime : "image/jpeg");
      res.setHeader("X-Content-Type-Options", "nosniff");
      res.setHeader("Cache-Control", "private, max-age=3600");
      res.end(row.screenshot);
    })
  );
  // one screenshot a request: it is read while the rep waits (a few seconds) and comes back as a row to check
  // what the reader found goes onto the row; a second picture of a church already waiting fills that one in instead
  async function saveReading(req, row, fields) {
      // a second picture of a church already waiting (the page's top, then its About section, or a poster) fills in what
      // the first one did not show, instead of making a second row (founder 2026-10-17: 'can i upload two pictures')
      if (fields.churchName || fields.phone) {
        const sp = [row.id, fields.churchName || "", String(fields.phone || "").replace(/\D/g, "").slice(-9)];
        const same = await db.oneOrNone(
          `select f.id from sales_found f where f.id <> $1 and f.status in ('WAITING','FAILED') and (
             ($2 <> '' and lower(f.church_name) = lower($2)) or (length($3) = 9 and right(regexp_replace(coalesce(f.phone, ''), '\\D', '', 'g'), 9) = $3))
             and ${foundScope(req, sp)} order by f.created_at limit 1`, sp);
        if (same) {
          await db.none(
            `update sales_found set church_name = coalesce(church_name, $2), contact_name = coalesce(contact_name, $3), phone = coalesce(phone, $4), email = coalesce(email, $5),
               area = coalesce(area, $6), link = coalesce(link, $7), website = coalesce(website, $8), status = 'WAITING', updated_at = now() where id = $1`,
            [same.id, fields.churchName, fields.contactName, fields.phone, fields.email, fields.area, fields.link, fields.website]);
          await db.none(`delete from sales_found where id = $1`, [row.id]);
          return { item: await loadFound(req, same.id), merged: true };
        }
      }
      const twinCrm = fields.churchName || fields.phone ? (await markInCrm([{ name: fields.churchName || "", phone: fields.phone, link: fields.link, website: fields.website, mapsLink: null }]))[0].inCrm : null;
      const note = [!fields.isChurch ? "This does not look like a church page." : "", fields.note || "", !fields.churchName ? "The name could not be read." : ""].filter(Boolean).join(" ") || null;
      await db.none(
        `update sales_found set status = 'WAITING', church_name = $2, phone = $3, email = $4, area = $5, link = $6, website = $7, read_note = $8, contact_name = $9,
           city = $10, province = $11, updated_at = now() where id = $1`,
        [row.id, fields.churchName, fields.phone, fields.email, fields.area, fields.link, fields.website, note, fields.contactName, ...(({ city, province }) => [city, province])(regionFromText(fields.area))]);
      const item = await loadFound(req, row.id);
      return { item: Object.assign(item, { inCrm: twinCrm }) };
  }
  // Read again: a picture that could not be read (the reader was down, or it read no name) is read once more from the
  // stored screenshot (founder 2026-10-21: "why some say a picture" — seven failed in an OpenAI outage)
  router.post(
    "/sales/found/:id/read",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const f = await loadFound(req, req.params.id);
      if (!["WAITING", "FAILED"].includes(f.status)) throw failure(409, "That church has already left Found.");
      const shot = await db.oneOrNone(`select screenshot, screenshot_mime from sales_found where id = $1`, [f.id]);
      if (!shot?.screenshot) throw failure(404, "There is no screenshot to read.");
      const dataUrl = `data:${/^image\/(png|jpeg|webp)$/.test(shot.screenshot_mime || "") ? shot.screenshot_mime : "image/jpeg"};base64,${shot.screenshot.toString("base64")}`;
      let fields;
      try { fields = await readChurchScreenshot(dataUrl, { identity: `crm:${actor(req)}` }); }
      catch (err) {
        await db.none(`update sales_found set status = 'FAILED', read_note = $2, updated_at = now() where id = $1`, [f.id, text(err.message, 300)]);
        throw failure(err.status === 422 ? 422 : 502, err.message);
      }
      res.json(await saveReading(req, { id: f.id }, fields));
    })
  );
  router.post(
    "/sales/found/screenshot",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const dataUrl = String(req.body?.data || "");
      const m = /^data:(image\/(?:png|jpeg|webp));base64,([A-Za-z0-9+/=]+)$/.exec(dataUrl);
      if (!m) throw failure(400, "Choose a screenshot (a PNG or JPEG picture).");
      const bytes = Buffer.from(m[2], "base64");
      if (bytes.length > 6 * 1024 * 1024) throw failure(400, "That screenshot is too big.");
      const ownerEmail = await resolveOwner(req, req.body?.ownerEmail, actor(req));
      // a picture added for a rep counts as given; the rep hears once the whole batch is read (POST /sales/found/notify)
      const row = await db.one(
        `insert into sales_found (source, status, screenshot, screenshot_mime, owner_email, created_by, given_at, given_by)
         values ('SCREENSHOT', 'READING', $1, $2, $3, $4, case when $5 then now() end, case when $5 then $4 end) returning id`,
        [bytes, m[1], ownerEmail, actor(req), Boolean(ownerEmail && ownerEmail !== actor(req))]);
      let fields;
      try { fields = await readChurchScreenshot(dataUrl, { identity: `crm:${actor(req)}` }); }
      catch (err) {
        await db.none(`update sales_found set status = 'FAILED', read_note = $2, updated_at = now() where id = $1`, [row.id, text(err.message, 300)]);
        return res.status(201).json({ item: await loadFound(req, row.id), error: err.message });
      }
      res.status(201).json(await saveReading(req, row, fields));
    })
  );
  router.patch(
    "/sales/found/:id",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const f = await loadFound(req, req.params.id);
      const b = req.body || {}; const has = (k) => Object.prototype.hasOwnProperty.call(b, k);
      await db.none(
        `update sales_found set church_name = $2, phone = nullif($3,''), email = nullif($4,''), area = nullif($5,''), link = $6, contact_name = nullif($7,''), status = case when status = 'FAILED' then 'WAITING' else status end, updated_at = now() where id = $1`,
        [f.id, has("churchName") ? text(b.churchName, 160) : f.churchName, has("phone") ? text(b.phone, 40) : f.phone || "", has("email") ? email(b.email) : f.email || "",
          has("area") ? text(b.area, 120) : f.area || "", has("link") ? normalizeLink(b.link) : f.link, has("contactName") ? text(b.contactName, 120) : f.contactName || ""]);
      res.json({ item: await loadFound(req, f.id) });
    })
  );
  // into the pipeline: one lead each, with the step that fits what is known; a church already there is not doubled
  router.post(
    "/sales/found/move",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = (Array.isArray(req.body?.ids) ? req.body.ids : []).slice(0, 100);
      if (!ids.length) throw failure(400, "Choose at least one church.");
      // the first step's day and time, as the rep chose it; today if none was given
      const whenFirst = req.body?.nextStepAt ? parseWhen(req.body.nextStepAt) : null;
      const moved = [], skipped = [], forGiver = [];
      for (const id of ids) {
        const f = await loadFound(req, id);
        if (!["WAITING", "FAILED"].includes(f.status)) continue;
        if (!f.churchName) { skipped.push({ churchName: "A screenshot", why: "Add the church's name first" }); continue; }
        const [checked] = await markInCrm([{ name: f.churchName, phone: f.phone, link: f.link, website: f.website, mapsLink: null }]);
        if (checked.inCrm) {
          await db.none(`update sales_found set status = 'DISMISSED', dismissed_reason = $2, lead_id = $3, done_at = now(), updated_at = now() where id = $1`, [f.id, `Already in the pipeline as ${checked.inCrm.churchName}`, checked.inCrm.id]);
          skipped.push({ churchName: f.churchName, why: `Already in the pipeline${checked.inCrm.ownerName ? " with " + checked.inCrm.ownerName : ""}` }); continue;
        }
        const ownerEmail = await resolveOwner(req, req.body?.ownerEmail || f.ownerEmail || undefined, actor(req));
        const isFacebook = /facebook\.com/.test(f.link || "");
        const step = f.phone ? "Call or WhatsApp: introduce Churpay" : f.email ? "Email: introduce Churpay" : isFacebook ? "Fill the details from their Facebook page" : "Find their number";
        const detail = { SCREENSHOT: "Picture (Facebook or poster)", GOOGLE: "Google Maps", FACEBOOK: "Facebook", FACEBOOK_LINK: "Facebook" }[f.source] || "Found";
        const lead = await db.tx(async (t) => {
          const row = await t.one(
            `insert into sales_leads (church_name, phone, email, area, source, source_detail, interest, stage, next_step, next_step_at, owner_email, created_by, link, contact_name)
             values ($1, nullif($2,''), nullif($3,''), nullif($4,''), 'RESEARCH', $5, 'UNSURE', 'NEW', $6,
                     coalesce($11::timestamptz, (date_trunc('day', now() at time zone 'Africa/Johannesburg') + interval '23 hours') at time zone 'Africa/Johannesburg'), $7, $8, $9, nullif($10,'')) returning id`,
            [f.churchName, f.phone || "", f.email || "", f.area || "", detail, step, ownerEmail, actor(req), f.link || f.website, f.contactName || "", whenFirst]);
          const town = townFromArea(f.area);
          if (town) await t.none(`update sales_leads set town = $2 where id = $1`, [row.id, town]);
          await fillRegion(t, row.id, { name: f.churchName, town, area: f.area, city: f.city, province: f.province });
          await t.none(`update sales_found set status = 'MOVED', lead_id = $2, owner_email = $3, done_at = now(), updated_at = now() where id = $1`, [f.id, row.id, ownerEmail]);
          return row;
        });
        moved.push({ id: lead.id, churchName: f.churchName, ownerEmail });
        forGiver.push({ givenBy: f.givenBy, churchName: f.churchName, leadId: lead.id, when: whenFirst });
      }
      await tellGiver(req, forGiver, "MOVED");
      const byOwner = {};
      for (const m of moved) if (m.ownerEmail && m.ownerEmail !== actor(req)) (byOwner[m.ownerEmail] = byOwner[m.ownerEmail] || []).push(m.churchName);
      for (const [to, names] of Object.entries(byOwner)) notifyAssigned(to, names, actor(req));
      res.json({ moved, skipped });
    })
  );
  // the owner gives waiting churches to a rep, who checks them and moves them to the pipeline on the day they choose
  // (founder 2026-10-17: 'found churches should be in found of sales rep when i give them then they decide when')
  router.post(
    "/sales/found/give",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = (Array.isArray(req.body?.ids) ? req.body.ids : []).slice(0, 200).map(uuid).filter(Boolean);
      if (!ids.length) throw failure(400, "Choose at least one church.");
      const to = await resolveOwner(req, req.body?.ownerEmail, null);
      const rows = await db.any(
        `update sales_found set owner_email = $2, given_at = case when $2::text is null then null else now() end, given_by = case when $2::text is null then null else $3 end, updated_at = now()
          where id = any($1::uuid[]) and status in ('READING','WAITING','FAILED') returning church_name as "churchName"`, [ids, to, actor(req)]);
      if (to && rows.length) await notifyFound(to, actor(req), rows.map((x) => x.churchName || "A picture still to check"));
      res.json({ given: rows.length, ownerEmail: to });
    })
  );
  // after a batch of pictures is read for a rep: one notification and one email with the churches' names
  router.post(
    "/sales/found/notify",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = (Array.isArray(req.body?.ids) ? req.body.ids : []).slice(0, 200).map(uuid);
      if (!ids.length) return res.json({ told: 0 });
      const rows = await db.any(
        `select lower(owner_email) as "to", church_name as "churchName" from sales_found
          where id = any($1::uuid[]) and lower(given_by) = $2 and owner_email is not null and status in ('READING','WAITING','FAILED')`, [ids, actor(req)]);
      const byRep = {};
      for (const r of rows) (byRep[r.to] = byRep[r.to] || []).push(r.churchName || "A picture still to check");
      for (const [to, names] of Object.entries(byRep)) await notifyFound(to, actor(req), names);
      res.json({ told: Object.keys(byRep).length });
    })
  );
  // a picture added by mistake (founder 2026-10-18: 'in found i cant delete when added a picture by mistake'): the row
  // and its picture are deleted for good, while it is still waiting. The owner only, as every delete in the CRM; a rep
  // clears it with Not a church.
  router.delete(
    "/sales/found/:id",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const f = await loadFound(req, req.params.id);
      if (!["READING", "WAITING", "FAILED"].includes(f.status)) throw failure(409, "That church has already left Found.");
      await db.none(`delete from sales_found where id = $1`, [f.id]);
      res.json({ removed: true });
    })
  );
  router.post(
    "/sales/found/dismiss",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = (Array.isArray(req.body?.ids) ? req.body.ids : []).slice(0, 200);
      let n = 0; const forGiver = [];
      const reason = text(req.body?.reason, 200) || "Not a church we will contact";
      for (const id of ids) {
        const f = await loadFound(req, id);
        const r = await db.result(`update sales_found set status = 'DISMISSED', dismissed_reason = $2, done_at = now(), updated_at = now() where id = $1 and status in ('READING','WAITING','FAILED')`,
          [f.id, reason]);
        n += r.rowCount || 0;
        if (r.rowCount) forGiver.push({ givenBy: f.givenBy, churchName: f.churchName || "A picture", reason });
      }
      await tellGiver(req, forGiver, "CLEARED");
      res.json({ dismissed: n });
    })
  );

  // a photo or voice note back to whoever may see the lead
  router.get(
    "/sales/activities/:activityId/files/:fileId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [uuid(req.params.activityId), uuid(req.params.fileId)];
      const file = await db.oneOrNone(
        `select f.kind, f.filename, f.mime, f.bytes from sales_activity_files f
         join sales_activities a on a.id = f.activity_id join sales_leads l on l.id = a.lead_id
         where a.id = $1 and f.id = $2 and ${scope(req, params)}`,
        params
      );
      if (!file) throw failure(404, "Attachment not found.");
      res.setHeader("Content-Type", FILE_KINDS[file.kind]?.test(file.mime) ? file.mime : file.kind === "PHOTO" ? "image/jpeg" : "application/octet-stream");
      res.setHeader("X-Content-Type-Options", "nosniff");
      res.setHeader("Cache-Control", "private, max-age=3600");
      res.setHeader("Content-Disposition", `inline; filename="${String(file.filename || file.kind.toLowerCase()).replace(/[^\w.-]+/g, "_")}"`);
      res.end(file.bytes);
    })
  );

  // ---- CSV in and out ------------------------------------------------------------------------------------
  // Import: rows from a spreadsheet. Church name is the only must; duplicates (phone, email or name) are skipped
  // and named, never silently doubled.
  router.post(
    "/sales/leads/import",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const rows = Array.isArray(req.body?.rows) ? req.body.rows.slice(0, 500) : [];
      if (!rows.length) throw failure(400, "Nothing to import.");
      const ownerEmail = await resolveOwner(req, req.body?.ownerEmail, actor(req));
      const seen = new Set(); const skipped = []; let imported = 0; const newIds = [];
      for (let i = 0; i < rows.length; i += 1) {
        const r = rows[i] || {}; const churchName = text(r.churchName || r.church || r.name, 160);
        if (!churchName) { skipped.push({ row: i + 1, churchName: "", reason: "No church name" }); continue; }
        const key = [churchName.toLowerCase(), digits(r.phone), email(r.email)].join("|");
        const inBatch = [churchName.toLowerCase() + "@" + text(r.area || r.town || r.city, 120).toLowerCase(), digits(r.phone) ? "p:" + digits(r.phone) : "", email(r.email) ? "e:" + email(r.email) : ""].filter(Boolean);
        if (inBatch.some((k) => seen.has(k))) { skipped.push({ row: i + 1, churchName, reason: "Twice in this file" }); continue; }
        const twin = await findDuplicate({ churchName, phone: r.phone, email: r.email, area: r.area || r.town || r.city });
        if (twin) { skipped.push({ row: i + 1, churchName, reason: `Already in the pipeline${twin.ownerName ? " with " + twin.ownerName : ""}` }); inBatch.forEach((k) => seen.add(k)); continue; }
        await db.tx(async (t) => {
          const lead = await t.one(
            `insert into sales_leads (church_name, contact_name, contact_role, phone, email, area, size_band, source, source_detail, interest, stage, next_step, owner_email, created_by)
             values ($1, nullif($2,''), nullif($3,''), nullif($4,''), nullif($5,''), nullif($6,''), $7, $8, nullif($9,''), $10, 'NEW', nullif($11,''), $12, $13) returning id`,
            [churchName, text(r.contactName || r.contact, 120), text(r.contactRole || r.role, 80), text(r.phone, 40), email(r.email), text(r.area || r.town || r.city, 120), oneOf(r.sizeBand || r.size, SIZE_BANDS, null), oneOf(r.source, LEAD_SOURCES, req.body?.source === "RESEARCH" ? "RESEARCH" : "OTHER"), text(r.sourceDetail, 160), oneOf(r.interest || r.plan, LEAD_INTERESTS, "UNSURE"), text(r.nextStep, 160), ownerEmail, actor(req)]
          );
          const town = text(r.town || r.suburb, 80) || townFromArea(r.area || r.town || r.city);
          if (town) await t.none(`update sales_leads set town = $2 where id = $1`, [lead.id, town]);
          await fillRegion(t, lead.id, { name: churchName, town, area: r.area || r.town || r.city, province: r.province });
          if (text(r.note || r.notes, 2000)) await logActivity(t, lead.id, { kind: "NOTE", note: r.note || r.notes, actorEmail: actor(req) });
          await logActivity(t, lead.id, { kind: "STAGE", note: "Imported from a spreadsheet", actorEmail: actor(req) });
          newIds.push(lead.id);
        });
        inBatch.forEach((k) => seen.add(k)); seen.add(key); imported += 1;
      }
      // every imported church gets a first step in the rep's coming days, ten a day
      const planned = ownerEmail ? await db.tx((t) => planFirstSteps(t, ownerEmail, newIds)) : 0;
      res.status(201).json({ imported, skipped, planned });
    })
  );

  // the churches a rep has with nothing planned, given first steps ten a day (the owner can do it for any rep)
  router.post(
    "/sales/leads/plan-first-steps",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ownerEmail = isRep(req) ? actor(req) : email(req.body?.ownerEmail);
      if (!ownerEmail) throw failure(400, "Choose whose churches to plan.");
      const ids = (await db.any(`select id from sales_leads where lower(owner_email) = $1 and next_step_at is null and stage in ('NEW','CONTACTED')`, [ownerEmail])).map((r) => r.id);
      const planned = await db.tx((t) => planFirstSteps(t, ownerEmail, ids));
      res.json({ planned });
    })
  );

  // ---- the calendar (founder 2026-10-22: "yes build all four"): a rep's demos, visits and to-dos for a day or a week,
  // the driving between stops in person, and which bookings sit on another. A rep sees their own; the owner picks a rep.
  router.get(
    "/sales/calendar",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const reps = isRep(req) ? [] : await db.any(
        `select lower(r.email) as email, r.full_name as name,
                (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.next_step_at >= now() and l.stage <> 'LOST') as upcoming
           from sales_reps r where r.active order by r.full_name`);
      // the owner opens on the rep with the most booked, unless they chose one
      const busiest = [...reps].sort((x, y) => y.upcoming - x.upcoming)[0];
      const ownerEmail = isRep(req) ? actor(req) : email(req.query.owner) || (busiest?.upcoming ? busiest.email : actor(req));
      const day = /^\d{4}-\d{2}-\d{2}$/.test(String(req.query.from || "")) ? String(req.query.from) : new Date().toLocaleDateString("en-CA", { timeZone: SALES_TIMEZONE });
      const days = Math.max(1, Math.min(7, Number.parseInt(String(req.query.days || "7"), 10) || 7));
      const from = new Date(`${day}T00:00:00+02:00`); const to = new Date(from.getTime() + days * 864e5);
      const events = await repEvents(db, ownerEmail, from, to);
      const byDay = new Map();
      for (const e of events) { const k = new Date(e.start.getTime() + 2 * 3600e3).toISOString().slice(0, 10); if (!byDay.has(k)) byDay.set(k, []); byDay.get(k).push(e); }
      const out = events.sort((a, b) => a.start - b.start).map((e) => {
        const on = clashesFor(e, events).filter((c) => isAppointment(e.kind) || c.reason === "OVERLAP");
        return { leadId: e.leadId, churchName: e.churchName, step: e.step, stage: e.stage, kind: e.kind, appointment: isAppointment(e.kind), online: e.online,
          start: e.start.toISOString(), end: e.end.toISOString(), minutes: e.minutes, area: e.area, town: e.town,
          clash: on.length > 0, clashWith: on.map((c) => c.churchName).slice(0, 3) };
      });
      const driving = [...byDay.values()].flatMap((list) => drivingBlocks(list));
      res.json({ owner: ownerEmail, from: day, days, events: out, driving, reps });
    })
  );

  // ---- visit planning (founder 2026-10-08): churches grouped by area, a day's visits booked in one go, with the route ----
  router.get(
    "/sales/visits/areas",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ownerEmail = isRep(req) ? actor(req) : email(req.query.owner) || null;
      const params = []; let where = "l.stage not in ('WON','LOST')";
      if (ownerEmail) { params.push(ownerEmail); where += ` and lower(l.owner_email) = $${params.length}`; }
      const rows = await db.any(
        `select l.id, l.church_name as "churchName", coalesce(nullif(trim(l.area), ''), 'Area not set') as area, nullif(trim(l.town), '') as town, l.stage, l.next_step as "nextStep",
                l.next_step_at as "nextStepAt", l.phone, l.contact_name as "contactName", l.owner_email as "ownerEmail"
         from sales_leads l where ${where} order by 3, l.church_name`, params);
      // an area is the part before the first comma ("Protea Glen, Soweto" → Protea Glen) grouped with its town
      const groups = new Map();
      for (const r of rows) {
        // the lead's town first (founder 2026-10-12); an address with no town falls back to its last part, as before
        const parts = String(r.area).split(",").map((x) => x.trim()).filter(Boolean);
        const key = r.town || townFromArea(r.area === "Area not set" ? "" : r.area) || (parts.length > 1 ? parts[parts.length - 1] : parts[0]) || "Area not set";
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(r);
      }
      res.json({ areas: [...groups.entries()].map(([area, leads]) => ({ area, count: leads.length, leads })).sort((a, b) => b.count - a.count) });
    })
  );
  router.post(
    "/sales/visits/plan",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = (Array.isArray(req.body?.leadIds) ? req.body.leadIds : []).filter((x) => /^[0-9a-f-]{36}$/i.test(String(x))).slice(0, 12);
      if (!ids.length) throw failure(400, "Choose the churches to visit.");
      const date = String(req.body?.date || ""); const start = String(req.body?.start || "09:00");
      if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !/^\d{2}:\d{2}$/.test(start)) throw failure(400, "Choose the day and the time of the first visit.");
      const params = [ids]; const leads = await db.any(`select l.id, l.church_name as "churchName", l.area, l.town, l.city, l.stage, l.drive_minutes as "driveMinutes", l.owner_email as "ownerEmail" from sales_leads l where l.id = any($1::uuid[]) and ${scope(req, params)}`, params);
      const order = ids.map((id) => leads.find((l) => l.id === id)).filter(Boolean);
      if (!order.length) throw failure(404, "Those churches were not found.");
      // an hour each, one after the other with the driving between, around what the rep already has that day: a visit
      // that would land on a demo goes to the next free time (founder 2026-10-22)
      const first = new Date(`${date}T${start}:00+02:00`);
      const owner = order[0].ownerEmail || actor(req);
      const others = (await repEvents(db, owner, new Date(first.getTime() - 864e5), new Date(first.getTime() + 22 * 864e5))).filter((e) => !ids.includes(e.leadId));
      const placed = [];
      let from = first;
      for (const l of order) {
        const visit = eventOf({ ...l, nextStep: "Visit the church", nextStepAt: from });
        const [at] = freeTimes(visit, [...others, ...placed], { from, count: 1, now: new Date(Math.min(Date.now(), first.getTime())) });
        const when = at || from;
        placed.push(eventOf({ ...l, nextStep: "Visit the church", nextStepAt: when }));
        from = new Date(when.getTime() + 60 * 60000);
      }
      await db.tx(async (t) => {
        for (let i = 0; i < order.length; i += 1) {
          await t.none(`update sales_leads set next_step = 'Visit the church', next_step_at = $2, updated_at = now() where id = $1`, [order[i].id, placed[i].start]);
        }
      });
      const visits = placed.map((v) => ({ leadId: v.leadId, churchName: v.churchName, at: v.start.toISOString() }));
      const place = (l) => encodeURIComponent([l.churchName, l.area].filter(Boolean).join(", "));
      const last = order[order.length - 1];
      const route = `https://www.google.com/maps/dir/?api=1&travelmode=driving&destination=${place(last)}${order.length > 1 ? `&waypoints=${order.slice(0, -1).map(place).join("%7C")}` : ""}`;
      res.json({ planned: order.length, route, visits });
    })
  );

  // ---- email through Churpay (founder 2026-10-08): sent from Churpay with the rep's name, replies go to the rep, and a
  // bounce shows on the lead (email_bounces, from Resend's webhook) instead of the rep emailing into nothing ----------
  router.post(
    "/sales/leads/:leadId/email",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      if (!lead.email) throw failure(400, "This church has no email address. Add one first.");
      const bounced = await db.oneOrNone(`select 1 from email_bounces where lower(email) = lower($1) and resolved_at is null`, [lead.email]).catch(() => null);
      if (bounced) throw failure(409, "Emails to this address bounce. Get a correct address from the church first.");
      const subject = text(req.body?.subject, 160), body = text(req.body?.body, 6000);
      if (!subject || !body) throw failure(400, "Write a subject and a message.");
      const esc = (v) => String(v).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
      const signature = [me.fullName, "Churpay", me.phone, me.email].filter(Boolean);
      const html = `<div style="font-family:Arial,Helvetica,sans-serif;font-size:15px;line-height:1.55;color:#121514">${body.split(/\n{2,}/).map((p) => `<p style="margin:0 0 14px">${esc(p).replace(/\n/g, "<br>")}</p>`).join("")}`
        + `<p style="margin:22px 0 0;font-size:13px;color:#525C66">${signature.map(esc).join("<br>")}</p></div>`;
      // replies go to the CRM mailbox (crm+<leadId>@churpay.com) when it is set up, and land on the timeline; the rep is copied
      const sent = await sendEmail({ to: lead.email, subject, html, text: `${body}\n\n${signature.join("\n")}`, replyTo: replyAddressFor(lead.id) || me.email, fromName: String(me.fullName || "").split(" ")[0] || "Churpay",
        idempotencyKey: `crm-email:${lead.id}:${crypto.createHash("sha1").update(subject + body).digest("hex").slice(0, 16)}` });
      if (!sent || sent.provider !== "resend") throw failure(502, "The email could not be sent right now. Try again in a minute.");
      await db.tx(async (t) => {
        await logActivity(t, lead.id, { kind: "EMAIL", note: `Sent from Churpay: ${subject}`, actorEmail: me.email }); // the owner hears of it too
        await t.none(`update sales_leads set last_activity_at = now(), stage = case when stage = 'NEW' then 'CONTACTED' else stage end, updated_at = now() where id = $1`, [lead.id]);
      });
      res.status(201).json({ lead: present(await loadLead(req, lead.id)) });
    })
  );

  // A rep marks a church promising after a good call, or takes it off (founder 2026-10-19: 'yes build both'). It adds to
  // the score and keeps the church on the Promising pill; the team activity says who did it.
  router.post(
    "/sales/leads/:leadId/promising",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const on = req.body?.promising !== false;
      if (["WON", "LOST"].includes(String(lead.stage)) && on) throw failure(422, "This church is already won or lost.");
      if (Boolean(lead.promisingAt) !== on) {
        await db.none(`update sales_leads set promising_at = ${on ? "now()" : "null"}, promising_by = $2, updated_at = now() where id = $1`, [lead.id, on ? me.email : null]);
        // on the church's history and to the owner, but not as contact with the church: last_activity_at stays, so the
        // score's "answered lately" and Lead health's quiet-for-14-days are not fooled by a mark
        const note = on ? "Marked promising" : "No longer marked promising";
        const row = await db.one(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'NOTE', $2, $3) returning id`, [lead.id, note, me.email]);
        await notifyOwnersOfRepActivity(db, lead.id, { id: row.id, kind: "NOTE", outcome: null, note, actorEmail: me.email }).catch((err) => console.error("[sales] owner notification", err?.message || err));
      }
      res.json({ lead: present(await loadLead(req, lead.id)) });
    })
  );

  // AI in the CRM (founder 2026-10-19: 'build all'): its routes share this router's rules; warmAfterEntry gives the notes
  // their say in the score after an entry is logged
  const warmAfterEntry = mountSalesAi(router, { db, requireSales, wrap, failure, loadLead, loadActor, actor, isRep, scope });

  // ---- proposals (founder 2026-10-08): a priced offer the church opens and accepts, at /p/<token> --------------------
  const PROPOSAL_PLANS = ["STARTER", "GROWTH_MONTHLY", "GROWTH_ANNUAL", "CHURCH_PLUS_MONTHLY", "CHURCH_PLUS_ANNUAL"];
  router.post(
    "/sales/leads/:leadId/proposals",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const plan = PROPOSAL_PLANS.includes(String(req.body?.planCode)) ? String(req.body.planCode) : "GROWTH_MONTHLY";
      const free = Math.min(isRep(req) ? 3 : 12, Math.max(0, Math.trunc(Number(req.body?.freeMonths) || 0))); // a rep offers up to 3 free months
      const token = crypto.randomBytes(18).toString("base64url");
      await db.none(`insert into sales_proposals (lead_id, token, plan_code, free_months, include_kit, note, created_by) values ($1,$2,$3,$4,$5,nullif($6,''),$7)`,
        [lead.id, token, plan, free, req.body?.includeKit !== false, text(req.body?.note, 600), me.email]);
      await logActivity(db, lead.id, { kind: "NOTE", note: `Proposal made: ${plan.replace(/_/g, " ").toLowerCase()}${free ? `, ${free} free month${free === 1 ? "" : "s"}` : ""}`, actorEmail: me.email });
      res.status(201).json({ url: `${apiBase()}/p/${token}` });
    })
  );

  // ---- which sources sell (founder 2026-10-08): each source from lead to paying church, with what those churches paid --
  router.get(
    "/sales/sources",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const rows = await db.any(
        `with l as (
           select l.*, exists (select 1 from sales_activities a where a.lead_id = l.id and a.kind in ('CALL','WHATSAPP','EMAIL','VISIT','DEMO') and (a.kind <> 'CALL' or a.outcome = 'REACHED')) as reached,
                  exists (select 1 from sales_activities a where a.lead_id = l.id and (a.kind = 'DEMO' or (a.kind = 'STAGE' and a.note ilike '%→ DEMO%') or (a.kind = 'STAGE' and a.note ilike 'Moved to Demo%'))) or l.stage in ('DEMO','ONBOARDING','TRIAL','WON') as demo
           from sales_leads l where l.created_at >= now() - interval '12 months')
         select l.source,
                count(*)::int as leads,
                count(*) filter (where reached)::int as reached,
                count(*) filter (where demo)::int as demos,
                count(*) filter (where l.onboarding_request_id is not null or l.church_id is not null)::int as "signedUp",
                count(*) filter (where l.stage = 'WON')::int as won,
                coalesce((select sum(i.amount_cents) from church_subscription_invoices i where i.status = 'PAID' and i.church_id in (select x.church_id from l x where x.source = l.source and x.church_id is not null)), 0)::bigint as "invoicedCents"
         from l group by l.source order by won desc, leads desc`);
      res.json({ sources: rows });
    })
  );

  // ---- church kit stock (founder 2026-10-08): what Churpay holds, and paid orders waiting for delivery ----------------
  router.get(
    "/sales/kit/stock",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const [stock, waiting, moves] = await Promise.all([
        db.any(`select item_code as code, on_hand as "onHand", low_at as "lowAt" from sales_kit_stock`),
        db.any(`select h.id, h.item_code as code, h.item_label as label, h.quantity, h.paid_at as "paidAt", h.delivery_status as "deliveryStatus", l.church_name as "churchName"
                from sales_hardware_sales h join sales_leads l on l.id = h.lead_id where h.status = 'PAID' and h.delivery_status <> 'DELIVERED' order by h.paid_at`),
        db.any(`select item_code as code, quantity, kind, note, created_at as "createdAt" from sales_kit_movements order by created_at desc limit 40`),
      ]);
      const by = new Map(stock.map((s) => [s.code, s]));
      res.json({ items: HARDWARE_ITEMS.map((i) => ({ code: i.code, label: i.label, onHand: by.get(i.code)?.onHand ?? 0, lowAt: by.get(i.code)?.lowAt ?? 1,
        waiting: waiting.filter((w) => w.code === i.code).reduce((a, w) => a + w.quantity, 0) })), waiting, moves });
    })
  );
  router.post(
    "/sales/kit/stock/:code",
    requireOwner,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const item = HARDWARE_ITEMS.find((i) => i.code === req.params.code);
      if (!item) throw failure(404, "That item is not in the church kit.");
      const kind = ["RECEIVED", "ADJUSTED"].includes(req.body?.kind) ? req.body.kind : "RECEIVED";
      const qty = Math.trunc(Number(req.body?.quantity));
      if (!qty || Math.abs(qty) > 500 || (kind === "RECEIVED" && qty < 0)) throw failure(400, "Write how many.");
      const lowAt = req.body?.lowAt == null || req.body.lowAt === "" ? null : Math.max(0, Math.trunc(Number(req.body.lowAt)));
      await db.tx(async (t) => {
        await t.none(`insert into sales_kit_stock (item_code, on_hand, low_at) values ($1, greatest(0, $2), coalesce($3, 1))
                      on conflict (item_code) do update set on_hand = greatest(0, sales_kit_stock.on_hand + $2), low_at = coalesce($3, sales_kit_stock.low_at), updated_at = now()`, [item.code, qty, lowAt]);
        await t.none(`insert into sales_kit_movements (item_code, quantity, kind, note, created_by) values ($1,$2,$3,nullif($4,''),$5)`, [item.code, qty, kind, text(req.body?.note, 200), me.email]);
      });
      res.json({ ok: true });
    })
  );
  // a paid order: ordered from the supplier, then delivered (from stock, or straight from the supplier)
  router.post(
    "/sales/hardware/:saleId/delivery",
    requireOwner,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const sale = await db.oneOrNone(`select * from sales_hardware_sales where id = $1 and status = 'PAID'`, [uuid(req.params.saleId)]);
      if (!sale) throw failure(404, "That paid order was not found.");
      const status = req.body?.status === "DELIVERED" ? "DELIVERED" : "ORDERED";
      await db.tx(async (t) => {
        await t.none(`update sales_hardware_sales set delivery_status = $2, delivered_at = case when $2 = 'DELIVERED' then now() else delivered_at end, updated_at = now() where id = $1`, [sale.id, status]);
        if (status === "DELIVERED" && req.body?.fromStock === true) {
          await t.none(`insert into sales_kit_stock (item_code, on_hand) values ($1, 0) on conflict (item_code) do nothing`, [sale.item_code]);
          await t.none(`update sales_kit_stock set on_hand = greatest(0, on_hand - $2), updated_at = now() where item_code = $1`, [sale.item_code, sale.quantity]);
          await t.none(`insert into sales_kit_movements (item_code, quantity, kind, sale_id, note, created_by) values ($1,$2,'DELIVERED',$3,'Delivered from stock',$4)`, [sale.item_code, -sale.quantity, sale.id, me.email]);
        }
      });
      await logActivity(db, sale.lead_id, { kind: "NOTE", note: `Church kit ${status === "DELIVERED" ? "delivered" : "ordered from the supplier"}: ${sale.quantity} × ${sale.item_label}`, actorEmail: me.email });
      res.json({ ok: true });
    })
  );

  // ---- Sign up together (founder 2026-10-25: 14 demos booked in October, 4 done, none signing up): a one-time link that
  // opens churpay.com's sign-up filled in from the lead and credited to the rep; the lead shows how far it got
  router.post(
    "/sales/leads/:leadId/signup-handoff",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      if (["WON", "LOST"].includes(String(lead.stage || "").toUpperCase())) throw failure(409, "This church is already won or lost.");
      const owner = (lead.ownerEmail || me.email || actor(req) || "").toLowerCase();
      const rep = owner ? await db.oneOrNone(`select referral_code as code from sales_reps where lower(email) = $1 and active`, [owner]) : null;
      const out = await createSignupHandoff(db, { lead, repEmail: owner, repCode: rep?.code || null });
      await logActivity(db, lead.id, { kind: "NOTE", note: "Started the sign-up together (a filled-in sign-up link)", actorEmail: actor(req) });
      res.status(201).json({ url: out.url, status: await signupStatus(db, lead.id) });
    })
  );
  router.get(
    "/sales/leads/:leadId/signup",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      res.json({ status: await signupStatus(db, lead.id).catch(() => null) });
    })
  );

  // ---- a booked demo postponed (founder 2026-10-08): the new time, why, a line on the timeline, and the count that
  // marks a church cooling after two moves. The follow-ups after a demo still wait for "Demo done".
  router.post(
    "/sales/leads/:leadId/postpone",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      if (!demoAwaiting(lead)) throw failure(409, "Only a booked demo that has not happened yet can be postponed.");
      const reason = POSTPONE_REASONS[req.body?.reason] ? req.body.reason : null;
      if (!reason) throw failure(400, "Say why it moved.");
      const when = new Date(String(req.body?.nextStepAt || ""));
      if (!Number.isFinite(when.getTime())) throw failure(400, "Choose the new day and time.");
      if (when.getTime() < Date.now() - 5 * 60000) throw failure(400, "The new time is in the past.");
      // the new time must be free (founder 2026-10-22)
      const booked = await guardBooking(db, { lead, ownerEmail: lead.ownerEmail, step: lead.nextStep || "Demo", at: when, bookAnyway: req.body?.bookAnyway === true });
      if (booked.refused) throw refusedBooking(booked.refused);
      const fmt = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: SALES_TIMEZONE, weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
      const note = [`Demo postponed: ${lead.nextStepAt ? `${fmt(lead.nextStepAt)} → ` : ""}${fmt(when)}`, POSTPONE_REASONS[reason], text(req.body?.note, 300)].filter(Boolean).join(" · ");
      await db.tx(async (t) => {
        await t.none(`update sales_leads set next_step = coalesce(nullif(next_step, ''), 'Demo'), next_step_at = $2, postponed_count = postponed_count + 1, updated_at = now() where id = $1`, [lead.id, when]);
        await logActivity(t, lead.id, { kind: "STAGE", note, actorEmail: me.email || actor(req) });
        if (booked.forced) await logActivity(t, lead.id, { kind: "NOTE", note: forcedNote(booked.clashes), actorEmail: me.email || actor(req) });
      });
      await recordPromise(db, { leadId: lead.id, ownerEmail: lead.ownerEmail, step: lead.nextStep || "Demo", at: when, madeBy: me.email || actor(req) }).catch((err) => { if (err?.code !== "42P01") console.error("[sales] promise", err?.message || err); });
      const updated = present(await loadLead(req, lead.id));
      // the owner sees a cooling church on the CRM; the rep is told here
      res.json({ lead: updated, cooling: updated.cooling });
    })
  );

  // ---- handover after sign-up (founder 2026-10-08): set-up call, training, first online giving (from the records) and the
  // 30-day check, ticked on the church's lead ---------------------------------------------------------------------------
  router.post(
    "/sales/leads/:leadId/handover",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const item = String(req.body?.item || "");
      if (!["setupCall", "training", "check30"].includes(item)) throw failure(400, "Choose a step of the handover.");
      const done = req.body?.done !== false;
      await db.none(`update sales_leads set handover = case when $3 then coalesce(handover, '{}'::jsonb) || jsonb_build_object($2::text, now()) else coalesce(handover, '{}'::jsonb) - $2::text end, updated_at = now() where id = $1`, [lead.id, item, done]);
      if (done) await logActivity(db, lead.id, { kind: "STAGE", note: { setupCall: "Handover: set-up call done", training: "Handover: training done", check30: "Handover: 30-day check done" }[item], actorEmail: actor(req) });
      res.json({ lead: present(await loadLead(req, lead.id)) });
    })
  );

  router.get(
    "/sales/leads/export.csv",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = []; const where = [scope(req, params)];
      if (!isRep(req) && req.query.owner) { if (String(req.query.owner) === "unassigned") where.push("l.owner_email is null"); else { params.push(email(req.query.owner)); where.push(`lower(l.owner_email) = $${params.length}`); } }
      const rows = await db.any(`select ${LEAD_COLUMNS} ${LEAD_FROM} where ${where.join(" and ")} order by l.created_at desc limit 5000`, params);
      const stamp = new Date().toLocaleDateString("en-CA", { timeZone: SALES_TIMEZONE });
      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader("Content-Disposition", `attachment; filename="churpay-leads-${stamp}.csv"`);
      res.send(csv(["Church", "Contact", "Role", "Phone", "Email", "Area", "Town", "City", "Province", "Size", "Source", "Source detail", "Interest", "Stage", "Status", "Next step", "Next step at", "Owner", "Lost reason", "Created", "Won", "Lost", "Last activity"],
        rows.map((l) => [l.churchName, l.contactName, l.contactRole, l.phone, l.email, l.area, l.town, l.city, l.province, l.sizeBand, l.source, l.sourceDetail, l.interest, l.stage, leadStatus(l).label, l.nextStep, l.nextStepAt, l.ownerName, l.lostReason, l.createdAt, l.wonAt, l.lostAt, l.lastActivityAt])));
    })
  );

  router.get(
    "/sales/commission/export.csv",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const repEmail = isRep(req) ? me.email : email(req.query.rep) || "";
      const year = /^\d{4}$/.test(String(req.query.year || "")) ? String(req.query.year) : new Date().toLocaleDateString("en-CA", { timeZone: SALES_TIMEZONE }).slice(0, 4);
      const params = [year + "-01-01", year + "-12-31"]; let repSql = "";
      if (repEmail) { params.push(repEmail); repSql = ` and lower(c.rep_email) = $${params.length}`; }
      const hwRepSql = repSql.replace("c.rep_email", "h.rep_email");
      const rows = await db.any(
        `select * from (
           select coalesce(r.full_name, c.rep_email) as rep, coalesce(ch.name, l.church_name, 'Church') as church, c.plan_code as plan, c.kind, c.amount_cents as cents, c.earned_at as "earnedAt", c.status, c.paid_at as "paidAt"
           from sales_commissions c left join sales_reps r on lower(r.email) = lower(c.rep_email) left join churches ch on ch.id = c.church_id left join sales_leads l on l.id = c.lead_id
           where c.status in ('EARNED', 'PAID') and (c.earned_at at time zone '${SALES_TIMEZONE}')::date between $1::date and $2::date${repSql}
           union all
           select coalesce(r.full_name, h.rep_email), coalesce(ch.name, l.church_name, 'Church'), h.quantity || ' × ' || h.item_label, 'CHURCH_KIT', h.commission_cents, h.paid_at, h.commission_status, h.commission_paid_at
           from sales_hardware_sales h join sales_leads l on l.id = h.lead_id left join sales_reps r on lower(r.email) = lower(h.rep_email) left join churches ch on ch.id = l.church_id
           where h.status = 'PAID' and (h.paid_at at time zone '${SALES_TIMEZONE}')::date between $1::date and $2::date${hwRepSql}
         ) x order by "earnedAt"`,
        params
      );
      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader("Content-Disposition", `attachment; filename="churpay-commission-${year}${repEmail ? "-" + repEmail.split("@")[0] : ""}.csv"`);
      res.send(csv(["Rep", "Church", "Plan", "Commission", "Amount (R)", "Earned", "Status", "Paid"], rows.map((c) => [c.rep, c.church, c.plan, c.kind, (Number(c.cents) / 100).toFixed(2), c.earnedAt, c.status, c.paidAt])));
    })
  );

  router.get(
    "/sales/leads/:leadId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const activities = await db.any(
        `select a.id, a.kind, a.outcome, a.note, a.created_at as "createdAt", a.edited_at as "editedAt", a.lat, a.lng, a.place, a.chat, a.ai_read as "aiRead",
                lower(a.actor_email) as "actorEmail", coalesce(r.full_name, a.actor_email) as "actorName",
                coalesce((select json_agg(json_build_object('id', f.id, 'kind', f.kind, 'mime', f.mime, 'filename', f.filename, 'size', f.size_bytes) order by f.created_at)
                          from sales_activity_files f where f.activity_id = a.id), '[]'::json) as files,
                coalesce((select json_agg(json_build_object('id', c.id, 'body', c.body, 'createdAt', c.created_at, 'authorEmail', lower(c.author_email),
                                                            'authorName', coalesce(cr.full_name, c.author_email), 'editedAt', c.edited_at,
                                                            'reactions', coalesce((select json_agg(json_build_object('emoji', y.emoji, 'email', lower(y.email), 'name', coalesce(yr.full_name, y.email)) order by y.created_at)
                                                              from sales_comment_reactions y left join sales_reps yr on lower(yr.email) = lower(y.email) where y.comment_id = c.id), '[]'::json)) order by c.created_at)
                          from sales_activity_comments c left join sales_reps cr on lower(cr.email) = lower(c.author_email)
                          where c.activity_id = a.id), '[]'::json) as comments,
                ${REACTIONS_JSON} as reactions
         from sales_activities a left join sales_reps r on lower(r.email) = lower(a.actor_email)
         where a.lead_id = $1 order by a.created_at desc limit 200`,
        [lead.id]
      );
      const hardware = await loadHardware(req, lead.id);
      const feedback = await loadFeedback(lead.id);
      const health = lead.churchId ? (await churchHealth(db, "l.id = $1", [lead.id]))[0] || null : null;
      const account = lead.accountId ? await db.oneOrNone(`select id, name, kind from sales_accounts where id = $1`, [lead.accountId]) : null;
      // the handover's "first giving" comes from the records: the church's first online gift
      const firstGiving = lead.churchId ? await db.oneOrNone(
        `select min(t.created_at) as at from transactions t where t.church_id = $1 and t.provider in ('paystack','payfast')`, [lead.churchId]).catch(() => null) : null;
      // an address that bounced: the rep sees it on the lead instead of emailing into nothing (founder 2026-10-08)
      const bounce = lead.email ? await db.oneOrNone(
        `select occurred_at as at, reason from email_bounces where lower(email) = lower($1) and resolved_at is null order by occurred_at desc limit 1`, [lead.email]).catch(() => null) : null;
      const proposals = await db.any(
        `select id, token, plan_code as "planCode", free_months as "freeMonths", created_at as "createdAt", viewed_at as "viewedAt", accepted_at as "acceptedAt", accepted_name as "acceptedName"
         from sales_proposals where lead_id = $1 order by created_at desc limit 5`, [lead.id]).catch(() => []);
      const ideas = await db.any(`select ${IDEA_COLUMNS} ${IDEA_FROM} where i.lead_id = $1 order by i.created_at desc`, [lead.id]).catch(() => []);
      res.json({ lead: present(lead), contacts: await db.any(`select id, full_name as "fullName", role, phone, email, note from sales_lead_contacts where lead_id = $1 order by created_at`, [lead.id]), activities, hardware, feedback, health, account, ideas, firstGivingAt: firstGiving?.at || null, emailBounce: bounce, proposals,
        proposalBase: `${apiBase()}/p/` });
    })
  );

  router.patch(
    "/sales/leads/:leadId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const body = req.body || {};
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);

      const next = {
        churchName: has("churchName") ? text(body.churchName, 160) : lead.churchName,
        contactName: has("contactName") ? text(body.contactName, 120) : lead.contactName,
        contactRole: has("contactRole") ? text(body.contactRole, 80) : lead.contactRole,
        phone: has("phone") ? text(body.phone, 40) : lead.phone,
        email: has("email") ? email(body.email) : lead.email,
        area: has("area") ? text(body.area, 120) : lead.area,
        sizeBand: has("sizeBand") ? oneOf(body.sizeBand, SIZE_BANDS, null) : lead.sizeBand,
        source: has("source") ? oneOf(body.source, LEAD_SOURCES, lead.source) : lead.source,
        sourceDetail: has("sourceDetail") ? text(body.sourceDetail, 160) : lead.sourceDetail,
        interest: has("interest") ? oneOf(body.interest, LEAD_INTERESTS, lead.interest) : lead.interest,
        stage: has("stage") ? oneOf(body.stage, LEAD_STAGES, lead.stage) : lead.stage,
        nextStep: has("nextStep") ? text(body.nextStep, 160) : lead.nextStep,
        nextStepAt: has("nextStepAt") ? parseWhen(body.nextStepAt) : lead.nextStepAt,
        lostReason: has("lostReason") ? text(body.lostReason, 300) : lead.lostReason,
        lostCategory: has("lostCategory") ? oneOf(body.lostCategory, Object.keys(LOST_CATEGORIES), "OTHER") : lead.lostCategory,
        ownerEmail: await resolveOwner(req, has("ownerEmail") ? body.ownerEmail : undefined, lead.ownerEmail),
      };
      if (!next.churchName) throw failure(400, "Church name is required.");
      if (next.stage === "LOST" && !next.lostReason) throw failure(400, "Say why this lead was lost.");
      const contactChanged = ["churchName", "phone", "email", "area"].some((k) => has(k) && String(next[k] || "").toLowerCase() !== String(lead[k] || "").toLowerCase());
      if (contactChanged && isRep(req)) {
        const twin = await findDuplicate({ churchName: next.churchName, phone: has("phone") ? next.phone : "", email: has("email") ? next.email : "", area: next.area || "", exceptId: lead.id });
        if (twin && twin.ownerEmail && twin.ownerEmail !== actor(req)) throw failure(409, `${twin.churchName} is already in the pipeline with ${twin.ownerName}. Ask the owner to hand it to you.`);
      }

      // a new time, a new step or a new owner goes through the calendar (founder 2026-10-22)
      let booked = { at: next.nextStepAt };
      if (has("nextStepAt") || has("nextStep") || (next.ownerEmail || null) !== (lead.ownerEmail || null) || has("driveMinutes")) {
        const sameTime = next.nextStepAt && lead.nextStepAt && new Date(next.nextStepAt).getTime() === new Date(lead.nextStepAt).getTime() && next.nextStep === lead.nextStep && (next.ownerEmail || null) === (lead.ownerEmail || null);
        if (!sameTime || body.bookAnyway === true) {
          booked = await guardBooking(db, { lead: { ...lead, stage: next.stage, area: next.area, driveMinutes: has("driveMinutes") ? driveMinutesOf(body.driveMinutes) : lead.driveMinutes }, ownerEmail: next.ownerEmail, step: next.nextStep, at: next.nextStepAt, bookAnyway: body.bookAnyway === true });
          if (booked.refused) throw refusedBooking(booked.refused);
          next.nextStepAt = booked.at;
        }
      }
      const stageChanged = next.stage !== lead.stage;
      await db.tx(async (t) => {
        await t.none(
          `update sales_leads set
             church_name = $2, contact_name = nullif($3,''), contact_role = nullif($4,''), phone = nullif($5,''),
             email = nullif($6,''), area = nullif($7,''), size_band = $8, source = $9, source_detail = nullif($10,''),
             interest = $11, stage = $12, next_step = nullif($13,''), next_step_at = $14, lost_reason = nullif($15,''),
             owner_email = $16,
             won_at = case when $12 = 'WON' then coalesce(won_at, now()) else null end,
             lost_at = case when $12 = 'LOST' then coalesce(lost_at, now()) else null end,
             lost_category = case when $12 = 'LOST' then coalesce($17, 'OTHER') else null end,
             updated_at = now()
           where id = $1`,
          [
            lead.id, next.churchName, next.contactName || "", next.contactRole || "", next.phone || "", next.email || "",
            next.area || "", next.sizeBand, next.source, next.sourceDetail || "", next.interest, next.stage,
            next.nextStep || "", next.nextStepAt, next.lostReason || "", next.ownerEmail, next.lostCategory || null,
          ]
        );
        if (stageChanged) {
          const label = next.stage === "LOST" ? `Marked lost (${LOST_CATEGORIES[next.lostCategory || "OTHER"]}): ${next.lostReason}` : `Stage: ${lead.stage} → ${next.stage}`;
          await logActivity(t, lead.id, { kind: "STAGE", note: label, actorEmail: actor(req) });
        }
        if ((next.ownerEmail || null) !== (lead.ownerEmail || null)) {
          await logActivity(t, lead.id, {
            kind: "STAGE",
            note: next.ownerEmail ? `Assigned to ${next.ownerEmail}` : "Unassigned",
            actorEmail: actor(req),
          });
        }
      });
      if (next.ownerEmail && next.ownerEmail !== (lead.ownerEmail || null)) notifyAssigned(next.ownerEmail, [next.churchName], actor(req));
      // the church's Facebook page or website (founder 2026-10-16)
      if (has("link")) await db.none(`update sales_leads set link = $2 where id = $1`, [lead.id, normalizeLink(body.link)]);
      // the town: as typed, or read from a changed address (founder 2026-10-12)
      if (has("town") || (has("area") && (next.area || "") !== (lead.area || ""))) {
        await db.none(`update sales_leads set town = nullif($2, '') where id = $1`, [lead.id, text(body.town, 80) || townFromArea(next.area)]);
      }
      // city and province: as chosen, or read again from a changed address or town
      const placeChanged = has("town") || (has("area") && (next.area || "") !== (lead.area || ""));
      if (has("city") || has("province") || placeChanged) {
        // left empty, or still the old value after the address changed: read again from the town and address
        const read = await readRegion({ town: has("town") ? text(body.town, 80) : lead.town, area: next.area, name: next.churchName, province: has("province") ? body.province : "" });
        const sameAsBefore = (v, old) => String(v || "").trim().toLowerCase() === String(old || "").trim().toLowerCase();
        let city = has("city") ? text(body.city, 80) : lead.city || "";
        let province = has("province") ? normalizeProvince(body.province) : lead.province || null;
        if (placeChanged && sameAsBefore(city, lead.city)) city = "";
        if (placeChanged && sameAsBefore(province, lead.province)) province = null;
        await db.none(`update sales_leads set city = $2, province = $3, region_read_at = now() where id = $1`,
          [lead.id, city || read.city || null, province || read.province || null]);
      }
      if (has("driveMinutes")) await db.none(`update sales_leads set drive_minutes = $2 where id = $1`, [lead.id, driveMinutesOf(body.driveMinutes)]);
      // asked on the first call (founder 2026-10-25): the system they use now, and who decides
      if (has("currentSystem")) await db.none(`update sales_leads set current_system = nullif($2, '') where id = $1`, [lead.id, text(body.currentSystem, 120)]);
      if (has("decisionMaker")) await db.none(`update sales_leads set decision_maker = nullif($2, '') where id = $1`, [lead.id, text(body.decisionMaker, 160)]);
      if (booked.forced) await logActivity(db, lead.id, { kind: "NOTE", note: forcedNote(booked.clashes), actorEmail: actor(req) });
      // A rep who hands a lead away can no longer load it; the owner role always can.
      const params = [lead.id];
      const fresh = await db.oneOrNone(`select ${LEAD_COLUMNS} ${LEAD_FROM} where l.id = $1`, params);
      if (has("nextStep") || has("nextStepAt")) await recordPromise(db, { leadId: lead.id, ownerEmail: fresh.ownerEmail, step: fresh.nextStep, at: fresh.nextStepAt, madeBy: actor(req), repChose: isRep(req) })
        .catch((err) => { if (err?.code !== "42P01") console.error("[sales] promise", err?.message || err); });
      res.json({ lead: present(fresh), moved: booked.moved || null });
    })
  );

  router.post(
    "/sales/leads/:leadId/activities",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const body = req.body || {};
      const kind = oneOf(body.kind, ACTIVITY_KINDS, null);
      if (!kind) throw failure(400, "Choose what happened: call, WhatsApp, visit, demo, email or note.");
      // an email reply that went to the rep's own mailbox is logged by the rep (founder 2026-10-15: 'no reply even on emails')
      let outcome = ["CALL", "WHATSAPP"].includes(kind) ? oneOf(body.outcome, ACTIVITY_OUTCOMES, null) : kind === "EMAIL" && body.outcome === "REPLIED" ? "REPLIED" : null;
      // a call logged as answered whose whole note says nobody picked up is an unanswered call (founder 2026-11-16:
      // "Sineminci called High Favor Global · answered" with the note "No answer" confused the activity and notifications)
      if (kind === "CALL" && outcome === "REACHED" && saysNoAnswer(body.note)) outcome = "NO_ANSWER";
      let note = text(body.note, 2000);
      if (kind === "NOTE" && !note) throw failure(400, "Write the note first.");
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);
      // the step the rep set themselves, with its time, is a promise (founder 2026-11-16); a step Churpay plans is not
      const promisedStep = has("nextStep") && parseWhen(body.nextStepAt) ? text(body.nextStep, 160) : "";
      const clientRef = text(body.clientRef, 80) || null;
      // "Demo done" with what happened in it (founder 2026-10-12): who was there, their questions, the plan they lean
      // to and when they decide; the plan they lean to becomes the lead's plan interest
      let demoInterest = null;
      if (kind === "DEMO" && body.demo && typeof body.demo === "object") {
        const d = body.demo; const parts = [];
        const attendees = text(d.attendees, 300); const objections = text(d.objections, 1000);
        const decisionAt = d.decisionAt ? parseWhen(d.decisionAt) : null;
        demoInterest = oneOf(d.interest, LEAD_INTERESTS, null);
        const PLAN_WORDS = { STARTER: "Starter", GROWTH: "Growth", CHURCH_PLUS: "Church+", UNSURE: "not sure yet" };
        if (attendees) parts.push(`With ${attendees}`);
        if (objections) parts.push(`Questions: ${objections}`);
        if (demoInterest) parts.push(`Leaning to ${PLAN_WORDS[demoInterest]}`);
        if (decisionAt) parts.push(`Decision by ${new Date(decisionAt).toLocaleDateString("en-ZA", { timeZone: SALES_TIMEZONE, weekday: "long", day: "numeric", month: "long" })}`);
        note = ["Demo done", ...parts, note].filter(Boolean).join(" · ").slice(0, 2000);
      }
      // the church's size, asked the first time they are reached (founder 2026-10-12: most leads had none)
      const sizeBand = oneOf(body.sizeBand, SIZE_BANDS, null);
      // the first call's questions (founder 2026-10-25: 4 of the 7 churches lost already had a system)
      const currentSystem = text(body.currentSystem, 120) || null;
      const decisionMaker = text(body.decisionMaker, 160) || null;
      // a pastor's idea for Churpay, told during the demo or a call (founder 2026-11-04): kept in CRM › Ideas, noted here
      const idea = ideaInput(body.idea);
      if (idea) note = [note, `Idea for Churpay (${IDEA_AREAS.find(([k]) => k === idea.area)[1]}): ${idea.idea}`].filter(Boolean).join(" · ").slice(0, 2000);
      if (clientRef && (await db.oneOrNone(`select 1 from sales_activities where client_ref = $1 and lead_id = $2`, [clientRef, lead.id]))) {
        return res.status(200).json({ lead: present(await loadLead(req, lead.id)), repeated: true });
      }

      const files = (Array.isArray(body.files) ? body.files.slice(0, 3) : []).map(decodeActivityFile).filter(Boolean);
      const chat = kind === "WHATSAPP" ? cleanChat(body.chat) : null;
      const loc = body.location && typeof body.location === "object" ? body.location : null;
      const lat = loc && Number.isFinite(Number(loc.lat)) ? Number(loc.lat) : null;
      const lng = loc && Number.isFinite(Number(loc.lng)) ? Number(loc.lng) : null;
      if ((lat !== null) !== (lng !== null) || (lat !== null && (Math.abs(lat) > 90 || Math.abs(lng) > 180))) throw failure(400, "That location is not a place on the map.");

      // the planned step was just done and the rep left it as it was: it is no longer what happens next (founder
      // 2026-10-05: "church visited yesterday can't say overdue" — the old form kept "Visit church" after the visit)
      const keptSameStep = keptPlannedStep(lead, body);
      if (keptSameStep && (stepFinishedBy(lead.nextStep, kind, outcome, { booked: body.stage === "DEMO" }) || contactFinishesStep(lead, kind, outcome))) { body.nextStep = ""; body.nextStepAt = null; }
      // after a demo the follow-ups come by themselves (founder 2026-10-08): a demo starts the sequence, and each
      // sequence step done (without the rep choosing another step) brings the next one
      let sequence = lead.sequence || null, sequenceStep = Number(lead.sequenceStep || 0);
      const repChoseStep = has("nextStep") && text(body.nextStep, 160) && text(body.nextStep, 160) !== text(lead.nextStep, 160);
      const at = (days) => { const d = new Date(Date.now() + days * 864e5); d.setUTCHours(8, 0, 0, 0); return d; }; // 10:00 church time
      if (kind === "DEMO" && !repChoseStep) {
        sequence = "AFTER_DEMO"; sequenceStep = 0;
        body.nextStep = AFTER_DEMO_SEQUENCE[0].step; body.nextStepAt = at(AFTER_DEMO_SEQUENCE[0].days).toISOString();
      } else if (sequence === "AFTER_DEMO" && !repChoseStep && kind !== "NOTE" && text(lead.nextStep, 160) === AFTER_DEMO_SEQUENCE[sequenceStep]?.step && body.nextStep === "") {
        sequenceStep += 1;
        if (AFTER_DEMO_SEQUENCE[sequenceStep]) { body.nextStep = AFTER_DEMO_SEQUENCE[sequenceStep].step; body.nextStepAt = at(AFTER_DEMO_SEQUENCE[sequenceStep].days).toISOString(); }
        else sequence = null;
      } else if (repChoseStep) sequence = null; // the rep took over

      // the next step's time goes through the calendar, the after-demo follow-ups too (founder 2026-10-22)
      let booked = { at: null };
      if (has("nextStepAt") && parseWhen(body.nextStepAt)) {
        booked = await guardBooking(db, { lead, ownerEmail: lead.ownerEmail, step: has("nextStep") ? text(body.nextStep, 160) : lead.nextStep, at: parseWhen(body.nextStepAt), bookAnyway: body.bookAnyway === true });
        if (booked.refused) throw refusedBooking(booked.refused);
        body.nextStepAt = booked.at.toISOString();
      }

      // a promise is a dated step (founder 2026-11-16): after talking to a church the rep says what happens next and
      // when. The CRM's form asks for it (needsNext); entries queued offline by an older form are let through.
      if (body.needsNext === true && isRep(req) && !["WON", "LOST"].includes(String(lead.stage || "").toUpperCase())) {
        const stepAfter = has("nextStep") ? text(body.nextStep, 160) : text(lead.nextStep, 160);
        const atAfter = has("nextStepAt") ? parseWhen(body.nextStepAt) : lead.nextStepAt;
        if (!stepAfter || !atAfter || new Date(atAfter).getTime() < Date.now() - 5 * 60000) throw failure(422, "Say what happens next and when before saving: a promise to the church needs a date.");
      }

      await db.tx(async (t) => {
        const activity = await t.one(
          `insert into sales_activities (lead_id, kind, outcome, note, actor_email, lat, lng, place, client_ref, chat) values ($1,$2,$3,nullif($4,''),$5,$6,$7,nullif($8,''),$9,$10::jsonb) returning id`,
          [lead.id, kind, outcome, note, actor(req), lat, lng, loc ? text(loc.place, 160) : "", clientRef, chat ? JSON.stringify(chat) : null]
        );
        await notifyOwnersOfRepActivity(t, lead.id, { id: activity.id, kind, outcome, note: note || chatSummary(chat), actorEmail: actor(req), replied: (chat || []).some((m) => m.from === "CHURCH") }).catch((err) => console.error("[sales] owner notification", err?.message || err));
        if (idea) await insertIdea(t, { lead, activityId: activity.id, input: idea, repEmail: actor(req) });
        for (const file of files) {
          await t.none(`insert into sales_activity_files (activity_id, kind, filename, mime, bytes, size_bytes) values ($1,$2,$3,$4,$5,$6)`, [activity.id, file.kind, file.filename, file.mime, file.bytes, file.bytes.length]);
        }
        // Actually reaching them moves a NEW lead on by itself and clears the no-answer streak; an unanswered call does not.
        // A third unanswered try turns a planned call or WhatsApp into another way in (founder 2026-10-17: 'we want every
        // lead to be serviced'); a step the rep typed themselves is kept.
        const reached = outcome === "REACHED" || outcome === "REPLIED" || ["VISIT", "DEMO"].includes(kind);
        await t.none(
          `update sales_leads set
             last_activity_at = now(),
             no_answer_count = case when $2 then no_answer_count + 1 when $3 then 0 else no_answer_count end,
             interest = coalesce($12, interest),
             size_band = coalesce($13, size_band),
             current_system = coalesce($14, current_system),
             decision_maker = coalesce($15, decision_maker),
             stage = case when $9 and stage in ('NEW','CONTACTED') then 'DEMO' when stage = 'NEW' and $4 then 'CONTACTED' else stage end,
             next_step = case when $5 then nullif($6,'') else next_step end,
             next_step_at = case when $7 then $8 else next_step_at end,
             sequence = $10, sequence_step = $11,
             updated_at = now()
           where id = $1`,
          [
            lead.id,
            NOT_REACHED.includes(outcome),
            reached,
            reached || kind === "EMAIL",
            has("nextStep"),
            text(body.nextStep, 160),
            has("nextStepAt"),
            has("nextStepAt") ? parseWhen(body.nextStepAt) : null,
            body.stage === "DEMO", // "Demo booked": the lead moves to Demo (never backwards)
            sequence,
            sequenceStep,
            demoInterest,
            sizeBand,
            currentSystem,
            decisionMaker,
          ]
        );
        if (booked.forced) await logActivity(t, lead.id, { kind: "NOTE", note: forcedNote(booked.clashes), actorEmail: actor(req) });
        if (body.stage === "DEMO" && ["NEW", "CONTACTED"].includes(String(lead.stage || "").toUpperCase())) {
          await t.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1,'STAGE',$2,$3)`, [lead.id, "Moved to Demo: demo booked", actor(req)]);
        }
        if (NOT_REACHED.includes(outcome)) {
          await t.none(
            `update sales_leads set next_step = 'No answer ×' || no_answer_count || ': WhatsApp them, then visit'
              where id = $1 and no_answer_count >= 3 and (next_step is null or next_step ~* '^(call|whatsapp|try|phone|ring|follow)')`, [lead.id]);
        }
      });
      warmAfterEntry(req, lead.id, note || (Array.isArray(body.chat) ? body.chat.map((m) => m?.text).join(" ") : ""));
      const saved = await loadLead(req, lead.id);
      // the promise this entry kept is closed, and the step the rep set is the next one
      await recordPromise(db, { leadId: lead.id, ownerEmail: saved.ownerEmail, step: saved.nextStep, at: saved.nextStepAt, madeBy: actor(req),
        repChose: !!promisedStep && promisedStep === text(saved.nextStep, 160) }).catch((err) => { if (err?.code !== "42P01") console.error("[sales] promise", err?.message || err); });
      res.status(201).json({ lead: present(saved), moved: booked.moved || null });
    })
  );

  // ---- several people at one church (founder 2026-10-09, batch 4): the pastor, the admin, the treasurer, each with a
  // phone and an email; the lead's own contact stays the main one. A rep edits only on their own churches.
  const contactInput = (b) => {
    const fullName = text(b?.fullName, 120); if (!fullName) throw failure(400, "Write their name.");
    return [fullName, text(b?.role, 60), text(b?.phone, 40), email(b?.email || ""), text(b?.note, 300)];
  };
  router.post("/sales/leads/:leadId/contacts", requireSales, wrap(async (req, res) => {
    await loadActor(req); const lead = await loadLead(req, req.params.leadId);
    const row = await db.one(`insert into sales_lead_contacts (lead_id, full_name, role, phone, email, note, created_by) values ($1,$2,nullif($3,''),nullif($4,''),nullif($5,''),nullif($6,''),$7) returning id`, [lead.id, ...contactInput(req.body), actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.patch("/sales/leads/:leadId/contacts/:contactId", requireSales, wrap(async (req, res) => {
    await loadActor(req); const lead = await loadLead(req, req.params.leadId);
    const row = await db.oneOrNone(`update sales_lead_contacts set full_name = $3, role = nullif($4,''), phone = nullif($5,''), email = nullif($6,''), note = nullif($7,''), updated_at = now() where id = $1 and lead_id = $2 returning id`, [uuid(req.params.contactId), lead.id, ...contactInput(req.body)]);
    if (!row) throw failure(404, "That person was not found.");
    res.json({ ok: true });
  }));
  router.delete("/sales/leads/:leadId/contacts/:contactId", requireOwner, wrap(async (req, res) => { // a rep edits; only the owner removes (the CRM's rule for every delete)
    await loadActor(req); const lead = await loadLead(req, req.params.leadId);
    const row = await db.oneOrNone(`delete from sales_lead_contacts where id = $1 and lead_id = $2 returning id`, [uuid(req.params.contactId), lead.id]);
    if (!row) throw failure(404, "That person was not found.");
    res.json({ ok: true });
  }));

  // A comment on the church itself (founder 2026-10-08: "churches that have no timeline, can I add comments on them"):
  // a note on the timeline that is not contact with the church, so the status, next step and follow-ups stay as they
  // are. The other side hears about it: a rep's comment reaches the owner, the owner's reaches the church's rep.
  router.post(
    "/sales/leads/:leadId/comments",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const note = text(req.body?.body, 2000);
      if (!note) throw failure(400, "Write the comment.");
      const row = await db.one(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'NOTE', $2, $3) returning id`, [lead.id, note, actor(req)]);
      await db.none(`update sales_leads set updated_at = now() where id = $1`, [lead.id]);
      const author = actor(req);
      const to = isRep(req)
        ? (await db.any(`select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'`)).map((r) => r.email)
        : [String(lead.ownerEmail || "").toLowerCase()];
      const name = String(me.fullName || author).split(" ")[0];
      for (const email of [...new Set(to)].filter((e) => e && e !== author)) {
        await addNotification({ to: email, kind: "COMMENT", leadId: lead.id, activityId: row.id, actorEmail: author, title: `${name} commented on ${lead.churchName}`, body: note }).catch(() => {});
      }
      res.status(201).json({ id: row.id });
    })
  );

  // Correct a timeline entry: fix the note, take off a wrong photo or voice note, add the right one. Only the person who
  // logged it (or the owner) may, and never Churpay's own entries; what happened, when and where stay as logged.
  // Reactions (founder 2026-10-19: 'lets add reactions in crm'): 👍 🔥 🙏 👏 💪 on a call, WhatsApp, visit or demo. Tapping
  // one adds it, tapping it again takes it off; the person who logged the entry hears about it once per person per entry.
  // a comment on the church itself is a NOTE entry (founder 2026-10-19: 'add them in comments too')
  const REACTABLE = ["CALL", "WHATSAPP", "VISIT", "DEMO", "NOTE"];
  const KIND_WORD = { CALL: "call", WHATSAPP: "WhatsApp", VISIT: "visit", DEMO: "demo", NOTE: "comment" };
  router.post(
    "/sales/activities/:activityId/reactions",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const emoji = String(req.body?.emoji || "");
      if (!REACTION_EMOJI.includes(emoji)) throw failure(400, "Choose one of the reactions.");
      const params = [uuid(req.params.activityId)];
      const a = await db.oneOrNone(
        `select a.id, a.kind, a.lead_id as "leadId", lower(a.actor_email) as "actorEmail", l.church_name as "churchName"
           from sales_activities a join sales_leads l on l.id = a.lead_id where a.id = $1 and ${scope(req, params)}`, params);
      if (!a) throw failure(404, "That entry was not found.");
      if (!REACTABLE.includes(a.kind) || a.actorEmail === "system") throw failure(400, "Reactions are for calls, WhatsApps, visits, demos and comments.");
      const me = actor(req);
      const removed = await db.result(`delete from sales_activity_reactions where activity_id = $1 and lower(email) = $2 and emoji = $3`, [a.id, me, emoji]);
      if (!removed.rowCount) {
        await db.none(`insert into sales_activity_reactions (activity_id, email, emoji) values ($1, $2, $3) on conflict do nothing`, [a.id, me, emoji]);
        if (a.actorEmail && a.actorEmail !== "system" && a.actorEmail !== me) {
          const who = await db.oneOrNone(`select full_name as "fullName" from sales_reps where lower(email) = $1`, [me]);
          const first = String(who?.fullName || me).split(" ")[0];
          // one notification per person per entry, carrying their latest reaction
          await db.none(`delete from sales_notifications where kind = 'REACTION' and activity_id = $1 and lower(actor_email) = $2 and read_at is null`, [a.id, me]).catch(() => {});
          await addNotification({ to: a.actorEmail, kind: "REACTION", leadId: a.leadId, activityId: a.id, actorEmail: me,
            title: `${first} ${emoji} your ${KIND_WORD[a.kind]} ${a.kind === "NOTE" ? "on" : "with"} ${a.churchName}`.slice(0, 200) });
        }
      }
      const out = await db.one(`select ${REACTIONS_JSON} as reactions from sales_activities a where a.id = $1`, [a.id]);
      res.json({ reactions: out.reactions, added: !removed.rowCount });
    })
  );

  // reactions on a reply under an entry (2026-10-19): the same five, the same toggle, the comment's author told once
  router.post(
    "/sales/activity-comments/:commentId/reactions",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const emoji = String(req.body?.emoji || "");
      if (!REACTION_EMOJI.includes(emoji)) throw failure(400, "Choose one of the reactions.");
      const params = [uuid(req.params.commentId)];
      const c = await db.oneOrNone(
        `select c.id, lower(c.author_email) as "authorEmail", a.id as "activityId", a.lead_id as "leadId", l.church_name as "churchName"
           from sales_activity_comments c join sales_activities a on a.id = c.activity_id join sales_leads l on l.id = a.lead_id
          where c.id = $1 and ${scope(req, params)}`, params);
      if (!c) throw failure(404, "That comment was not found.");
      const me = actor(req);
      const removed = await db.result(`delete from sales_comment_reactions where comment_id = $1 and lower(email) = $2 and emoji = $3`, [c.id, me, emoji]);
      if (!removed.rowCount) {
        await db.none(`insert into sales_comment_reactions (comment_id, email, emoji) values ($1, $2, $3) on conflict do nothing`, [c.id, me, emoji]);
        if (c.authorEmail && c.authorEmail !== me) {
          const who = await db.oneOrNone(`select full_name as "fullName" from sales_reps where lower(email) = $1`, [me]);
          const first = String(who?.fullName || me).split(" ")[0];
          await db.none(`delete from sales_notifications where kind = 'REACTION' and activity_id = $1 and lower(actor_email) = $2 and read_at is null and title like '%your comment%'`, [c.activityId, me]).catch(() => {});
          await addNotification({ to: c.authorEmail, kind: "REACTION", leadId: c.leadId, activityId: c.activityId, actorEmail: me,
            title: `${first} ${emoji} your comment on ${c.churchName}`.slice(0, 200) });
        }
      }
      const out = await db.one(
        `select coalesce((select json_agg(json_build_object('emoji', y.emoji, 'email', lower(y.email), 'name', coalesce(yr.full_name, y.email)) order by y.created_at)
           from sales_comment_reactions y left join sales_reps yr on lower(yr.email) = lower(y.email) where y.comment_id = $1), '[]'::json) as reactions`, [c.id]);
      res.json({ reactions: out.reactions, added: !removed.rowCount });
    })
  );

  async function loadOwnActivity(req, activityId) {
    const params = [uuid(activityId)];
    const row = await db.oneOrNone(
      `select a.id, a.kind, a.lead_id as "leadId", lower(a.actor_email) as "actorEmail",
              (select count(*)::int from sales_activity_files f where f.activity_id = a.id) as files
       from sales_activities a join sales_leads l on l.id = a.lead_id where a.id = $1 and ${scope(req, params)}`,
      params
    );
    if (!row) throw failure(404, "That entry was not found.");
    if (row.actorEmail === "system" || row.kind === "STAGE") throw failure(403, "Churpay's own entries cannot be changed.");
    if (isRep(req) && row.actorEmail !== actor(req)) throw failure(403, "Only the person who logged this can change it.");
    return row;
  }

  // ---- CRM notifications: an unread list under the Notifications button (founder 2026-10-07) ----------------
  async function addNotification({ to, kind, leadId = null, activityId = null, actorEmail = null, title, body = null }) {
    if (!to || !title) return;
    await db.none(
      `insert into sales_notifications (recipient_email, kind, lead_id, activity_id, actor_email, title, body) values (lower($1), $2, $3, $4, $5, $6, $7)`,
      [to, kind, leadId, activityId, actorEmail, text(title, 200), body ? text(body, 500) : null]
    ).catch((err) => { if (err?.code !== "42P01") throw err; });
  }
  router.get(
    "/sales/notifications",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const me = actor(req);
      const [items, unread] = await Promise.all([
        db.any(
          // the church's name lets the CRM put every update about one church into one notification (founder 2026-11-13)
          `select n.id, n.kind, n.lead_id as "leadId", n.actor_email as "actorEmail", n.title, n.body, n.created_at as "createdAt", n.read_at as "readAt",
                  l.church_name as "churchName"
             from sales_notifications n left join sales_leads l on l.id = n.lead_id
            where lower(n.recipient_email) = $1 order by n.created_at desc limit 150`, [me]),
        db.one(`select count(*)::int as n from sales_notifications where lower(recipient_email) = $1 and read_at is null`, [me]),
      ]).catch((err) => { if (err?.code === "42P01") return [[], { n: 0 }]; throw err; });
      res.json({ items, unread: unread.n });
    })
  );
  router.post(
    "/sales/notifications/read",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = Array.isArray(req.body?.ids) ? req.body.ids.slice(0, 100).map(uuid).filter(Boolean) : [];
      const all = req.body?.all === true;
      if (!all && !ids.length) throw failure(400, "Nothing to mark read.");
      await db.none(
        `update sales_notifications set read_at = now() where lower(recipient_email) = $1 and read_at is null ${all ? "" : "and id = any($2::uuid[])"}`,
        all ? [actor(req)] : [actor(req), ids]
      );
      res.json({ ok: true });
    })
  );

  // A comment reaches the other side by email at once (founder 2026-10-07: "how reps be notified of the comments?"):
  // the owner's comment goes to the rep who owns the church, a rep's comment goes to the owner. The button opens the
  // CRM on that church (#lead-<id>).
  async function notifyComment(req, row, comment) {
    const author = actor(req);
    const authorRow = await db.oneOrNone(`select full_name as "fullName" from sales_reps where lower(email) = $1`, [author]);
    const authorName = authorRow?.fullName || author;
    let recipients = [];
    if (isRep(req)) {
      recipients = (await db.any(`select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'`)).map((r) => r.email);
    } else if (row.ownerEmail) {
      recipients = [row.ownerEmail];
    }
    recipients = [...new Set(recipients)].filter((e) => e && e !== author);
    if (!recipients.length) return;
    const KIND = { CALL: "Call", WHATSAPP: "WhatsApp", VISIT: "Visit", DEMO: "Demo", EMAIL: "Email", NOTE: "Note", STAGE: "Update" };
    const OUT = { REACHED: "answered", NO_ANSWER: "no answer", VOICEMAIL: "voicemail left", REPLIED: "they replied" };
    const when = new Date(row.createdAt).toLocaleString("en-ZA", { timeZone: SALES_TIMEZONE, day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", hour12: false });
    const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
    for (const to of recipients) {
      await addNotification({ to, kind: "COMMENT", leadId: row.leadId, activityId: row.id, actorEmail: author,
        title: `${authorName.split(" ")[0]} commented on ${row.churchName}`, body: comment.body }).catch(() => {});
      const toRep = !(await db.oneOrNone(`select 1 from super_admin_credentials where lower(email) = $1 and upper(coalesce(super_role, '')) = 'OWNER'`, [to]));
      const mail = buildBrandedInfoEmail({
        subject: `${authorName.split(" ")[0]} commented on ${row.churchName}`,
        recipientName: "there",
        headline: "New comment",
        intro: `${authorName} commented on your ${String(KIND[row.kind] || "entry").toLowerCase()} with ${row.churchName}.`,
        statusPill: "CRM · COMMENT",
        details: [
          ["Church", row.churchName],
          ["Entry", `${KIND[row.kind] || row.kind}${OUT[row.outcome] ? " · " + OUT[row.outcome] : ""} · ${when}`],
          row.note ? ["What was logged", String(row.note).slice(0, 300)] : null,
          ["Comment", comment.body],
        ].filter(Boolean),
        notes: ["Reply with a comment under the same entry so the conversation stays on the church."],
        actionLabel: "Open the church",
        actionUrl: `${base}/super/${toRep ? "sales" : "portal"}#lead-${row.leadId}`,
        webBaseUrl: "https://churpay.com",
      });
      await sendEmail({ to, ...mail, idempotencyKey: `crm-comment:${comment.id}:${to}` });
    }
  }

  // ---- comments on a timeline entry: the owner coaches, the rep answers, on the lead itself (founder 2026-10-07) ----
  router.post(
    "/sales/activities/:activityId/comments",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [uuid(req.params.activityId)];
      const row = await db.oneOrNone(
        `select a.id, a.kind, a.outcome, a.note, a.created_at as "createdAt", l.id as "leadId", l.church_name as "churchName",
                lower(l.owner_email) as "ownerEmail"
           from sales_activities a join sales_leads l on l.id = a.lead_id where a.id = $1 and ${scope(req, params)}`, params);
      if (!row) throw failure(404, "That entry was not found.");
      const body = text(req.body?.body, 1000);
      if (!body) throw failure(400, "Write the comment first.");
      const comment = await db.one(
        `insert into sales_activity_comments (activity_id, author_email, body) values ($1, $2, $3) returning id, body, created_at as "createdAt", lower(author_email) as "authorEmail"`,
        [row.id, actor(req), body]
      );
      res.status(201).json({ comment });
      notifyComment(req, row, comment).catch((err) => console.error("[sales] comment email failed", err?.message || err));
    })
  );
  // the person who wrote a comment fixes it, or the owner, as with timeline entries (founder 2026-10-07: "add edit on comments")
  router.patch(
    "/sales/activity-comments/:commentId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [uuid(req.params.commentId)];
      const row = await db.oneOrNone(
        `select c.id, lower(c.author_email) as "authorEmail" from sales_activity_comments c
           join sales_activities a on a.id = c.activity_id join sales_leads l on l.id = a.lead_id
          where c.id = $1 and ${scope(req, params)}`, params);
      if (!row) throw failure(404, "That comment was not found.");
      if (isRep(req) && row.authorEmail !== actor(req)) throw failure(403, "Only the person who wrote this comment can change it.");
      const body = text(req.body?.body, 1000);
      if (!body) throw failure(400, "Write the comment first.");
      const comment = await db.one(
        `update sales_activity_comments set body = $2, edited_at = now() where id = $1
         returning id, body, created_at as "createdAt", edited_at as "editedAt", lower(author_email) as "authorEmail"`,
        [row.id, body]
      );
      res.json({ comment });
    })
  );
  // deleting stays the owner's alone, as with timeline entries
  router.delete(
    "/sales/activity-comments/:commentId",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const params = [uuid(req.params.commentId)];
      const row = await db.oneOrNone(
        `select c.id, lower(c.author_email) as "authorEmail" from sales_activity_comments c
           join sales_activities a on a.id = c.activity_id join sales_leads l on l.id = a.lead_id
          where c.id = $1 and ${scope(req, params)}`, params);
      if (!row) throw failure(404, "That comment was not found.");
      await db.none(`delete from sales_activity_comments where id = $1`, [row.id]);
      res.json({ ok: true });
    })
  );

  router.patch(
    "/sales/activities/:activityId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const row = await loadOwnActivity(req, req.params.activityId);
      const body = req.body || {};
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);
      const note = has("note") ? text(body.note, 2000) : null;
      if (row.kind === "NOTE" && has("note") && !note) throw failure(400, "Write the note first.");
      const remove = (Array.isArray(body.removeFileIds) ? body.removeFileIds : []).map(uuid).filter(Boolean);
      const files = (Array.isArray(body.files) ? body.files.slice(0, 3) : []).map(decodeActivityFile).filter(Boolean);
      const chat = has("chat") && row.kind === "WHATSAPP" ? cleanChat(body.chat) : undefined;
      await db.tx(async (t) => {
        const removed = remove.length ? (await t.result(`delete from sales_activity_files where activity_id = $1 and id = any($2::uuid[])`, [row.id, remove])).rowCount : 0;
        if (row.files - removed + files.length > 3) throw failure(400, "An entry holds up to three photos or voice notes.");
        for (const file of files) {
          await t.none(`insert into sales_activity_files (activity_id, kind, filename, mime, bytes, size_bytes) values ($1,$2,$3,$4,$5,$6)`, [row.id, file.kind, file.filename, file.mime, file.bytes, file.bytes.length]);
        }
        await t.none(`update sales_activities set note = case when $2 then nullif($3,'') else note end, chat = case when $4 then $5::jsonb else chat end, edited_at = now() where id = $1`, [row.id, has("note"), note || "", chat !== undefined, chat ? JSON.stringify(chat) : null]);
      });
      res.json({ lead: present(await loadLead(req, row.leadId)) });
    })
  );

  // Taking an entry off is the owner's alone, like every delete here: visits and demos count on a rep's scorecard.
  router.delete(
    "/sales/activities/:activityId",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const row = await loadOwnActivity(req, req.params.activityId);
      await db.none(`delete from sales_activities where id = $1`, [row.id]); // its photos and voice notes go with it
      res.json({ ok: true });
    })
  );

  router.delete(
    "/sales/leads/:leadId",
    requireOwner,
    wrap(async (req, res) => {
      const result = await db.result(`delete from sales_leads where id = $1`, [uuid(req.params.leadId)]);
      if (!result.rowCount) throw failure(404, "Lead not found.");
      res.json({ ok: true });
    })
  );

  // ---- team activity: what each rep did, without opening every church (founder 2026-10-06) -----------------
  // A period in Johannesburg days (from/to as YYYY-MM-DD, default today). Every active rep has a line, so a rep who
  // logged nothing shows as nothing; the owner sees everyone, a rep sees only their own.
  router.get(
    "/sales/activity",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const day = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || "")) ? String(v) : null);
      const today = todayInJohannesburg();
      const from = day(req.query.from) || today;
      const to = day(req.query.to) || from;
      const repFilter = isRep(req) ? me.email : email(req.query.rep) || "";
      res.json(await loadTeamActivity({ from, to, rep: repFilter, q: String(req.query.q || "") }));
    })
  );

  // ---- report: how the pipeline is performing ------------------------------------------------------------
  // Lead health (founder 2026-10-17): where churches leak out of the pipeline and where to improve. A rep sees their own.
  router.get(
    "/sales/health",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const rep = isRep(req) ? me.email : email(req.query.rep) || null;
      res.json(await buildLeadHealth(db, { repEmail: rep }));
    })
  );

  router.get(
    "/sales/report",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      await syncLeads().catch(() => {});
      const months = Math.min(Math.max(Number(req.query.months) || 6, 1), 24);
      const repFilter = isRep(req) ? me.email : email(req.query.rep) || "";
      const params = repFilter ? [repFilter] : []; const where = repFilter ? "lower(l.owner_email) = $1" : "true";
      const monthly_params = params.concat([months]); const M = `$${monthly_params.length}`;
      const [funnel, monthly, conversion, lost, sources, activity, byRep] = await Promise.all([
        db.any(`select l.stage, count(*)::int as n from sales_leads l where ${where} group by l.stage`, params),
        db.any(`with m as (select generate_series(date_trunc('month', (now() at time zone '${SALES_TIMEZONE}')::date) - (${M}::int - 1) * interval '1 month', date_trunc('month', (now() at time zone '${SALES_TIMEZONE}')::date), interval '1 month')::date as month)
                select to_char(m.month, 'YYYY-MM') as month,
                  (select count(*)::int from sales_leads l where ${where} and date_trunc('month', (l.created_at at time zone '${SALES_TIMEZONE}'))::date = m.month) as created,
                  (select count(*)::int from sales_leads l where ${where} and l.stage = 'WON' and date_trunc('month', (l.won_at at time zone '${SALES_TIMEZONE}'))::date = m.month) as won,
                  (select count(*)::int from sales_leads l where ${where} and l.stage = 'LOST' and date_trunc('month', (l.lost_at at time zone '${SALES_TIMEZONE}'))::date = m.month) as lost
                from m order by m.month`, monthly_params),
        db.one(`select count(*)::int as total, count(*) filter (where l.stage = 'WON')::int as won, count(*) filter (where l.stage = 'LOST')::int as lost,
                       round(avg(extract(epoch from (l.won_at - l.created_at)) / 86400) filter (where l.stage = 'WON'))::int as "avgDaysToWon"
                from sales_leads l where ${where} and l.created_at < now() - interval '45 days'`, params),
        db.any(`select coalesce(l.lost_category, 'OTHER') as category, count(*)::int as n from sales_leads l where ${where} and l.stage = 'LOST' group by 1 order by n desc`, params)
          .then((rows) => rows.map((r) => ({ reason: LOST_CATEGORIES[r.category] || r.category, n: r.n }))),
        db.any(`select l.source, count(*)::int as n, count(*) filter (where l.stage = 'WON')::int as won from sales_leads l where ${where} group by l.source order by n desc`, params),
        db.any(`select a.kind, count(*)::int as n from sales_activities a join sales_leads l on l.id = a.lead_id where ${where} and a.created_at >= now() - interval '30 days' and a.actor_email <> 'system' group by a.kind order by n desc`, params),
        isRep(req) ? Promise.resolve([]) : db.any(`select lower(r.email) as email, r.full_name as name,
                  (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage not in ('WON','LOST')) as open,
                  (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage = 'WON') as won,
                  (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage = 'WON' and l.won_at >= now() - interval '30 days') as "won30d",
                  (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage = 'LOST') as lost,
                  (select count(*)::int from sales_activities a join sales_leads l on l.id = a.lead_id where lower(a.actor_email) = lower(r.email) and a.created_at >= now() - interval '30 days' and a.kind <> 'STAGE') as "activities30d"
                from sales_reps r where r.active order by r.created_at`),
      ]);
      const stages = {}; LEAD_STAGES.forEach((k) => { stages[k] = 0; }); funnel.forEach((f) => { stages[f.stage] = f.n; });
      // This month: paid churches so far against the target, plus what the open pipeline is likely to add.
      const monthStart = statementMonth(null);
      const goal = await db.one(
        repFilter
          ? `select coalesce((select monthly_target from sales_reps where lower(email) = $1), 0)::int as target,
                    (select count(*)::int from sales_commissions c where lower(c.rep_email) = $1 and c.status in ('EARNED', 'PAID') and (c.earned_at at time zone '${SALES_TIMEZONE}')::date >= $2::date) as won`
          : `select coalesce((select sum(r.monthly_target) from sales_reps r where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')), 0)::int as target,
                    (select count(*)::int from sales_commissions c where c.status in ('EARNED', 'PAID', 'NONE') and (c.earned_at at time zone '${SALES_TIMEZONE}')::date >= $1::date) as won`,
        repFilter ? [repFilter, monthStart] : [monthStart]
      );
      const likely = Math.round(forecastChurches(stages) * 10) / 10;
      const target = { month: monthStart.slice(0, 7), target: goal.target, won: goal.won, likely, forecast: Math.round((goal.won + likely) * 10) / 10, gap: Math.max(0, goal.target - goal.won) };
      res.json({ months, rep: repFilter || null, target, stages, monthly, conversion: { ...conversion, rate: conversion.total ? Math.round((conversion.won / conversion.total) * 100) : null }, lostReasons: lost, sources, activity, byRep });
    })
  );

  // ---- plan vs actual: is the growth plan working, and is it time to hire? (owner only) --------------------
  // "Live" means the church received at least one online gift that month. Demo churches never count.
  const ONLINE_GIFT_SQL = `
    t.provider in ('paystack', 'payfast')
    and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
    and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), 'DIRECT_APP'))
        not in ('CHURPAY_GROWTH_SUBSCRIPTION', 'EVENT_TICKET')
    and t.church_id not in (select id from churches where coalesce(is_demo, false) = true)`;
  const GIVER_SQL = `coalesce(lower(nullif(t.payer_email, '')), nullif(t.payer_phone, ''), lower(nullif(t.payer_name, '')))`;
  const MONTH_OF = (col) => `date_trunc('month', (${col} at time zone '${SALES_TIMEZONE}'))::date`;

  router.get(
    "/sales/plan-actual",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const months = Math.min(Math.max(Number(req.query.months) || 6, 2), 15);
      const series = `select generate_series(date_trunc('month', (now() at time zone '${SALES_TIMEZONE}')::date) - ($1::int - 1) * interval '1 month',
                                             date_trunc('month', (now() at time zone '${SALES_TIMEZONE}')::date), interval '1 month')::date as month`;
      const [monthly, byProvince, reps] = await Promise.all([
        db.any(
          `with m as (${series}),
                gifts as (
                  select t.church_id, ${MONTH_OF("t.created_at")} as month, ${GIVER_SQL} as giver
                  from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                  where ${ONLINE_GIFT_SQL} and t.created_at >= (select min(month) from m) - interval '1 month'
                ),
                first_gift as (
                  select t.church_id, min(${MONTH_OF("t.created_at")}) as month
                  from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                  where ${ONLINE_GIFT_SQL} group by t.church_id
                ),
                fees as (
                  select ${MONTH_OF("t.created_at")} as month, sum(coalesce(t.platform_fee_amount, 0)) as zar
                  from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                  where ${ONLINE_GIFT_SQL} group by 1
                ),
                subs as (
                  select ${MONTH_OF("t.created_at")} as month, sum(coalesce(t.amount, 0)) as zar
                  from transactions t join payment_intents pi on pi.id = t.payment_intent_id
                  where upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
                    and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
                    and t.church_id not in (select id from churches where coalesce(is_demo, false) = true)
                    -- the same card payment also has a PAID card invoice (counted below): count it once
                    and not exists (select 1 from church_subscription_invoices i where i.church_id = t.church_id and i.status = 'PAID'
                                     and i.paid_method = 'CARD' and i.paid_at between t.created_at - interval '2 days' and t.created_at + interval '2 days')
                  group by 1
                ),
                invoices as (
                  select ${MONTH_OF("i.paid_at")} as month, sum(i.amount_cents) / 100.0 as zar
                  from church_subscription_invoices i
                  where i.status = 'PAID' and i.paid_at is not null
                    and i.church_id not in (select id from churches where coalesce(is_demo, false) = true)
                  group by 1
                )
           select to_char(m.month, 'YYYY-MM') as month,
                  (select count(distinct g.church_id)::int from gifts g where g.month = m.month) as live,
                  (select count(*)::int from first_gift f where f.month = m.month) as "newLive",
                  (select count(distinct (g.church_id, g.giver))::int from gifts g where g.month = m.month and g.giver is not null) as givers,
                  (select count(*)::int from (select distinct church_id from gifts where month = (m.month - interval '1 month')::date) prev
                     where not exists (select 1 from gifts g where g.church_id = prev.church_id and g.month = m.month)) as stopped,
                  (select count(distinct g.church_id)::int from gifts g where g.month = (m.month - interval '1 month')::date) as "livePrev",
                  round(coalesce((select zar from fees where month = m.month), 0)::numeric, 2)::float as fees,
                  round((coalesce((select zar from subs where month = m.month), 0) + coalesce((select zar from invoices where month = m.month), 0))::numeric, 2)::float as subscriptions
           from m order by m.month`,
          [months]
        ),
        // Where this month's live churches are, so Gauteng and KZN can be read on their own (Richards Bay too).
        db.any(
          `select coalesce(nullif(trim(c.province), ''), 'Not set') as province,
                  count(*)::int as live,
                  count(*) filter (where c.city ~* '(richards bay|empangeni|eshowe|mtubatuba|zululand)')::int as "richardsBay"
           from churches c
           where coalesce(c.is_demo, false) = false
             and exists (select 1 from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                         where t.church_id = c.id and ${ONLINE_GIFT_SQL}
                           and ${MONTH_OF("t.created_at")} = date_trunc('month', (now() at time zone '${SALES_TIMEZONE}')::date))
           group by 1 order by live desc`
        ),
        // Each rep's churches that took their first online gift, per month, and how long the rep has been with us.
        db.any(
          `with m as (${series}),
                first_gift as (
                  select t.church_id, min(${MONTH_OF("t.created_at")}) as month
                  from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                  where ${ONLINE_GIFT_SQL} group by t.church_id
                )
           select lower(r.email) as email, r.full_name as name, r.created_at as "startedAt",
                  (select json_agg(json_build_object('month', to_char(m.month, 'YYYY-MM'),
                     'newLive', (select count(*)::int from sales_leads l join first_gift f on f.church_id = l.church_id
                                 where lower(l.owner_email) = lower(r.email) and f.month = m.month)) order by m.month) from m) as months
           from sales_reps r
           where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
           order by r.created_at`,
          [months]
        ),
      ]);
      res.json({ months, monthly, byProvince, reps });
    })
  );

  // ---- the sales team (owner only) -------------------------------------------------------------------------
  const REP_COLUMNS = `
    r.id, lower(r.email) as email, r.full_name as "fullName", r.phone, r.active,
    r.earns_commission as "earnsCommission", r.created_at as "createdAt", r.referral_code as "referralCode",
    r.commission_growth_cents as "commissionGrowthCents", r.commission_church_plus_cents as "commissionChurchPlusCents",
    r.commission_annual_cents as "commissionAnnualCents", r.bonus_target as "bonusTarget", r.bonus_cents as "bonusCents", r.commission_clawback_days as "clawbackDays",
    r.monthly_target as "monthlyTarget", r.digest_sms_enabled as "digestSmsEnabled", r.takes_inbound as "takesInbound", r.contact_email as "contactEmail", r.regions,
    (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage not in ('WON','LOST')) as "openLeads",
    (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage = 'WON' and l.won_at >= now() - interval '30 days') as "won30d",
    (select max(a.created_at) from sales_activities a where lower(a.actor_email) = lower(r.email)) as "lastActivityAt",
    exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES') as "canSignIn"
  `;

  // Regions (founder 2026-10-17): every province and city with churches in the CRM, who services it, and the open
  // churches nobody owns there; plus the cities we know, for choosing a rep's regions
  router.get(
    "/sales/regions",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const [rows, reps] = await Promise.all([
        db.any(`select province, city, count(*) filter (where stage not in ('WON','LOST'))::int as open, count(*) filter (where stage = 'WON')::int as won,
                       count(*) filter (where owner_email is null and stage not in ('WON','LOST'))::int as unowned
                  from sales_leads where province is not null group by 1, 2`),
        db.any(`select lower(r.email) as email, r.full_name as "fullName", r.regions from sales_reps r
                 where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`),
      ]);
      const known = citiesByProvince();
      const provinces = PROVINCE_NAMES.map((province) => {
        const here = rows.filter((r) => r.province === province);
        const names = [...new Set([...here.map((r) => r.city).filter(Boolean), ...known[province]])];
        const covering = (city) => reps.filter((rep) => regionMatch(rep.regions, { province, city })).map((rep) => rep.fullName);
        const cities = names.map((city) => {
          const r = here.find((x) => x.city === city) || { open: 0, won: 0, unowned: 0 };
          return { city, open: r.open, won: r.won, unowned: r.unowned, reps: covering(city) };
        }).sort((a, b) => b.open + b.won - (a.open + a.won) || a.city.localeCompare(b.city));
        const noCity = here.find((x) => !x.city);
        const sum = (k) => here.reduce((n, r) => n + r[k], 0);
        return { province, open: sum("open"), won: sum("won"), unowned: sum("unowned"), noCity: noCity ? noCity.open : 0,
          reps: reps.filter((rep) => regionMatch(rep.regions, { province, city: null }) === "province").map((rep) => rep.fullName), cities };
      });
      res.json({ provinces });
    })
  );

  router.get(
    "/sales/reps",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      if (isRep(req)) return res.json({ reps: [] });
      const reps = await db.any(`select ${REP_COLUMNS} from sales_reps r order by r.active desc, r.created_at asc`);
      // the first-30-days plan is for people who sign in as reps; the owner's own rows in this list are not new reps
      const repRoles = new Set((await db.any(`select lower(email) as email from super_admin_credentials where super_role = 'SALES'`)).map((x) => x.email));
      for (const r of reps) { if (!repRoles.has(r.email)) continue; const p = await repPlan(r.email).catch(() => null); if (p && p.done < p.total) r.plan = { day: p.day, done: p.done, total: p.total }; }
      res.json({ reps });
    })
  );

  const temporaryPassword = () => crypto.randomBytes(9).toString("base64url");

  router.post(
    "/sales/reps",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const repEmail = email(req.body?.email);
      const fullName = text(req.body?.fullName, 120);
      if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(repEmail)) throw failure(400, "Enter the rep's email address.");
      if (!fullName) throw failure(400, "Enter the rep's name.");

      const taken = await db.oneOrNone(
        `select coalesce(super_role, 'OWNER') as role from super_admin_credentials where lower(email) = $1`,
        [repEmail]
      );
      const ownerEmail = String(process.env.SUPER_ADMIN_EMAIL || "").toLowerCase().trim();
      if (repEmail === ownerEmail || (taken && taken.role !== "SALES")) {
        throw failure(409, "That email already signs in to the owner or support portal. Use a different address.");
      }
      if (await db.oneOrNone(`select 1 from sales_reps where lower(email) = $1`, [repEmail])) {
        throw failure(409, "That person is already on the sales team.");
      }

      const password = temporaryPassword();
      const passwordHash = await bcrypt.hash(password, 10);
      await db.tx(async (t) => {
        await t.none(`insert into sales_reps (email, full_name, phone, referral_code) values ($1, $2, nullif($3,''), $4)`, [
          repEmail,
          fullName,
          text(req.body?.phone, 40),
          newReferralCode(fullName),
        ]);
        await t.none(
          `insert into super_admin_credentials (email, password_hash, super_role, created_at, updated_at)
           values ($1, $2, 'SALES', now(), now())
           on conflict (email) do update set password_hash = excluded.password_hash, super_role = 'SALES', updated_at = now()`,
          [repEmail, passwordHash]
        );
      });
      const rep = await db.one(`select ${REP_COLUMNS} from sales_reps r where lower(r.email) = $1`, [repEmail]);
      // Shown once. Only the hash is kept.
      res.status(201).json({ rep, temporaryPassword: password, signInUrl: "/super/login/?for=sales" });
    })
  );

  router.patch(
    "/sales/reps/:repId",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const rep = await db.oneOrNone(`select id, lower(email) as email, full_name, phone, active from sales_reps where id = $1`, [
        uuid(req.params.repId),
      ]);
      if (!rep) throw failure(404, "Sales team member not found.");
      const body = req.body || {};
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);
      const fullName = has("fullName") ? text(body.fullName, 120) : rep.full_name;
      if (!fullName) throw failure(400, "Enter a name.");
      const active = has("active") ? body.active === true : rep.active;
      if (!active && rep.email === actor(req)) throw failure(400, "You cannot deactivate yourself.");

      // Your own record (founder 2026-10-12: renaming "Owner" failed because the form also carried a new email): the
      // sign-in stays, and the other address becomes the email on your signature, so the name and phone save too.
      if (rep.email === actor(req) && (has("email") || has("contactEmail"))) {
        const wanted = email(has("contactEmail") ? body.contactEmail : body.email);
        if (wanted && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(wanted)) throw failure(400, "Enter a valid email address.");
        await db.none(`update sales_reps set contact_email = $2, updated_at = now() where id = $1`, [rep.id, wanted && wanted !== rep.email ? wanted : null]);
        delete body.email;
      }
      // A new work email (a rep moved from a shared address such as sales@ to their own): the sign-in and everything
      // in their name moves with it, so leads, timeline, commission and ratings stay theirs. They sign in again with it.
      if (has("email") && email(body.email) && email(body.email) !== rep.email) {
        const next = email(body.email);
        if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(next)) throw failure(400, "Enter a valid email address.");
        if (rep.email === actor(req)) throw failure(400, "Change your own email from your account, not here.");
        const ownerEmail = String(process.env.SUPER_ADMIN_EMAIL || "").toLowerCase().trim();
        if (next === ownerEmail || (await db.oneOrNone(`select 1 from super_admin_credentials where lower(email) = $1`, [next])) || (await db.oneOrNone(`select 1 from sales_reps where lower(email) = $1`, [next]))) {
          throw failure(409, "That email already signs in to Churpay. Use a different address.");
        }
        const moves = [
          ["sales_reps", "email"], ["sales_leads", "owner_email"], ["sales_leads", "created_by"], ["sales_activities", "actor_email"],
          ["sales_accounts", "owner_email"], ["sales_accounts", "created_by"], ["sales_commissions", "rep_email"], ["sales_commission_statements", "rep_email"],
          ["sales_feedback_links", "rep_email"], ["sales_feedback_links", "created_by"], ["sales_feedback_responses", "rep_email"],
          ["sales_hardware_sales", "rep_email"], ["sales_hardware_sales", "created_by"], ["sales_templates", "owner_email"], ["sales_templates", "created_by"],
          ["sales_digest_log", "recipient_email"], ["sales_ideas", "rep_email"],
        ];
        await db.tx(async (t) => {
          await t.none(`update super_admin_credentials set email = $2, updated_at = now() where lower(email) = $1 and super_role = 'SALES'`, [rep.email, next]);
          for (const [table, column] of moves) await t.none(`update ${table} set ${column} = $2 where lower(${column}) = $1`, [rep.email, next]);
        });
        rep.email = next;
      }

      await db.none(`update sales_reps set full_name = $2, phone = nullif($3,''), active = $4, updated_at = now() where id = $1`, [
        rep.id,
        fullName,
        has("phone") ? text(body.phone, 40) : rep.phone || "",
        active,
      ]);
      // commission terms, in rands on the form; they apply to commissions earned from now on
      const terms = [["commissionGrowth", "commission_growth_cents"], ["commissionChurchPlus", "commission_church_plus_cents"], ["commissionAnnual", "commission_annual_cents"], ["bonus", "bonus_cents"]];
      for (const [key, column] of terms) {
        if (!has(key)) continue;
        const rands = Number(body[key]);
        if (!Number.isFinite(rands) || rands < 0 || rands > 100000) throw failure(400, "Commission amounts must be between R0 and R100,000.");
        await db.none(`update sales_reps set ${column} = $2, updated_at = now() where id = $1`, [rep.id, Math.round(rands * 100)]);
      }
      if (has("clawbackDays")) {
        const days = Math.round(Number(body.clawbackDays));
        if (!Number.isFinite(days) || days < 0 || days > 365) throw failure(400, "The clawback period is 0 to 365 days (0 = never taken back).");
        await db.none(`update sales_reps set commission_clawback_days = $2, updated_at = now() where id = $1`, [rep.id, days]);
      }
      if (has("bonusTarget")) {
        const target = Math.round(Number(body.bonusTarget));
        if (!Number.isFinite(target) || target < 1 || target > 500) throw failure(400, "The bonus target is a number of churches.");
        await db.none(`update sales_reps set bonus_target = $2, updated_at = now() where id = $1`, [rep.id, target]);
      }
      if (has("monthlyTarget")) {
        const monthly = Math.round(Number(body.monthlyTarget));
        if (!Number.isFinite(monthly) || monthly < 0 || monthly > 500) throw failure(400, "The monthly target is a number of churches.");
        await db.none(`update sales_reps set monthly_target = $2, updated_at = now() where id = $1`, [rep.id, monthly]);
      }
      if (has("digestSmsEnabled")) await db.none(`update sales_reps set digest_sms_enabled = $2, updated_at = now() where id = $1`, [rep.id, body.digestSmsEnabled === true || body.digestSmsEnabled === "true"]);
      if (has("takesInbound")) await db.none(`update sales_reps set takes_inbound = $2, updated_at = now() where id = $1`, [rep.id, body.takesInbound === true || body.takesInbound === "true"]);
      // the regions they service: whole provinces, or cities in them (founder 2026-10-17: 'yes build regions')
      if (has("regions")) {
        const seen = new Set(); const regions = [];
        for (const r of Array.isArray(body.regions) ? body.regions.slice(0, 100) : []) {
          const province = normalizeProvince(r?.province); if (!province) continue;
          const city = text(r?.city, 80) || null;
          const key = `${province}|${(city || "").toLowerCase()}`; if (seen.has(key)) continue; seen.add(key);
          regions.push({ province, city });
        }
        // a whole province makes its cities redundant
        const whole = new Set(regions.filter((r) => !r.city).map((r) => r.province));
        await db.none(`update sales_reps set regions = $2::jsonb, updated_at = now() where id = $1`, [rep.id, JSON.stringify(regions.filter((r) => !r.city || !whole.has(r.province)))]);
      }
      if (has("earnsCommission")) await db.none(`update sales_reps set earns_commission = $2, updated_at = now() where id = $1`, [rep.id, body.earnsCommission === true]);

      let password = null;
      if (body.resetPassword === true) {
        const credential = await db.oneOrNone(
          `select 1 from super_admin_credentials where lower(email) = $1 and super_role = 'SALES'`,
          [rep.email]
        );
        if (!credential) throw failure(400, "This person has no sales sign-in to reset.");
        password = temporaryPassword();
        await db.none(`update super_admin_credentials set password_hash = $2, updated_at = now() where lower(email) = $1`, [
          rep.email,
          await bcrypt.hash(password, 10),
        ]);
      }
      const fresh = await db.one(`select ${REP_COLUMNS} from sales_reps r where r.id = $1`, [rep.id]);
      res.json({ rep: fresh, temporaryPassword: password });
    })
  );

  // ---- bulk assign (owner): hand a batch of leads to one person ---------------------------------------------
  router.post(
    "/sales/leads/assign",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = Array.isArray(req.body?.leadIds) ? req.body.leadIds.slice(0, 500).map(uuid) : [];
      if (!ids.length) throw failure(400, "Choose at least one lead.");
      const ownerEmail = await resolveOwner(req, req.body?.ownerEmail ?? "", null);
      if (!ownerEmail) throw failure(400, "Choose who takes these leads.");
      const moved = await db.tx(async (t) => {
        const rows = await t.any(
          `update sales_leads set owner_email = $2, updated_at = now()
           where id = any($1::uuid[]) and coalesce(lower(owner_email), '') <> $2 returning id`,
          [ids, ownerEmail]
        );
        for (const row of rows) await logActivity(t, row.id, { kind: "STAGE", note: `Assigned to ${ownerEmail}`, actorEmail: actor(req) });
        await planFirstSteps(t, ownerEmail, rows.map((r) => r.id)); // a church handed over gets a first step at once
        return rows.map((r) => r.id);
      });
      if (moved.length) {
        const names = await db.any(`select church_name from sales_leads where id = any($1::uuid[]) order by church_name`, [moved]);
        notifyAssigned(ownerEmail, names.map((n) => n.church_name), actor(req));
        for (const leadId of moved.slice(0, 50)) {
          const church = (await db.oneOrNone(`select church_name from sales_leads where id = $1`, [leadId]))?.church_name || "A church";
          await addNotification({ to: ownerEmail, kind: "ASSIGNED", leadId, actorEmail: actor(req), title: `${church} is yours`, body: "The owner assigned this church to you." }).catch(() => {});
        }
      }
      res.json({ ok: true, assigned: moved.length });
    })
  );

  // ---- after the sale: how each church the rep brought in is going live ---------------------------------------
  router.get(
    "/sales/churches",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const rows = isRep(req) ? await churchHealth(db, "lower(l.owner_email) = $1", [me.email]) : await churchHealth(db);
      const count = (k) => rows.filter((r) => r.status.key === k).length;
      res.json({ churches: rows, totals: { all: rows.length, healthy: count("HEALTHY"), growing: count("GROWING"), stopped: count("STOPPED"), notLive: count("NOT_LIVE") + count("NO_PAYSTACK") } });
    })
  );

  // ---- the month's scorecard for each rep, and the team's leaderboard ------------------------------------------
  const SCORE_TARGETS = { visits: 60, demos: 20, signups: 15 };
  router.get(
    "/sales/scorecard",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const month = statementMonth(req.query.month);
      const rows = await db.any(
        `select lower(r.email) as email, r.full_name as name, r.monthly_target as "payingTarget",
                (select count(*)::int from sales_activities a where lower(a.actor_email) = lower(r.email) and a.kind = 'VISIT'
                   and date_trunc('month', a.created_at at time zone '${SALES_TIMEZONE}')::date = $1::date) as visits,
                -- demos BOOKED this month: leads the rep moved to the Demo stage (founder 2026-10-05: "two demo booked
                -- already but on rep on super not showing"); demos held are the 'Demo done' entries
                (select count(distinct a.lead_id)::int from sales_activities a where lower(a.actor_email) = lower(r.email) and a.kind = 'STAGE'
                   and (a.note ilike '%→ DEMO%' or a.note ilike 'Moved to Demo%')
                   and date_trunc('month', a.created_at at time zone '${SALES_TIMEZONE}')::date = $1::date) as demos,
                (select count(*)::int from sales_activities a where lower(a.actor_email) = lower(r.email) and a.kind = 'DEMO'
                   and date_trunc('month', a.created_at at time zone '${SALES_TIMEZONE}')::date = $1::date) as "demosHeld",
                (select count(*)::int from sales_leads l join church_onboarding_requests o on o.id = l.onboarding_request_id
                   where lower(l.owner_email) = lower(r.email)
                     and date_trunc('month', o.created_at at time zone '${SALES_TIMEZONE}')::date = $1::date) as signups,
                (select count(*)::int from sales_commissions c where lower(c.rep_email) = lower(r.email) and c.status in ('EARNED', 'PAID')
                   and date_trunc('month', c.earned_at at time zone '${SALES_TIMEZONE}')::date = $1::date) as paying
         from sales_reps r
         where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')`,
        [month]
      );
      const board = rows
        .map((r) => ({ ...r, payingTarget: Number(r.payingTarget ?? 10) }))
        .sort((a, b) => b.paying - a.paying || b.signups - a.signups || b.demos - a.demos);
      // promises kept on their day this week (founder 2026-11-16): a rep's own, and each rep's for the owner
      const kept = await promiseScore(db, { repEmail: isRep(req) ? me.email : null }).catch(() => ({ reps: [] }));
      const keptOf = (email) => { const k = kept.reps.find((x) => x.email === String(email || "").toLowerCase()); return k ? { kept: k.kept, late: k.late, missed: k.missed, total: k.total, rate: k.rate } : null; };
      const found = board.find((r) => r.email === me.email) || null;
      const mine = found ? { ...found, promises: keptOf(found.email) } : null;
      // reps see the whole team's paying churches and signups (the leaderboard), not each other's activity counts
      const leaderboard = board.map((r, i) => ({ rank: i + 1, name: r.name, you: r.email === me.email, paying: r.paying, signups: r.signups, payingTarget: r.payingTarget,
        ...(isRep(req) ? {} : { email: r.email, visits: r.visits, demos: r.demos, demosHeld: r.demosHeld, promises: keptOf(r.email) }) }));
      res.json({ month: month.slice(0, 7), targets: SCORE_TARGETS, me: mine, leaderboard });
    })
  );

  // ---- denominations and networks: one account, its congregations underneath ---------------------------------
  const ACCOUNT_KINDS = ["DENOMINATION", "NETWORK"];
  const accountStats = `
    (select count(*)::int from sales_leads l where l.account_id = a.id) as churches,
    (select count(*)::int from sales_leads l where l.account_id = a.id and l.stage = 'WON') as won,
    (select count(*)::int from sales_leads l where l.account_id = a.id and l.stage in ('ONBOARDING','TRIAL')) as signing,
    (select count(*)::int from sales_leads l where l.account_id = a.id and l.stage in ('NEW','CONTACTED','DEMO')) as open`;
  const ACCOUNT_COLUMNS = `a.id, a.name, a.kind, a.contact_name as "contactName", a.contact_role as "contactRole", a.phone, a.email, a.area,
    a.expected_churches as "expectedChurches", a.notes, lower(a.owner_email) as "ownerEmail", a.created_at as "createdAt"`;
  function accountInput(body, current = {}) {
    const has = (k) => Object.prototype.hasOwnProperty.call(body, k);
    const pick = (k, fn) => (has(k) ? fn(body[k]) : current[k]);
    const expected = pick("expectedChurches", (v) => (v === "" || v == null ? null : Math.max(0, Math.round(Number(v)) || 0)));
    return {
      name: pick("name", (v) => text(v, 160)), kind: pick("kind", (v) => oneOf(v, ACCOUNT_KINDS, "DENOMINATION")) || "DENOMINATION",
      contactName: pick("contactName", (v) => text(v, 120)), contactRole: pick("contactRole", (v) => text(v, 80)),
      phone: pick("phone", (v) => text(v, 40)), email: pick("email", (v) => email(v)), area: pick("area", (v) => text(v, 120)),
      expectedChurches: expected, notes: pick("notes", (v) => text(v, 2000)),
    };
  }

  // ---- Pastors' ideas for Churpay (founder 2026-11-04): reps log them from a church or a demo, with where in Churpay
  // the idea is for; everyone in sales sees the list, the owner marks each one Planned, Done or Not now.
  router.get(
    "/sales/ideas",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const ideas = await db.any(`select ${IDEA_COLUMNS} ${IDEA_FROM} order by i.created_at desc limit 500`);
      res.json({ ideas, areas: IDEA_AREAS.map(([value, label]) => ({ value, label })) });
    })
  );

  router.post(
    "/sales/ideas",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const body = req.body || {};
      const input = ideaInput(body);
      if (!input) throw failure(400, "Choose where in Churpay, then write what they suggested.");
      const lead = body.leadId ? await loadLead(req, body.leadId) : { id: null, churchName: text(body.churchName, 200) };
      if (!lead.churchName) throw failure(400, "Write which church suggested it.");
      const row = await insertIdea(db, { lead, input, repEmail: actor(req) });
      res.status(201).json({ idea: await db.one(`select ${IDEA_COLUMNS} ${IDEA_FROM} where i.id = $1`, [row.id]) });
    })
  );

  router.patch(
    "/sales/ideas/:ideaId",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const status = oneOf(req.body?.status, IDEA_STATUSES, null);
      if (!status) throw failure(400, "Choose New, Planned, Done or Not now.");
      const row = await db.oneOrNone(`update sales_ideas set status = $2, status_by = $3, status_at = now(), updated_at = now() where id = $1 returning id`, [uuid(req.params.ideaId), status, actor(req)]);
      if (!row) throw failure(404, "That idea was not found.");
      res.json({ idea: await db.one(`select ${IDEA_COLUMNS} ${IDEA_FROM} where i.id = $1`, [row.id]) });
    })
  );

  router.delete(
    "/sales/ideas/:ideaId",
    requireOwner, // a rep logs; only the owner removes (the CRM's rule for every delete)
    wrap(async (req, res) => {
      await loadActor(req);
      const row = await db.oneOrNone(`delete from sales_ideas where id = $1 returning id`, [uuid(req.params.ideaId)]);
      if (!row) throw failure(404, "That idea was not found.");
      res.json({ ok: true });
    })
  );

  router.get(
    "/sales/accounts",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      res.json({ accounts: await db.any(`select ${ACCOUNT_COLUMNS}, ${accountStats} from sales_accounts a order by lower(a.name)`) });
    })
  );

  router.post(
    "/sales/accounts",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const input = accountInput(req.body || {});
      if (!input.name) throw failure(400, "Enter the denomination or network's name.");
      const twin = await db.oneOrNone(`select name from sales_accounts where lower(name) = lower($1)`, [input.name]);
      if (twin) throw failure(409, `${twin.name} is already in the CRM.`);
      const row = await db.one(
        `insert into sales_accounts (name, kind, contact_name, contact_role, phone, email, area, expected_churches, notes, owner_email, created_by)
         values ($1, $2, nullif($3,''), nullif($4,''), nullif($5,''), nullif($6,''), nullif($7,''), $8, nullif($9,''), $10, $10) returning id`,
        [input.name, input.kind, input.contactName || "", input.contactRole || "", input.phone || "", input.email || "", input.area || "", input.expectedChurches, input.notes || "", me.email]
      );
      res.status(201).json({ account: await db.one(`select ${ACCOUNT_COLUMNS}, ${accountStats} from sales_accounts a where a.id = $1`, [row.id]) });
    })
  );

  router.get(
    "/sales/accounts/:accountId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const account = await db.oneOrNone(`select ${ACCOUNT_COLUMNS}, ${accountStats} from sales_accounts a where a.id = $1`, [uuid(req.params.accountId)]);
      if (!account) throw failure(404, "Account not found.");
      // every rep sees the account and which churches exist; only the churches they may open are clickable
      const params = [account.id];
      const leads = await db.any(
        `select ${LEAD_COLUMNS}, (${scope(req, params)}) as "canOpen" ${LEAD_FROM} where l.account_id = $1 order by l.stage = 'LOST', l.church_name`,
        params
      );
      // a rep sees which churches are under it and whose they are, never another rep's contacts, notes or giving
      const shown = leads.map((l) => (l.canOpen ? present(l) : { id: l.id, churchName: l.churchName, area: l.area, stage: l.stage, ownerName: l.ownerName, canOpen: false, status: leadStatus(l) }));
      const health = isRep(req)
        ? await churchHealth(db, "l.account_id = $1 and lower(l.owner_email) = $2", [account.id, actor(req)])
        : await churchHealth(db, "l.account_id = $1", [account.id]);
      res.json({ account, leads: shown, health });
    })
  );

  router.patch(
    "/sales/accounts/:accountId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const current = await db.oneOrNone(`select ${ACCOUNT_COLUMNS} from sales_accounts a where a.id = $1`, [uuid(req.params.accountId)]);
      if (!current) throw failure(404, "Account not found.");
      if (isRep(req) && current.ownerEmail !== actor(req)) throw failure(403, "Only the person who added this denomination, or the owner, can change it.");
      const input = accountInput(req.body || {}, current);
      if (!input.name) throw failure(400, "Enter the denomination or network's name.");
      await db.none(
        `update sales_accounts set name = $2, kind = $3, contact_name = nullif($4,''), contact_role = nullif($5,''), phone = nullif($6,''), email = nullif($7,''),
           area = nullif($8,''), expected_churches = $9, notes = nullif($10,''), updated_at = now() where id = $1`,
        [current.id, input.name, input.kind, input.contactName || "", input.contactRole || "", input.phone || "", input.email || "", input.area || "", input.expectedChurches, input.notes || ""]
      );
      res.json({ ok: true });
    })
  );

  // put a church under a denomination or network, or take it out (accountId null)
  router.post(
    "/sales/leads/:leadId/account",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const accountId = req.body?.accountId ? uuid(req.body.accountId) : null;
      const account = accountId ? await db.oneOrNone(`select id, name from sales_accounts where id = $1`, [accountId]) : null;
      if (accountId && !account) throw failure(404, "Account not found.");
      await db.none(`update sales_leads set account_id = $2, updated_at = now() where id = $1`, [lead.id, account ? account.id : null]);
      await logActivity(db, lead.id, { kind: "NOTE", note: account ? `Part of ${account.name}` : "Taken out of its denomination or network", actorEmail: me.email });
      res.json({ ok: true });
    })
  );

  // ---- ratings from the church: one link per lead, answered by the pastor, the admin, the treasurer --------
  const feedbackUrl = (token) => `${apiBase()}/f/${token}`;
  async function loadFeedback(leadId) {
    const link = await db.oneOrNone(`select token from sales_feedback_links where lead_id = $1 order by created_at desc limit 1`, [leadId]);
    // the church's own answers count too, once the lead has become a church on Churpay
    const answers = await db.any(
      `select id, role, name, rep_rating as "repRating", churpay_rating as "churpayRating", recommend, improve, went_well as "wentWell", created_at as "createdAt"
       from sales_feedback_responses
       where lead_id = $1 or church_id = (select church_id from sales_leads where id = $1)
       order by created_at desc`,
      [leadId]
    );
    return { url: link ? feedbackUrl(link.token) : null, answers };
  }

  router.post(
    "/sales/leads/:leadId/feedback-link",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      let link = await db.oneOrNone(`select token from sales_feedback_links where lead_id = $1 order by created_at desc limit 1`, [lead.id]);
      if (!link) {
        link = await db.one(
          `insert into sales_feedback_links (token, lead_id, rep_email, created_by) values ($1, $2, $3, $4) returning token`,
          [crypto.randomBytes(18).toString("base64url"), lead.id, email(lead.ownerEmail) || me.email, me.email]
        );
        await logActivity(db, lead.id, { kind: "NOTE", note: "Rating link made for the pastor and admins", actorEmail: me.email });
      }
      // the name the pastor sees in Churpay once the church is live, the lead's name before that
      const official = lead.churchId ? await db.oneOrNone(`select name from churches where id = $1`, [lead.churchId]) : null;
      res.json({ url: feedbackUrl(link.token), churchName: official?.name || lead.churchName, contactName: lead.contactName || null });
    })
  );

  // How churches rate us: the averages, the recommend score, each rep, and the latest "where can we improve".
  router.get(
    "/sales/feedback/summary",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const params = isRep(req) ? [me.email] : [];
      const where = isRep(req) ? "lower(f.rep_email) = $1" : "true";
      const [totals, byRep, latest] = await Promise.all([
        db.one(
          `select count(*)::int as answers, count(distinct coalesce(f.church_id, f.lead_id))::int as churches,
                  round(avg(f.rep_rating)::numeric, 1)::float as "repRating", round(avg(f.churpay_rating)::numeric, 1)::float as "churpayRating",
                  count(f.recommend)::int as "recommendCount",
                  count(*) filter (where f.recommend >= 9)::int as promoters, count(*) filter (where f.recommend <= 6)::int as detractors,
                  count(*) filter (where f.rep_rating <= 3 or f.churpay_rating <= 3 or f.recommend <= 6)::int as low
           from sales_feedback_responses f where ${where}`,
          params
        ),
        isRep(req) ? Promise.resolve([]) : db.any(
          `select lower(f.rep_email) as email, coalesce(r.full_name, f.rep_email) as name, count(*)::int as answers,
                  round(avg(f.rep_rating)::numeric, 1)::float as "repRating", round(avg(f.churpay_rating)::numeric, 1)::float as "churpayRating"
           from sales_feedback_responses f left join sales_reps r on lower(r.email) = lower(f.rep_email)
           where f.lead_id is not null
           group by 1, 2 order by answers desc`
        ),
        db.any(
          `select f.lead_id as "leadId", coalesce(ch.name, l.church_name) as "churchName", f.role, f.name, f.rep_rating as "repRating",
                  f.churpay_rating as "churpayRating", f.recommend, f.improve, f.went_well as "wentWell", f.created_at as "createdAt"
           from sales_feedback_responses f left join sales_leads l on l.id = f.lead_id left join churches ch on ch.id = coalesce(f.church_id, l.church_id)
           where ${where} order by f.created_at desc limit 8`,
          params
        ),
      ]);
      const nps = totals.recommendCount ? Math.round(((totals.promoters - totals.detractors) / totals.recommendCount) * 100) : null;
      res.json({ ...totals, nps, byRep, latest });
    })
  );

  // Churches already on Churpay: one link per church, emailed to its pastor and admins. Asked at most every 90 days.
  const ASK_ROLES = ["admin", "pastor", "secretary", "finance"];
  const ASK_ROLE_LABEL = { admin: "an admin", pastor: "a pastor", secretary: "the secretary", finance: "on the finance team", church: "the contact" };
  async function churchesToAsk() {
    const churches = await db.any(
      `select c.id, c.name, lower(nullif(trim(c.contact_email), '')) as "contactEmail",
              (select max(k.created_at) from sales_feedback_links k where k.church_id = c.id) as "lastAskedAt",
              (select coalesce(sum(t.amount), 0)::float from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                where t.church_id = c.id and ${ONLINE_GIFT_SQL}) as "givenZar"
       from churches c
       where coalesce(c.is_demo, false) = false and coalesce(c.active, true) = true
       order by c.name`
    );
    const people = await db.any(
      `select m.church_id as "churchId", lower(trim(m.email)) as email, split_part(coalesce(m.full_name, ''), ' ', 1) as "firstName", lower(m.role) as role
       from members m
       where lower(m.role) = any($1::text[]) and coalesce(trim(m.email), '') <> ''
         and m.church_id in (select id from churches where coalesce(is_demo, false) = false)`,
      [ASK_ROLES]
    );
    const cutoff = Date.now() - 90 * 864e5;
    return churches.map((c) => {
      const seen = new Set(); const to = [];
      people.filter((p) => p.churchId === c.id).concat(c.contactEmail ? [{ email: c.contactEmail, firstName: "", role: "church" }] : [])
        .forEach((p) => { if (/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(p.email) && !seen.has(p.email)) { seen.add(p.email); to.push(p); } });
      const recent = c.lastAskedAt && new Date(c.lastAskedAt).getTime() > cutoff;
      return { id: c.id, name: c.name, to, givenZar: Number(c.givenZar || 0), lastAskedAt: c.lastAskedAt, skip: recent ? "Asked in the last 90 days" : to.length ? null : "No email for its pastor or admins" };
    });
  }

  router.get(
    "/sales/feedback/ask-churches",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const list = await churchesToAsk();
      const ask = list.filter((c) => !c.skip);
      res.json({
        churches: ask.length, people: ask.reduce((n, c) => n + c.to.length, 0),
        list: list.map((c) => ({ name: c.name, people: c.to.length, skip: c.skip, lastAskedAt: c.lastAskedAt })),
      });
    })
  );

  router.post(
    "/sales/feedback/ask-churches",
    requireOwner,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const list = (await churchesToAsk()).filter((c) => !c.skip);
      let sent = 0; const failed = [];
      for (const church of list) {
        const link = await db.one(
          `insert into sales_feedback_links (token, church_id, rep_email, created_by) values ($1, $2, $3, $3) returning token`,
          [crypto.randomBytes(18).toString("base64url"), church.id, me.email]
        );
        for (const person of church.to) {
          try {
            await sendEmail({ to: person.email, ...buildRatingAskEmail({
              churchName: church.name,
              firstName: person.firstName,
              givenLabel: church.givenZar >= 100 ? "R" + Math.round(church.givenZar).toLocaleString("en-ZA").replace(/[,\u00a0]/g, " ") : "",
              role: ASK_ROLE_LABEL[person.role] || "",
              url: feedbackUrl(link.token),
            }) });
            sent += 1;
          } catch (err) {
            failed.push(person.email);
            console.error("[super/sales] rating ask email failed", err?.message || err);
          }
        }
      }
      res.json({ churches: list.length, sent, failed: failed.length });
    })
  );

  // ---- church kit (hardware) sold on a lead -----------------------------------------------------------------
  // Reps never see Churpay's cost, only the price and what they would earn.
  async function loadHardware(req, leadId) {
    const rows = await db.any(
      `select h.id, h.item_code as "itemCode", h.item_label as "itemLabel", h.quantity, h.price_cents as "priceCents",
              h.cost_cents as "costCents", h.commission_bp as "commissionBp", h.status, h.paid_at as "paidAt",
              h.commission_cents as "commissionCents", h.commission_status as "commissionStatus", h.note,
              h.created_at as "createdAt", coalesce(r.full_name, h.rep_email) as "repName"
       from sales_hardware_sales h left join sales_reps r on lower(r.email) = lower(h.rep_email)
       where h.lead_id = $1 order by h.created_at desc`,
      [leadId]
    );
    return rows.map((h) => {
      const estimate = h.commissionCents != null ? h.commissionCents : hardwareCommissionCents(h);
      const { costCents, ...rest } = h;
      return { ...(isRep(req) ? rest : h), totalCents: h.priceCents * h.quantity, commissionCents: estimate };
    });
  }

  router.get(
    "/sales/hardware/catalogue",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const bp = Number((await db.oneOrNone(`select hardware_commission_bp as bp from sales_reps where lower(email) = $1`, [me.email]))?.bp ?? 1000);
      res.json({
        commissionBp: bp,
        items: HARDWARE_ITEMS.map((i) => {
          const item = { ...i, repCommissionCents: hardwareCommissionCents({ ...i, commissionBp: bp }) };
          if (isRep(req)) delete item.costCents;
          return item;
        }),
      });
    })
  );

  router.post(
    "/sales/leads/:leadId/hardware",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const item = HARDWARE_ITEMS.find((i) => i.code === String(req.body?.itemCode || ""));
      if (!item) throw failure(400, "Pick an item from the church kit.");
      const quantity = Math.round(Number(req.body?.quantity || 1));
      if (!(quantity >= 1 && quantity <= 50)) throw failure(400, "Quantity must be between 1 and 50.");
      const repEmail = email(lead.ownerEmail) || me.email;
      const rep = await db.oneOrNone(`select hardware_commission_bp as bp from sales_reps where lower(email) = $1`, [repEmail]);
      // Only the owner may change a price, for example the free first QR pack that comes with a paid plan.
      const owner = !isRep(req);
      const price = owner && req.body?.priceCents != null && req.body.priceCents !== "" ? Math.round(Number(req.body.priceCents)) : item.priceCents;
      if (!(price >= 0 && price <= 10000000)) throw failure(400, "Enter the price in rand.");
      await db.none(
        `insert into sales_hardware_sales (lead_id, rep_email, item_code, item_label, quantity, price_cents, cost_cents, commission_bp, note, created_by)
         values ($1, $2, $3, $4, $5, $6, $7, $8, nullif($9, ''), $10)`,
        [lead.id, repEmail, item.code, item.label, quantity, price, item.costCents, Number(rep?.bp ?? 1000), text(req.body?.note, 300), me.email]
      );
      await logActivity(db, lead.id, { kind: "NOTE", note: `Church kit quoted: ${quantity} × ${item.label} at R${(price / 100).toFixed(0)}`, actorEmail: me.email });
      res.status(201).json({ hardware: await loadHardware(req, lead.id) });
    })
  );

  // The church has paid Churpay by EFT: only now is the kit ordered, and the rep's commission is fixed.
  router.post(
    "/sales/hardware/:saleId/paid",
    requireOwner,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const sale = await db.oneOrNone(`select * from sales_hardware_sales where id = $1`, [uuid(req.params.saleId)]);
      if (!sale) throw failure(404, "Sale not found.");
      if (sale.status !== "QUOTED") throw failure(409, sale.status === "PAID" ? "That sale is already marked paid." : "That sale was cancelled.");
      const cost = req.body?.costCents != null && req.body.costCents !== "" ? Math.round(Number(req.body.costCents)) : Number(sale.cost_cents);
      if (!(cost >= 0 && cost <= 10000000)) throw failure(400, "Enter what Churpay paid the supplier, per item, in rand.");
      const commission = hardwareCommissionCents({ priceCents: sale.price_cents, costCents: cost, quantity: sale.quantity, commissionBp: sale.commission_bp });
      await db.none(
        `update sales_hardware_sales set status = 'PAID', paid_at = now(), marked_paid_by = $2, cost_cents = $3, commission_cents = $4, updated_at = now() where id = $1`,
        [sale.id, me.email, cost, commission]
      );
      await logActivity(db, sale.lead_id, { kind: "NOTE", note: `Church kit paid: ${sale.quantity} × ${sale.item_label} · rep commission R${(commission / 100).toFixed(0)}`, actorEmail: me.email });
      res.json({ hardware: await loadHardware(req, sale.lead_id) });
    })
  );

  router.post(
    "/sales/hardware/:saleId/cancel",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      const sale = await db.oneOrNone(`select * from sales_hardware_sales where id = $1`, [uuid(req.params.saleId)]);
      if (!sale) throw failure(404, "Sale not found.");
      await loadLead(req, sale.lead_id); // a rep only reaches their own leads
      if (sale.status !== "QUOTED") throw failure(409, "Only a quote that has not been paid can be cancelled.");
      await db.none(`update sales_hardware_sales set status = 'CANCELLED', updated_at = now() where id = $1`, [sale.id]);
      await logActivity(db, sale.lead_id, { kind: "NOTE", note: `Church kit quote cancelled: ${sale.item_label}`, actorEmail: me.email });
      res.json({ hardware: await loadHardware(req, sale.lead_id) });
    })
  );

  // ---- commission ------------------------------------------------------------------------------------------
  async function commissionStatement(repEmail, month) {
    const rep = await db.oneOrNone(
      `select lower(email) as email, full_name as "fullName", earns_commission as "earnsCommission", bonus_target as "bonusTarget", bonus_cents as "bonusCents",
              commission_growth_cents as "growthCents", commission_church_plus_cents as "churchPlusCents", commission_annual_cents as "annualCents",
              hardware_commission_bp as "hardwareBp"
       from sales_reps where lower(email) = $1`,
      [repEmail]
    );
    if (!rep) throw failure(404, "Sales team member not found.");
    const rows = await db.any(
      `select c.id, c.church_id as "churchId", coalesce(ch.name, l.church_name, 'Church') as "churchName", c.plan_code as "planCode", c.kind,
              c.amount_cents as "amountCents", c.earned_at as "earnedAt", c.status, c.paid_at as "paidAt", false as reversal
       from sales_commissions c
       left join churches ch on ch.id = c.church_id
       left join sales_leads l on l.id = c.lead_id
       where lower(c.rep_email) = $1 and c.status in ('EARNED', 'PAID')
         and date_trunc('month', c.earned_at at time zone '${SALES_TIMEZONE}')::date = $2::date
       union all
       -- paid out earlier, then the church was refunded: taken back in the month it happened
       select c.id, c.church_id, coalesce(ch.name, l.church_name, 'Church') || ' · refunded', c.plan_code, c.kind,
              -c.amount_cents, c.reversed_at, 'REVERSED', null, true
       from sales_commissions c
       left join churches ch on ch.id = c.church_id
       left join sales_leads l on l.id = c.lead_id
       where lower(c.rep_email) = $1 and c.status = 'PAID' and c.reversed_at is not null
         and date_trunc('month', c.reversed_at at time zone '${SALES_TIMEZONE}')::date = $2::date
       order by 7 asc`,
      [repEmail, month]
    );
    // church kit the church paid for in this month; commission is fixed when the sale is marked paid
    const hardware = await db.any(
      `select h.id, coalesce(ch.name, l.church_name, 'Church') as "churchName", h.item_code as "itemCode", h.item_label as "itemLabel", h.quantity,
              h.commission_cents as "amountCents", h.paid_at as "paidAt", h.commission_status as status
       from sales_hardware_sales h
       join sales_leads l on l.id = h.lead_id
       left join churches ch on ch.id = l.church_id
       where lower(h.rep_email) = $1 and h.status = 'PAID'
         and date_trunc('month', h.paid_at at time zone '${SALES_TIMEZONE}')::date = $2::date
       order by h.paid_at asc`,
      [repEmail, month]
    );
    const paid = await db.oneOrNone(
      `select churches, commission_cents as "commissionCents", bonus_cents as "bonusCents", hardware_cents as "hardwareCents", note, paid_at as "paidAt", paid_by as "paidBy"
       from sales_commission_statements where lower(rep_email) = $1 and month = $2::date`,
      [repEmail, month]
    );
    // a paid month is frozen: the totals are the ones that were paid, whatever arrives later
    const liveChurches = rows.filter((r) => !r.reversal).length - rows.filter((r) => r.reversal).length;
    const churches = paid ? Number(paid.churches || 0) : liveChurches;
    const commissionCents = paid ? Number(paid.commissionCents || 0) : rows.reduce((sum, r) => sum + Number(r.amountCents || 0), 0);
    const hardwareCents = hardware.reduce((sum, r) => sum + Number(r.amountCents || 0), 0);
    const reached = liveChurches >= Number(rep.bonusTarget || 0) && Number(rep.bonusTarget || 0) > 0;
    const bonusCents = paid ? Number(paid.bonusCents || 0) : reached ? Number(rep.bonusCents || 0) : 0;
    const history = await db.any(
      `with lines as (
         select date_trunc('month', c.earned_at at time zone '${SALES_TIMEZONE}') as m, 1 as church, c.amount_cents as cents, c.status = 'PAID' as paid
         from sales_commissions c where lower(c.rep_email) = $1 and c.status in ('EARNED', 'PAID')
         union all
         select date_trunc('month', c.reversed_at at time zone '${SALES_TIMEZONE}'), -1, -c.amount_cents, true
         from sales_commissions c where lower(c.rep_email) = $1 and c.status = 'PAID' and c.reversed_at is not null
         union all
         select date_trunc('month', h.paid_at at time zone '${SALES_TIMEZONE}'), 0, h.commission_cents, h.commission_status = 'PAID'
         from sales_hardware_sales h where lower(h.rep_email) = $1 and h.status = 'PAID'
       )
       select to_char(m, 'YYYY-MM') as month, sum(church)::int as churches, sum(cents)::int as "commissionCents", bool_and(paid) as paid
       from lines group by m order by m desc limit 12`,
      [repEmail]
    );
    return {
      rep,
      month: month.slice(0, 7),
      rows,
      churches,
      commissionCents,
      hardware,
      hardwareCents: paid ? Number(paid.hardwareCents || 0) : hardwareCents,
      hardwareRate: Number(rep.hardwareBp ?? 1000) / 100,
      // card giving commission is the same for every rep; sent so the portal shows it beside the plan amounts
      cardTerms: { afterRand: CARD_COMMISSION_AFTER_RAND, cardMachineCents: CARD_COMMISSION.CARD_MACHINE.cents, tapOnPhoneCents: CARD_COMMISSION.TAP_ON_PHONE.cents },
      bonus: { target: Number(rep.bonusTarget || 0), cents: bonusCents, reached: paid ? bonusCents > 0 : reached, toGo: Math.max(0, Number(rep.bonusTarget || 0) - liveChurches) },
      totalCents: commissionCents + bonusCents + (paid ? Number(paid.hardwareCents || 0) : hardwareCents),
      paid: paid || null,
      history,
    };
  }

  router.get(
    "/sales/commission",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      await syncLeads().catch((err) => console.error("[super/sales] sync failed", err?.message || err));
      const repEmail = isRep(req) ? me.email : email(req.query.rep) || me.email;
      res.json(await commissionStatement(repEmail, statementMonth(req.query.month)));
    })
  );

  // Paying a month freezes it: the rows are marked paid and the totals are kept as they were paid, bonus included.
  router.post(
    "/sales/commission/pay",
    requireApprover,
    wrap(async (req, res) => {
      await loadActor(req);
      const repEmail = email(req.body?.repEmail);
      const month = statementMonth(req.body?.month);
      if (month >= statementMonth(null)) throw failure(400, "A month is paid after it has ended, so late payments are not missed.");
      await syncLeads({ force: true }); // a payment that cleared a moment ago belongs on this statement
      const statement = await commissionStatement(repEmail, month);
      if (statement.paid) throw failure(409, "That month is already marked paid.");
      if (!statement.rows.length && !statement.hardware.length) throw failure(400, "Nothing was earned in that month.");
      const gate = await delegatedApproval(db, req, { amountCents: statement.totalCents, what: `Commission ${month} paid to ${repEmail}`, targetType: "sales_commission_statement", targetId: `${repEmail}:${month}` });
      if (!gate.ok) throw failure(gate.status, gate.error);
      await db.tx(async (t) => {
        await t.none(
          `insert into sales_commission_statements (rep_email, month, churches, commission_cents, bonus_cents, hardware_cents, note, paid_by)
           values ($1, $2::date, $3, $4, $5, $6, nullif($7,''), $8)`,
          [repEmail, month, statement.churches, statement.commissionCents, statement.bonus.cents, statement.hardwareCents, text(req.body?.note, 300), actor(req)]
        );
        await t.none(`update sales_commissions set status = 'PAID', paid_at = now(), paid_by = $2 where id = any($1::uuid[]) and status = 'EARNED'`, [statement.rows.filter((r) => !r.reversal).map((r) => r.id), actor(req)]);
        await t.none(`update sales_hardware_sales set commission_status = 'PAID', commission_paid_at = now(), commission_paid_by = $2 where id = any($1::uuid[])`, [statement.hardware.map((r) => r.id), actor(req)]);
      });
      res.json(await commissionStatement(repEmail, month));
    })
  );

  // ---- Team pay: Churpay's own payroll in the owner portal (founder 2026-10-07: "paying my team, I can't use Sage
  // Payroll, I need my team in my portal"). Salary + the CRM commission and target bonus for the month before, PAYE and
  // UIF from the church payroll's calculator once Churpay is registered with SARS (until then they stay at R0). -------
  const cents = (v) => { const n = Math.round(Number(v)); return Number.isFinite(n) && n >= 0 ? n : 0; };
  const monthStart = (v) => { const m = /^(\d{4})-(\d{2})/.exec(String(v || "")); if (!m || Number(m[2]) < 1 || Number(m[2]) > 12) throw failure(400, "Choose a month."); return `${m[1]}-${m[2]}-01`; };
  const prevMonth = (ym) => { const [y, m] = ym.split("-").map(Number); const d = new Date(Date.UTC(y, m - 2, 1)); return d.toISOString().slice(0, 10); };
  const dateOrNull = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || "")) ? String(v) : null);
  const TEAM_EMPLOYEE_COLUMNS = `id, full_name as "fullName", email, phone, role_title as "roleTitle", lower(rep_email) as "repEmail", (select upper(c.super_role) from super_admin_credentials c where lower(c.email) = lower(rep_email) limit 1) as "repRole",
    base_salary_cents as "baseSalaryCents", id_number as "idNumber", date_of_birth as "dateOfBirth", tax_number as "taxNumber",
    medical_dependants as "medicalDependants", bank_name as "bankName", bank_account_holder as "bankAccountHolder",
    bank_account_number as "bankAccountNumber", bank_branch_code as "bankBranchCode", bank_account_type as "bankAccountType",
    start_date as "startDate", end_date as "endDate", status, office_id as "officeId", annual_leave_days::float as "annualLeaveDays", address`;
  const TEAM_ITEM_COLUMNS = `id, run_id as "runId", employee_id as "employeeId", employee_name as "employeeName", role_title as "roleTitle",
    rep_email as "repEmail", (select upper(c.super_role) from super_admin_credentials c where lower(c.email) = lower(rep_email) limit 1) as "repRole", salary_cents as "salaryCents", commission_cents as "commissionCents", commission_churches as "commissionChurches",
    bonus_cents as "bonusCents", kit_cents as "kitCents", other_earnings_cents as "otherEarningsCents", other_deductions_cents as "otherDeductionsCents",
    gross_cents as "grossCents", paye_cents as "payeCents", uif_employee_cents as "uifEmployeeCents", uif_employer_cents as "uifEmployerCents",
    sdl_cents as "sdlCents", net_cents as "netCents", reimbursement_cents as "reimbursementCents", commission_note as "commissionNote", note,
    payslip_emailed_at as "payslipEmailedAt", payslip_emailed_to as "payslipEmailedTo",
    overtime_cents as "overtimeCents", overtime_note as "overtimeNote", overtime_request_ids as "overtimeRequestIds"`;
  const teamSettings = () => db.one(
    `select employer_name as "employerName", employer_address as "employerAddress", paye_reference as "payeReference", uif_reference as "uifReference",
            sdl_reference as "sdlReference", sars_registered as "sarsRegistered", sdl_enabled as "sdlEnabled", pay_day as "payDay",
            employer_email as "employerEmail", employer_phone as "employerPhone",
            -- the registration number on the company record (Company › CIPC registration) stands in until one is typed here
            coalesce(nullif(registration_number, ''), (select nullif(reference, '') from company_record_items where section = 'RECORD' and title ilike 'CIPC registration%' limit 1)) as "registrationNumber",
            (select nullif(reference, '') from company_record_items where section = 'RECORD' and title ilike 'SARS income tax number%' limit 1) as "incomeTaxNumber"
     from team_pay_settings where id = 1`);
  const teamRun = (id) => db.oneOrNone(
    `select id, to_char(month, 'YYYY-MM') as month, to_char(commission_month, 'YYYY-MM') as "commissionMonth", pay_date as "payDate", status,
            sars_applied as "sarsApplied", sdl_applied as "sdlApplied", approved_by as "approvedBy", approved_at as "approvedAt", paid_by as "paidBy", paid_at as "paidAt"
     from team_pay_runs where id = $1`, [id]);
  async function teamRunWithItems(id) {
    const run = await teamRun(id);
    if (!run) throw failure(404, "That pay run was not found.");
    run.items = await db.any(`select ${TEAM_ITEM_COLUMNS} from team_pay_items where run_id = $1 order by employee_name`, [id]);
    const sum = (k) => run.items.reduce((a, i) => a + Number(i[k] || 0), 0);
    run.totals = { grossCents: sum("grossCents"), payeCents: sum("payeCents"), uifCents: sum("uifEmployeeCents") + sum("uifEmployerCents"),
      sdlCents: sum("sdlCents"), netCents: sum("netCents"), otherDeductionsCents: sum("otherDeductionsCents"), reimbursementCents: sum("reimbursementCents") };
    return run;
  }
  // one person's line: earnings from salary, commission and extras; PAYE and UIF only once Churpay is registered with SARS
  async function priceTeamItem(item, employee, run, settings) {
    const gross = cents(item.salaryCents) + cents(item.commissionCents) + cents(item.bonusCents) + cents(item.kitCents) + cents(item.otherEarningsCents) + cents(item.overtimeCents);
    let paye = 0, uifEmp = 0, uifEmpr = 0, sdl = 0;
    if (settings.sarsRegistered) {
      const { calculatePayrollStatutory, payrollTaxYearForDate } = await import("./routes.payments.js");
      const s = calculatePayrollStatutory({ grossPay: gross / 100, deductions: 0 },
        { dateOfBirth: employee?.dateOfBirth || null, medicalDependants: Number(employee?.medicalDependants || 0) },
        { taxYear: payrollTaxYearForDate(String(run.payDate).slice(0, 10)), sdlEnabled: settings.sdlEnabled });
      paye = Math.round(Number(s.paye || 0) * 100); uifEmp = Math.round(Number(s.employeeUif || 0) * 100);
      uifEmpr = Math.round(Number(s.employerUif || 0) * 100); sdl = Math.round(Number(s.sdl || 0) * 100);
    }
    // approved expense claims are paid back on top, untaxed: money the person spent for Churpay, not pay
    const net = Math.max(0, gross - paye - uifEmp - cents(item.otherDeductionsCents)) + cents(item.reimbursementCents);
    return { grossCents: gross, payeCents: paye, uifEmployeeCents: uifEmp, uifEmployerCents: uifEmpr, sdlCents: sdl, netCents: net };
  }
  // what the CRM owes a rep for the commission month; a month already marked paid in the CRM is not paid twice
  async function teamCommission(repEmail, commissionMonth) {
    if (!repEmail) return { commissionCents: 0, bonusCents: 0, kitCents: 0, churches: 0, note: null };
    const st = await commissionStatement(repEmail, commissionMonth).catch(() => null);
    if (!st) return { commissionCents: 0, bonusCents: 0, kitCents: 0, churches: 0, note: "Not on the sales team, so no CRM commission" };
    if (st.paid) return { commissionCents: 0, bonusCents: 0, kitCents: 0, churches: st.churches, note: `Commission for this month was already marked paid in the CRM` };
    return { commissionCents: Math.max(0, st.commissionCents), bonusCents: st.bonus.cents, kitCents: Math.max(0, st.hardwareCents), churches: st.churches, note: null };
  }
  // approved extra hours to be paid: per person, the time worked past the day's hours up to what was approved, at 1.5×
  // (2× on a Sunday or public holiday) of the hourly rate from their salary; unpaid ones from earlier months come along
  async function teamOvertime(month) {
    const { timesheetDay, scheduleOf, hourlyCents, hoursText } = await import("./team-hours.js");
    const end = `${month}-01`;
    const asked = await db.any(
      `select x.id, x.employee_id as "employeeId", to_char(x.work_date, 'YYYY-MM-DD') as "workDate", x.minutes, x.kind, x.status, x.payout,
              e.base_salary_cents as "baseSalaryCents", e.work_days as "workDays", to_char(e.work_start, 'HH24:MI') as "workStart", to_char(e.work_end, 'HH24:MI') as "workEnd", e.lunch_minutes as "lunchMinutes", to_char(e.lunch_start, 'HH24:MI') as "lunchStart"
         from team_extra_hours x join team_pay_employees e on e.id = x.employee_id
        where x.kind = 'EXTRA' and x.status = 'APPROVED' and x.payout = 'PAY' and x.paid_run_id is null
          and x.work_date < ($1::date + interval '1 month') and x.work_date < (now() at time zone 'Africa/Johannesburg')::date`, [end]);
    const out = new Map();
    for (const r of asked) {
      const entries = await db.any(`select clock_in_at as "in", clock_out_at as "out" from team_time_entries where employee_id = $1 and clock_out_at is not null
                                      and (clock_in_at at time zone 'Africa/Johannesburg')::date = $2::date`, [r.employeeId, r.workDate]);
      const s = scheduleOf(r);
      const d = timesheetDay({ day: r.workDate, schedule: s, entries: entries.map((e) => ({ in: new Date(e.in).toISOString(), out: new Date(e.out).toISOString() })), requests: [r] });
      const minutes = Math.min(d.extraMinutes, Number(r.minutes || 0));
      const o = out.get(r.employeeId) || { cents: 0, notes: [], ids: [] };
      o.ids.push(r.id); // marked paid with the run even at 0 minutes, so a day not worked is not carried forever
      if (minutes > 0) {
        o.cents += Math.round((minutes / 60) * hourlyCents(r.baseSalaryCents, s) * d.multiplier);
        o.notes.push(`${hoursText(minutes)} on ${new Date(`${r.workDate}T12:00:00Z`).toLocaleDateString("en-ZA", { day: "numeric", month: "short", timeZone: "UTC" })} at ${d.multiplier}×`);
      }
      out.set(r.employeeId, o);
    }
    for (const o of out.values()) o.note = o.notes.length ? `Extra hours: ${o.notes.join(", ")}` : null;
    return out;
  }
  async function buildTeamItems(run) {
    const settings = await teamSettings();
    const employees = await db.any(
      `select ${TEAM_EMPLOYEE_COLUMNS} from team_pay_employees
       where (status = 'ACTIVE' or (status = 'LEFT' and end_date >= $1::date)) -- someone who left this month is paid for it
         and (start_date is null or start_date <= ($1::date + interval '1 month' - interval '1 day'))
         and (end_date is null or end_date >= $1::date) order by full_name`, [`${run.month}-01`]);
    const kept = await db.any(`select employee_id as "employeeId", other_earnings_cents as "otherEarningsCents", other_deductions_cents as "otherDeductionsCents", note from team_pay_items where run_id = $1`, [run.id]);
    // approved expense claims not paid yet (HR › Claims) are refunded in this run
    const claimRows = await db.any(`select employee_id as "employeeId", sum(amount_cents)::bigint as c from team_expense_claims
                                    where status = 'APPROVED' and paid_run_id is null and employee_id is not null group by 1`).catch(() => []);
    const claimsBy = new Map(claimRows.map((r) => [r.employeeId, Number(r.c)]));
    // approved extra hours taken as pay and not paid yet, worked up to the end of this month (HR › Hours, 2026-10-19)
    const overtimeBy = await teamOvertime(run.month).catch((err) => { console.error("[team-pay] overtime", err?.message || err); return new Map(); });
    const keep = new Map(kept.map((k) => [k.employeeId, k]));
    await db.tx(async (t) => {
      await t.none(`delete from team_pay_items where run_id = $1`, [run.id]);
      for (const e of employees) {
        const c = await teamCommission(e.repEmail, `${run.commissionMonth}-01`);
        const k = keep.get(e.id) || {};
        const ot = overtimeBy.get(e.id) || { cents: 0, note: null, ids: [] };
        const item = { salaryCents: cents(e.baseSalaryCents), commissionCents: c.commissionCents, bonusCents: c.bonusCents, kitCents: c.kitCents,
          otherEarningsCents: cents(k.otherEarningsCents), otherDeductionsCents: cents(k.otherDeductionsCents), reimbursementCents: claimsBy.get(e.id) || 0, overtimeCents: ot.cents };
        const p = await priceTeamItem(item, e, run, settings);
        if (!p.grossCents && !item.reimbursementCents) continue; // nothing to pay this month (no salary, commission or claims): no payslip
        await t.none(
          `insert into team_pay_items (run_id, employee_id, employee_name, role_title, rep_email, salary_cents, commission_cents, commission_churches,
             bonus_cents, kit_cents, other_earnings_cents, other_deductions_cents, gross_cents, paye_cents, uif_employee_cents, uif_employer_cents,
             sdl_cents, net_cents, commission_note, note, reimbursement_cents, overtime_cents, overtime_note, overtime_request_ids)
           values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24::uuid[])`,
          [run.id, e.id, e.fullName, e.roleTitle, e.repEmail, item.salaryCents, item.commissionCents, c.churches, item.bonusCents, item.kitCents,
           item.otherEarningsCents, item.otherDeductionsCents, p.grossCents, p.payeCents, p.uifEmployeeCents, p.uifEmployerCents, p.sdlCents, p.netCents,
           c.note, k.note || null, item.reimbursementCents, item.overtimeCents, ot.note, ot.ids]);
      }
      await t.none(`update team_pay_runs set sars_applied = $2, sdl_applied = $3, updated_at = now() where id = $1`, [run.id, settings.sarsRegistered, settings.sarsRegistered && settings.sdlEnabled]);
    });
  }
  const draftRun = async (id) => { const run = await teamRun(uuid(id)); if (!run) throw failure(404, "That pay run was not found."); if (run.status !== "DRAFT") throw failure(409, "This pay run is approved. Reopen it to change it."); return run; };

  // The team list fills itself (founder 2026-10-07: "why is it not added automatically, Sine is our sales rep and I am
  // the CEO"): every active sales rep who can sign in, and the CEO (the owner signed in), once each. A rep or the CEO
  // already on the list, even marked as left, is never added again; salary and SARS details are filled in by the owner.
  async function syncTeam(req) {
    await db.none(
      `insert into team_pay_employees (full_name, email, phone, role_title, rep_email, created_by)
       select r.full_name, lower(r.email), r.phone, 'Sales rep', lower(r.email), 'system'
       from sales_reps r
       where r.active and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
         and not exists (select 1 from team_pay_employees e where lower(e.rep_email) = lower(r.email) or lower(e.email) = lower(r.email))`);
    if (String(req.superAdmin?.superRole || "").toUpperCase() !== "OWNER") return; // the CEO line comes from the owner's own sign-in
    const ceoName = text(process.env.SUPER_ADMIN_NAME, 120) || "Mzwakhe Mzizi";
    await db.none(
      `insert into team_pay_employees (full_name, email, role_title, created_by)
       select $1, $2, 'CEO', 'system'
       where not exists (select 1 from team_pay_employees e where e.role_title = 'CEO' or lower(e.email) = $2)`,
      [ceoName, actor(req)]);
  }

  router.get(
    "/sales/team-pay",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      await syncTeam(req);
      const [settings, employees, runs, reps] = await Promise.all([
        teamSettings(),
        db.any(`select ${TEAM_EMPLOYEE_COLUMNS} from team_pay_employees order by status, full_name`),
        db.any(`select r.id, to_char(r.month, 'YYYY-MM') as month, r.status, r.pay_date as "payDate", r.paid_at as "paidAt",
                       coalesce(sum(i.gross_cents), 0)::bigint as "grossCents", coalesce(sum(i.net_cents), 0)::bigint as "netCents", count(i.id)::int as people
                from team_pay_runs r left join team_pay_items i on i.run_id = r.id group by r.id order by r.month desc limit 24`),
        db.any(`select lower(email) as email, full_name as "fullName" from sales_reps where active order by full_name`),
      ]);
      const offices = await db.any(`select id, name, kind from company_offices where closed_on is null order by (kind = 'HQ') desc, name`).catch(() => []);
      // the owner sells too, under their own login, but is not one of the sales reps (founder 2026-10-27: 'sine is the only sales rep')
      const owners = (await db.any(`select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'`).catch(() => [])).map((r) => r.email);
      res.json({ settings, employees, runs, reps, offices, owners });
    })
  );
  router.patch(
    "/sales/team-pay/settings",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const b = req.body || {};
      await db.none(
        `update team_pay_settings set employer_name = coalesce(nullif($1,''), employer_name), employer_address = nullif($2,''), paye_reference = nullif($3,''),
           uif_reference = nullif($4,''), sdl_reference = nullif($5,''), sars_registered = $6, sdl_enabled = $7, pay_day = $8, updated_by = $9,
           employer_email = nullif($10,''), employer_phone = nullif($11,''), registration_number = nullif($12,''), updated_at = now() where id = 1`,
        [text(b.employerName, 160), text(b.employerAddress, 300), text(b.payeReference, 40), text(b.uifReference, 40), text(b.sdlReference, 40),
         b.sarsRegistered === true, b.sdlEnabled === true, Math.min(31, Math.max(1, Math.trunc(Number(b.payDay) || 25))), actor(req),
         email(b.employerEmail) || "", text(b.employerPhone, 40), text(b.registrationNumber, 40)]);
      const draftsUpdated = await refreshDraftRuns();
      res.json({ settings: await teamSettings(), draftsUpdated });
    })
  );
  async function saveTeamEmployee(req, id) {
    const b = req.body || {};
    const fullName = text(b.fullName, 160);
    if (!fullName) throw failure(400, "Write the person's name.");
    const repEmail = email(b.repEmail) || null;
    if (repEmail && !(await db.oneOrNone(`select 1 from sales_reps where lower(email) = $1`, [repEmail]))) throw failure(400, "That rep is not on the sales team.");
    const values = [fullName, email(b.email) || null, text(b.phone, 40) || null, text(b.roleTitle, 120) || null, repEmail, cents(b.baseSalaryCents),
      text(b.idNumber, 20) || null, dateOrNull(b.dateOfBirth), text(b.taxNumber, 20) || null, Math.min(20, Math.max(0, Math.trunc(Number(b.medicalDependants) || 0))),
      text(b.bankName, 80) || null, text(b.bankAccountHolder, 120) || null, text(b.bankAccountNumber, 30).replace(/\s+/g, "") || null,
      text(b.bankBranchCode, 12) || null, text(b.bankAccountType, 30) || null, dateOrNull(b.startDate), dateOrNull(b.endDate),
      b.status === "LEFT" ? "LEFT" : "ACTIVE",
      /^[0-9a-f-]{36}$/i.test(String(b.officeId || "")) ? b.officeId : null, Math.min(40, Math.max(0, Number(b.annualLeaveDays) || 15)),
      text(b.address, 300) || null];
    try {
      if (!id) return await db.one(
        `insert into team_pay_employees (full_name, email, phone, role_title, rep_email, base_salary_cents, id_number, date_of_birth, tax_number, medical_dependants,
           bank_name, bank_account_holder, bank_account_number, bank_branch_code, bank_account_type, start_date, end_date, status, office_id, annual_leave_days, address, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22) returning ${TEAM_EMPLOYEE_COLUMNS}`, [...values, actor(req)]);
      const row = await db.oneOrNone(
        `update team_pay_employees set full_name=$1, email=$2, phone=$3, role_title=$4, rep_email=$5, base_salary_cents=$6, id_number=$7, date_of_birth=$8,
           tax_number=$9, medical_dependants=$10, bank_name=$11, bank_account_holder=$12, bank_account_number=$13, bank_branch_code=$14, bank_account_type=$15,
           start_date=$16, end_date=$17, status=$18, office_id=$19, annual_leave_days=$20, address=$21, updated_at=now() where id=$22 returning ${TEAM_EMPLOYEE_COLUMNS}`, [...values, id]);
      if (!row) throw failure(404, "That team member was not found.");
      return row;
    } catch (err) {
      if (err?.code === "23505") throw failure(409, "That rep is already on the team list.");
      throw err;
    }
  }
  // a draft run follows the team list: a changed salary, bank or SARS setting shows in it straight away (founder
  // 2026-10-14: 'is not changing after i changed my salary'); approved and paid runs never change
  async function refreshDraftRuns() {
    const drafts = await db.any(`select id from team_pay_runs where status = 'DRAFT'`);
    for (const d of drafts) {
      const run = await teamRun(d.id);
      if (run) await buildTeamItems(run);
    }
    return drafts.length;
  }
  router.post("/sales/team-pay/employees", requireHr, wrap(async (req, res) => { await loadActor(req); const employee = await saveTeamEmployee(req, null); const draftsUpdated = await refreshDraftRuns(); res.status(201).json({ employee, draftsUpdated }); }));
  router.patch("/sales/team-pay/employees/:id", requireHr, wrap(async (req, res) => { await loadActor(req); const employee = await saveTeamEmployee(req, uuid(req.params.id)); const draftsUpdated = await refreshDraftRuns(); res.json({ employee, draftsUpdated }); }));

  // a month's run: made once, priced from the team list and the CRM; refreshed while it is a draft
  router.post(
    "/sales/team-pay/runs",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      const month = monthStart(req.body?.month);
      const settings = await teamSettings();
      const [y, m] = month.split("-").map(Number);
      const last = new Date(Date.UTC(y, m, 0)).getUTCDate();
      const payDate = dateOrNull(req.body?.payDate) || `${month.slice(0, 8)}${String(Math.min(settings.payDay, last)).padStart(2, "0")}`;
      await syncLeads({ force: true }).catch(() => {}); // a commission that cleared a moment ago belongs in the run
      const existing = await db.oneOrNone(`select id from team_pay_runs where month = $1::date`, [month]);
      if (existing) throw failure(409, "There is already a pay run for that month.");
      const row = await db.one(`insert into team_pay_runs (month, commission_month, pay_date, created_by) values ($1::date, $2::date, $3::date, $4) returning id`,
        [month, prevMonth(month.slice(0, 7)), payDate, actor(req)]);
      await buildTeamItems(await teamRun(row.id));
      res.status(201).json({ run: await teamRunWithItems(row.id) });
    })
  );
  // opening a draft brings it up to date with the team list first (founder 2026-10-14: 'in october nothing is approved
  // but 60k still there'): a draft never shows a salary the team record no longer has
  router.get("/sales/team-pay/runs/:id", requireHr, wrap(async (req, res) => {
    await loadActor(req);
    const id = uuid(req.params.id);
    const draft = await teamRun(id);
    if (draft?.status === "DRAFT") await buildTeamItems(draft);
    res.json({ run: await teamRunWithItems(id) });
  }));
  router.post(
    "/sales/team-pay/runs/:id/refresh",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      const run = await draftRun(req.params.id);
      await syncLeads({ force: true }).catch(() => {});
      await buildTeamItems(run);
      res.json({ run: await teamRunWithItems(run.id) });
    })
  );
  router.patch(
    "/sales/team-pay/items/:id",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      const item = await db.oneOrNone(`select ${TEAM_ITEM_COLUMNS} from team_pay_items where id = $1`, [uuid(req.params.id)]);
      if (!item) throw failure(404, "That line was not found.");
      const run = await draftRun(item.runId);
      const b = req.body || {};
      const next = { ...item, otherEarningsCents: cents(b.otherEarningsCents), otherDeductionsCents: cents(b.otherDeductionsCents), reimbursementCents: cents(item.reimbursementCents) };
      const employee = item.employeeId ? await db.oneOrNone(`select ${TEAM_EMPLOYEE_COLUMNS} from team_pay_employees where id = $1`, [item.employeeId]) : null;
      const p = await priceTeamItem(next, employee, run, await teamSettings());
      await db.none(
        `update team_pay_items set other_earnings_cents=$2, other_deductions_cents=$3, gross_cents=$4, paye_cents=$5, uif_employee_cents=$6, uif_employer_cents=$7,
           sdl_cents=$8, net_cents=$9, note=nullif($10,''), updated_at=now() where id=$1`,
        [item.id, next.otherEarningsCents, next.otherDeductionsCents, p.grossCents, p.payeCents, p.uifEmployeeCents, p.uifEmployerCents, p.sdlCents, p.netCents, text(b.note, 300)]);
      res.json({ run: await teamRunWithItems(run.id) });
    })
  );
  // payslips as a PDF (founder 2026-10-14: 'payslip format is not professional and we want to send them via email
  // also'): one page a person, with the year to date of the tax year (approved and paid runs up to this month)
  async function teamPayslips(runId, itemIds = null) {
    const run = await teamRunWithItems(uuid(runId));
    const items = Array.isArray(itemIds) && itemIds.length ? run.items.filter((i) => itemIds.includes(i.id)) : run.items;
    const settings = await teamSettings();
    const ids = [...new Set(items.map((i) => i.employeeId).filter(Boolean))];
    const employees = {};
    if (ids.length) (await db.any(`select ${TEAM_EMPLOYEE_COLUMNS} from team_pay_employees where id = any($1::uuid[])`, [ids])).forEach((e) => { employees[e.id] = e; });
    const tax = taxYearOf(run.month);
    const ytd = {};
    if (ids.length) {
      const rows = await db.any(
        `select i.employee_id as "employeeId", sum(i.gross_cents)::bigint as g, sum(i.paye_cents)::bigint as p, sum(i.uif_employee_cents)::bigint as u, sum(i.net_cents)::bigint as n
           from team_pay_items i join team_pay_runs r on r.id = i.run_id
          where i.employee_id = any($1::uuid[]) and r.month >= $2::date and r.month <= $3::date and (r.status in ('APPROVED', 'PAID') or r.id = $4)
          group by 1`,
        [ids, `${tax.start}-01`, `${run.month}-01`, run.id]
      );
      rows.forEach((r) => { ytd[r.employeeId] = { grossCents: Number(r.g), payeCents: Number(r.p), uifEmployeeCents: Number(r.u), netCents: Number(r.n) }; });
    }
    return { run, items, settings, employees, ytd };
  }
  router.get(
    "/sales/team-pay/runs/:id/payslips.pdf",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      const only = String(req.query?.items || "").split(",").map((v) => v.trim()).filter((v) => /^[0-9a-f-]{36}$/i.test(v));
      const data = await teamPayslips(req.params.id, only);
      const pdf = await buildTeamPayslipsPdf(data);
      const name = data.items.length === 1 ? payslipFileName(data.run, data.items[0]) : `Payslips-${data.run.month}.pdf`;
      res.setHeader("Content-Type", "application/pdf");
      res.setHeader("Content-Disposition", `inline; filename="${name}"`);
      res.setHeader("Cache-Control", "no-store");
      res.send(pdf);
    })
  );
  // each person gets their own payslip by email, as a PDF; only once the run is approved, so the figures are final
  router.post(
    "/sales/team-pay/runs/:id/email-payslips",
    requireHr,
    wrap(async (req, res) => {
      await loadActor(req);
      const only = Array.isArray(req.body?.itemIds) ? req.body.itemIds.filter((v) => /^[0-9a-f-]{36}$/i.test(String(v))) : null;
      const data = await teamPayslips(req.params.id, only);
      if (!["APPROVED", "PAID"].includes(data.run.status)) throw failure(409, "Approve the run first, so the payslips are final before they are sent.");
      const month = new Date(`${data.run.month}-01T12:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" });
      const employer = data.settings.employerName || "Churpay (Pty) Ltd";
      const sent = [];
      const skipped = [];
      for (const item of data.items) {
        const emp = data.employees[item.employeeId] || {};
        const to = String(emp.email || "").trim().toLowerCase();
        if (!to) { skipped.push({ name: item.employeeName, reason: "No email address on their team record" }); continue; }
        const pdf = await buildTeamPayslipsPdf({ ...data, items: [item] });
        const mail = buildBrandedInfoEmail({
          subject: `Your payslip for ${month}`,
          recipientName: String(item.employeeName || "").split(" ")[0] || "there",
          headline: "Your payslip",
          intro: `Your ${employer} payslip for ${month} is attached as a PDF.`,
          statusPill: "Payslip",
          details: [["Month", month], ["Pay date", new Date(`${String(data.run.payDate).slice(0, 10)}T12:00:00Z`).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" })]],
          notes: ["Keep it for your tax records.", "Reply to this email if anything on it looks wrong."],
        });
        try {
          const delivery = await sendEmail({
            to, ...mail, fromName: employer.replace(/\s*\(Pty\)\s*Ltd\.?/i, "") + " payroll", replyTo: actor(req) || null,
            idempotencyKey: `payslip-${item.id}-${Date.now()}`,
            attachments: [{ filename: payslipFileName(data.run, item), content: pdf }],
          });
          // a failed send falls back to the log; that is not a payslip in their inbox
          if (delivery?.provider === "log" && delivery?.detail !== "test address, not sent") throw new Error("email not delivered");
          await db.none("update team_pay_items set payslip_emailed_at = now(), payslip_emailed_to = $2 where id = $1", [item.id, to]);
          sent.push({ name: item.employeeName, to });
        } catch (err) {
          skipped.push({ name: item.employeeName, reason: "The email could not be sent. Try again." });
          console.error("[team-pay] payslip email failed", err?.message || err);
        }
      }
      res.json({ sent, skipped, run: await teamRunWithItems(data.run.id) });
    })
  );
  router.post(
    "/sales/team-pay/runs/:id/approve",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const run = await draftRun(req.params.id);
      const n = await db.one(`select count(*)::int as n from team_pay_items where run_id = $1`, [run.id]);
      if (!n.n) throw failure(400, "Add the team first: there is nobody to pay in this run.");
      await db.none(`update team_pay_runs set status = 'APPROVED', approved_by = $2, approved_at = now(), updated_at = now() where id = $1`, [run.id, actor(req)]);
      res.json({ run: await teamRunWithItems(run.id) });
    })
  );
  router.post(
    "/sales/team-pay/runs/:id/reopen",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const run = await teamRun(uuid(req.params.id));
      if (!run) throw failure(404, "That pay run was not found.");
      if (run.status !== "APPROVED") throw failure(409, run.status === "PAID" ? "A paid run cannot be reopened." : "This run is already a draft.");
      await db.none(`update team_pay_runs set status = 'DRAFT', approved_by = null, approved_at = null, updated_at = now() where id = $1`, [run.id]);
      res.json({ run: await teamRunWithItems(run.id) });
    })
  );
  // paid: the run is final, and each rep's CRM commission month in it is marked paid so it is never paid twice
  router.post(
    "/sales/team-pay/runs/:id/paid",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const run = await teamRunWithItems(uuid(req.params.id));
      if (run.status !== "APPROVED") throw failure(409, run.status === "PAID" ? "This run is already marked paid." : "Approve the run before marking it paid.");
      const monthLabel = new Date(`${run.month}-01T12:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" });
      await db.tx(async (t) => {
        for (const item of run.items) {
          if (!item.repEmail || !(Number(item.commissionCents) + Number(item.bonusCents) + Number(item.kitCents))) continue;
          const st = await commissionStatement(item.repEmail, `${run.commissionMonth}-01`);
          if (st.paid || (!st.rows.length && !st.hardware.length)) continue;
          await t.none(
            `insert into sales_commission_statements (rep_email, month, churches, commission_cents, bonus_cents, hardware_cents, note, paid_by)
             values ($1, $2::date, $3, $4, $5, $6, $7, $8) on conflict do nothing`,
            [item.repEmail, `${run.commissionMonth}-01`, st.churches, item.commissionCents, item.bonusCents, item.kitCents, `Paid in the ${monthLabel} team pay run`, actor(req)]);
          await t.none(`update sales_commissions set status = 'PAID', paid_at = now(), paid_by = $2 where id = any($1::uuid[]) and status = 'EARNED'`, [st.rows.filter((r) => !r.reversal).map((r) => r.id), actor(req)]);
          await t.none(`update sales_hardware_sales set commission_status = 'PAID', commission_paid_at = now(), commission_paid_by = $2 where id = any($1::uuid[])`, [st.hardware.map((r) => r.id), actor(req)]);
        }
        // the extra hours paid in this run are marked paid
        const otIds = run.items.flatMap((i) => (Number(i.overtimeCents) > 0 && Array.isArray(i.overtimeRequestIds) ? i.overtimeRequestIds : []));
        if (otIds.length) await t.none(`update team_extra_hours set paid_run_id = $2 where id = any($1::uuid[]) and paid_run_id is null`, [otIds, run.id]);
        // the claims refunded in this run are paid
        const refunded = run.items.filter((i) => Number(i.reimbursementCents) > 0 && i.employeeId).map((i) => i.employeeId);
        if (refunded.length) await t.none(`update team_expense_claims set status = 'PAID', paid_run_id = $2 where status = 'APPROVED' and paid_run_id is null and employee_id = any($1::uuid[])`, [refunded, run.id]);
        await t.none(`update team_pay_runs set status = 'PAID', paid_by = $2, paid_at = now(), updated_at = now() where id = $1`, [run.id, actor(req)]);
      });
      res.json({ run: await teamRunWithItems(run.id) });
    })
  );
  router.delete(
    "/sales/team-pay/runs/:id",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const run = await draftRun(req.params.id);
      await db.none(`delete from team_pay_runs where id = $1 and status = 'DRAFT'`, [run.id]);
      res.json({ ok: true });
    })
  );

  return router;
}
