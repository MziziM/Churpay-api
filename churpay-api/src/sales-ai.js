// AI in the CRM (founder 2026-10-19: 'how can we add ai in our crm' → 'build all'). Seven helpers, all on the model and
// key CHUR AI already uses (OpenAI Responses API), each recorded in chur_ai_usage so the owner sees what it costs:
//   1 call notes   a rep's rough words → the entry, its next step and date, promising, size, interest (the rep saves)
//   2 brief        one paragraph before a call: what was said, what they care about, the plan that fits, what next
//   3 message      a WhatsApp or email for this church, in English, isiZulu, Sesotho or Afrikaans (the rep sends)
//   4 reply        what a church's reply means and the step it asks for
//   5 ask          a question about the pipeline in plain words, answered from the leads this person can see
//   6 coaching     the month's objections, what worked, and one thing for each rep
//   7 warmth       the notes' say in the promising score, −10 to +15, with the reason
// Rules: the AI suggests and a person confirms; nothing is sent or changed by it alone. Only CRM data goes to it
// (church names, contacts at churches, the reps' notes), never members' details from the church app.
import { recordChurAiUsage, CHUR_AI_MODEL } from "./routes.ai.js";

const RESPONSES_URL = "https://api.openai.com/v1/responses";
const TZ = "Africa/Johannesburg";
export const DAILY_LIMIT = 300; // answers a person a day across the CRM's helpers
export const ACTIONS = ["Called", "No answer", "Left voicemail", "WhatsApp sent", "WhatsApp reply received", "Email sent", "Email reply received",
  "Church visited", "Demo booked", "Demo done", "Note"];
const SIZES = ["SMALL", "MEDIUM", "LARGE"];
const INTERESTS = ["STARTER", "GROWTH", "CHURCH_PLUS", "UNSURE"];
export const LANGUAGES = { en: "English", zu: "isiZulu", st: "Sesotho", af: "Afrikaans" };
export const PURPOSES = {
  hello: "a first hello: who the rep is, that Churpay is a giving app and church software for South African churches, and ask for a short call or visit",
  follow: "a follow-up on the last conversation, picking up exactly where it ended",
  demo_reminder: "a reminder of the booked demo, its date and time",
  thanks: "a thank-you after the demo that answers what they asked and gives the next step",
  signup: "the sign-up link and an offer to fill it in together",
  answer: "an answer to the church's last question or objection",
  checkin: "a friendly check-in with a church that has gone quiet, without pressure",
};

export function salesAiOn(env = process.env) {
  return Boolean(String(env.OPENAI_API_KEY || "").trim()) && !/^(1|true|yes|on)$/i.test(String(env.SALES_AI_OFF || ""));
}
const err = (status, message) => Object.assign(new Error(message), { status });
const clip = (v, n) => (v == null ? "" : String(v).replace(/\s+/g, " ").trim().slice(0, n));
const outputText = (data) => (Array.isArray(data?.output) ? data.output : [])
  .filter((o) => o?.type === "message" && Array.isArray(o.content)).flatMap((o) => o.content)
  .filter((c) => c?.type === "output_text" && typeof c.text === "string").map((c) => c.text).join("").trim();

export function todayLine(now = new Date()) {
  return `Today is ${now.toLocaleString("en-ZA", { timeZone: TZ, weekday: "long", day: "numeric", month: "long", year: "numeric", hour: "2-digit", minute: "2-digit", hour12: false })} in South Africa (SAST, UTC+2).`;
}
/** "2026-11-04T10:00" in church time → an ISO instant; anything else → null */
export function sastToIso(local) {
  const m = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})/.exec(String(local || ""));
  if (!m) return null;
  const d = new Date(`${m[1]}T${m[2]}:${m[3]}:00+02:00`);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

/** One call to the model. With a schema the answer is parsed JSON, else plain text. */
export async function askModel(db, { instructions, input, schema = null, name = "answer", surface, actor, maxTokens = 700, effort = "low", fetchImpl = fetch, env = process.env }) {
  if (!salesAiOn(env)) throw err(503, "The CRM's AI is not switched on.");
  if (actor) {
    const used = await db.one(`select count(*)::int as n from chur_ai_usage where actor = $1 and surface like 'crm_%' and created_at >= date_trunc('day', now() at time zone '${TZ}') at time zone '${TZ}'`, [actor]).catch(() => ({ n: 0 }));
    if (used.n >= DAILY_LIMIT) throw err(429, `You have used the AI ${DAILY_LIMIT} times today. It is back tomorrow.`);
  }
  // one quiet retry when OpenAI has a passing fault (5xx or a dropped connection); every failure says why in the log
  // (2026-10-21: two briefs answered 502 with nothing logged)
  for (let attempt = 1; ; attempt += 1) {
    try { return await askModelOnce({ instructions, input, schema, name, surface, actor, maxTokens, effort, fetchImpl, env, db }); }
    catch (e) {
      const last = attempt >= 2 || !(e?.status >= 500 || e?.retryable);
      // only a failure that is not tried again reaches the owner's alerts (2026-10-26: Monday's review alerted on a first try that the retry fixed)
      (last ? console.error : console.warn)(`[sales-ai] ${surface} attempt ${attempt}: ${e?.status || ""} ${e?.message || e}${e?.detail ? ` · ${e.detail}` : ""}`);
      if (last) throw e;
      await new Promise((r) => setTimeout(r, 800));
    }
  }
}
async function askModelOnce({ instructions, input, schema, name, surface, actor, maxTokens, effort, fetchImpl, env, db }) {
  const controller = new AbortController(); const timer = setTimeout(() => controller.abort(), 45000);
  try {
    const res = await fetchImpl(RESPONSES_URL, {
      method: "POST",
      headers: { Authorization: `Bearer ${String(env.OPENAI_API_KEY).trim()}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        model: CHUR_AI_MODEL, instructions, input,
        ...(schema ? { text: { format: { type: "json_schema", name, schema, strict: true } } } : { text: { verbosity: "low" } }),
        reasoning: { effort }, max_output_tokens: maxTokens, store: false,
        safety_identifier: "churpay-crm", metadata: { product: "chur_ai", surface },
      }),
      signal: controller.signal,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw Object.assign(err(res.status === 429 ? 429 : 502, res.status === 429 ? "The AI is busy. Try again in a minute." : "The AI could not answer right now."),
      { detail: `OpenAI ${res.status} ${String(data?.error?.type || "")} ${String(data?.error?.message || "").slice(0, 200)}`.trim(), retryable: res.status >= 500 });
    await recordChurAiUsage({ churchId: null, actor, surface, model: data.model, usage: data?.usage }, db).catch(() => {});
    const out = outputText(data);
    if (!out) throw Object.assign(err(502, "The AI gave no answer. Try again."), { detail: `status ${data?.status || "?"} ${JSON.stringify(data?.incomplete_details || "")}`, retryable: true });
    if (!schema) return out;
    try { return JSON.parse(out); } catch { throw err(502, "The AI's answer could not be read. Try again."); }
  } catch (e) {
    if (e?.name === "AbortError") throw Object.assign(err(504, "The AI took too long. Try again."), { detail: "no answer in 45 s" });
    if (!e?.status) throw Object.assign(err(502, "The AI could not answer right now."), { detail: String(e?.message || e).slice(0, 200), retryable: true });
    throw e;
  } finally { clearTimeout(timer); }
}

const BASE = "You help the sales team of Churpay, a South African company: a giving app (members give by card, in the app or by QR) "
  + "and church software (members, attendance, kids check-in, finance, Section 18A certificates) for churches. Reps call, WhatsApp, visit and demo churches. "
  + "Write plain, warm South African English (or the language asked). Never invent facts, prices, fees, dates or names that are not in the data. ";

/** The church as the AI sees it: the lead, the people at the church, and its history (newest last). No members' data. */
export async function leadContext(db, leadId, { activities = 30 } = {}) {
  const lead = await db.one(
    `select l.id, l.church_name, l.contact_name, l.contact_role, l.phone, l.email, l.area, l.town, l.city, l.province, l.size_band, l.interest, l.stage,
            l.source, l.source_detail, l.next_step, l.next_step_at, l.lost_reason, l.no_answer_count, l.postponed_count, l.promising_at,
            l.current_system, l.decision_maker, coalesce(r.full_name, l.owner_email) as rep
       from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email) where l.id = $1`, [leadId]);
  const people = await db.any(`select full_name, role from sales_lead_contacts where lead_id = $1 order by created_at limit 8`, [leadId]).catch(() => []);
  const acts = await db.any(
    `select a.created_at, a.kind, a.outcome, a.note, coalesce(r.full_name, a.actor_email) as who
       from sales_activities a left join sales_reps r on lower(r.email) = lower(a.actor_email)
      where a.lead_id = $1 order by a.created_at desc limit $2`, [leadId, activities]);
  const when = (d) => (d ? new Date(d).toLocaleString("en-ZA", { timeZone: TZ, day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit", hour12: false }) : "");
  const lines = [
    `Church: ${lead.church_name}`,
    lead.contact_name ? `Contact: ${lead.contact_name}${lead.contact_role ? ` (${lead.contact_role})` : ""}` : "Contact: not known yet",
    people.length ? `Other people: ${people.map((p) => `${p.full_name}${p.role ? ` (${p.role})` : ""}`).join(", ")}` : "",
    `Where: ${[lead.town || lead.area, lead.city, lead.province].filter(Boolean).join(", ") || "not known"}`,
    `Stage: ${lead.stage}. Size: ${lead.size_band || "not known"}. Plan interest: ${lead.interest || "UNSURE"}. Came in by: ${lead.source}${lead.source_detail ? ` (${clip(lead.source_detail, 80)})` : ""}.`,
    `Rep: ${lead.rep || "nobody yet"}. Next step: ${lead.next_step || "none"}${lead.next_step_at ? ` on ${when(lead.next_step_at)}` : ""}.`,
    lead.current_system ? `What they use now: ${clip(lead.current_system, 120)}.` : "",
    lead.decision_maker ? `Who decides: ${clip(lead.decision_maker, 160)}.` : "",
    lead.no_answer_count ? `Unanswered tries in a row: ${lead.no_answer_count}.` : "",
    lead.postponed_count ? `Demo moved ${lead.postponed_count} time(s).` : "",
    lead.lost_reason ? `Lost because: ${clip(lead.lost_reason, 200)}` : "",
    "History (oldest first):",
    ...acts.reverse().map((a) => `- ${when(a.created_at)} · ${a.kind}${a.outcome ? `/${a.outcome}` : ""} · ${String(a.who || "").split(" ")[0]}: ${clip(a.note, 500) || "(no note)"}`),
  ].filter(Boolean);
  return { lead, text: lines.join("\n"), activityCount: acts.length };
}

// ---- 1 call notes ---------------------------------------------------------------------------------------------------
export const NOTE_SCHEMA = {
  type: "object", additionalProperties: false,
  required: ["action", "note", "nextStep", "nextStepAt", "promising", "sizeBand", "interest", "unsure"],
  properties: {
    action: { type: "string", enum: ACTIONS, description: "What the rep did, the closest one" },
    note: { type: "string", description: "The rep's words tidied into one or two clear sentences, nothing added" },
    nextStep: { type: ["string", "null"], description: "What happens next, short, starting with a verb, e.g. 'Demo' or 'Call the treasurer'" },
    nextStepAt: { type: ["string", "null"], description: "When, as YYYY-MM-DDTHH:MM in South African time; a weekday at 10:00 if only a day was said; null if no time was said" },
    promising: { type: "boolean", description: "True only when the church showed clear interest (wants a demo, asked to sign up, budget agreed)" },
    sizeBand: { type: ["string", "null"], enum: [...SIZES, null], description: "SMALL under 100 members, MEDIUM 100–499, LARGE 500+, only if a number or size was said" },
    interest: { type: ["string", "null"], enum: [...INTERESTS, null], description: "Only if a plan was mentioned" },
    unsure: { type: ["string", "null"], description: "One short sentence on anything unclear, else null" },
  },
};
export async function readCallNote(db, { leadId, words, actor, now = new Date(), fetchImpl }) {
  const said = clip(words, 1500);
  if (said.length < 3) throw err(400, "Write what happened first.");
  const ctx = await leadContext(db, leadId, { activities: 8 });
  const r = await askModel(db, {
    surface: "crm_note", actor, schema: NOTE_SCHEMA, name: "call_note", fetchImpl, maxTokens: 500,
    instructions: `${BASE}A rep typed a rough note about what just happened with a church. Turn it into the CRM entry. Keep the rep's meaning; do not add anything. ${todayLine(now)} Dates like 'the 4th' mean the next one to come; 'next week' means Monday of next week.`,
    input: `THE CHURCH\n${ctx.text}\n\nTHE REP'S NOTE\n${said}`,
  });
  return {
    action: ACTIONS.includes(r.action) ? r.action : "Note",
    note: clip(r.note, 2000) || said,
    nextStep: clip(r.nextStep, 200) || null,
    nextStepAt: sastToIso(r.nextStepAt),
    promising: r.promising === true,
    sizeBand: SIZES.includes(r.sizeBand) ? r.sizeBand : null,
    interest: INTERESTS.includes(r.interest) ? r.interest : null,
    unsure: clip(r.unsure, 300) || null,
  };
}

// ---- 2 brief ------------------------------------------------------------------------------------------------------
export async function writeBrief(db, { leadId, actor, fetchImpl }) {
  const ctx = await leadContext(db, leadId);
  if (!ctx.activityCount) return { brief: null, empty: true };
  const brief = await askModel(db, {
    surface: "crm_brief", actor, fetchImpl, maxTokens: 400,
    instructions: `${BASE}Write a brief for the rep about to contact this church, speaking to them as "you": what was said so far, what they care about or worry about, which plan fits their size if known (Starter up to 99 members, Growth 100–499, Church+ 500+), and the best next move. At most 70 words, one paragraph, no headings, no lists.`,
    input: ctx.text,
  });
  const text = clip(brief, 700);
  await db.none(`update sales_leads set ai_brief = $2, ai_brief_at = now() where id = $1`, [leadId, text]);
  return { brief: text, at: new Date().toISOString() };
}

// ---- 3 message ----------------------------------------------------------------------------------------------------
export const MESSAGE_SCHEMA = {
  type: "object", additionalProperties: false, required: ["subject", "body"],
  properties: { subject: { type: ["string", "null"], description: "Email subject, short; null for WhatsApp" }, body: { type: "string" } },
};
export async function writeMessage(db, { leadId, channel, purpose, language, extra, repName, signupLink, actor, now = new Date(), fetchImpl }) {
  const ctx = await leadContext(db, leadId, { activities: 15 });
  const lang = LANGUAGES[language] || LANGUAGES.en;
  const what = PURPOSES[purpose] || PURPOSES.follow;
  const isMail = channel === "EMAIL";
  const r = await askModel(db, {
    surface: "crm_message", actor, schema: MESSAGE_SCHEMA, name: "message", fetchImpl, maxTokens: 700,
    instructions: `${BASE}Write ${isMail ? "an email" : "a WhatsApp message"} from the rep to the church, in ${lang}. It is ${what}. `
      + `Greet the contact by name and title if known (e.g. Pastor Mokoena). ${isMail ? "Up to 140 words, short paragraphs, sign off with the rep's name." : "Up to 70 words, friendly, no long paragraphs, end with the rep's first name."} `
      + `Do not state prices or fees. ${signupLink ? `If the sign-up link fits, use exactly: ${signupLink}` : "Do not invent links."} ${todayLine(now)}`,
    input: `THE CHURCH\n${ctx.text}\n\nTHE REP: ${repName || "the rep"}${extra ? `\n\nTHE REP ALSO WANTS: ${clip(extra, 400)}` : ""}`,
  });
  return { subject: isMail ? clip(r.subject, 140) || "" : "", body: String(r.body || "").trim().slice(0, 2500) };
}

// ---- 4 reply ------------------------------------------------------------------------------------------------------
export const REPLY_SCHEMA = {
  type: "object", additionalProperties: false, required: ["meaning", "action", "nextStep", "nextStepAt"],
  properties: {
    meaning: { type: "string", description: "What the church means, one short sentence, e.g. 'Wants the demo Thursday 10:00; the treasurer will join'" },
    action: { type: ["string", "null"], enum: ["Demo booked", "Called", "WhatsApp sent", "Email sent", "Note", null], description: "What the rep should log next if the reply asks for something, else null" },
    nextStep: { type: ["string", "null"] },
    nextStepAt: { type: ["string", "null"], description: "YYYY-MM-DDTHH:MM South African time, or null" },
  },
};
export async function readReply(db, { activityId, leadId, actor, now = new Date(), fetchImpl }) {
  const a = await db.oneOrNone(`select id, kind, outcome, note, chat, created_at from sales_activities where id = $1 and lead_id = $2`, [activityId, leadId]);
  if (!a) throw err(404, "That entry was not found.");
  const chatText = Array.isArray(a.chat) ? a.chat.map((m) => `${m.from === "CHURCH" ? "Church" : "Rep"}: ${clip(m.text, 600)}`).join("\n") : "";
  const replyText = [chatText, clip(a.note, 2000)].filter(Boolean).join("\n");
  if (!replyText) throw err(422, "This entry has no words to read.");
  const ctx = await leadContext(db, leadId, { activities: 10 });
  const r = await askModel(db, {
    surface: "crm_reply", actor, schema: REPLY_SCHEMA, name: "reply", fetchImpl, maxTokens: 400,
    instructions: `${BASE}A church replied. Say what they mean and what the rep should do. ${todayLine(now)} 'Thursday' means the next Thursday to come.`,
    input: `THE CHURCH\n${ctx.text}\n\nTHE REPLY (${new Date(a.created_at).toISOString().slice(0, 10)})\n${replyText}`,
  });
  const read = { meaning: clip(r.meaning, 300), action: r.action || null, nextStep: clip(r.nextStep, 200) || null, nextStepAt: sastToIso(r.nextStepAt), at: new Date().toISOString() };
  await db.none(`update sales_activities set ai_read = $2::jsonb where id = $1`, [a.id, JSON.stringify(read)]);
  return read;
}

// ---- 5 ask --------------------------------------------------------------------------------------------------------
/** leads → one compact line each, the data the answer is written from */
export function pipelineLines(rows) {
  const d = (v) => (v ? new Date(v).toISOString().slice(0, 10) : "");
  return rows.map((l) => [l.church_name, l.rep || "no rep", l.stage, [l.town || l.area, l.city, l.province].filter(Boolean).join("/"), l.source, l.size_band || "",
    `added ${d(l.created_at)}`, l.demo_at ? `demo ${d(l.demo_at)}` : "", l.won_at ? `won ${d(l.won_at)}` : "", l.lost_at ? `lost ${d(l.lost_at)}: ${clip(l.lost_reason, 60)}` : "",
    l.last_activity_at ? `last ${d(l.last_activity_at)}` : "never contacted", l.next_step ? `next: ${clip(l.next_step, 50)} ${d(l.next_step_at)}` : "", l.promising_at ? "marked promising" : "",
    l.last_note ? `last note: ${clip(l.last_note, 120)}` : ""].filter(Boolean).join(" | "));
}
export async function askPipeline(db, { question, scopeSql, params, actor, isRep, now = new Date(), fetchImpl }) {
  const q = clip(question, 600);
  if (q.length < 4) throw err(400, "Ask a question first.");
  const rows = await db.any(
    `select l.church_name, coalesce(r.full_name, l.owner_email) as rep, l.stage, l.town, l.area, l.city, l.province, l.source, l.size_band, l.created_at, l.won_at, l.lost_at, l.lost_reason,
            l.last_activity_at, l.next_step, l.next_step_at, l.promising_at,
            (select max(a.created_at) from sales_activities a where a.lead_id = l.id and (a.kind = 'DEMO' or a.outcome = 'BOOKED')) as demo_at,
            (select a.note from sales_activities a where a.lead_id = l.id and a.note is not null order by a.created_at desc limit 1) as last_note
       from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)
      where ${scopeSql} order by l.created_at desc limit 900`, params);
  const answer = await askModel(db, {
    surface: "crm_ask", actor, fetchImpl, maxTokens: 900, effort: "medium",
    instructions: `${BASE}Answer the question from the pipeline data only (one line a church: name | rep | stage | place | source | size | dates | last contact | next step | notes). `
      + `Name the churches when there are up to 15, with the detail that answers the question; count them when there are more. If the data cannot answer it, say so plainly and what is missing. `
      + `Short sentences, no tables, no markdown headings. ${isRep ? "These are only this rep's churches." : "These are all the team's churches."} ${todayLine(now)}`,
    input: `PIPELINE (${rows.length} churches)\n${pipelineLines(rows).join("\n")}\n\nQUESTION\n${q}`,
  });
  return { answer: String(answer).replace(/\n{3,}/g, "\n\n").trim().slice(0, 4000), churches: rows.length };
}

// ---- 8 voice to text (founder 2026-10-25: notes on 38% of contacts; "a microphone button, a voice note becomes written
// text by itself"): the rep speaks, the words land in the note box for them to check and save ------------------------
export const TRANSCRIBE_URL = "https://api.openai.com/v1/audio/transcriptions";
export const TRANSCRIBE_MODEL = "gpt-4o-mini-transcribe";
export async function transcribeVoice(db, { audio, actor, churchNames = [], fetchImpl = fetch, env = process.env }) {
  if (!salesAiOn(env)) throw err(503, "The CRM's AI is not switched on.");
  const m = /^data:(audio\/[a-z0-9.+-]+)(?:;[^,]*)?;base64,(.+)$/i.exec(String(audio || ""));
  if (!m) throw err(400, "Record the note first.");
  const bytes = Buffer.from(m[2], "base64");
  if (bytes.length < 800) throw err(422, "That recording is too short.");
  if (bytes.length > 8 * 1024 * 1024) throw err(413, "Keep the voice note under about five minutes.");
  if (actor) {
    const used = await db.one(`select count(*)::int as n from chur_ai_usage where actor = $1 and surface like 'crm_%' and created_at >= date_trunc('day', now() at time zone '${TZ}') at time zone '${TZ}'`, [actor]).catch(() => ({ n: 0 }));
    if (used.n >= DAILY_LIMIT) throw err(429, `You have used the AI ${DAILY_LIMIT} times today. It is back tomorrow.`);
  }
  const ext = m[1].includes("mp4") || m[1].includes("m4a") || m[1].includes("aac") ? "m4a" : m[1].includes("ogg") ? "ogg" : m[1].includes("wav") ? "wav" : m[1].includes("mpeg") ? "mp3" : "webm";
  const form = new FormData();
  form.append("file", new Blob([bytes], { type: m[1].split(";")[0] }), `note.${ext}`);
  form.append("model", TRANSCRIBE_MODEL);
  form.append("prompt", `A Churpay sales rep's note after speaking to a South African church${churchNames.length ? ` (${churchNames.slice(0, 3).join(", ")})` : ""}. English, isiZulu, Sesotho or Afrikaans.`);
  const res = await fetchImpl(TRANSCRIBE_URL, { method: "POST", headers: { Authorization: `Bearer ${String(env.OPENAI_API_KEY).trim()}` }, body: form });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    console.error(`[sales-ai] crm_transcribe: ${res.status} · OpenAI ${clip(data?.error?.message || "", 200)}`);
    throw err(502, "The voice note could not be read just now. Type it, or try again.");
  }
  await recordChurAiUsage({ churchId: null, actor, surface: "crm_transcribe", model: TRANSCRIBE_MODEL, usage: data?.usage }, db).catch(() => {});
  const text = clip(data?.text, 2000);
  if (!text) throw err(422, "Nothing could be heard in that recording.");
  return { text };
}

// ---- 6 coaching ---------------------------------------------------------------------------------------------------
export const COACHING_SCHEMA = {
  type: "object", additionalProperties: false, required: ["summary", "objections", "worked", "reps"],
  properties: {
    summary: { type: "string", description: "Two sentences on the month" },
    objections: { type: "array", maxItems: 6, items: { type: "object", additionalProperties: false, required: ["text", "churches", "answer"], properties: {
      text: { type: "string", description: "The objection in a few words" }, churches: { type: "integer", description: "How many churches raised it" },
      answer: { type: "string", description: "The best answer, from what worked in the notes; empty if none found" } } } },
    worked: { type: "array", maxItems: 5, items: { type: "string", description: "Something that moved churches forward, one sentence" } },
    reps: { type: "array", maxItems: 20, items: { type: "object", additionalProperties: false, required: ["name", "strength", "focus"], properties: {
      name: { type: "string" }, strength: { type: "string", description: "What they do well, one sentence" }, focus: { type: "string", description: "The one thing to work on, one sentence" } } } },
  },
};
export async function writeCoaching(db, { month, repEmail = null, actor, fetchImpl }) {
  if (!/^\d{4}-\d{2}$/.test(String(month || ""))) throw err(400, "Choose a month.");
  const from = `${month}-01T00:00:00+02:00`;
  const p = [from]; let mine = "";
  if (repEmail) { p.push(String(repEmail).toLowerCase()); mine = `and lower(a.actor_email) = $2`; }
  const notes = await db.any(
    `select coalesce(r.full_name, a.actor_email) as rep, l.church_name, l.stage, a.kind, a.outcome, a.note, a.created_at
       from sales_activities a join sales_leads l on l.id = a.lead_id left join sales_reps r on lower(r.email) = lower(a.actor_email)
      where a.created_at >= $1::timestamptz and a.created_at < $1::timestamptz + interval '1 month' and coalesce(a.actor_email, '') <> 'system'
        and a.note is not null ${mine} order by a.created_at limit 600`, p);
  const lost = await db.any(
    `select l.church_name, l.lost_category, l.lost_reason from sales_leads l where l.stage = 'LOST' and l.lost_at >= $1::timestamptz and l.lost_at < $1::timestamptz + interval '1 month'
       ${repEmail ? "and lower(l.owner_email) = $2" : ""} limit 200`, p);
  if (!notes.length && !lost.length) throw err(422, "Nothing was logged that month yet.");
  // the people coached are the sales reps (the owner's own entries count as notes, not as a rep to coach)
  const reps = (await db.any(`select coalesce(r.full_name, c.email) as name from super_admin_credentials c left join sales_reps r on lower(r.email) = lower(c.email)
     where upper(coalesce(c.super_role, '')) = 'SALES' ${repEmail ? "and lower(c.email) = $1" : ""} order by 1`, repEmail ? [String(repEmail).toLowerCase()] : [])).map((r) => r.name);
  const r = await askModel(db, {
    surface: "crm_coaching", actor, schema: COACHING_SCHEMA, name: "coaching", fetchImpl, maxTokens: 1600, effort: "medium",
    instructions: `${BASE}You coach the sales team. From the month's notes and lost reasons, find the objections churches raised (with how many churches), the answers and moves that worked, and for each sales rep listed (and only them) one strength and one thing to work on. Be specific to the notes; no generic sales advice.`,
    input: `MONTH ${month}${repEmail ? " (one rep)" : ""}\nSALES REPS: ${reps.join(", ") || "none"}\nNOTES\n${notes.map((n) => `- ${String(n.rep || "").split(" ")[0]} · ${n.church_name} (${n.stage}) · ${n.kind}${n.outcome ? `/${n.outcome}` : ""}: ${clip(n.note, 300)}`).join("\n")}\n\nLOST\n${lost.map((l) => `- ${l.church_name}: ${l.lost_category || ""} ${clip(l.lost_reason, 150)}`).join("\n") || "none"}`,
  });
  const data = { summary: clip(r.summary, 600), objections: (r.objections || []).slice(0, 6), worked: (r.worked || []).slice(0, 5).map((w) => clip(w, 300)), reps: (r.reps || []).slice(0, 20), notes: notes.length, lost: lost.length };
  await db.none(`insert into sales_ai_reports (month, rep_email, data, created_by) values ($1, $2, $3::jsonb, $4)
                   on conflict (month, (coalesce(rep_email, ''))) do update set data = excluded.data, created_by = excluded.created_by, created_at = now()`,
    [month, repEmail ? String(repEmail).toLowerCase() : null, JSON.stringify(data), actor]);
  return { ...data, at: new Date().toISOString() };
}

// ---- 7 warmth -----------------------------------------------------------------------------------------------------
export const WARMTH_SCHEMA = {
  type: "object", additionalProperties: false, required: ["adjust", "reason"],
  properties: {
    adjust: { type: "integer", minimum: -10, maximum: 15, description: "How the notes change the chance this church signs: +15 strong buying signals (budget agreed, wants to start), 0 neutral, −10 clear signs against (happy with another system, not now)" },
    reason: { type: "string", description: "The words in the notes behind it, quoted or close, under 15 words" },
  },
};
export async function rateWarmth(db, { leadId, actor, fetchImpl }) {
  const ctx = await leadContext(db, leadId, { activities: 12 });
  if (["WON", "LOST"].includes(ctx.lead.stage) || !ctx.activityCount) return null;
  const r = await askModel(db, {
    surface: "crm_warmth", actor, schema: WARMTH_SCHEMA, name: "warmth", fetchImpl, maxTokens: 200,
    instructions: `${BASE}Read the church's history and say how its notes change the chance it signs up. Only what the church said or did counts, not the rep's hopes.`,
    input: ctx.text,
  });
  const adjust = Math.max(-10, Math.min(15, Math.round(Number(r.adjust) || 0)));
  r.reason = String(r.reason || "").replace(/["“”]/g, "").replace(/\s*;\s*/g, "; ").trim();
  await db.none(`update sales_leads set ai_warmth = $2, ai_warmth_reason = $3, ai_warmth_at = now() where id = $1`, [leadId, adjust, clip(r.reason, 160)]);
  return { adjust, reason: clip(r.reason, 160) };
}
