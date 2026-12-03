// Staying in touch with visitors (founder 2026-10-19: 'when we register visitors we ask them to consent us to send a
// follow up and can we send it?' → 'yes build it').
// - At the welcome desk the visitor is asked, in plain words, whether the church may stay in touch on WhatsApp. A yes is
//   kept with the exact words, the time and the device (POPIA s69: inviting someone back by WhatsApp is direct
//   marketing, so it needs their yes and a record of it).
// - A yes brings a thank-you the next morning (unless the app link already thanked them) and an invite on the Friday
//   before the next Sunday. Nothing asks a first-time visitor for money.
// - Founder 2026-11-21 ("add more automatic messages ... warmly and humanly"): the two messages have warm wording, and
//   two more follow. A visitor who has not come back gets ONE more invite two weeks after the first; a visitor who
//   comes a second time gets a welcome back the next morning. That is the end: four at most, never a fifth.
// - A reply of STOP (or Yeka, Emisa) ends every church's WhatsApp messages to that number, and cancels what is waiting.
import { db } from "./db.js";
import { notDepartedFromSql } from "./member-departures-rules.js";

const TZ = "Africa/Johannesburg";
export const KEEP_IN_TOUCH_TEXT_MAX = 400;
export const STOP_WORDS = ["STOP", "STOPALL", "STOP ALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT", "OPT OUT", "OPTOUT", "YEKA", "EMISA", "STOP MESSAGES"];
export function isStopWord(text) {
  const t = String(text || "").trim().toUpperCase().replace(/[.!]+$/, "").replace(/\s+/g, " ");
  return STOP_WORDS.includes(t);
}
const pad = (n) => String(n).padStart(2, "0");
const sast = (d) => new Date(new Date(d).getTime() + 2 * 3600e3); // SAST is UTC+2 all year
const fromSast = (y, m, day, h, min = 0) => new Date(Date.UTC(y, m, day, h - 2, min));

/** the next morning at 09:00 church time */
export function thanksDueAt(visitAt = new Date()) {
  const s = sast(visitAt);
  return fromSast(s.getUTCFullYear(), s.getUTCMonth(), s.getUTCDate() + 1, 9);
}
/** the first Friday 17:00 church time at least 36 hours after the visit, so a Friday or Saturday visitor is invited
 *  the week after, not hours later */
export function sundayInviteDueAt(visitAt = new Date()) {
  const s = sast(visitAt);
  for (let add = 0; add < 14; add += 1) {
    const day = new Date(Date.UTC(s.getUTCFullYear(), s.getUTCMonth(), s.getUTCDate() + add));
    if (day.getUTCDay() !== 5) continue;
    const due = fromSast(day.getUTCFullYear(), day.getUTCMonth(), day.getUTCDate(), 17);
    if (due.getTime() - new Date(visitAt).getTime() >= 36 * 3600e3) return due;
  }
  return null;
}

/** SQL: is Churpay following this visitor up itself? Yes while a message is waiting or has gone and none has failed
 *  (a "came back" skip is not a failure). The daily job, the check-in desk and the report all use this one rule, so a
 *  visitor is either Churpay's or a person's, never both and never neither. */
export const churpayFollowsSql = (memberPk, churchId) =>
  `(exists (select 1 from visitor_followups vf where vf.member_pk = ${memberPk} and vf.church_id = ${churchId} and vf.status in ('PENDING', 'SENT'))
    and not exists (select 1 from visitor_followups vf where vf.member_pk = ${memberPk} and vf.church_id = ${churchId} and vf.status in ('SKIPPED', 'CANCELLED') and coalesce(vf.reason, '') <> 'CAME_BACK'))`;

/** A visitor's follow-up that nobody has picked up closes itself while Churpay is following them up (founder
 *  2026-11-21: the system does it and reports). One a person was given, or is working on, is left alone. */
export async function closeTasksChurpayFollows({ churchId, memberPk = null, tx = null } = {}) {
  const rows = await (tx || db).any(
    `update church_followups f
        set status = 'CLOSED', completed_at = now(), updated_at = now(),
            notes = 'Result: Churpay is following up.' || case when coalesce(f.notes, '') <> '' then E'\n' || f.notes else '' end
      where f.church_id = $1 and ($2::uuid is null or f.member_pk = $2::uuid)
        and f.status = 'OPEN' and f.assigned_member_id is null and f.followup_type = 'VISITOR_CALL' and f.member_pk is not null
        and ${churpayFollowsSql("f.member_pk", "f.church_id")}
      returning f.id`, [churchId, memberPk || null]);
  return rows.length;
}

/** the second and last invite: two weeks after the first, the same Friday hour (SAST has no clock change) */
export function secondInviteDueAt(firstInviteDueAt) {
  return new Date(new Date(firstInviteDueAt).getTime() + 14 * 864e5);
}

// Each message tries its warm wording first; the plain one stands in while Meta has not approved the warm one yet.
export const VISITOR_TEMPLATES = Object.freeze({
  THANKS: ["visitor_thanks_warm"], // falls back to visitor_welcome, which needs no check here
  SUNDAY_INVITE: ["visitor_invite_warm", "visitor_sunday_invite"],
  SECOND_INVITE: ["visitor_second_invite"],
  WELCOME_BACK: ["visitor_welcome_back"],
});
async function readyTemplate(kind, contentSidFor, approved) {
  for (const key of VISITOR_TEMPLATES[kind] || []) {
    const sid = contentSidFor ? contentSidFor(key) : null;
    if (sid && (await approved(sid))) return key;
  }
  return null;
}

/** A welcome back for visitors who came a second time in the last two days: planned for the morning after, once only.
 *  Only once WhatsApp has approved its wording, and never for visits before this was built (the two-day window). */
export async function planWelcomeBacks({ contentSidFor, approved = whatsappTemplateApproved, now = new Date() } = {}) {
  if (!(await readyTemplate("WELCOME_BACK", contentSidFor, approved))) return 0;
  const rows = await db.any(
    `insert into visitor_followups (church_id, member_pk, kind, due_at)
     select v.church_id, v.member_pk, 'WELCOME_BACK',
            ((date_trunc('day', back.at at time zone '${TZ}') + interval '1 day 9 hours') at time zone '${TZ}')
       from (select distinct on (member_pk) church_id, member_pk, created_at from visitor_followups
              where kind in ('THANKS', 'SUNDAY_INVITE') and created_at >= $1::timestamptz - interval '90 days'
              order by member_pk, created_at) v
       join lateral (select max(c.checked_in_at) as at from church_checkins c
                      where c.church_id = v.church_id and c.member_pk = v.member_pk
                        and c.checked_in_at > v.created_at + interval '12 hours'
                        and c.checked_in_at >= $1::timestamptz - interval '2 days') back on back.at is not null
     on conflict (member_pk, kind) do nothing
     returning id`, [now]).catch((err) => { if (err?.code !== "23514" && err?.code !== "42P01") throw err; return []; });
  return rows.length;
}

/** the visitor's yes at the desk: kept with its words and device, and the two messages planned */
export async function recordVisitorKeepInTouch({ tx, churchId, memberPk, consentText, device, appLinkSent = false, now = new Date() }) {
  const client = tx || db;
  const words = String(consentText || "").replace(/\s+/g, " ").trim().slice(0, KEEP_IN_TOUCH_TEXT_MAX)
    || "May the church stay in touch on WhatsApp? A thank-you, service times and events. Reply STOP any time.";
  await client.none(
    `insert into member_message_consent (member_id, church_id, whatsapp_opt_in, consent_at, consent_source, consent_text, consent_device, opted_out_at, opted_out_source, created_at, updated_at)
     values ($1, $2, true, now(), 'kiosk_visitor_keep_in_touch', $3, $4, null, null, now(), now())
     on conflict (member_id, church_id) do update set whatsapp_opt_in = true, consent_at = now(), consent_source = 'kiosk_visitor_keep_in_touch',
       consent_text = excluded.consent_text, consent_device = excluded.consent_device, opted_out_at = null, opted_out_source = null, updated_at = now()`,
    [memberPk, churchId, words, String(device || "Door tablet").slice(0, 120)]);
  const plans = [];
  if (!appLinkSent) plans.push(["THANKS", thanksDueAt(now)]);
  const invite = sundayInviteDueAt(now);
  if (invite) plans.push(["SUNDAY_INVITE", invite]);
  for (const [kind, due] of plans) {
    await client.none(
      `insert into visitor_followups (church_id, member_pk, kind, due_at) values ($1, $2, $3, $4)
       on conflict (member_pk, kind) do update set due_at = excluded.due_at, status = 'PENDING', reason = null, sent_at = null`,
      [churchId, memberPk, kind, due]);
  }
  return { planned: plans.map(([kind, due]) => ({ kind, dueAt: due.toISOString() })) };
}

/** STOP by WhatsApp: every church's messages to that number end; waiting follow-ups are cancelled */
export async function optOutByPhone({ phone, source = "whatsapp_reply_stop" }) {
  const nine = String(phone || "").replace(/\D/g, "").slice(-9);
  if (nine.length !== 9) return { members: 0 };
  return db.tx(async (t) => {
    const people = await t.any(
      `select m.id, m.church_id from members m left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
        where m.deleted_at is null and (right(regexp_replace(coalesce(m.phone, ''), '\\D', '', 'g'), 9) = $1
           or right(regexp_replace(coalesce(p.whatsapp_number, ''), '\\D', '', 'g'), 9) = $1)`, [nine]);
    for (const p of people) {
      await t.none(
        `insert into member_message_consent (member_id, church_id, whatsapp_opt_in, consent_at, consent_source, opted_out_at, opted_out_source, created_at, updated_at)
         values ($1, $2, false, null, $3, now(), $3, now(), now())
         on conflict (member_id, church_id) do update set whatsapp_opt_in = false, opted_out_at = now(), opted_out_source = $3, updated_at = now()`,
        [p.id, p.church_id, source]);
      await t.none(`update church_member_profiles set whatsapp_consent = false, updated_at = now() where member_pk = $1 and church_id = $2 and coalesce(whatsapp_consent, false)`, [p.id, p.church_id]);
      await t.none(`update visitor_followups set status = 'CANCELLED', reason = 'STOP' where member_pk = $1 and status = 'PENDING'`, [p.id]);
    }
    return { members: people.length };
  });
}

// Whether Meta has approved a WhatsApp template yet, asked of Twilio at most every 30 minutes. The invite was submitted
// on 20 Oct 2026 (churpay_visitor_sunday_invite); until it is approved the invites wait instead of failing once.
const approvalCache = new Map();
export async function whatsappTemplateApproved(contentSid, { env = process.env, fetchImpl = fetch } = {}) {
  if (!contentSid) return false;
  const hit = approvalCache.get(contentSid);
  if (hit && Date.now() - hit.at < 30 * 60e3) return hit.ok;
  let ok = false;
  try {
    const auth = "Basic " + Buffer.from(`${env.TWILIO_ACCOUNT_SID}:${env.TWILIO_AUTH_TOKEN}`).toString("base64");
    const r = await fetchImpl(`https://content.twilio.com/v1/Content/${contentSid}/ApprovalRequests`, { headers: { Authorization: auth } });
    const j = await r.json().catch(() => ({}));
    ok = String(j?.whatsapp?.status || "").toLowerCase() === "approved";
  } catch { ok = false; }
  approvalCache.set(contentSid, { ok, at: Date.now() });
  return ok;
}

/** the job: send what is due, to people who still agree, and never twice */
export async function runVisitorFollowups({ dispatchMessage, contentSidFor, approved = whatsappTemplateApproved, now = new Date(), limit = 50 } = {}) {
  const welcomeBacks = await planWelcomeBacks({ contentSidFor, approved, now }).catch((err) => { console.error("[visitor-followups] welcome back", err?.message || err); return 0; });
  const due = await db.any(
    `select f.id, f.kind, f.due_at as "dueAt", f.church_id as "churchId", f.member_pk as "memberPk", f.created_at as "visitAt", m.full_name as "fullName", c.name as "churchName",
            coalesce(mmc.whatsapp_opt_in, false) and mmc.opted_out_at is null as "stillAgrees"
       from visitor_followups f join members m on m.id = f.member_pk join churches c on c.id = f.church_id
       left join member_message_consent mmc on mmc.member_id = f.member_pk and mmc.church_id = f.church_id
      where f.status = 'PENDING' and f.due_at <= $1 and m.deleted_at is null and ${notDepartedFromSql("f.member_pk", "f.church_id")}
      order by f.due_at limit $2`, [now, limit]);
  let sent = 0, skipped = 0;
  for (const f of due) {
    // the wording: warm if WhatsApp has approved it, else the plain one. A thank-you always has the plain one to fall
    // back on; the others wait for Meta and try again on the next run, until two days after they were due.
    let templateKey = await readyTemplate(f.kind, contentSidFor, approved);
    if (!templateKey && f.kind === "THANKS") templateKey = "visitor_welcome";
    if (!templateKey) {
      if (now.getTime() - new Date(f.dueAt).getTime() > 2 * 864e5) await db.none(`update visitor_followups set status = 'SKIPPED', reason = 'TEMPLATE_NOT_APPROVED' where id = $1 and status = 'PENDING'`, [f.id]).then(() => { skipped += 1; });
      continue;
    }
    // claimed first, so two workers never send the same one
    const claimed = await db.oneOrNone(`update visitor_followups set status = 'SENT', sent_at = now() where id = $1 and status = 'PENDING' returning id`, [f.id]);
    if (!claimed) continue;
    const undo = (reason) => db.none(`update visitor_followups set status = 'SKIPPED', reason = $2, sent_at = null where id = $1`, [f.id, reason]).then(() => { skipped += 1; });
    if (!f.stillAgrees) { await undo("NO_CONSENT"); continue; }
    const firstName = String(f.fullName || "Friend").trim().split(/\s+/)[0].slice(0, 20) || "Friend";
    const churchName = String(f.churchName || "your church").trim().slice(0, 40);
    let vars = { firstName, churchName };
    if (f.kind === "SUNDAY_INVITE" || f.kind === "SECOND_INVITE") {
      // they came back, or said they cannot: no invite needed
      const back = await db.oneOrNone(`select 1 from church_checkins where member_pk = $1 and checked_in_at > $2::timestamptz + interval '12 hours' limit 1`, [f.memberPk, f.visitAt]);
      if (back) { await undo("CAME_BACK"); continue; }
      const service = await db.oneOrNone(
        `select to_char(s.starts_at at time zone '${TZ}', 'HH24:MI') as "time" from church_services s
          where s.church_id = $1 and s.starts_at > now() and extract(isodow from s.starts_at at time zone '${TZ}') = 7 and coalesce(s.published, true) and not coalesce(s.is_online, false)
          order by s.starts_at limit 1`, [f.churchId]).catch(() => null);
      if (!service) { await undo("NO_SUNDAY_SERVICE"); continue; }
      vars = { firstName, churchName, serviceTime: service.time };
    }
    try {
      const r = await dispatchMessage({ churchId: f.churchId, memberPk: f.memberPk, templateKey, vars, preferredChannels: ["WHATSAPP"] });
      if (r && r.ok === false) { await undo(String(r.reason || r.error || "NOT_SENT").slice(0, 80)); continue; }
      sent += 1;
      // the first invite went: one more is planned for two weeks on, and is dropped then if they have come back
      if (f.kind === "SUNDAY_INVITE" && (await readyTemplate("SECOND_INVITE", contentSidFor, approved))) {
        await db.none(`insert into visitor_followups (church_id, member_pk, kind, due_at) values ($1, $2, 'SECOND_INVITE', $3) on conflict (member_pk, kind) do nothing`,
          [f.churchId, f.memberPk, secondInviteDueAt(f.dueAt)]).catch(() => {});
      }
    } catch (err) {
      await undo(String(err?.message || "SEND_FAILED").slice(0, 80));
    }
  }
  return { ok: true, due: due.length, sent, skipped, welcomeBacks };
}
