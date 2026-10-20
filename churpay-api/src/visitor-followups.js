// Staying in touch with visitors (founder 2026-10-19: 'when we register visitors we ask them to consent us to send a
// follow up and can we send it?' → 'yes build it').
// - At the welcome desk the visitor is asked, in plain words, whether the church may stay in touch on WhatsApp. A yes is
//   kept with the exact words, the time and the device (POPIA s69: inviting someone back by WhatsApp is direct
//   marketing, so it needs their yes and a record of it).
// - A yes brings a thank-you the next morning (unless the app link already thanked them) and an invite on the Friday
//   before the next Sunday. Nothing asks a first-time visitor for money.
// - A reply of STOP (or Yeka, Emisa) ends every church's WhatsApp messages to that number, and cancels what is waiting.
import { db } from "./db.js";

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
  const due = await db.any(
    `select f.id, f.kind, f.due_at as "dueAt", f.church_id as "churchId", f.member_pk as "memberPk", f.created_at as "visitAt", m.full_name as "fullName", c.name as "churchName",
            coalesce(mmc.whatsapp_opt_in, false) and mmc.opted_out_at is null as "stillAgrees"
       from visitor_followups f join members m on m.id = f.member_pk join churches c on c.id = f.church_id
       left join member_message_consent mmc on mmc.member_id = f.member_pk and mmc.church_id = f.church_id
      where f.status = 'PENDING' and f.due_at <= $1 and m.deleted_at is null
      order by f.due_at limit $2`, [now, limit]);
  let sent = 0, skipped = 0;
  for (const f of due) {
    // claimed first, so two workers never send the same one
    if (f.kind === "SUNDAY_INVITE") {
      const sid = contentSidFor ? contentSidFor("visitor_sunday_invite") : null;
      if (!sid || !(await approved(sid))) {
        // waiting for Meta: try again on the next run, until two days after the Friday it was due (its Sunday has passed)
        if (now.getTime() - new Date(f.dueAt).getTime() > 2 * 864e5) await db.none(`update visitor_followups set status = 'SKIPPED', reason = 'TEMPLATE_NOT_APPROVED' where id = $1 and status = 'PENDING'`, [f.id]).then(() => { skipped += 1; });
        continue;
      }
    }
    const claimed = await db.oneOrNone(`update visitor_followups set status = 'SENT', sent_at = now() where id = $1 and status = 'PENDING' returning id`, [f.id]);
    if (!claimed) continue;
    const undo = (reason) => db.none(`update visitor_followups set status = 'SKIPPED', reason = $2, sent_at = null where id = $1`, [f.id, reason]).then(() => { skipped += 1; });
    if (!f.stillAgrees) { await undo("NO_CONSENT"); continue; }
    const firstName = String(f.fullName || "Friend").trim().split(/\s+/)[0].slice(0, 20) || "Friend";
    const churchName = String(f.churchName || "your church").trim().slice(0, 40);
    let templateKey = "visitor_welcome"; let vars = { firstName, churchName };
    if (f.kind === "SUNDAY_INVITE") {
      // they came back, or said they cannot: no invite needed
      const back = await db.oneOrNone(`select 1 from church_checkins where member_pk = $1 and checked_in_at > $2::timestamptz + interval '12 hours' limit 1`, [f.memberPk, f.visitAt]);
      if (back) { await undo("CAME_BACK"); continue; }
      const service = await db.oneOrNone(
        `select to_char(s.starts_at at time zone '${TZ}', 'HH24:MI') as "time" from church_services s
          where s.church_id = $1 and s.starts_at > now() and extract(isodow from s.starts_at at time zone '${TZ}') = 7 and coalesce(s.published, true) and not coalesce(s.is_online, false)
          order by s.starts_at limit 1`, [f.churchId]).catch(() => null);
      if (!service) { await undo("NO_SUNDAY_SERVICE"); continue; }
      templateKey = "visitor_sunday_invite"; vars = { firstName, churchName, serviceTime: service.time };
    }
    try {
      const r = await dispatchMessage({ churchId: f.churchId, memberPk: f.memberPk, templateKey, vars, preferredChannels: ["WHATSAPP"] });
      if (r && r.ok === false) await undo(String(r.reason || r.error || "NOT_SENT").slice(0, 80)); else sent += 1;
    } catch (err) {
      await undo(String(err?.message || "SEND_FAILED").slice(0, 80));
    }
  }
  return { ok: true, due: due.length, sent, skipped };
}
