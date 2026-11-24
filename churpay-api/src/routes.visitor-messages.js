// What Churpay does for each visitor, reported to the church (founder 2026-11-20: "check ... communiction flow follow
// ups to visitors"; 2026-11-21: "follow up should be done by system as it does but it should be better then the system
// reports than doing it in person"). A visitor who says yes at check-in is followed up by Churpay itself: a thank-you
// the next morning and an invite on the Friday before Sunday (visitor-followups.js). Nobody at the church has to do
// anything, so the portal's job is to REPORT it: one line per visitor saying what was sent, whether they came back,
// and the few visitors Churpay cannot reach, who are the only ones left for a person.
import express from "express";

const KIND = { THANKS: "Thank-you", SUNDAY_INVITE: "Sunday invite", SECOND_INVITE: "Second invite", WELCOME_BACK: "Welcome back" };
const WHY = {
  STOP: "They replied STOP",
  NO_CONSENT: "They no longer agree to WhatsApp",
  CAME_BACK: "They came back, so no invite was needed",
  NO_SUNDAY_SERVICE: "No Sunday service is set up to invite them to",
  TEMPLATE_NOT_APPROVED: "WhatsApp has not approved this message yet",
  NO_CHANNEL: "No WhatsApp number for them",
};
const whyOf = (reason) => {
  const text = String(reason || "").trim();
  const key = text.toUpperCase();
  return WHY[key] || (/quota|limit|allowance|cap/i.test(text) ? "The month's message allowance is used up"
    : /not connected|not configured|no provider|credentials/i.test(text) ? "WhatsApp is not connected yet"
    : /opt.?out|consent|blocked/i.test(text) ? WHY.NO_CONSENT
    : text ? "The message could not be delivered" : "");
};

/** One message in the church's words: what it is, its state as a word, and why when it did not go. */
export function showVisitorMessage(row) {
  const status = String(row?.status || "PENDING").toUpperCase();
  const state = status === "SENT" ? "Sent" : status === "PENDING" ? "Waiting" : status === "CANCELLED" ? "Stopped" : "Not sent";
  return {
    id: row?.id || null,
    memberPk: row?.memberPk || null,
    name: String(row?.fullName || "").trim() || "Visitor",
    phone: row?.phone || null,
    message: KIND[String(row?.kind || "").toUpperCase()] || "Message",
    state,
    why: state === "Stopped" || state === "Not sent" ? whyOf(row?.reason) : "",
    at: status === "SENT" ? row?.sentAt || null : row?.dueAt || null,
    visitedAt: row?.createdAt || null,
  };
}

// one of a visitor's two messages as a short word for the report: { word, at, why }
function step(status, at, due, reason) {
  const s = String(status || "").toUpperCase();
  if (!s) return { word: "", at: null, why: "" };
  if (s === "SENT") return { word: "Sent", at: at || null, why: "" };
  // still to go: with its day while that day is ahead, plain "Waiting" once the time has passed (it goes on the next run)
  if (s === "PENDING") return due && new Date(due).getTime() > Date.now() ? { word: "Goes", at: due, why: "" } : { word: "Waiting", at: null, why: "" };
  // they came back before the invite was due: that is the result wanted, not a failure
  if (String(reason || "").toUpperCase() === "CAME_BACK") return { word: "Not needed", at: null, why: "" };
  return { word: s === "CANCELLED" ? "Stopped" : "Not sent", at: null, why: whyOf(reason) };
}

/**
 * One visitor in the report. `status` is the one word for the line:
 *   Came back                 they checked in again
 *   Churpay is following up   a message is still to go
 *   Followed up               every message went, they have not come back yet
 *   Needs a person            Churpay cannot message them (no yes to WhatsApp, no number, or a message failed)
 */
export function showVisitorFollowup(row) {
  const visits = Number(row?.visits || 0);
  const thanks = step(row?.thanksStatus, row?.thanksSentAt, row?.thanksDueAt, row?.thanksReason);
  const invite = step(row?.inviteStatus, row?.inviteSentAt, row?.inviteDueAt, row?.inviteReason);
  const secondInvite = step(row?.secondStatus, row?.secondSentAt, row?.secondDueAt, row?.secondReason);
  const welcomeBack = step(row?.backStatus, row?.backSentAt, row?.backDueAt, row?.backReason);
  const all = [thanks, invite, secondInvite, welcomeBack];
  const planned = Boolean(thanks.word || invite.word);
  const waiting = all.some((x) => x.word === "Goes" || x.word === "Waiting");
  const failed = all.some((x) => x.word === "Not sent" || x.word === "Stopped");
  const sent = all.some((x) => x.word === "Sent");
  const cameBack = visits >= 2;
  const status = cameBack ? "Came back" : waiting ? "Churpay is following up" : planned && sent && !failed ? "Followed up" : "Needs a person";
  const why = status !== "Needs a person" ? "" : !planned ? (row?.phone ? "Did not say yes to WhatsApp" : "No phone number") : thanks.why || invite.why || "A message did not go";
  return {
    memberPk: row?.memberPk || null,
    name: String(row?.fullName || "").trim() || "Visitor",
    phone: row?.phone || null,
    visitedAt: row?.firstAt || null,
    visits,
    thanks,
    invite,
    secondInvite,
    welcomeBack,
    cameBack,
    status,
    why,
    // the follow-up a person holds for this visitor, so the report line can give it to someone
    taskId: status === "Needs a person" ? row?.taskId || null : null,
    assignedTo: status === "Needs a person" ? String(row?.assignedTo || "").trim() || null : null,
  };
}

/** The figures above the list. */
export function visitorFollowupSummary(visitors) {
  const list = Array.isArray(visitors) ? visitors : [];
  const count = (word) => list.filter((v) => v.status === word).length;
  return {
    visitors: list.length,
    cameBack: count("Came back"),
    followingUp: count("Churpay is following up"),
    followedUp: count("Followed up"),
    needsPerson: count("Needs a person"),
  };
}

// a visitor: marked so on their profile, or tagged visitor (the same test the follow-up rules use)
const VISITOR_SQL =
  "(case when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'MEMBER' then false when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'VISITOR' then true else exists (select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[])) end)";

/** One "we missed you" in the church's words: who, since when, what happened to the message, and whether they are back. */
export function showMissedYou(row) {
  const status = String(row?.status || "PENDING").toUpperCase();
  const reason = String(row?.reason || "").toUpperCase();
  const cameBack = row?.cameBack === true || reason === "CAME_BACK";
  const message = status === "SENT" ? "Sent" : status === "PENDING" ? (row?.dueAt && new Date(row.dueAt).getTime() > Date.now() ? "Goes" : "Waiting") : reason === "CAME_BACK" ? "Not needed" : "Not sent";
  return {
    id: row?.id || null,
    memberPk: row?.memberPk || null,
    name: String(row?.fullName || "").trim() || "Member",
    phone: row?.phone || null,
    missedSince: row?.missedSince || null,
    message,
    messageAt: status === "SENT" ? row?.sentAt || null : message === "Goes" ? row?.dueAt || null : null,
    why: message === "Not sent" ? whyOf(row?.reason) : "",
    status: cameBack ? "Came back" : "Not back yet",
  };
}

export function createVisitorMessagesRouter({ db, staff, permission }) {
  const r = express.Router();
  // members Churpay told they were missed (missed-you.js): reported, nothing for a person to do
  r.get("/admin/church-life/missed-you", staff, permission("followups.read"), async (req, res) => {
    try {
      const rows = await db.manyOrNone(
        `select f.id, f.member_pk as "memberPk", f.status, f.reason, f.due_at as "dueAt", f.sent_at as "sentAt", f.missed_since::text as "missedSince",
                m.full_name as "fullName", m.phone,
                exists (select 1 from church_checkins c where c.church_id = f.church_id and c.member_pk = f.member_pk and c.checked_in_at > f.created_at) as "cameBack"
           from member_missed_you f join members m on m.id = f.member_pk
          where f.church_id = $1 and m.deleted_at is null and f.created_at >= now() - interval '90 days'
          order by f.created_at desc, m.full_name limit 120`, [req.user.church_id]);
      res.json({ ok: true, members: rows.map(showMissedYou) });
    } catch (err) {
      if (err?.code === "42P01") return res.json({ ok: true, members: [] });
      console.error("[missed-you]", err?.message || err);
      res.status(500).json({ error: "Could not load the report. Please retry." });
    }
  });
  r.get("/admin/church-life/visitor-messages", staff, permission("followups.read"), async (req, res) => {
    try {
      const churchId = req.user.church_id;
      const rows = await db.manyOrNone(
        `select f.id, f.member_pk as "memberPk", f.kind, f.status, f.reason, f.due_at as "dueAt", f.sent_at as "sentAt", f.created_at as "createdAt",
                m.full_name as "fullName", m.phone
           from visitor_followups f join members m on m.id = f.member_pk
          where f.church_id = $1 and m.deleted_at is null and f.created_at >= now() - interval '90 days'
          order by f.created_at desc, f.kind desc limit 80`,
        [churchId]
      );
      const messages = rows.map(showVisitorMessage);
      // everyone whose first check-in here was in the last 60 days and who came as a visitor (still marked a visitor,
      // or Churpay holds a follow-up plan for them), with their two messages and how many Sundays they have been
      const people = await db.manyOrNone(
        `with firsts as (
           select c.member_pk, min(c.checked_in_at) as first_at, count(distinct s.service_date)::int as visits
             from church_checkins c join church_services s on s.id = c.service_id
            where c.church_id = $1 and c.member_pk is not null
            group by c.member_pk
         )
         select m.id as "memberPk", m.full_name as "fullName", m.phone, f.first_at as "firstAt", f.visits,
                t.status as "thanksStatus", t.sent_at as "thanksSentAt", t.due_at as "thanksDueAt", t.reason as "thanksReason",
                i.status as "inviteStatus", i.sent_at as "inviteSentAt", i.due_at as "inviteDueAt", i.reason as "inviteReason",
                i2.status as "secondStatus", i2.sent_at as "secondSentAt", i2.due_at as "secondDueAt", i2.reason as "secondReason",
                wb.status as "backStatus", wb.sent_at as "backSentAt", wb.due_at as "backDueAt", wb.reason as "backReason",
                task.id as "taskId", task.assigned_to as "assignedTo"
           from firsts f
           join members m on m.id = f.member_pk and m.church_id = $1 and m.deleted_at is null
           left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
           left join visitor_followups t on t.member_pk = m.id and t.church_id = $1 and t.kind = 'THANKS'
           left join visitor_followups i on i.member_pk = m.id and i.church_id = $1 and i.kind = 'SUNDAY_INVITE'
           left join visitor_followups i2 on i2.member_pk = m.id and i2.church_id = $1 and i2.kind = 'SECOND_INVITE'
           left join visitor_followups wb on wb.member_pk = m.id and wb.church_id = $1 and wb.kind = 'WELCOME_BACK'
           left join lateral (select cf.id, am.full_name as assigned_to from church_followups cf left join members am on am.id = cf.assigned_member_id
                               where cf.church_id = $1 and cf.member_pk = m.id and cf.followup_type = 'VISITOR_CALL' and cf.status in ('OPEN', 'IN_PROGRESS')
                               order by cf.created_at desc limit 1) task on true
          where f.first_at >= now() - interval '60 days'
            and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
            and (${VISITOR_SQL} or t.id is not null or i.id is not null)
          order by f.first_at desc limit 120`,
        [churchId]
      );
      const visitors = people.map(showVisitorFollowup);
      res.json({
        ok: true,
        visitors,
        report: visitorFollowupSummary(visitors),
        messages,
        summary: {
          sent: messages.filter((m) => m.state === "Sent").length,
          waiting: messages.filter((m) => m.state === "Waiting").length,
          notSent: messages.filter((m) => m.state === "Not sent" || m.state === "Stopped").length,
        },
      });
    } catch (err) {
      if (err?.code === "42P01") return res.json({ ok: true, visitors: [], report: visitorFollowupSummary([]), messages: [], summary: { sent: 0, waiting: 0, notSent: 0 } });
      console.error("[visitor-messages]", err?.message || err);
      res.status(500).json({ error: "Could not load the report. Please retry." });
    }
  });
  return r;
}
