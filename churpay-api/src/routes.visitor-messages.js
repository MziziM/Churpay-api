// What Churpay sends a visitor, shown to the church (founder 2026-11-20: "check ... communiction flow follow ups to
// visitors"). A visitor who says yes at the door gets a thank-you the next morning and an invite on the Friday before
// Sunday (visitor-followups.js), but the portal showed none of it: a church could not tell whether a visitor had been
// thanked, was still waiting, or why a message did not go. This lists each message with its state in plain words.
import express from "express";

const KIND = { THANKS: "Thank-you", SUNDAY_INVITE: "Sunday invite" };
const WHY = {
  STOP: "They replied STOP",
  NO_CONSENT: "They no longer agree to WhatsApp",
  CAME_BACK: "They came back, so no invite was needed",
  NO_SUNDAY_SERVICE: "No Sunday service is set up to invite them to",
  TEMPLATE_NOT_APPROVED: "WhatsApp has not approved this message yet",
  NO_CHANNEL: "No WhatsApp number for them",
};

/** One message in the church's words: what it is, its state as a word, and why when it did not go. */
export function showVisitorMessage(row) {
  const status = String(row?.status || "PENDING").toUpperCase();
  const reason = String(row?.reason || "").trim();
  const state = status === "SENT" ? "Sent" : status === "PENDING" ? "Waiting" : status === "CANCELLED" ? "Stopped" : "Not sent";
  let why = "";
  if (state === "Stopped" || state === "Not sent") {
    const key = reason.toUpperCase();
    why = WHY[key] || (/quota|limit|allowance|cap/i.test(reason) ? "The month's message allowance is used up"
      : /not connected|not configured|no provider|credentials/i.test(reason) ? "WhatsApp is not connected yet"
      : /opt.?out|consent|blocked/i.test(reason) ? WHY.NO_CONSENT
      : reason ? "The message could not be delivered" : "");
  }
  return {
    id: row?.id || null,
    memberPk: row?.memberPk || null,
    name: String(row?.fullName || "").trim() || "Visitor",
    phone: row?.phone || null,
    message: KIND[String(row?.kind || "").toUpperCase()] || "Message",
    state,
    why,
    at: status === "SENT" ? row?.sentAt || null : row?.dueAt || null,
    visitedAt: row?.createdAt || null,
  };
}

export function createVisitorMessagesRouter({ db, staff, permission }) {
  const r = express.Router();
  r.get("/admin/church-life/visitor-messages", staff, permission("followups.read"), async (req, res) => {
    try {
      const rows = await db.manyOrNone(
        `select f.id, f.member_pk as "memberPk", f.kind, f.status, f.reason, f.due_at as "dueAt", f.sent_at as "sentAt", f.created_at as "createdAt",
                m.full_name as "fullName", m.phone
           from visitor_followups f join members m on m.id = f.member_pk
          where f.church_id = $1 and m.deleted_at is null and f.created_at >= now() - interval '90 days'
          order by f.created_at desc, f.kind desc limit 80`,
        [req.user.church_id]
      );
      const messages = rows.map(showVisitorMessage);
      res.json({
        ok: true,
        messages,
        summary: {
          sent: messages.filter((m) => m.state === "Sent").length,
          waiting: messages.filter((m) => m.state === "Waiting").length,
          notSent: messages.filter((m) => m.state === "Not sent" || m.state === "Stopped").length,
        },
      });
    } catch (err) {
      if (err?.code === "42P01") return res.json({ ok: true, messages: [], summary: { sent: 0, waiting: 0, notSent: 0 } });
      console.error("[visitor-messages]", err?.message || err);
      res.status(500).json({ error: "Could not load the messages. Please retry." });
    }
  });
  return r;
}
