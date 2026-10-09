import express from "express";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { sendInAppNotification } from "./notifications.js";
const failure = (status, message) => Object.assign(new Error(message), { status });
const text = (v, max = 3000) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
const uuid = (v) => {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || "")))
    throw failure(400, "Invalid record reference.");
  return v;
};
const wrap = (fn) => async (req, res) => {
  try {
    await fn(req, res);
  } catch (e) {
    if (!e.status) console.error("[support-continuity]", e.message);
    res
      .status(e.status || 500)
      .json({ error: e.status ? e.message : "Could not complete this request. Please retry." });
  }
};
export const activationItems = [
  {
    key: "roles",
    title: "Staff access checked",
    detail: "Test each desk and finance role, including denied actions and session revocation.",
  },
  {
    key: "children",
    title: "Children’s desk ready",
    detail:
      "Review collectors, allergies, room capacity, emergency contacts and supervised pickup. Complete a real printer and scanner rehearsal.",
  },
  {
    key: "sunday",
    title: "Sunday team rehearsed",
    detail: "Publish a running order, collect assignment responses and resolve availability and room conflicts.",
  },
  {
    key: "migration",
    title: "People and history reconciled",
    detail: "Compare source and imported totals, resolve duplicates, check households and preserve historical records.",
  },
  {
    key: "finance",
    title: "Finance reconciled",
    detail:
      "The church finance owner verifies giving, settlement, refunds, payroll and certificates with the responsible professional.",
  },
  {
    key: "recovery",
    title: "Recovery tested",
    detail: "Demonstrate backup restore and loss-of-connection recovery on the intended equipment.",
  },
  {
    key: "support",
    title: "Support owners appointed",
    detail:
      "Record the church contact, platform support contact, staffed hours, escalation route and Sunday incident owner.",
  },
  {
    key: "pilot",
    title: "Weekly pilot accepted",
    detail:
      "Complete full weekly cycles with unassisted staff, record incidents and obtain the church owner’s sign-off.",
  },
];
export function createSupportContinuityRouter({ db, requireAdmin }) {
  const r = express.Router();
  r.use(["/admin/support", "/admin/activation", "/admin/whats-new"], requireAdmin);
  const church = (req) => req.user.church_id;
  const audit = (t, req, action, id, details = {}) =>
    t.none(
      "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,$3,$4,$5::jsonb)",
      [church(req), req.user.id, action, id, JSON.stringify(details)]
    );
  r.get(
    "/admin/support",
    wrap(async (req, res) => {
      const offset = Math.max(0, Math.floor(Number(req.query.offset) || 0));
      const status = text(req.query.status, 12);
      if (status && !["OPEN", "PENDING", "RESOLVED", "CLOSED"].includes(status)) throw failure(400, "Invalid status.");
      const rows = await db.manyOrNone(
        "select id,subject,status,priority,created_at,updated_at,version,escalated_at from support_tickets where church_id=$1 and church_visible and ($2=''or status=$2)order by updated_at desc,id limit 50 offset $3",
        [church(req), status, offset]
      );
      const total = await db.one(
        "select count(*)::integer as count from support_tickets where church_id=$1 and church_visible and ($2=''or status=$2)",
        [church(req), status]
      );
      res.json({ tickets: rows, meta: { offset, limit: 50, count: total.count } });
    })
  );
  // "What's new" from Churpay (batch 4b): the latest published notes for this church's plan
  r.get(
    "/admin/whats-new",
    wrap(async (req, res) => {
      const plan = await db.oneOrNone(
        `select case when upper(s.status) in ('ACTIVE','TRIALING') and s.plan_code ~ '^(GROWTH|CHURCH_PLUS)' then 'PAYING' else 'STARTER' end as tier
         from church_subscriptions s where s.church_id = $1 order by s.updated_at desc limit 1`, [church(req)]).catch(() => null);
      const tier = plan?.tier || "STARTER";
      const updates = await db.manyOrNone(
        `select id, title, body, link, published_at as "publishedAt" from owner_updates where published_at is not null and audience in ('ALL', $1) order by published_at desc limit 10`, [tier]).catch(() => []);
      res.json({ updates });
    })
  );
  r.post(
    "/admin/support",
    wrap(async (req, res) => {
      const subject = text(req.body.subject, 180),
        body = text(req.body.body);
      if (!subject || !body) throw failure(400, "Add a subject and describe the issue.");
      const priority = ["LOW", "NORMAL", "HIGH", "URGENT"].includes(req.body.priority) ? req.body.priority : "NORMAL";
      const kind = ["QUESTION", "PROBLEM", "IDEA"].includes(req.body.kind) ? req.body.kind : "QUESTION"; // a question, something broken, an idea (batch 4)
      const ticket = await db.tx(async (t) => {
        const row = await t.one(
          "insert into support_tickets(church_id,subject,body,priority,created_by,source,church_visible,requester_member_id,kind)values($1,$2,$3,$4,$5::text,'church_portal',true,$5::text::uuid,$6)returning id,subject,status,priority,version,kind",
          [church(req), subject, body, priority, req.user.id, kind]
        );
        await t.none("insert into church_support_updates(ticket_id,author,body)values($1,$2,$3)", [
          row.id,
          "Church administrator",
          body,
        ]);
        await audit(t, req, "SUPPORT_REQUEST_CREATED", row.id);
        return row;
      });
      res.status(201).json({ ticket });
      // the church hears at once that someone has it (founder 2026-10-09: support has a clock)
      tellRequester(db, ticket.id, {
        title: "We have your question",
        body: `Thank you. Churpay support has “${subject.slice(0, 80)}” and will answer within one working day. You will see the answer here and by email.`,
        type: "SUPPORT",
      }).catch((err) => console.error("[support] got-it notice", err?.message || err));
    })
  );
  r.get(
    "/admin/support/:id",
    wrap(async (req, res) => {
      const ticket = await db.oneOrNone(
        "select id,subject,status,priority,created_at,updated_at,version,escalated_at from support_tickets where id=$1 and church_id=$2 and church_visible",
        [uuid(req.params.id), church(req)]
      );
      if (!ticket) throw failure(404, "Support request not found.");
      const updates = await db.manyOrNone(
        "select * from church_support_updates where ticket_id=$1 order by created_at,id",
        [ticket.id]
      );
      res.json({ ticket, updates });
    })
  );
  r.patch(
    "/admin/support/:id",
    wrap(async (req, res) => {
      const ticket = await db.tx(async (t) => {
        const old = await t.oneOrNone(
          "select * from support_tickets where id=$1 and church_id=$2 and church_visible for update",
          [uuid(req.params.id), church(req)]
        );
        if (!old) throw failure(404, "Support request not found.");
        if (old.version !== Number(req.body.version))
          throw failure(409, "This request changed. Reload before updating.");
        const action = text(req.body.action, 20),
          message = text(req.body.message);
        if (!["REOPEN", "CLOSE", "ESCALATE", "UPDATE"].includes(action))
          throw failure(400, "Choose update, escalate, close or reopen.");
        if (["REOPEN", "ESCALATE", "UPDATE"].includes(action) && !message)
          throw failure(400, "Describe the update or why further help is needed.");
        const status = action === "CLOSE" ? "CLOSED" : action === "REOPEN" ? "OPEN" : old.status;
        const row = await t.one(
          "update support_tickets set status=$2,priority=$3,escalated_at=case when $4 then now()else escalated_at end,updated_at=now()where id=$1 returning id,status,priority,version",
          [old.id, status, action === "ESCALATE" ? "URGENT" : old.priority, action === "ESCALATE"]
        );
        await t.none("insert into church_support_updates(ticket_id,author,body)values($1,$2,$3)", [
          old.id,
          "Church administrator",
          action + ": " + (message || "Issue closed by church."),
        ]);
        await audit(t, req, "SUPPORT_" + action, old.id);
        return row;
      });
      res.json({ ticket });
    })
  );
  r.get(
    "/admin/activation",
    wrap(async (req, res) => {
      const reviews = await db.manyOrNone(
        "select r.*,m.full_name as owner_name from church_activation_reviews r left join members m on m.id=r.owner_member_id where r.church_id=$1",
        [church(req)]
      );
      res.json({ items: activationItems, reviews });
    })
  );
  r.put(
    "/admin/activation/:key",
    wrap(async (req, res) => {
      if (!activationItems.some((x) => x.key === req.params.key)) throw failure(404, "Checklist item not found.");
      const evidence = text(req.body.evidence),
        owner = uuid(req.body.ownerMemberId);
      if (!evidence) throw failure(400, "Record evidence and the responsible person.");
      const review = await db.tx(async (t) => {
        await t.one("select id from churches where id=$1 for update", [church(req)]);
        if (
          !(await t.oneOrNone("select id from members where id=$1 and church_id=$2 and deleted_at is null", [
            owner,
            church(req),
          ]))
        )
          throw failure(400, "Choose an active person in this church.");
        const old = await t.oneOrNone(
          "select version from church_activation_reviews where church_id=$1 and item_key=$2",
          [church(req), req.params.key]
        );
        if (Number(old?.version || 0) !== Number(req.body.version))
          throw failure(409, "This review changed. Reload before saving.");
        const row = await t.one(
          "insert into church_activation_reviews(church_id,item_key,owner_member_id,evidence,reviewed_by)values($1,$2,$3,$4,$5)on conflict(church_id,item_key)do update set owner_member_id=excluded.owner_member_id,evidence=excluded.evidence,reviewed_by=excluded.reviewed_by,reviewed_at=now(),version=church_activation_reviews.version+1 returning *",
          [church(req), req.params.key, owner, evidence, req.user.id]
        );
        await audit(t, req, "ACTIVATION_REVIEW_SAVED", null, { item: req.params.key, version: row.version });
        return row;
      });
      res.json({ review });
    })
  );
  return r;
}
// the church admin who asked: an in-app notification (push too) and an email, so they are not left wondering
async function tellRequester(db, ticketId, { title, body, type }) {
  const t = await db.oneOrNone(
    `select t.id, t.church_id as "churchId", t.subject, m.id as "memberId", m.email, m.full_name as "fullName"
     from support_tickets t left join members m on m.id = t.requester_member_id where t.id = $1`, [ticketId]);
  if (!t) return;
  if (t.memberId) await sendInAppNotification(t.churchId, t.memberId, title, body, { ticketId: t.id }, { type, sendWhatsApp: false }).catch(() => {});
  if (t.email) {
    const mail = buildBrandedInfoEmail({
      subject: `${title}: ${String(t.subject || "").slice(0, 60)}`, recipientName: t.fullName || "there", headline: title, intro: body,
      statusPill: "SUPPORT", notes: ["Reply in the portal under Admin › Support, or answer this email."],
      actionLabel: "Open support", actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/beta.html#admin/support`,
    });
    await sendEmail({ to: t.email, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `support:${t.id}:${type}:${Date.now()}` }).catch(() => {});
  }
}

export function createSupportRepliesRouter({ db, requireSuperAdmin }) {
  const r = express.Router();
  r.get(
    "/tickets/:id/church-updates",
    requireSuperAdmin,
    wrap(async (req, res) => {
      const updates = await db.manyOrNone(
        "select * from church_support_updates where ticket_id=$1 order by created_at,id",
        [uuid(req.params.id)]
      );
      res.json({ updates });
    })
  );
  r.post(
    "/tickets/:id/church-updates",
    requireSuperAdmin,
    wrap(async (req, res) => {
      const body = text(req.body.body);
      if (!body) throw failure(400, "Write a reply for the church.");
      await db.tx(async (t) => {
        const ticket = await t.oneOrNone("select * from support_tickets where id=$1 and church_visible for update", [
          uuid(req.params.id),
        ]);
        if (!ticket) throw failure(404, "This ticket does not have a church-facing conversation.");
        await t.none("insert into church_support_updates(ticket_id,author,body)values($1,$2,$3)", [
          ticket.id,
          "Churpay support",
          body,
        ]);
        await t.none("update support_tickets set updated_at=now(), first_response_at=coalesce(first_response_at, now()) where id=$1", [ticket.id]);
      });
      res.status(201).json({ ok: true });
      tellRequester(db, req.params.id, { title: "Churpay answered your question", body: body.slice(0, 480), type: "SUPPORT" })
        .catch((err) => console.error("[support] answer notice", err?.message || err));
    })
  );
  return r;
}
