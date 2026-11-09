// Community help: a member spots a family that needs something and tells the church. The family usually has no
// tie to the church at all, which is the point.
//
// The visibility rule is the whole feature, so it lives in one function and every read goes through it:
//   staff             see everything for their church
//   the member who reported it   see that request
//   the member assigned to it    see that request
//   everyone else                see nothing
// A need names a real household at a real address, often people who never asked to be listed. It is never
// shown to the congregation, and the address is only ever returned to someone on that list.
import express from "express";
import { createNotification } from "./notifications.js";

export const HELP_NEEDS = ["FOOD", "CLOTHES", "REPAIRS", "SCHOOL", "MEDICAL", "FUNERAL", "OTHER"];
export const HELP_STATUSES = ["NEW", "ASSIGNED", "IN_PROGRESS", "HELPED", "DECLINED", "DUPLICATE"];
export const HELP_URGENCIES = ["LOW", "NORMAL", "URGENT"];
export const HELP_FOR_WHOM = ["COMMUNITY", "MEMBER", "SELF"];
const OPEN_STATUSES = ["NEW", "ASSIGNED", "IN_PROGRESS"];
// Help a member asks for themselves goes to the pastor only (founder 2026-11-09: "help for myself should go to pastor
// only"): not admins, not the care team, never the congregation. Every staff read and write checks this.
const seesOwnNeeds = (req) => String(req.user?.role || "").toLowerCase() === "pastor";

const fail = (status, message) => Object.assign(new Error(message), { status });
const str = (v, max = 400) => String(v == null ? "" : v).trim().slice(0, max);
const uuidLike = (v) => /^[0-9a-f-]{36}$/i.test(String(v || ""));
const pick = (value, allowed, fallback) => {
  const v = str(value, 24).toUpperCase();
  return allowed.includes(v) ? v : fallback;
};

function rowToRequest(row, { includeAddress = true } = {}) {
  if (!row) return null;
  const base = {
    id: row.id,
    forWhom: row.for_whom,
    householdName: row.household_name || null,
    contactName: row.contact_name || null,
    needType: row.need_type,
    title: row.title,
    details: row.details || null,
    urgency: row.urgency,
    householdKnows: row.household_knows === true,
    status: row.status,
    raisedByMemberPk: row.raised_by_member_pk,
    raisedByName: row.raisedByName || null,
    assignedMemberPk: row.assigned_member_pk || null,
    assignedName: row.assignedName || null,
    assignedAt: row.assigned_at || null,
    resolutionNote: row.resolution_note || null,
    closedAt: row.closed_at || null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    // a coarse location is safe to show in a list; the street is not
    area: [row.suburb, row.city].filter(Boolean).join(", ") || null,
  };
  if (!includeAddress) return base;
  return {
    ...base,
    contactPhone: row.contact_phone || null,
    addressLine1: row.address_line1 || null,
    suburb: row.suburb || null,
    city: row.city || null,
    postalCode: row.postal_code || null,
    directions: row.directions || null,
  };
}

const SELECT = `
  select r.*,
         rb.full_name as "raisedByName",
         am.full_name as "assignedName"
    from church_help_requests r
    left join members rb on rb.id = r.raised_by_member_pk
    left join members am on am.id = r.assigned_member_pk
`;

const NEED_WORD = {
  FOOD: "food", CLOTHES: "clothes", REPAIRS: "repairs", SCHOOL: "school",
  MEDICAL: "medical help", FUNERAL: "a funeral", OTHER: "help",
};

/** A need nobody sees is a need nobody meets, so the people who can act are told at once.
 *  Pastors and admins only: this is not congregation-wide, and volunteers do not hold the queue. */
async function notifyStaffOfNeed(db, { churchId, request, raisedByName }) {
  try {
    const self = request.for_whom === "SELF";
    const staffRows = await db.manyOrNone(
      `select id from members
        where church_id = $1 and deleted_at is null
          and lower(coalesce(role, '')) = any($2)
        limit 25`,
      [churchId, self ? ["pastor"] : ["pastor", "admin"]]
    );
    const where = [request.suburb, request.city].filter(Boolean).join(", ");
    const urgent = request.urgency === "URGENT";
    const body = self
      ? `${raisedByName || "A member"} asked you for ${NEED_WORD[request.need_type] || "help"}. ${urgent ? "Marked urgent. " : ""}Only the pastor sees this. Open Care.`
      : `${raisedByName || "A member"} reported ${NEED_WORD[request.need_type] || "a need"}`
      + `${request.household_name ? ` for ${request.household_name}` : ""}`
      + `${where ? ` in ${where}` : ""}. ${urgent ? "Marked urgent. " : ""}Open Care to send someone.`;
    for (const row of staffRows) {
      await createNotification({
        churchId,
        memberId: row.id,
        type: "COMMUNITY_HELP_REPORTED",
        title: urgent ? "Urgent: someone needs help" : "Someone needs help",
        body,
        data: {
          kind: "community_help_reported",
          helpRequestId: request.id,
          urgency: request.urgency,
          needType: request.need_type,
        },
        sendWhatsApp: false,
      });
    }
    return staffRows.length;
  } catch (err) {
    // telling the church is important, but never at the cost of losing the report itself
    console.error("[church-help] staff notification failed", err?.message || err);
    return 0;
  }
}

/** Being sent somewhere is useless if you are not told. */
async function notifyAssignee(db, { churchId, request, assignedMemberPk, assignedByName }) {
  try {
    const where = [request.address_line1, request.suburb].filter(Boolean).join(", ");
    await createNotification({
      churchId,
      memberId: assignedMemberPk,
      type: "COMMUNITY_HELP_ASSIGNED",
      title: "Your church asked you to go",
      body: `${assignedByName || "Your church"} asked you to help with "${request.title}"`
        + `${where ? ` at ${where}` : ""}. Open Church Life › Someone needs help.`,
      data: { kind: "community_help_assigned", helpRequestId: request.id, deepLink: "churpaydemo://help" },
      sendWhatsApp: false,
    });
  } catch (err) {
    console.error("[church-help] assignee notification failed", err?.message || err);
  }
}

export function createChurchHelpRouter({ db, requireAuth, staff, permission, growth }) {
  const r = express.Router();
  const church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try { await fn(req, res); } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[church-help]", e.message, e.stack);
      if (e?.code === "42P01" || e?.code === "42703") return res.status(503).json({ error: "Community help is not available yet. Run migrations and retry." });
      res.status(status).json({ error: status === 500 ? "Could not complete this action. Please retry." : e.message });
    }
  };
  const admin = (method, path, perm, fn) => r[method](path, staff, growth, permission(perm), wrap(fn));
  const member = (method, path, fn) => r[method](path, requireAuth, growth, wrap(fn));

  /** A member raises a need. Most of the time it is for someone who is not in the church. */
  member("post", "/church-life/help-requests", async (req, res) => {
    const b = req.body || {};
    const title = str(b.title, 160);
    if (!title) throw fail(400, "Say in a few words what is needed.");
    const forWhom = pick(b.forWhom, HELP_FOR_WHOM, "COMMUNITY");
    const subjectMemberPk = forWhom === "SELF" ? req.user.id : (uuidLike(b.subjectMemberPk) ? b.subjectMemberPk : null);
    // a member is named, not picked: members do not browse the church's people (2026-11-09)
    if (forWhom === "MEMBER" && !subjectMemberPk && !str(b.householdName, 180)) throw fail(400, "Write which member this is for.");

    const row = await db.one(
      `insert into church_help_requests
         (church_id, organization_id, raised_by_member_pk, for_whom, subject_member_pk,
          household_name, contact_name, contact_phone,
          address_line1, suburb, city, postal_code, directions,
          need_type, title, details, urgency, household_knows)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
       returning *`,
      [
        church(req), req.user.organization_id || req.user.organizationId || church(req), req.user.id, forWhom, subjectMemberPk,
        str(b.householdName, 180) || null, str(b.contactName, 180) || null, str(b.contactPhone, 40) || null,
        str(b.addressLine1, 200) || null, str(b.suburb, 120) || null, str(b.city, 120) || null, str(b.postalCode, 20) || null, str(b.directions, 300) || null,
        pick(b.needType, HELP_NEEDS, "OTHER"), title, str(b.details, 2000) || null,
        pick(b.urgency, HELP_URGENCIES, "NORMAL"),
        b.householdKnows === true || b.householdKnows === "true",
      ]
    );
    const told = await notifyStaffOfNeed(db, { churchId: church(req), request: row, raisedByName: req.user.fullName || req.user.full_name });
    res.status(201).json({
      ok: true,
      request: rowToRequest(row),
      staffNotified: told,
      message: told
        ? "Thank you. Your church has been told and will decide who goes."
        : "Thank you. Your church can see this and will decide who goes.",
    });
  });

  /** What this member reported, and what they have been asked to do. Nothing else. */
  member("get", "/church-life/help-requests", async (req, res) => {
    const rows = await db.manyOrNone(
      `${SELECT} where r.church_id = $1 and (r.raised_by_member_pk = $2 or r.assigned_member_pk = $2)
        order by case when r.status in ('NEW','ASSIGNED','IN_PROGRESS') then 0 else 1 end,
                 case r.urgency when 'URGENT' then 0 when 'NORMAL' then 1 else 2 end,
                 r.created_at desc
        limit 100`,
      [church(req), req.user.id]
    );
    res.json({
      ok: true,
      // the address goes to the person who reported it and the person doing the visit, nobody else
      raised: rows.filter((x) => String(x.raised_by_member_pk) === String(req.user.id)).map((x) => rowToRequest(x)),
      assigned: rows.filter((x) => String(x.assigned_member_pk) === String(req.user.id)).map((x) => rowToRequest(x)),
    });
  });

  /** The church's queue. Staff only. */
  admin("get", "/admin/church-life/help-requests", "followups.read", async (req, res) => {
    const status = str(req.query.status, 20).toUpperCase();
    const onlyOpen = str(req.query.open, 5) === "1";
    const where = ["r.church_id = $1"];
    const params = [church(req)];
    if (!seesOwnNeeds(req)) where.push("r.for_whom <> 'SELF'");
    if (HELP_STATUSES.includes(status)) { params.push(status); where.push(`r.status = $${params.length}`); }
    else if (onlyOpen) { params.push(OPEN_STATUSES); where.push(`r.status = any($${params.length})`); }

    const rows = await db.manyOrNone(
      `${SELECT} where ${where.join(" and ")}
        order by case when r.status in ('NEW','ASSIGNED','IN_PROGRESS') then 0 else 1 end,
                 case r.urgency when 'URGENT' then 0 when 'NORMAL' then 1 else 2 end,
                 r.created_at desc
        limit 300`,
      params
    );
    const counts = await db.one(
      `select
         count(*) filter (where status = 'NEW')::int as "new",
         count(*) filter (where status in ('ASSIGNED','IN_PROGRESS'))::int as "inHand",
         count(*) filter (where status = 'HELPED')::int as "helped",
         count(*) filter (where status in ('NEW','ASSIGNED','IN_PROGRESS') and urgency = 'URGENT')::int as "urgent"
       from church_help_requests where church_id = $1 and ($2::boolean or for_whom <> 'SELF')`,
      [church(req), seesOwnNeeds(req)]
    );
    res.json({ ok: true, requests: rows.map((x) => rowToRequest(x)), counts });
  });

  /** The pastor assigns someone, or records what happened. */
  admin("patch", "/admin/church-life/help-requests/:id", "followups.write", async (req, res) => {
    if (!uuidLike(req.params.id)) throw fail(400, "A valid request reference is required.");
    const existing = await db.oneOrNone(`select * from church_help_requests where id=$1 and church_id=$2`, [req.params.id, church(req)]);
    if (!existing || (existing.for_whom === "SELF" && !seesOwnNeeds(req))) throw fail(404, "That request was not found.");
    const b = req.body || {};

    let assignedMemberPk = existing.assigned_member_pk;
    let assignedBy = existing.assigned_by;
    let assignedAt = existing.assigned_at;
    if (Object.hasOwn(b, "assignedMemberPk")) {
      const next = uuidLike(b.assignedMemberPk) ? b.assignedMemberPk : null;
      if (next) {
        const person = await db.oneOrNone(`select id from members where id=$1 and church_id=$2 and deleted_at is null`, [next, church(req)]);
        if (!person) throw fail(400, "That person is not in this church.");
      }
      if (String(next || "") !== String(existing.assigned_member_pk || "")) {
        assignedMemberPk = next;
        assignedBy = next ? req.user.id : null;
        assignedAt = next ? new Date().toISOString() : null;
      }
    }

    // assigning someone moves it off NEW on its own, so the queue does not need tidying by hand
    let status = Object.hasOwn(b, "status") ? pick(b.status, HELP_STATUSES, existing.status) : existing.status;
    if (assignedMemberPk && status === "NEW") status = "ASSIGNED";
    const closing = ["HELPED", "DECLINED", "DUPLICATE"].includes(status);

    const row = await db.one(
      `update church_help_requests set
         status = $3,
         assigned_member_pk = $4,
         assigned_by = $5,
         assigned_at = $6,
         urgency = $7,
         resolution_note = coalesce($8, resolution_note),
         closed_by = case when $9::boolean then $10::uuid else null end,
         closed_at = case when $9::boolean then coalesce(closed_at, now()) else null end,
         updated_at = now()
       where id = $1 and church_id = $2
       returning *`,
      [
        existing.id, church(req), status, assignedMemberPk, assignedBy, assignedAt,
        Object.hasOwn(b, "urgency") ? pick(b.urgency, HELP_URGENCIES, existing.urgency) : existing.urgency,
        Object.hasOwn(b, "resolutionNote") ? (str(b.resolutionNote, 2000) || null) : null,
        closing, req.user.id,
      ]
    );
    if (assignedMemberPk && String(assignedMemberPk) !== String(existing.assigned_member_pk || "")) {
      await notifyAssignee(db, { churchId: church(req), request: row, assignedMemberPk, assignedByName: req.user.fullName || req.user.full_name });
    }
    const full = await db.oneOrNone(`${SELECT} where r.id = $1`, [row.id]);
    res.json({ ok: true, request: rowToRequest(full), message: assignedMemberPk && !existing.assigned_member_pk ? "Assigned." : "Updated." });
  });

  return r;
}
