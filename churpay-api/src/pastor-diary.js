// Pastors' diaries: each pastor's engagements, PUBLIC (members see them) or PRIVATE (pastor, secretary, admins).
// Staff routes live under /admin/church-life/pastor-diary; members read public engagements from
// /church-life/pastor-diary. A pastor sees and edits their own diary; "diary.all" (secretary, admin) sees every one.
import express from "express";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const TIME_RE = /^([01]\d|2[0-3]):[0-5]\d(:[0-5]\d)?$/;

function text(value, max) {
  const v = String(value ?? "").trim();
  return v ? v.slice(0, max) : null;
}
function isoDate(value) {
  const v = String(value ?? "").trim().slice(0, 10);
  return DATE_RE.test(v) ? v : null;
}
function clock(value) {
  const v = String(value ?? "").trim();
  return TIME_RE.test(v) ? v.slice(0, 5) : null;
}
function addDays(iso, n) {
  const d = new Date(`${iso}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() + n);
  return d.toISOString().slice(0, 10);
}
function todayIso() {
  return new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10); // church time (SAST)
}
function fail(status, message) {
  return Object.assign(new Error(message), { status });
}

function serialize(row, { forMembers = false } = {}) {
  const out = {
    id: row.id,
    pastorMemberPk: row.pastor_member_pk,
    pastorName: row.pastor_name || "",
    pastorTitle: row.pastor_title || "",
    title: row.title,
    date: row.starts_on instanceof Date ? row.starts_on.toISOString().slice(0, 10) : String(row.starts_on).slice(0, 10),
    startTime: row.start_time ? String(row.start_time).slice(0, 5) : null,
    endTime: row.end_time ? String(row.end_time).slice(0, 5) : null,
    venue: row.venue || null,
    isOnline: row.is_online === true,
    onlineUrl: row.online_url || null,
    visibility: row.visibility,
    status: row.status,
  };
  if (!forMembers) {
    out.officeNotes = row.office_notes || null;
    out.createdByName = row.created_by_name || null;
    out.createdBy = row.created_by || null;
    out.updatedAt = row.updated_at || null;
  }
  return out;
}

export function createPastorDiaryRouter({ db, requireAuth, staff, permission, growth, hasPermission, accessOf }) {
  const r = express.Router();
  const church = (req) => req.user.church_id || req.user.churchId;
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      if (e?.code === "42P01" || e?.code === "42703") return res.status(503).json({ error: "Pastors' diaries are not available yet. Run migrations and retry." });
      const status = e.status || 500;
      if (status === 500) console.error("[pastor-diary]", e?.message || e);
      res.status(status).json({ error: status === 500 ? "Could not complete this action. Please retry." : e.message });
    }
  };
  const seesAll = (req) => hasPermission(accessOf(req), "diary.all");

  // Whose diaries exist: members with the Pastor role (associate pastors carry it too), plus whoever the church
  // profile names as its pastor even if they sign in as an Admin.
  async function listPastors(churchId) {
    return db.manyOrNone(
      `select m.id as "memberPk", m.full_name as "fullName", m.staff_title as "staffTitle", m.role,
              -- the sign-in's last three digits, so two records with one name can be told apart
              nullif(right(regexp_replace(coalesce(m.phone, ''), '\\D', '', 'g'), 3), '') as "phoneTail"
         from members m
         left join churches c on c.id = m.church_id
        where m.church_id = $1 and m.deleted_at is null
          and (
            lower(coalesce(m.role, '')) = 'pastor'
            or (lower(coalesce(m.role, '')) = 'admin' and (
                  (coalesce(c.pastor_email, '') <> '' and lower(m.email::text) = lower(c.pastor_email))
               or (coalesce(c.pastor_phone, '') <> '' and right(regexp_replace(coalesce(m.phone, ''), '\\D', '', 'g'), 9) = right(regexp_replace(c.pastor_phone, '\\D', '', 'g'), 9))
               or (coalesce(c.pastor_full_name, '') <> '' and lower(trim(m.full_name)) = lower(trim(c.pastor_full_name)))
            ))
          )
        order by case when m.staff_title is null then 0 else 1 end, m.full_name`,
      [churchId]
    );
  }

  async function loadEngagements(churchId, { from, to, pastorPk = null, forMembers = false }) {
    const params = [churchId, from, to];
    let extra = "";
    if (pastorPk) {
      params.push(pastorPk);
      extra += ` and e.pastor_member_pk = $${params.length}`;
    }
    if (forMembers) extra += ` and e.visibility = 'PUBLIC' and e.status = 'ACTIVE'`;
    return db.manyOrNone(
      `select e.*, p.full_name as pastor_name, coalesce(p.staff_title, case when lower(p.role) = 'pastor' then 'Pastor' else '' end) as pastor_title,
              cb.full_name as created_by_name
         from church_pastor_engagements e
         join members p on p.id = e.pastor_member_pk
         left join members cb on cb.id = e.created_by
        where e.church_id = $1 and e.starts_on between $2::date and $3::date ${extra}
        order by e.starts_on, e.start_time nulls first, e.created_at`,
      params
    );
  }

  function range(req, fallbackDays) {
    const from = isoDate(req.query.from) || todayIso();
    let to = isoDate(req.query.to) || addDays(from, fallbackDays);
    if (to < from) to = from;
    if (to > addDays(from, 400)) to = addDays(from, 400);
    return { from, to };
  }

  async function editable(req, id) {
    if (!UUID_RE.test(String(id || ""))) throw fail(400, "Invalid engagement.");
    const row = await db.oneOrNone(`select * from church_pastor_engagements where id = $1 and church_id = $2`, [id, church(req)]);
    if (!row) throw fail(404, "Engagement not found.");
    if (!seesAll(req) && row.pastor_member_pk !== req.user.id) throw fail(403, "You can only change your own diary.");
    return row;
  }

  function readBody(body, existing = null) {
    const has = (k) => Object.prototype.hasOwnProperty.call(body || {}, k);
    const pick = (k, fn, fallback) => (has(k) ? fn(body[k]) : fallback);
    const title = pick("title", (v) => text(v, 160), existing?.title ?? null);
    if (!title) throw fail(400, "Say what the engagement is.");
    const date = pick("date", isoDate, existing ? serialize(existing).date : null);
    if (!date) throw fail(400, "Choose a date.");
    const visibility = pick("visibility", (v) => (String(v || "").toUpperCase() === "PUBLIC" ? "PUBLIC" : "PRIVATE"), existing?.visibility || "PRIVATE");
    const status = pick("status", (v) => (String(v || "").toUpperCase() === "CANCELLED" ? "CANCELLED" : "ACTIVE"), existing?.status || "ACTIVE");
    const isOnline = pick("isOnline", (v) => v === true || v === "true", existing?.is_online === true);
    return {
      title,
      date,
      startTime: pick("startTime", clock, existing?.start_time ? String(existing.start_time).slice(0, 5) : null),
      endTime: pick("endTime", clock, existing?.end_time ? String(existing.end_time).slice(0, 5) : null),
      venue: pick("venue", (v) => text(v, 180), existing?.venue ?? null),
      isOnline,
      onlineUrl: isOnline ? pick("onlineUrl", (v) => text(v, 500), existing?.online_url ?? null) : null,
      visibility,
      status,
      officeNotes: pick("officeNotes", (v) => text(v, 1000), existing?.office_notes ?? null),
    };
  }

  // ---------- staff: portal and pastors app ----------
  r.get("/admin/church-life/pastor-diary", staff, growth, permission("diary.read"), wrap(async (req, res) => {
    const churchId = church(req);
    const all = seesAll(req);
    const pastors = await listPastors(churchId);
    const { from, to } = range(req, 42);
    let pastorPk = UUID_RE.test(String(req.query.pastor || "")) ? String(req.query.pastor) : null;
    if (!all) pastorPk = req.user.id; // a pastor sees their own diary only
    const rows = await loadEngagements(churchId, { from, to, pastorPk });
    res.json({
      ok: true,
      from,
      to,
      canSeeAll: all,
      me: req.user.id,
      // Whether the signed-in account has a diary of its own: an Admin counts only when it is the church profile's pastor.
      meIsPastor: pastors.some((p) => p.memberPk === req.user.id),
      pastors: all ? pastors : pastors.filter((p) => p.memberPk === req.user.id),
      engagements: rows.map((row) => serialize(row)),
    });
  }));

  r.post("/admin/church-life/pastor-diary", staff, growth, permission("diary.write"), wrap(async (req, res) => {
    const churchId = church(req);
    const all = seesAll(req);
    const pastorPk = UUID_RE.test(String(req.body?.pastorMemberPk || "")) ? String(req.body.pastorMemberPk) : req.user.id;
    if (!all && pastorPk !== req.user.id) throw fail(403, "You can only add to your own diary.");
    const pastors = await listPastors(churchId);
    if (!pastors.some((p) => p.memberPk === pastorPk)) throw fail(400, "That person does not have a pastor's diary.");
    const v = readBody(req.body);
    const row = await db.one(
      `insert into church_pastor_engagements
         (church_id, pastor_member_pk, title, starts_on, start_time, end_time, venue, is_online, online_url, visibility, office_notes, status, created_by, updated_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13)
       returning id`,
      [churchId, pastorPk, v.title, v.date, v.startTime, v.endTime, v.venue, v.isOnline, v.onlineUrl, v.visibility, v.officeNotes, v.status, req.user.id]
    );
    const [saved] = await loadEngagements(churchId, { from: v.date, to: v.date, pastorPk }).then((rows) => rows.filter((x) => x.id === row.id));
    res.status(201).json({ ok: true, engagement: serialize(saved || { ...row, ...v }) });
  }));

  r.patch("/admin/church-life/pastor-diary/:id", staff, growth, permission("diary.write"), wrap(async (req, res) => {
    const existing = await editable(req, req.params.id);
    const v = readBody(req.body, existing);
    // The secretary and admins can move an engagement to another pastor's diary (one added to the wrong diary).
    let pastorPk = existing.pastor_member_pk;
    const wanted = String(req.body?.pastorMemberPk || "");
    if (UUID_RE.test(wanted) && wanted !== pastorPk) {
      if (!seesAll(req)) throw fail(403, "You can only change your own diary.");
      if (!(await listPastors(church(req))).some((p) => p.memberPk === wanted)) throw fail(400, "That person does not have a pastor's diary.");
      pastorPk = wanted;
    }
    await db.none(
      `update church_pastor_engagements
          set title=$3, starts_on=$4, start_time=$5, end_time=$6, venue=$7, is_online=$8, online_url=$9, visibility=$10,
              office_notes=$11, status=$12, updated_by=$13, pastor_member_pk=$14, updated_at=now()
        where id=$1 and church_id=$2`,
      [existing.id, church(req), v.title, v.date, v.startTime, v.endTime, v.venue, v.isOnline, v.onlineUrl, v.visibility, v.officeNotes, v.status, req.user.id, pastorPk]
    );
    const [saved] = (await loadEngagements(church(req), { from: v.date, to: v.date, pastorPk })).filter((x) => x.id === existing.id);
    res.json({ ok: true, engagement: serialize(saved) });
  }));

  r.delete("/admin/church-life/pastor-diary/:id", staff, growth, permission("diary.write"), wrap(async (req, res) => {
    const existing = await editable(req, req.params.id);
    await db.none(`delete from church_pastor_engagements where id=$1 and church_id=$2`, [existing.id, church(req)]);
    res.json({ ok: true, deleted: existing.id });
  }));

  // ---------- members: public engagements only, never office notes ----------
  r.get("/church-life/pastor-diary", requireAuth, growth, wrap(async (req, res) => {
    const churchId = church(req);
    if (!churchId) return res.json({ ok: true, engagements: [] });
    const { from, to } = range(req, 21);
    const rows = await loadEngagements(churchId, { from, to, forMembers: true });
    res.json({ ok: true, from, to, engagements: rows.map((row) => serialize(row, { forMembers: true })) });
  }));

  return r;
}
