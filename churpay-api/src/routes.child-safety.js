import express from "express";
const roles = new Set(["admin", "super"]);
const fail = (status, message) => Object.assign(new Error(message), { status });
const uuid = (value) => {
  if (!/^[0-9a-f-]{36}$/i.test(String(value || ""))) throw fail(400, "A valid record reference is required.");
  return value;
};
const str = (v, max = 2000) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
export function createChildSafetyRouter({ db, requireAuth, staff, permission, growth }) {
  const r = express.Router(),
    church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      const status = e.status || (["P0001", "23505", "23514"].includes(e.code) ? 409 : 500);
      if (status === 500) console.error("[child-safety]", e.message);
      res.status(status).json({ error: status === 500 ? "Could not complete this action. Please retry." : e.message });
    }
  };
  const audit = (t, req, action, entity, details = {}) =>
    t.none(
      "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details) values($1,$2,$3,$4,$5::jsonb)",
      [church(req), req.user.id, action, entity, JSON.stringify(details)]
    );
  const admin = (method, path, perm, fn) => r[method](path, staff, growth, permission(perm), wrap(fn));
  const member = (method, path, fn) => r[method](path, requireAuth, growth, wrap(fn));
  const load = async (t, req, own = false, lock = false) => {
    const child = await t.oneOrNone(
      `select * from church_household_children where id=$1 and church_id=$2 ${own ? "and parent_member_pk=$3" : ""} ${lock ? "for update" : ""}`,
      [uuid(req.params.id), church(req), ...(own ? [req.user.id] : [])]
    );
    if (!child) throw fail(404, "Child profile not found.");
    return child;
  };
  const details = async (req, res, own) => {
    const child = await load(db, req, own);
    const collectors = await db.manyOrNone(
      "select c.id,c.member_pk,c.status,m.full_name from church_child_collectors c join members m on m.id=c.member_pk where c.child_id=$1 and c.church_id=$2 order by m.full_name",
      [child.id, church(req)]
    );
    res.json({ child, collectors });
  };
  member("get", "/church-life/household-children/:id/safety", (req, res) => details(req, res, true));
  admin("get", "/admin/children/:id/safety", "children.contact.read", (req, res) => details(req, res, false));
  const save = async (req, res, own) => {
    const body = req.body,
      status = str(body.allergyStatus, 20).toUpperCase();
    if (!["UNKNOWN", "NONE", "RECORDED"].includes(status))
      throw fail(400, "Choose unknown, no known allergies, or recorded allergies.");
    if (status === "RECORDED" && !str(body.allergyNotes)) throw fail(400, "Record the allergy details.");
    const child = await db.tx(async (t) => {
      const old = await load(t, req, own, true);
      if (Number(body.version) !== old.safety_version)
        throw fail(409, "Safety information changed. Reload it before saving.");
      if (own && Object.hasOwn(body, "roomId")) throw fail(403, "A staff member assigns rooms.");
      let roomId = Object.hasOwn(body, "roomId") ? (body.roomId ? uuid(body.roomId) : null) : old.room_id;
      if (
        roomId &&
        !(await t.oneOrNone(
          "select id from church_resources where id=$1 and church_id=$2 and kind='ROOM' and active=true",
          [roomId, church(req)]
        ))
      )
        throw fail(400, "Choose an active room in this church.");
      const row = await t.one(
        "update church_household_children set allergy_status=$3,allergy_notes=$4,medical_notes=$5,emergency_contact_name=$6,emergency_contact_phone=$7,room_id=$8,safety_version=safety_version+1,updated_at=now() where id=$1 and church_id=$2 returning *",
        [
          old.id,
          church(req),
          status,
          status === "RECORDED" ? str(body.allergyNotes) : null,
          str(body.medicalNotes),
          str(body.emergencyContactName, 180),
          str(body.emergencyContactPhone, 80),
          roomId,
        ]
      );
      await audit(t, req, "CHILD_SAFETY_UPDATED", old.id, { version: row.safety_version });
      return row;
    });
    res.json({ child });
  };
  member("put", "/church-life/household-children/:id/safety", (req, res) => save(req, res, true));
  admin("put", "/admin/children/:id/safety", "children.checkins.write", (req, res) => save(req, res, false));
  admin("get", "/admin/children/rooms", "children.household.read", async (req, res) => {
    const resources = await db.manyOrNone(
      "select id,name,capacity from church_resources where church_id=$1 and active=true and kind='ROOM' order by name",
      [church(req)]
    );
    res.json({ resources });
  });
  admin("get", "/admin/children/safety-directory", "children.contact.read", async (req, res) => {
    const search = "%" + str(req.query.search, 120) + "%",
      offset = Math.max(0, Number(req.query.offset) || 0),
      limit = 50;
    const rows = await db.manyOrNone(
      "select c.*,m.full_name as parent_name,r.name as room_name,count(*)over()::int as total_count from church_household_children c join members m on m.id=c.parent_member_pk left join church_resources r on r.id=c.room_id where c.church_id=$1 and c.active=true and (coalesce(trim(c.relationship), '') = '' or c.relationship ~* '^\\s*(child|son|daughter|kid|step[\\s_-]?child|foster|ward|dependa[nt]t)') and (c.child_name ilike $2 or m.full_name ilike $2) order by c.child_name,c.id limit $3 offset $4",
      [church(req), search, limit, offset]
    );
    const total = rows.length
      ? rows[0].total_count
      : Number(
          (
            await db.one(
              "select count(*) as count from church_household_children c join members m on m.id=c.parent_member_pk where c.church_id=$1 and c.active=true and (coalesce(trim(c.relationship), '') = '' or c.relationship ~* '^\\s*(child|son|daughter|kid|step[\\s_-]?child|foster|ward|dependa[nt]t)') and (c.child_name ilike $2 or m.full_name ilike $2)",
              [church(req), search]
            )
          ).count
        );
    res.json({ children: rows, meta: { count: total, limit, offset } });
  });
  admin("put", "/admin/children/:id/collectors", "children.pickups.write", async (req, res) => {
    if (!roles.has(req.user.role)) throw fail(403, "An authorised administrator must review collector permissions.");
    const list = req.body.collectors;
    if (!Array.isArray(list) || !list.length || list.length > 30)
      throw fail(400, "Record at least one collector, up to 30.");
    if (!str(req.body.reviewReason, 1000)) throw fail(400, "Record the basis for this collector review.");
    const result = await db.tx(async (t) => {
      const child = await load(t, req, false, true);
      if (Number(req.body.version) !== child.safety_version)
        throw fail(409, "The child record changed. Reload before reviewing collectors.");
      const ids = list.map((x) => uuid(x.memberPk));
      if (new Set(ids).size !== ids.length) throw fail(400, "Each collector may be listed once.");
      const members = await t.manyOrNone(
        "select id from members where church_id=$1 and id=any($2::uuid[]) and deleted_at is null",
        [church(req), ids]
      );
      if (members.length !== ids.length) throw fail(400, "Every collector must have a profile in this church.");
      for (const row of list) {
        if (!["APPROVED", "PROHIBITED"].includes(row.status))
          throw fail(400, "Choose approved or prohibited for each collector.");
      }
      await t.none("delete from church_child_collectors where child_id=$1", [child.id]);
      for (const row of list)
        await t.none(
          "insert into church_child_collectors(church_id,child_id,member_pk,status,reason,updated_by) values($1,$2,$3,$4,$5,$6)",
          [church(req), child.id, row.memberPk, row.status, str(req.body.reviewReason, 1000), req.user.id]
        );
      const updated = await t.one(
        "update church_household_children set collectors_reviewed_at=now(),safety_version=safety_version+1 where id=$1 returning safety_version",
        [child.id]
      );
      await audit(t, req, "CHILD_COLLECTORS_REVIEWED", child.id, {
        collectorIds: ids,
        reviewReason: str(req.body.reviewReason, 1000),
      });
      return updated;
    });
    res.json({ ok: true, ...result });
  });
  admin("get", "/admin/children/emergency-roster", "children.contact.read", async (req, res) => {
    const rows = await db.manyOrNone(
      `select cc.id,cc.child_name,cc.parent_name,cc.parent_phone,cc.checked_in_at,cc.room_id,r.name as room_name,c.allergy_status,c.allergy_notes,c.medical_notes,c.emergency_contact_name,c.emergency_contact_phone,cc.service_id
   from church_children_checkins cc left join church_household_children c on c.id=cc.household_child_id left join church_resources r on r.id=cc.room_id where cc.church_id=$1 and cc.checked_out_at is null order by r.name,cc.child_name`,
      [church(req)]
    );
    res.json({ children: rows, generatedAt: new Date().toISOString() });
  });
  admin("patch", "/admin/children/checkins/:id/room", "children.checkins.write", async (req, res) => {
    const row = await db.oneOrNone(
      "update church_children_checkins set room_id=$3,updated_at=now() where id=$1 and church_id=$2 and checked_out_at is null returning *",
      [uuid(req.params.id), church(req), uuid(req.body.roomId)]
    );
    if (!row) throw fail(409, "This child is no longer checked in.");
    await audit(db, req, "CHILD_ROOM_CHANGED", row.id, { roomId: row.room_id });
    res.json({ checkIn: row });
  });
  admin("post", "/admin/children/promote-grades", "children.checkins.write", async (req, res) => {
    if (!roles.has(req.user.role)) throw fail(403, "An authorised administrator must promote grades.");
    const rows = req.body.children;
    if (!Array.isArray(rows) || !rows.length || rows.length > 500)
      throw fail(400, "Choose 1 to 500 children and their next grades.");
    if (new Set(rows.map(row => uuid(row.id))).size !== rows.length) throw fail(400, "Choose each child once.");
    if (rows.some(row => !str(row.grade, 60) || !Number.isInteger(Number(row.version)))) throw fail(400, "Every child needs a next grade and the version you reviewed.");
    await db.tx(async (t) => {
      for (const row of [...rows].sort((a,b) => a.id.localeCompare(b.id))) {
        const saved = await t.oneOrNone(
          "update church_household_children set school_grade=$3,safety_version=safety_version+1,updated_at=now() where id=$1 and church_id=$2 and safety_version=$4 returning id",
          [uuid(row.id), church(req), str(row.grade, 60), Number(row.version)]
        );
        if (!saved) throw fail(409, "A selected child changed. Reload the grade list; nothing was promoted.");
        await audit(t, req, "CHILD_GRADE_PROMOTED", saved.id, { grade: str(row.grade, 60) });
      }
    });
    res.json({ ok: true, count: rows.length });
  });
  admin("post", "/admin/children/checkins/:id/pickup-review", "children.pickups.write", async (req, res) => {
    const reason = str(req.body.reason, 1500),
      collector = str(req.body.collectorName, 180),
      evidence = str(req.body.identityEvidence, 1500);
    if (!reason || !collector || !evidence)
      throw fail(400, "Record the reason, collector name and identity checks performed.");
    const checkin = await db.oneOrNone(
      "select id from church_children_checkins where id=$1 and church_id=$2 and checked_out_at is null",
      [uuid(req.params.id), church(req)]
    );
    if (!checkin) throw fail(404, "Active check-in not found.");
    const request = await db.one(
      "insert into church_child_pickup_overrides(church_id,checkin_id,requested_by,reason,collector_name,identity_evidence) values($1,$2,$3,$4,$5,$6) returning *",
      [church(req), checkin.id, req.user.id, reason, collector, evidence]
    );
    await audit(db, req, "CHILD_PICKUP_REVIEW_REQUESTED", checkin.id, { requestId: request.id });
    res.status(201).json({ request });
  });
  admin("get", "/admin/children/pickup-reviews", "children.pickups.write", async (req, res) => {
    const requests = await db.manyOrNone(
      "select o.*,cc.child_name,m.full_name as requested_by_name from church_child_pickup_overrides o join church_children_checkins cc on cc.id=o.checkin_id join members m on m.id=o.requested_by where o.church_id=$1 and o.status='PENDING' order by o.created_at",
      [church(req)]
    );
    res.json({ requests });
  });
  admin("post", "/admin/children/pickup-reviews/:id/resolve", "children.pickups.write", async (req, res) => {
    if (!roles.has(req.user.role)) throw fail(403, "An authorised administrator must resolve pickup exceptions.");
    const status = req.body.approve === true ? "APPROVED" : "REJECTED";
    await db.tx(async (t) => {
      const o = await t.oneOrNone(
        "select * from church_child_pickup_overrides where id=$1 and church_id=$2 and status='PENDING' for update",
        [uuid(req.params.id), church(req)]
      );
      if (!o) throw fail(409, "This request is already resolved.");
      if (o.requested_by === req.user.id) throw fail(403, "A different supervisor must review this request.");
      await t.none("update church_child_pickup_overrides set status=$2,approved_by=$3,resolved_at=now() where id=$1", [
        o.id,
        status,
        req.user.id,
      ]);
      if (status === "APPROVED") {
        const released = await t.oneOrNone(
          "update church_children_checkins set checked_out_at=now(),checkout_method='TEACHER',checked_out_by_member_pk=$3,checked_out_by_role=$4,picked_up_parent_name=$5,checkout_notes=$6,updated_at=now() where id=$1 and church_id=$2 and checked_out_at is null returning id",
          [o.checkin_id, church(req), req.user.id, req.user.role, o.collector_name, "Supervisor review " + o.id]
        );
        if (!released) throw fail(409, "The child was already released; refresh the roster.");
        // Persist the guardian notice in the release transaction. Delivery cannot erase it.
        await t.none(`insert into notifications(church_id,member_id,type,title,body,data,data_json)
          select $1,guardian.id,'CHILD_PICKUP_SUPERVISED','Supervised child pickup',
            cc.child_name || ' was released to ' || $3 || ' after a supervisor reviewed the pickup. Contact the children’s team with any concern.',
            jsonb_build_object('checkInId',cc.id,'reviewId',$4::text,'source','children_pickup'),
            jsonb_build_object('checkInId',cc.id,'reviewId',$4::text,'source','children_pickup')
          from church_children_checkins cc
          join members guardian on guardian.church_id=cc.church_id and guardian.deleted_at is null
          where cc.id=$2 and cc.church_id=$1 and (guardian.id=cc.parent_member_pk or guardian.id in (
            select related.parent_member_pk from church_household_children original
            join church_household_children related on related.church_id=original.church_id
              and related.child_member_pk=original.child_member_pk and related.active=true
            where original.id=cc.household_child_id and original.child_member_pk is not null
          ))`, [church(req), released.id, o.collector_name, o.id]);
      }
      await audit(t, req, "CHILD_PICKUP_REVIEW_" + status, o.checkin_id, { requestId: o.id });
    });
    res.json({ ok: true, status });
  });
  return r;
}
