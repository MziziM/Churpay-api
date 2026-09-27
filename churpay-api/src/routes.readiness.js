import express from "express";
// Any 8-4-4-4-12 hex id: older rows (members especially) carry ids that are not RFC version 1-5.
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const fail = (status, message) => Object.assign(new Error(message), { status });
const text = (value, max = 2000) =>
  String(value ?? "")
    .trim()
    .slice(0, max);
const id = (value) => {
  if (!UUID.test(String(value || ""))) throw fail(400, "A valid record reference is required.");
  return value;
};
const date = (value) => {
  const d = new Date(value);
  if (!value || !Number.isFinite(d.getTime())) throw fail(400, "Enter a valid date and time.");
  return d.toISOString();
};
export function validatePlanItems(input) {
  if (!Array.isArray(input) || input.length > 200) throw fail(400, "A service plan can contain up to 200 items.");
  return input.map((item, index) => {
    const title = text(item.title, 180),
      durationSeconds = Number(item.durationSeconds ?? 300);
    if (!title || !Number.isInteger(durationSeconds) || durationSeconds < 0 || durationSeconds > 14400)
      throw fail(400, `Item ${index + 1} needs a title and a duration from 0 to 240 minutes.`);
    const resources = (Array.isArray(item.resources) ? item.resources : []).slice(0, 15).map((resource) => {
      let url;
      try {
        url = new URL(resource.url);
      } catch {
        throw fail(400, "A rehearsal resource needs a complete HTTPS link.");
      }
      if (url.protocol !== "https:") throw fail(400, "Rehearsal resource links must use HTTPS.");
      return { label: text(resource.label, 100) || "Open resource", url: url.href };
    });
    return {
      title,
      durationSeconds,
      kind: ["SONG", "READING", "PRAYER", "MESSAGE", "OTHER"].includes(item.kind) ? item.kind : "OTHER",
      songId: item.songId ? id(item.songId) : null,
      key: text(item.key, 30),
      arrangement: text(item.arrangement, 120),
      leader: text(item.leader, 120),
      notes: text(item.notes),
      resources,
      illo: /^ob-[a-z-]{2,30}$/.test(String(item.illo || "")) ? item.illo : null,
      illoPicked: item.illoPicked === true,
    };
  });
}
export function createReadinessRouter({ db, requireAuth, staff, permission, growth }) {
  const router = express.Router();
  const church = (req) => id(req.user?.church_id || req.user?.churchId);
  const audit = (t, req, action, entityId, details = {}) =>
    t.none(
      "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details) values($1,$2,$3,$4,$5::jsonb)",
      [church(req), req.user.id, action, entityId, JSON.stringify(details)]
    );
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (err) {
      const status = err.status || (["P0001", "23505", "23514", "23P01"].includes(err.code) ? 409 : 500);
      if (status === 500) console.error("[readiness]", err.message);
      res
        .status(status)
        .json({ error: status === 500 ? "Could not complete this action. Retry or contact support." : err.message });
    }
  };
  const admin = (method, path, perm, fn) => router[method](path, staff, growth, permission(perm), wrap(fn));
  const member = (method, path, fn) => router[method](path, requireAuth, growth, wrap(fn));
  const service = async (t, req, lock = false) => {
    const row = await t.oneOrNone(
      `select * from church_services where id=$1 and church_id=$2 ${lock ? "for update" : ""}`,
      [id(req.params.serviceId), church(req)]
    );
    if (!row) throw fail(404, "Service not found.");
    return row;
  };
  const version = (row, expected) => {
    if (Number(expected) !== Number(row?.version || 0))
      throw fail(409, "Someone changed this record. Reload it before saving your changes.");
  };
  admin("get", "/admin/planning/catalog", "services.read", async (req, res) => {
    const [songs, templates, services] = await Promise.all([
      db.manyOrNone("select * from church_songs where church_id=$1 order by lower(title),id", [church(req)]),
      db.manyOrNone("select * from church_plan_templates where church_id=$1 order by lower(name),id", [church(req)]),
      db.manyOrNone(
        `select s.id,s.service_name,s.service_date,s.starts_at,s.ends_at,s.published,
          coalesce(jsonb_array_length(p.items),0)::int as item_count,p.published_at as plan_published_at,
          (select count(*)::int from ministry_schedules ms where ms.service_id=s.id and ms.church_id=s.church_id) as team_count,
          (select count(*)::int from ministry_schedule_assignments a join ministry_schedules ms on ms.id=a.schedule_id
            where ms.service_id=s.id and ms.church_id=s.church_id and a.status in ('ASSIGNED','CONFIRMED')) as people_count
        from church_services s left join church_service_plans p on p.service_id=s.id
        where s.church_id=$1 and s.service_date>=current_date-30 order by s.service_date,s.starts_at`,
        [church(req)]
      ),
    ]);
    res.json({ songs, templates, services });
  });
  const loadPlan = (s) =>
    db.oneOrNone("select * from church_service_plans where service_id=$1 and church_id=$2", [s.id, s.church_id]);
  const emptyPlan = { items: [], version: 0, notes: "", rehearsal_at: null, published_at: null };
  // The service's teams: every ministry schedule linked to it, with the people on it.
  const loadTeams = async (t, s) => {
    const teams = await t.manyOrNone(
      `select ms.id,ms.ministry_id,ms.status,ms.title,m.name as ministry_name from ministry_schedules ms
      join church_ministries m on m.id=ms.ministry_id where ms.service_id=$1 and ms.church_id=$2 order by lower(m.name),ms.id`,
      [s.id, s.church_id]
    );
    if (!teams.length) return [];
    const people = await t.manyOrNone(
      `select a.id,a.schedule_id,a.member_pk,a.status,a.ministry_role_id,m.full_name,r.role_name from ministry_schedule_assignments a
      join members m on m.id=a.member_pk left join church_ministry_roles r on r.id=a.ministry_role_id
      where a.schedule_id=any($1::uuid[]) and a.status<>'DECLINED' order by lower(m.full_name)`,
      [teams.map((x) => x.id)]
    );
    return teams.map((x) => ({ ...x, people: people.filter((p) => p.schedule_id === x.id) }));
  };
  admin("get", "/admin/planning/services/:serviceId", "services.read", async (req, res) => {
    const s = await service(db, req);
    const [plan, teams, ministries] = await Promise.all([
      loadPlan(s),
      loadTeams(db, s),
      db.manyOrNone(
        `select m.id,m.name,coalesce((select jsonb_agg(jsonb_build_object('memberPk',v.member_pk,'name',mb.full_name,'roleId',v.ministry_role_id,'role',r.role_name) order by lower(mb.full_name))
          from volunteer_role_terms v join members mb on mb.id=v.member_pk and mb.deleted_at is null left join church_ministry_roles r on r.id=v.ministry_role_id
          where v.ministry_id=m.id and v.church_id=m.church_id and upper(v.status)='ACTIVE'),'[]'::jsonb) as volunteers
        from church_ministries m where m.church_id=$1 and m.active order by lower(m.name)`,
        [s.church_id]
      ),
    ]);
    res.json({ service: s, plan: plan || emptyPlan, teams, ministries });
  });
  member("get", "/church-life/services/:serviceId/plan", async (req, res) => {
    const s = await service(db, req);
    if (!s.published) throw fail(404, "Service plan is not published.");
    const plan = await loadPlan(s);
    if (plan && !plan.published_at) throw fail(404, "Service plan is not published.");
    res.json({ service: s, plan: plan || emptyPlan });
  });
  const tellServing = (t, s, where, params) =>
    t.none(
      `insert into notifications(church_id,member_id,type,title,body,data,data_json)
      select $1,a.member_pk,'SERVING_SCHEDULED','You are serving',ms.title||' · '||to_char(ms.schedule_date,'Dy DD Mon')||'. Open Serving in the app to accept or decline.',
        jsonb_build_object('scheduleId',ms.id::text,'serviceId',$2::text),jsonb_build_object('scheduleId',ms.id::text,'serviceId',$2::text)
      from ministry_schedule_assignments a join ministry_schedules ms on ms.id=a.schedule_id join members m on m.id=a.member_pk and m.deleted_at is null
      where a.church_id=$1 and a.status='ASSIGNED' and ${where}`,
      [s.church_id, s.id, ...params]
    );
  // Publish: the pastors app sees the order and every draft team for this service goes out to its people.
  admin("post", "/admin/planning/services/:serviceId/publish", "services.write", async (req, res) => {
    const publish = req.body.publish !== false;
    const plan = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const row = await t.one(
        `insert into church_service_plans(service_id,church_id,items,updated_by,published_at,published_by) values($1,$2,'[]'::jsonb,$3,${publish ? "now()" : "null"},${publish ? "$3" : "null"})
        on conflict(service_id) do update set published_at=${publish ? "now()" : "null"},published_by=${publish ? "$3" : "null"} returning *`,
        [s.id, s.church_id, req.user.id]
      );
      if (publish) {
        const flipped = await t.manyOrNone(
          "update ministry_schedules set status='PUBLISHED',updated_by=$3,updated_at=now() where service_id=$1 and church_id=$2 and status='DRAFT' returning id",
          [s.id, s.church_id, req.user.id]
        );
        if (flipped.length) await tellServing(t, s, "ms.id=any($3::uuid[])", [flipped.map((x) => x.id)]);
      }
      await audit(t, req, publish ? "SERVICE_PLAN_PUBLISHED" : "SERVICE_PLAN_UNPUBLISHED", s.id, {});
      return row;
    });
    res.json({ plan });
  });
  // Teams on a service: add a ministry, put people on it, take them off.
  admin("post", "/admin/planning/services/:serviceId/teams", "schedules.write", async (req, res) => {
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const m = await t.oneOrNone("select id,name,campus_id from church_ministries where id=$1 and church_id=$2 and active", [
        id(req.body.ministryId),
        s.church_id,
      ]);
      if (!m) throw fail(400, "Choose a team in this church.");
      if (await t.oneOrNone("select 1 from ministry_schedules where service_id=$1 and ministry_id=$2", [s.id, m.id]))
        throw fail(409, m.name + " is already on this service.");
      const plan = await loadPlan(s);
      const row = await t.one(
        `insert into ministry_schedules(church_id,campus_id,ministry_id,service_id,schedule_date,title,status,created_by,updated_by)
        values($1,$2,$3,$4,(select service_date from church_services where id=$4),$5,$6,$7,$7) returning id`,
        [s.church_id, m.campus_id, m.id, s.id, m.name + " · " + s.service_name, plan?.published_at ? "PUBLISHED" : "DRAFT", req.user.id]
      );
      await audit(t, req, "SERVICE_TEAM_ADDED", s.id, { scheduleId: row.id, ministryId: m.id });
      return loadTeams(t, s);
    });
    res.json({ teams });
  });
  admin("delete", "/admin/planning/services/:serviceId/teams/:scheduleId", "schedules.write", async (req, res) => {
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const gone = await t.oneOrNone(
        "delete from ministry_schedules ms where id=$1 and service_id=$2 and church_id=$3 and not exists(select 1 from ministry_schedule_assignments a where a.schedule_id=ms.id and a.status in ('CONFIRMED','SERVED')) returning id",
        [id(req.params.scheduleId), s.id, s.church_id]
      );
      if (!gone) throw fail(409, "Someone on this team has already accepted. Take people off one by one first.");
      await audit(t, req, "SERVICE_TEAM_REMOVED", s.id, { scheduleId: gone.id });
      return loadTeams(t, s);
    });
    res.json({ teams });
  });
  admin("post", "/admin/planning/services/:serviceId/teams/:scheduleId/people", "schedules.write", async (req, res) => {
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const ms = await t.oneOrNone("select * from ministry_schedules where id=$1 and service_id=$2 and church_id=$3", [
        id(req.params.scheduleId),
        s.id,
        s.church_id,
      ]);
      if (!ms) throw fail(404, "Team not found on this service.");
      const m = await t.oneOrNone(
        "select id,member_id from members where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL'",
        [id(req.body.memberPk), s.church_id]
      );
      if (!m) throw fail(400, "Choose an active member of this church.");
      const roleId = req.body.ministryRoleId ? id(req.body.ministryRoleId) : null;
      if (roleId && !(await t.oneOrNone("select 1 from church_ministry_roles where id=$1 and ministry_id=$2", [roleId, ms.ministry_id])))
        throw fail(400, "That role is not part of this team.");
      const a = await t.one(
        `insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,member_id,ministry_role_id,status,assigned_by) values($1,$2,$3,$4,$5,'ASSIGNED',$6)
        on conflict(schedule_id,member_pk) do update set status='ASSIGNED',ministry_role_id=excluded.ministry_role_id,responded_at=null,updated_at=now() returning id`,
        [s.church_id, ms.id, m.id, m.member_id, roleId, req.user.id]
      );
      if (ms.status === "PUBLISHED") await tellServing(t, s, "a.id=$3", [a.id]);
      await audit(t, req, "SERVICE_TEAM_PERSON_ADDED", s.id, { scheduleId: ms.id, assignmentId: a.id });
      return loadTeams(t, s);
    });
    res.json({ teams });
  });
  admin("delete", "/admin/planning/services/:serviceId/people/:assignmentId", "schedules.write", async (req, res) => {
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const gone = await t.oneOrNone(
        "delete from ministry_schedule_assignments a using ministry_schedules ms where a.id=$1 and ms.id=a.schedule_id and ms.service_id=$2 and a.church_id=$3 and a.status<>'SERVED' returning a.id",
        [id(req.params.assignmentId), s.id, s.church_id]
      );
      if (!gone) throw fail(404, "This person is not on the service.");
      await audit(t, req, "SERVICE_TEAM_PERSON_REMOVED", s.id, { assignmentId: gone.id });
      return loadTeams(t, s);
    });
    res.json({ teams });
  });
  admin("get", "/admin/planning/people", "schedules.read", async (req, res) => {
    const q = text(req.query.search, 80);
    if (q.length < 2) return res.json({ people: [] });
    const people = await db.manyOrNone(
      "select id as \"memberPk\",full_name as name from members where church_id=$1 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL' and full_name ilike $2 order by lower(full_name) limit 12",
      [church(req), "%" + q + "%"]
    );
    res.json({ people });
  });
  admin("put", "/admin/planning/services/:serviceId", "services.write", async (req, res) => {
    const items = validatePlanItems(req.body.items),
      rehearsalAt = req.body.rehearsalAt ? date(req.body.rehearsalAt) : null;
    const plan = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const old = await t.oneOrNone("select * from church_service_plans where service_id=$1", [s.id]);
      version(old, req.body.version);
      const songIds = items.map((x) => x.songId).filter(Boolean);
      if (songIds.length) {
        const valid = await t.manyOrNone("select id from church_songs where church_id=$1 and id=any($2::uuid[])", [
          church(req),
          songIds,
        ]);
        if (new Set(valid.map((x) => x.id)).size !== new Set(songIds).size)
          throw fail(400, "A selected song is unavailable in this church.");
      }
      const saved = await t.one(
        `insert into church_service_plans(service_id,church_id,items,rehearsal_at,notes,updated_by) values($1,$2,$3::jsonb,$4,$5,$6)
    on conflict(service_id) do update set items=excluded.items,rehearsal_at=excluded.rehearsal_at,notes=excluded.notes,updated_by=excluded.updated_by,updated_at=now(),version=church_service_plans.version+1 returning *`,
        [s.id, church(req), JSON.stringify(items), rehearsalAt, text(req.body.notes), req.user.id]
      );
      await audit(t, req, "SERVICE_PLAN_SAVED", s.id, { version: saved.version, itemCount: items.length });
      return saved;
    });
    res.json({ plan });
  });
  for (const [kind, table, label] of [
    ["songs", "church_songs", "title"],
    ["templates", "church_plan_templates", "name"],
  ]) {
    admin("post", `/admin/planning/${kind}`, "services.write", async (req, res) => {
      const name = text(req.body[label], 180);
      if (!name) throw fail(400, "Enter a name.");
      let row;
      if (kind === "templates")
        row = await db.one(
          "insert into church_plan_templates(church_id,name,items,notes) values($1,$2,$3::jsonb,$4) returning *",
          [church(req), name, JSON.stringify(validatePlanItems(req.body.items || [])), text(req.body.notes)]
        );
      else {
        const arrangements = validatePlanItems(
          (req.body.arrangements || []).map((x) => ({
            ...x,
            title: x.title || x.arrangement || "Arrangement",
            kind: "SONG",
          }))
        );
        row = await db.one(
          "insert into church_songs(church_id,title,author,arrangements,license_reference) values($1,$2,$3,$4::jsonb,$5) returning *",
          [
            church(req),
            name,
            text(req.body.author, 180),
            JSON.stringify(arrangements),
            text(req.body.licenseReference, 180),
          ]
        );
      }
      await audit(db, req, kind === "songs" ? "SONG_CREATED" : "PLAN_TEMPLATE_CREATED", row.id);
      res.status(201).json({ record: row });
    });
    admin("put", `/admin/planning/${kind}/:id`, "services.write", async (req, res) => {
      const name = text(req.body[label], 180);
      if (!name) throw fail(400, "Enter a name.");
      const record = await db.tx(async (t) => {
        const old = await t.oneOrNone(`select * from ${table} where id=$1 and church_id=$2 for update`, [
          id(req.params.id),
          church(req),
        ]);
        if (!old) throw fail(404, "Record not found.");
        version(old, req.body.version);
        let row;
        if (kind === "templates")
          row = await t.one(
            "update church_plan_templates set name=$2,items=$3::jsonb,notes=$4,version=version+1,updated_at=now() where id=$1 returning *",
            [old.id, name, JSON.stringify(validatePlanItems(req.body.items || [])), text(req.body.notes)]
          );
        else {
          const arrangements = validatePlanItems(
            (req.body.arrangements || []).map((x) => ({ ...x, title: x.title || "Arrangement", kind: "SONG" }))
          );
          row = await t.one(
            "update church_songs set title=$2,author=$3,arrangements=$4::jsonb,license_reference=$5,version=version+1,updated_at=now() where id=$1 returning *",
            [
              old.id,
              name,
              text(req.body.author, 180),
              JSON.stringify(arrangements),
              text(req.body.licenseReference, 180),
            ]
          );
        }
        await audit(t, req, "PLANNING_RECORD_UPDATED", row.id, { kind, version: row.version });
        return row;
      });
      res.json({ record });
    });
    admin("delete", `/admin/planning/${kind}/:id`, "services.write", async (req, res) => {
      const row = await db.oneOrNone(`delete from ${table} where id=$1 and church_id=$2 and version=$3 returning id`, [
        id(req.params.id),
        church(req),
        Number(req.body.version),
      ]);
      if (!row) throw fail(409, "Record changed or is no longer available.");
      await audit(db, req, "PLANNING_RECORD_REMOVED", row.id, { kind });
      res.json({ ok: true });
    });
  }
  member("get", "/church-life/availability", async (req, res) => {
    const rows = await db.manyOrNone(
      "select * from ministry_member_blockouts where church_id=$1 and member_pk=$2 and ends_at>=now() order by starts_at",
      [church(req), req.user.id]
    );
    res.json({ blockouts: rows });
  });
  member("post", "/church-life/availability", async (req, res) => {
    const startsAt = date(req.body.startsAt),
      endsAt = date(req.body.endsAt);
    if (endsAt <= startsAt) throw fail(400, "End time must follow start time.");
    const result = await db.tx(async (t) => {
      await t.one("select id from members where id=$1 for update", [req.user.id]);
      const blockout = await t.one(
        "insert into ministry_member_blockouts(church_id,member_pk,starts_at,ends_at,reason) values($1,$2,$3,$4,$5) returning *",
        [church(req), req.user.id, startsAt, endsAt, text(req.body.reason, 500)]
      );
      const affected = await t.manyOrNone(
        "select a.id,s.title from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id where a.church_id=$1 and a.member_pk=$2 and a.status in ('ASSIGNED','CONFIRMED') and s.status<>'CLOSED' and readiness_schedule_window(s)&&tstzrange($3,$4,'[)')",
        [church(req), req.user.id, startsAt, endsAt]
      );
      await audit(t, req, "AVAILABILITY_SAVED", blockout.id, { affectedAssignments: affected.map((x) => x.id) });
      return { blockout, affectedAssignments: affected };
    });
    res.status(201).json(result);
  });
  member("delete", "/church-life/availability/:id", async (req, res) => {
    const row = await db.oneOrNone(
      "delete from ministry_member_blockouts where id=$1 and church_id=$2 and member_pk=$3 returning id",
      [id(req.params.id), church(req), req.user.id]
    );
    if (!row) throw fail(404, "Unavailable period not found.");
    await audit(db, req, "AVAILABILITY_REMOVED", row.id);
    res.json({ ok: true });
  });
  member("get", "/church-life/serving", async (req, res) => {
    const assignments = await db.manyOrNone(
      `select a.*,s.title,s.schedule_date,s.status as schedule_status,sv.starts_at,sv.ends_at,r.id as replacement_request_id from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id left join church_services sv on sv.id=s.service_id left join ministry_replacement_requests r on r.assignment_id=a.id and r.status='OPEN' where a.church_id=$1 and a.member_pk=$2 and s.schedule_date>=current_date-7 and s.status='PUBLISHED' order by s.schedule_date`,
      [church(req), req.user.id]
    );
    res.json({ assignments });
  });
  member("post", "/church-life/serving/:id/respond", async (req, res) => {
    const status = text(req.body.status).toUpperCase();
    if (!["CONFIRMED", "DECLINED"].includes(status)) throw fail(400, "Choose accept or decline.");
    const assignment = await db.tx(async (t) => {
      const old = await t.oneOrNone(
        "select a.*,s.status as schedule_status from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id where a.id=$1 and a.church_id=$2 and a.member_pk=$3 for update of a",
        [id(req.params.id), church(req), req.user.id]
      );
      if (!old) throw fail(404, "Assignment not found.");
      if (old.schedule_status !== "PUBLISHED" || ["SERVED", "NO_SHOW"].includes(old.status))
        throw fail(409, "This assignment is no longer accepting responses.");
      version(old, req.body.version);
      const row = await t.one(
        "update ministry_schedule_assignments set status=$2,responded_at=now(),notes=$3,updated_at=now() where id=$1 returning *",
        [old.id, status, text(req.body.notes, 1200)]
      );
      await audit(t, req, "VOLUNTEER_RESPONDED", old.id, { status });
      return row;
    });
    res.json({ assignment });
  });
  member("post", "/church-life/serving/:id/replacement", async (req, res) => {
    const reason = text(req.body.reason, 1000);
    if (!reason) throw fail(400, "Add a reason so your coordinator can help.");
    const request = await db.tx(async (t) => {
      const a = await t.oneOrNone(
        "select a.* from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id where a.id=$1 and a.church_id=$2 and a.member_pk=$3 and s.status='PUBLISHED' and a.status in ('ASSIGNED','CONFIRMED') for update of a",
        [id(req.params.id), church(req), req.user.id]
      );
      if (!a) throw fail(409, "An active published assignment is required.");
      const row = await t.one(
        "insert into ministry_replacement_requests(church_id,assignment_id,member_pk,reason) values($1,$2,$3,$4) on conflict(assignment_id) where status='OPEN' do update set reason=excluded.reason returning *",
        [church(req), a.id, req.user.id, reason]
      );
      await audit(t, req, "REPLACEMENT_REQUESTED", row.id);
      return row;
    });
    res.json({ request });
  });
  admin("get", "/admin/planning/schedules", "schedules.read", async (req, res) => {
    const rawOffset = Number(req.query.offset || 0),
      offset = Number.isFinite(rawOffset) ? Math.max(0, Math.trunc(rawOffset)) : 0;
    const params = [
      church(req),
      "%" + text(req.query.search, 120) + "%",
      ["admin", "pastor", "super"].includes(req.user.role) ? null : req.user.id,
    ];
    const from =
      "from ministry_schedules s join church_ministries m on m.id=s.ministry_id and m.church_id=s.church_id where s.church_id=$1 and (s.title ilike $2 or m.name ilike $2) and ($3::uuid is null or exists(select 1 from ministry_schedule_assignments own where own.schedule_id=s.id and own.member_pk=$3))";
    const schedules = await db.manyOrNone(
      "select s.*,s.schedule_date::text as schedule_date,m.name as ministry_name " +
        from +
        " order by s.schedule_date desc,s.id limit 50 offset $4",
      [...params, offset]
    );
    const count = await db.one("select count(*)::int as count " + from, params);
    res.json({ schedules, meta: { offset, limit: 50, count: count.count } });
  });
  admin("put", "/admin/planning/schedules/:id", "schedules.write", async (req, res) => {
    const title = text(req.body.title, 200),
      status = text(req.body.status, 20).toUpperCase(),
      day = text(req.body.scheduleDate, 10);
    if (
      !title ||
      !["DRAFT", "PUBLISHED", "CLOSED"].includes(status) ||
      !/^\d{4}-\d{2}-\d{2}$/.test(day) ||
      date(day).slice(0, 10) !== day
    )
      throw fail(400, "Supply a title, valid date and schedule status.");
    const result = await db.tx(async (t) => {
      const old = await t.oneOrNone(
        "select s.*,s.schedule_date::text as schedule_date from ministry_schedules s where id=$1 and church_id=$2 for update",
        [id(req.params.id), church(req)]
      );
      if (!old) throw fail(404, "Schedule not found.");
      version(old, req.body.version);
      const serviceId = req.body.serviceId ? id(req.body.serviceId) : null;
      if (
        serviceId &&
        !(await t.oneOrNone("select id from church_services where id=$1 and church_id=$2", [serviceId, church(req)]))
      )
        throw fail(400, "Choose a service in this church.");
      const schedule = await t.one(
        "update ministry_schedules set title=$3,schedule_date=$4,status=$5,service_id=$6,notes=$7,updated_by=$8,updated_at=now() where id=$1 and church_id=$2 returning *",
        [old.id, church(req), title, day, status, serviceId, text(req.body.notes), req.user.id]
      );
      const changed =
        old.status !== status || String(old.schedule_date).slice(0, 10) !== day || old.service_id !== serviceId;
      if (changed)
        await t.none(
          `insert into notifications(church_id,member_id,type,title,body,data,data_json)
        select $1,a.member_pk,'SERVING_SCHEDULE_CHANGED',$3,$4,jsonb_build_object('scheduleId',$2::text),jsonb_build_object('scheduleId',$2::text)
        from ministry_schedule_assignments a join members m on m.id=a.member_pk and m.church_id=a.church_id
        where a.church_id=$1 and a.schedule_id=$2::text::uuid and a.status in ('ASSIGNED','CONFIRMED') and m.deleted_at is null
        group by a.member_pk`,
          [
            church(req),
            old.id,
            status === "CLOSED" ? "Serving schedule closed" : "Serving schedule changed",
            title + " · " + day + ". Open your serving schedule or contact the team leader for details.",
          ]
        );
      await audit(t, req, "SCHEDULE_UPDATED", old.id, {
        before: {
          title: old.title,
          status: old.status,
          date: old.schedule_date,
          serviceId: old.service_id,
          version: old.version,
        },
        after: { title, status, date: day, serviceId, version: schedule.version },
      });
      return schedule;
    });
    res.json({ schedule: result });
  });
  admin("get", "/admin/planning/volunteers", "schedules.read", async (req, res) => {
    const scopedMember = ["admin", "pastor", "super"].includes(req.user.role) ? null : req.user.id;
    const [requests, blockouts, conflicts] = await Promise.all([
      db.manyOrNone(
        "select r.*,m.full_name,s.title,s.schedule_date from ministry_replacement_requests r join members m on m.id=r.member_pk join ministry_schedule_assignments a on a.id=r.assignment_id join ministry_schedules s on s.id=a.schedule_id where r.church_id=$1 and r.status='OPEN' and ($2::uuid is null or r.member_pk=$2) order by s.schedule_date",
        [church(req), scopedMember]
      ),
      db.manyOrNone(
        "select b.*,m.full_name from ministry_member_blockouts b join members m on m.id=b.member_pk where b.church_id=$1 and b.ends_at>=now() and ($2::uuid is null or b.member_pk=$2) order by b.starts_at",
        [church(req), scopedMember]
      ),
      db.manyOrNone(
        "select a.id,m.full_name,s.title,c.kind,c.detail from ministry_schedule_assignments a join members m on m.id=a.member_pk join ministry_schedules s on s.id=a.schedule_id cross join lateral readiness_assignment_conflicts(a.church_id,a.member_pk,a.schedule_id)c where a.church_id=$1 and a.status in ('ASSIGNED','CONFIRMED') and s.schedule_date>=current_date and s.status<>'CLOSED' and ($2::uuid is null or a.member_pk=$2)",
        [church(req), scopedMember]
      ),
    ]);
    res.json({ requests, blockouts, conflicts });
  });
  admin("post", "/admin/planning/replacements/:id/resolve", "schedules.write", async (req, res) => {
    const replacement = id(req.body.memberPk);
    const result = await db.tx(async (t) => {
      const request = await t.oneOrNone(
        "select * from ministry_replacement_requests where id=$1 and church_id=$2 and status='OPEN' for update",
        [id(req.params.id), church(req)]
      );
      if (!request) throw fail(409, "Replacement request is already closed.");
      if (replacement === request.member_pk) throw fail(400, "Choose a different volunteer.");
      const original = await t.one("select * from ministry_schedule_assignments where id=$1 for update", [
        request.assignment_id,
      ]);
      const m = await t.oneOrNone(
        "select id,member_id from members where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL'",
        [replacement, church(req)]
      );
      if (!m) throw fail(400, "Choose an active member of this church.");
      const assignment = await t.one(
        "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,member_id,ministry_role_id,status,assigned_by) values($1,$2,$3,$4,$5,'ASSIGNED',$6) returning *",
        [church(req), original.schedule_id, m.id, m.member_id, original.ministry_role_id, req.user.id]
      );
      await t.none(
        "update ministry_schedule_assignments set status='DECLINED',responded_at=now(),updated_at=now() where id=$1",
        [original.id]
      );
      await t.none(
        "update ministry_replacement_requests set status='RESOLVED',replacement_member_pk=$2,resolved_by=$3,resolved_at=now() where id=$1",
        [request.id, m.id, req.user.id]
      );
      await audit(t, req, "REPLACEMENT_ASSIGNED", request.id, { originalId: original.id, newId: assignment.id });
      return assignment;
    });
    res.json({ assignment: result });
  });
  admin("get", "/admin/planning/resources", "services.read", async (req, res) => {
    const [resources, bookings] = await Promise.all([
      db.manyOrNone("select * from church_resources where church_id=$1 order by name", [church(req)]),
      db.manyOrNone(
        "select b.*,r.name as resource_name from church_resource_bookings b join church_resources r on r.id=b.resource_id where b.church_id=$1 and b.ends_at>=now()-interval '7 days' order by starts_at",
        [church(req)]
      ),
    ]);
    res.json({ resources, bookings });
  });
  admin("post", "/admin/planning/resources", "services.write", async (req, res) => {
    const name = text(req.body.name, 180),
      capacity = req.body.capacity ? Number(req.body.capacity) : null;
    if (!name || (capacity !== null && (!Number.isInteger(capacity) || capacity < 1)))
      throw fail(400, "Enter a resource name and a positive capacity.");
    if (
      req.body.campusId &&
      !(await db.oneOrNone("select id from church_campuses where id=$1 and church_id=$2", [
        id(req.body.campusId),
        church(req),
      ]))
    )
      throw fail(400, "Campus not found.");
    const resource = await db.one(
      "insert into church_resources(church_id,campus_id,name,kind,capacity,approval_required) values($1,$2,$3,$4,$5,$6) returning *",
      [
        church(req),
        req.body.campusId || null,
        name,
        req.body.kind === "EQUIPMENT" ? "EQUIPMENT" : "ROOM",
        capacity,
        req.body.approvalRequired !== false,
      ]
    );
    await audit(db, req, "RESOURCE_CREATED", resource.id);
    res.status(201).json({ resource });
  });
  admin("patch", "/admin/planning/resources/:id", "services.write", async (req, res) => {
    const resource = await db.tx(async (t) => {
      const old = await t.oneOrNone("select * from church_resources where id=$1 and church_id=$2 for update", [
        id(req.params.id),
        church(req),
      ]);
      if (!old) throw fail(404, "Resource not found.");
      version(old, req.body.version);
      const name = text(req.body.name ?? old.name, 180),
        capacity =
          req.body.capacity === null || req.body.capacity === ""
            ? null
            : req.body.capacity === undefined
              ? old.capacity
              : Number(req.body.capacity),
        active = req.body.active ?? old.active;
      if (!name || (capacity !== null && (!Number.isInteger(capacity) || capacity < 1)))
        throw fail(400, "Enter a name and positive capacity.");
      const { count } = await t.one(
        "select count(*)::integer as count from church_children_checkins where room_id=$1 and checked_out_at is null",
        [old.id]
      );
      if ((!active && count) || (capacity !== null && capacity < count))
        throw fail(409, "Move checked-in children before reducing room capacity or closing the room.");
      if (
        !active &&
        (await t.oneOrNone(
          "select id from church_resource_bookings where resource_id=$1 and ends_at>now() and status in ('PENDING','APPROVED') limit 1",
          [old.id]
        ))
      )
        throw fail(409, "Cancel or move future bookings before closing this resource.");
      const row = await t.one(
        "update church_resources set name=$2,capacity=$3,active=$4,approval_required=$5,version=version+1 where id=$1 returning *",
        [old.id, name, capacity, active, req.body.approvalRequired ?? old.approval_required]
      );
      await audit(t, req, "RESOURCE_UPDATED", old.id, { version: row.version });
      return row;
    });
    res.json({ resource });
  });
  admin("put", "/admin/planning/bookings/:id", "services.write", async (req, res) => {
    const startsAt = date(req.body.startsAt),
      endsAt = date(req.body.endsAt),
      title = text(req.body.title, 180);
    if (!title || endsAt <= startsAt) throw fail(400, "Enter a title and an end time after the start.");
    const booking = await db.tx(async (t) => {
      // Lock resource before booking, matching create and avoiding conflicting move races.
      const lookup = await t.oneOrNone(
        "select resource_id from church_resource_bookings where id=$1 and church_id=$2",
        [id(req.params.id), church(req)]
      );
      if (!lookup) throw fail(404, "Booking not found.");
      const resource = await t.one("select * from church_resources where id=$1 for update", [lookup.resource_id]);
      const old = await t.one("select * from church_resource_bookings where id=$1 for update", [req.params.id]);
      version(old, req.body.version);
      if (!resource.active || !["PENDING", "APPROVED"].includes(old.status))
        throw fail(409, "Only an active booking can be rescheduled.");
      if (
        await t.oneOrNone(
          "select id from church_resource_bookings where resource_id=$1 and id<>$4 and status in ('PENDING','APPROVED') and starts_at<$3 and ends_at>$2 limit 1",
          [resource.id, startsAt, endsAt, old.id]
        )
      )
        throw fail(409, "This resource is already reserved at that time.");
      const row = await t.one(
        "update church_resource_bookings set title=$2,starts_at=$3,ends_at=$4,notes=$5,status=$6,requested_by=$7,approved_by=null,version=version+1 where id=$1 returning *",
        [
          old.id,
          title,
          startsAt,
          endsAt,
          text(req.body.notes),
          resource.approval_required ? "PENDING" : "APPROVED",
          req.user.id,
        ]
      );
      await audit(t, req, "BOOKING_RESCHEDULED", old.id, { version: row.version });
      return row;
    });
    res.json({ booking });
  });
  member("delete", "/church-life/serving/:id/replacement", async (req, res) => {
    const row = await db.oneOrNone(
      "update ministry_replacement_requests set status='CANCELLED',resolved_at=now(),resolved_by=$3 where assignment_id=$1 and church_id=$2 and member_pk=$3 and status='OPEN' returning id",
      [id(req.params.id), church(req), req.user.id]
    );
    if (!row) throw fail(409, "No open request remains.");
    await audit(db, req, "REPLACEMENT_CANCELLED", row.id);
    res.json({ ok: true });
  });
  admin("post", "/admin/planning/bookings", "services.write", async (req, res) => {
    const startsAt = date(req.body.startsAt),
      endsAt = date(req.body.endsAt),
      title = text(req.body.title, 180);
    if (!title || endsAt <= startsAt) throw fail(400, "Enter a title and an end time after the start.");
    const booking = await db.tx(async (t) => {
      const r = await t.oneOrNone(
        "select * from church_resources where id=$1 and church_id=$2 and active=true for update",
        [id(req.body.resourceId), church(req)]
      );
      if (!r) throw fail(404, "Resource unavailable.");
      const conflict = await t.oneOrNone(
        "select title from church_resource_bookings where resource_id=$1 and status in ('PENDING','APPROVED') and starts_at<$3 and ends_at>$2 limit 1",
        [r.id, startsAt, endsAt]
      );
      if (conflict) throw fail(409, `This resource is already reserved for ${conflict.title}. Choose another time.`);
      const row = await t.one(
        "insert into church_resource_bookings(church_id,resource_id,title,starts_at,ends_at,status,requested_by,notes) values($1,$2,$3,$4,$5,$6,$7,$8) returning *",
        [
          church(req),
          r.id,
          title,
          startsAt,
          endsAt,
          r.approval_required ? "PENDING" : "APPROVED",
          req.user.id,
          text(req.body.notes),
        ]
      );
      await audit(t, req, "RESOURCE_BOOKED", row.id);
      return row;
    });
    res.status(201).json({ booking });
  });
  admin("patch", "/admin/planning/bookings/:id", "services.write", async (req, res) => {
    const status = text(req.body.status).toUpperCase();
    if (!["APPROVED", "REJECTED", "CANCELLED"].includes(status)) throw fail(400, "Choose approve, reject or cancel.");
    const booking = await db.tx(async (t) => {
      const old = await t.oneOrNone("select * from church_resource_bookings where id=$1 and church_id=$2 for update", [
        id(req.params.id),
        church(req),
      ]);
      if (!old) throw fail(404, "Booking not found.");
      version(old, req.body.version);
      if (status === "APPROVED" && old.requested_by === req.user.id)
        throw fail(403, "Another authorised staff member must approve this booking.");
      if (old.status !== "PENDING" && status !== "CANCELLED")
        throw fail(409, "Only a pending booking can be approved or rejected.");
      const row = await t.one(
        "update church_resource_bookings set status=$2,approved_by=$3,version=version+1 where id=$1 returning *",
        [old.id, status, req.user.id]
      );
      await audit(t, req, "BOOKING_" + status, row.id);
      return row;
    });
    res.json({ booking });
  });
  return router;
}
