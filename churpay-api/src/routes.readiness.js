import { readMinistryBudgets } from "./routes.budget-year.js";
import express from "express";
import { createNotification } from "./notifications.js";
import { dispatchMessage } from "./messaging-router.js";
import { churAiWrite } from "./routes.ai.js";
import { remindUnansweredServing } from "./serving-reminders.js";
import { notDepartedFromSql } from "./member-departures-rules.js";

// deceased and left church (member-departures.js) are not offered for, or added to, rosters and teams
const NOT_DEPARTED = notDepartedFromSql("members.id", "members.church_id");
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
// The date someone started serving on a team (founder 2026-09-28): a real calendar day, from 1950 to a year ahead.
// A role's job description is stored the way Classic keeps it: a list of lines (jsonb array), shown and edited as text.
const roleDescText = (v) => (Array.isArray(v) ? v.map((x) => String(x || "").trim()).filter(Boolean).join("\n") : String(v || "").trim());
const roleDescJson = (value) => JSON.stringify(String(value || "").split(/\r?\n/).map((l) => l.replace(/^\s*[-•*]\s+/, "").trim()).filter(Boolean).slice(0, 40));
const servingStartDate = (value) => {
  const raw = String(value || "").trim().slice(0, 10);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(raw)) return null;
  const d = new Date(`${raw}T12:00:00Z`);
  if (Number.isNaN(d.getTime()) || d.toISOString().slice(0, 10) !== raw) return null;
  if (raw < "1950-01-01" || d.getTime() > Date.now() + 366 * 86400000) return null;
  return raw;
};
// A picture the church chose from the illustration set; blank means Auto (follows the name).
const illo = (value) => (/^(ob|il)-[a-z-]{2,30}$/.test(String(value || "").trim()) ? String(value).trim() : null);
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
      kind: ["SONG", "READING", "PRAYER", "MESSAGE", "TESTIMONY", "OTHER"].includes(item.kind) ? item.kind : "OTHER",
      // a Testimony item stays tied to the member's testimony, so approving twice never adds it twice
      testimonyId: /^[0-9a-f-]{36}$/i.test(String(item.testimonyId || "")) ? item.testimonyId : null,
      songId: item.songId ? id(item.songId) : null,
      key: text(item.key, 30),
      arrangement: text(item.arrangement, 120),
      leader: text(item.leader, 120),
      // the leader came from the team on this service and follows it when the team changes
      leaderFromTeam: item.leaderFromTeam === true && Boolean(text(item.leader, 120)),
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
      // a malformed id or number from the request (22P02) is "not found", not a server error
      if (err.code === "22P02") return res.status(404).json({ error: "Record not found." });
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
      `select ms.id,ms.ministry_id,ms.status,ms.title,m.name as ministry_name,m.illo from ministry_schedules ms
      join church_ministries m on m.id=ms.ministry_id where ms.service_id=$1 and ms.church_id=$2 order by lower(m.name),ms.id`,
      [s.id, s.church_id]
    );
    if (!teams.length) return [];
    const people = await t.manyOrNone(
      `select a.id,a.schedule_id,a.member_pk,a.status,a.ministry_role_id,a.notes as reason,m.full_name,r.role_name from ministry_schedule_assignments a
      join members m on m.id=a.member_pk left join church_ministry_roles r on r.id=a.ministry_role_id
      where a.schedule_id=any($1::uuid[]) order by (a.status='DECLINED'),lower(m.full_name)`,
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
          where v.ministry_id=m.id and v.church_id=m.church_id and upper(v.status) in ('ACTIVE','REVIEW_DUE')),'[]'::jsonb) as volunteers
        from church_ministries m where m.church_id=$1 and m.active and coalesce(m.kind,'SERVING')='SERVING' order by lower(m.name)`,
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
  // Who to tell that they are serving: people still only "asked" on the given schedules/assignments.
  const servingRecipients = (t, s, where, params) =>
    t.manyOrNone(
      `select a.member_pk,m.full_name,ms.id as schedule_id,ms.title,ms.schedule_date::text as schedule_date,t.name as team_name,c.name as church_name
      from ministry_schedule_assignments a join ministry_schedules ms on ms.id=a.schedule_id join church_ministries t on t.id=ms.ministry_id
      join members m on m.id=a.member_pk and m.deleted_at is null join churches c on c.id=a.church_id
      where a.church_id=$1 and ms.service_id=$2::uuid and a.status='ASSIGNED' and ${where}`,
      [s.church_id, s.id, ...params]
    );
  // After the save commits: in-app + push through the notification outbox, then WhatsApp (SMS if they have no
  // WhatsApp consent) — the same two channels the service reminders use. Never fails the publish.
  const tellServing = (s, rows) => {
    if (!rows || !rows.length) return;
    const day = (iso) => new Date(String(iso).slice(0, 10) + "T12:00:00Z").toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short", timeZone: "UTC" }).replace(/,/g, "");
    (async () => {
      for (const r of rows) {
        const when = day(r.schedule_date);
        const data = { scheduleId: r.schedule_id, serviceId: s.id, teamName: r.team_name, serviceName: s.service_name, serviceDate: when };
        try {
          await createNotification({
            churchId: s.church_id,
            memberId: r.member_pk,
            type: "SERVING_SCHEDULED",
            title: "You are serving " + when,
            body: r.team_name + " · " + s.service_name + ". Open Serving to accept or decline.",
            data,
            sendWhatsApp: false,
          });
          await dispatchMessage({
            churchId: s.church_id,
            memberPk: r.member_pk,
            templateKey: "serving_scheduled",
            vars: { churchName: r.church_name, teamName: String(r.team_name || "").slice(0, 30), serviceName: s.service_name, serviceDate: when },
            preferredChannels: ["WHATSAPP", "SMS"],
          });
        } catch (err) {
          console.error("[serving] notify failed", r.member_pk, err?.message || err);
        }
      }
    })();
  };
  // Remind the people on this service's teams who have not accepted or declined (2026-10-02). One notification each,
  // all their teams in it; nobody twice within 12 hours. The 17:00 job does the same two days before the service.
  admin("post", "/admin/planning/services/:serviceId/remind-unanswered", "volunteers.write", async (req, res) => {
    const s = await service(db, req);
    res.json(await remindUnansweredServing({ serviceId: s.id, churchId: s.church_id }));
  });
  // Publish: the pastors app sees the order and every draft team for this service goes out to its people.
  admin("post", "/admin/planning/services/:serviceId/publish", "services.write", async (req, res) => {
    const publish = req.body.publish !== false;
    let tell = [], svc = null;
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
        if (flipped.length) tell = await servingRecipients(t, s, "ms.id=any($3::uuid[])", [flipped.map((x) => x.id)]);
        svc = s;
      }
      await audit(t, req, publish ? "SERVICE_PLAN_PUBLISHED" : "SERVICE_PLAN_UNPUBLISHED", s.id, {});
      return row;
    });
    tellServing(svc, tell);
    res.json({ plan, told: tell.length });
  });
  // Teams on a service: add a ministry, put people on it, take them off.
  admin("post", "/admin/planning/services/:serviceId/teams", "schedules.write", async (req, res) => {
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const m = await t.oneOrNone("select id,name,campus_id from church_ministries where id=$1 and church_id=$2 and active and coalesce(kind,'SERVING')='SERVING'", [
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
    let tell = [], svc = null;
    const teams = await db.tx(async (t) => {
      const s = await service(t, req, true);
      const ms = await t.oneOrNone("select * from ministry_schedules where id=$1 and service_id=$2 and church_id=$3", [
        id(req.params.scheduleId),
        s.id,
        s.church_id,
      ]);
      if (!ms) throw fail(404, "Team not found on this service.");
      const m = await t.oneOrNone(
        "select id,member_id from members where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL' and " + NOT_DEPARTED,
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
      if (ms.status === "PUBLISHED") { tell = await servingRecipients(t, s, "a.id=$3", [a.id]); svc = s; }
      await audit(t, req, "SERVICE_TEAM_PERSON_ADDED", s.id, { scheduleId: ms.id, assignmentId: a.id });
      return loadTeams(t, s);
    });
    tellServing(svc, tell);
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
      "select id as \"memberPk\",full_name as name from members where church_id=$1 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL' and " + NOT_DEPARTED + " and full_name ilike $2 order by lower(full_name) limit 12",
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
      `select a.*,s.title,s.schedule_date,s.status as schedule_status,sv.starts_at,sv.ends_at,r.id as replacement_request_id,m.name as team_name,m.illo as team_illo,mr.role_name from ministry_schedule_assignments a join ministry_schedules s on s.id=a.schedule_id left join church_ministries m on m.id=s.ministry_id left join church_ministry_roles mr on mr.id=a.ministry_role_id left join church_services sv on sv.id=s.service_id left join ministry_replacement_requests r on r.assignment_id=a.id and r.status='OPEN' where a.church_id=$1 and a.member_pk=$2 and s.schedule_date>=current_date-7 and s.status='PUBLISHED' order by s.schedule_date`,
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
        "select id,member_id from members where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL' and " + NOT_DEPARTED,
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
  /* ---------- Serving (founder 2026-09-27): two ideas only. Who is on a team (a volunteer term, added from the
     team with sensible defaults) and who serves on a Sunday (the Service plans Team card). ---------- */
  const OPEN_TERM = "upper(v.status) in ('ACTIVE','REVIEW_DUE')";
  const tagProfile = (t, churchId, memberPk, name, on) =>
    on
      ? t.none(
          `update church_member_profiles set ministry_tags=coalesce(ministry_tags,'[]'::jsonb)||to_jsonb($3::text),updated_at=now()
          where church_id=$1 and member_pk=$2 and not exists(select 1 from jsonb_array_elements_text(coalesce(ministry_tags,'[]'::jsonb)) x(v) where lower(trim(x.v))=lower($3))`,
          [churchId, memberPk, name]
        )
      : t.none(
          `update church_member_profiles set ministry_tags=coalesce((select jsonb_agg(x.v) from jsonb_array_elements_text(coalesce(ministry_tags,'[]'::jsonb)) x(v) where lower(trim(x.v))<>lower($3)),'[]'::jsonb),updated_at=now()
          where church_id=$1 and member_pk=$2`,
          [churchId, memberPk, name]
        );
  const team = async (t, req, lock = false) => {
    const row = await t.oneOrNone(`select * from church_ministries where id=$1 and church_id=$2 ${lock ? "for update" : ""}`, [
      id(req.params.teamId),
      church(req),
    ]);
    if (!row) throw fail(404, "Team not found.");
    return row;
  };
  const teamKind = (v) => (String(v || "").toUpperCase() === "LEADERSHIP" ? "LEADERSHIP" : "SERVING");
  const defaultRole = async (t, m, userId) =>
    // A plain 'Member' role, so nobody lands on Keys or Drums by accident; the role is changed on the person.
    t.one(
      `insert into church_ministry_roles(church_id,ministry_id,role_name,default_term_months,active,created_by,updated_by) values($1,$2,'Member',12,true,$3,$3)
      on conflict(church_id,ministry_id,lower(role_name)) do update set active=true returning *`,
      [m.church_id, m.id, userId]
    );
  admin("get", "/admin/serving", "volunteers.read", async (req, res) => {
    const c = church(req);
    const [teams, roles, members, sunday] = await Promise.all([
      db.manyOrNone("select id,name,description,illo,coalesce(kind,'SERVING') as kind from church_ministries where church_id=$1 and active order by lower(name)", [c]),
      db.manyOrNone(
        "select id,ministry_id,role_name,responsibilities_template from church_ministry_roles where church_id=$1 and active order by created_at,id",
        [c]
      ),
      db.manyOrNone(
        `select v.id as term_id,v.ministry_id,v.member_pk,m.full_name as name,v.ministry_role_id as role_id,r.role_name,v.role_type,v.status,
          v.start_date::text as start_date,v.end_date::text as end_date,v.training_completed,
          v.manual_review_score::float as review_score,v.performance_notes as review_notes,v.attendance_rate::float as attendance_rate,
          v.reliability_rate::float as reliability_rate,v.reviewed_at,rv.full_name as reviewed_by_name,
          rt.rating_avg,rt.rating_count,rt.rated_at
        from volunteer_role_terms v join members m on m.id=v.member_pk and m.deleted_at is null left join church_ministry_roles r on r.id=v.ministry_role_id
        left join members rv on rv.id=v.reviewed_by
        left join lateral (select round(avg(x.score)::numeric,1)::float as rating_avg,count(*)::int as rating_count,max(x.created_at) as rated_at
          from volunteer_term_ratings x where x.term_id=v.id) rt on true
        where v.church_id=$1 and ${OPEN_TERM} order by (v.role_type in ('LEADER','DEPUTY')) desc,lower(m.full_name)`,
        [c]
      ),
      db.oneOrNone(
        `select s.id,s.service_name,s.service_date::text as service_date,s.starts_at,p.published_at as plan_published_at from church_services s
        left join church_service_plans p on p.service_id=s.id
        where s.church_id=$1 and s.service_date>=current_date order by s.service_date,s.starts_at limit 1`,
        [c]
      ),
    ]);
    const sundayTeams = sunday
      ? await db.manyOrNone(
          `select ms.id,ms.status,m.name as team_name,m.illo,
            count(a.id) filter (where a.status in ('ASSIGNED','CONFIRMED','SERVED'))::int as asked,
            count(a.id) filter (where a.status in ('CONFIRMED','SERVED'))::int as accepted,
            count(a.id) filter (where a.status='DECLINED')::int as declined
          from ministry_schedules ms join church_ministries m on m.id=ms.ministry_id left join ministry_schedule_assignments a on a.schedule_id=ms.id
          where ms.service_id=$1 and ms.church_id=$2 group by ms.id,m.name,m.illo order by lower(m.name)`,
          [sunday.id, c]
        )
      : [];
    const [declines, swaps, reviews] = await Promise.all([
      db.manyOrNone(
        `select a.id,mb.full_name as name,m.name as team_name,ms.schedule_date::text as date,ms.service_id,a.notes as reason from ministry_schedule_assignments a
        join ministry_schedules ms on ms.id=a.schedule_id join church_ministries m on m.id=ms.ministry_id join members mb on mb.id=a.member_pk
        where a.church_id=$1 and a.status='DECLINED' and ms.schedule_date>=current_date and ms.status<>'CLOSED' order by ms.schedule_date limit 20`,
        [c]
      ),
      db.manyOrNone(
        `select r.id,mb.full_name as name,m.name as team_name,ms.schedule_date::text as date,ms.service_id,r.reason from ministry_replacement_requests r
        join ministry_schedule_assignments a on a.id=r.assignment_id join ministry_schedules ms on ms.id=a.schedule_id
        join church_ministries m on m.id=ms.ministry_id join members mb on mb.id=r.member_pk
        where r.church_id=$1 and r.status='OPEN' order by ms.schedule_date limit 20`,
        [c]
      ),
      db.manyOrNone(
        `select v.id as term_id,v.ministry_id,m.full_name as name,t.name as team_name,v.end_date::text as end_date from volunteer_role_terms v
        join members m on m.id=v.member_pk and m.deleted_at is null join church_ministries t on t.id=v.ministry_id and t.active
        where v.church_id=$1 and ${OPEN_TERM} and (upper(v.status)='REVIEW_DUE' or v.end_date<=current_date+30) order by v.end_date nulls last limit 20`,
        [c]
      ),
    ]);
    const perPerson = new Map();
    for (const x of members) {
      if (!teams.some((t) => t.id === x.ministry_id)) continue;
      const p = perPerson.get(x.member_pk) || { name: x.name, teams: [] };
      p.teams.push(teams.find((t) => t.id === x.ministry_id).name);
      perPerson.set(x.member_pk, p);
    }
    res.json({
      teams: teams.map((t) => ({
        ...t,
        roles: roles.filter((r) => r.ministry_id === t.id).map((r) => ({ id: r.id, name: r.role_name, description: roleDescText(r.responsibilities_template) })),
        members: members.filter((x) => x.ministry_id === t.id),
      })),
      sunday: sunday && { ...sunday, teams: sundayTeams },
      needs: { declines, swaps, reviews, stretched: [...perPerson.values()].filter((p) => p.teams.length >= 3) },
    });
  });
  admin("post", "/admin/serving/teams", "volunteers.write", async (req, res) => {
    const name = text(req.body.name, 120);
    if (!name) throw fail(400, "Give the team a name.");
    const row = await db.tx(async (t) => {
      const old = await t.oneOrNone("select * from church_ministries where church_id=$1 and lower(name)=lower($2)", [church(req), name]);
      if (old && old.active) throw fail(409, name + " already exists.");
      const m = old
        ? await t.one("update church_ministries set active=true,updated_by=$2,updated_at=now() where id=$1 returning *", [old.id, req.user.id])
        : await t.one(
            "insert into church_ministries(church_id,name,description,active,created_by,updated_by,illo,kind) values($1,$2,$3,true,$4,$4,$5,$6) returning *",
            [church(req), name, text(req.body.description, 500) || null, req.user.id, illo(req.body.illo), teamKind(req.body.kind)]
          );
      await defaultRole(t, m, req.user.id);
      // A board or committee starts with its offices; terms run two years, as church constitutions usually set them.
      if (m.kind === "LEADERSHIP") {
        for (const office of ["Chairperson", "Deputy chairperson", "Secretary", "Treasurer"]) {
          await t.none(
            `insert into church_ministry_roles(church_id,ministry_id,role_name,default_term_months,active,created_by,updated_by) values($1,$2,$3,24,true,$4,$4)
            on conflict(church_id,ministry_id,lower(role_name)) do update set active=true`,
            [m.church_id, m.id, office, req.user.id]
          );
        }
        await t.none("update church_ministry_roles set default_term_months=24 where ministry_id=$1 and lower(role_name)='member'", [m.id]);
      }
      await audit(t, req, "SERVING_TEAM_CREATED", m.id, { name });
      return m;
    });
    res.status(201).json({ team: row });
  });
  admin("patch", "/admin/serving/teams/:teamId", "volunteers.write", async (req, res) => {
    const row = await db.tx(async (t) => {
      const m = await team(t, req, true);
      const name = req.body.name === undefined ? m.name : text(req.body.name, 120);
      if (!name) throw fail(400, "Give the team a name.");
      if (name.toLowerCase() !== m.name.toLowerCase() && (await t.oneOrNone("select 1 from church_ministries where church_id=$1 and lower(name)=lower($2) and id<>$3", [m.church_id, name, m.id])))
        throw fail(409, name + " already exists.");
      const active = req.body.active === false ? false : m.active;
      const next = await t.one(
        "update church_ministries set name=$2,description=$3,active=$4,updated_by=$5,illo=$6,kind=$7,updated_at=now() where id=$1 returning *",
        [m.id, name, req.body.description === undefined ? m.description : text(req.body.description, 500) || null, active, req.user.id, req.body.illo === undefined ? m.illo : illo(req.body.illo), req.body.kind === undefined ? m.kind || "SERVING" : teamKind(req.body.kind)]
      );
      if (!active)
        await t.none(
          "update volunteer_role_terms v set status='ENDED',end_reason='ENDED',end_date=least(coalesce(end_date,current_date),current_date),updated_by=$2,updated_at=now() where ministry_id=$1 and " + OPEN_TERM,
          [m.id, req.user.id]
        );
      await audit(t, req, active ? "SERVING_TEAM_UPDATED" : "SERVING_TEAM_ARCHIVED", m.id, { name });
      return next;
    });
    res.json({ team: row });
  });
  admin("post", "/admin/serving/teams/:teamId/roles", "volunteers.write", async (req, res) => {
    const name = text(req.body.name, 120);
    if (!name) throw fail(400, "Give the role a name.");
    const role = await db.tx(async (t) => {
      const m = await team(t, req);
      const r = await t.one(
        `insert into church_ministry_roles(church_id,ministry_id,role_name,default_term_months,active,created_by,updated_by) values($1,$2,$3,12,true,$4,$4)
        on conflict(church_id,ministry_id,lower(role_name)) do update set active=true,updated_at=now() returning id,role_name as name`,
        [m.church_id, m.id, name, req.user.id]
      );
      await audit(t, req, "SERVING_ROLE_ADDED", m.id, { roleId: r.id });
      return r;
    });
    res.status(201).json({ role });
  });
  // A role's name and job description (founder 2026-09-28: "automated job descriptions for departments").
  admin("patch", "/admin/serving/roles/:roleId", "volunteers.write", async (req, res) => {
    const role = await db.tx(async (t) => {
      const r = await t.oneOrNone("select * from church_ministry_roles where id=$1 and church_id=$2 and active for update", [id(req.params.roleId), church(req)]);
      if (!r) throw fail(404, "This role is no longer on the team.");
      const name = req.body.name === undefined ? r.role_name : text(req.body.name, 120);
      if (!name) throw fail(400, "Give the role a name.");
      const description = req.body.description === undefined ? JSON.stringify(r.responsibilities_template || []) : roleDescJson(text(req.body.description, 2000));
      const next = await t.one(
        "update church_ministry_roles set role_name=$2,responsibilities_template=$3::jsonb,updated_by=$4,updated_at=now() where id=$1 returning id,role_name as name,responsibilities_template as description",
        [r.id, name, description, req.user.id]
      );
      await audit(t, req, "SERVING_ROLE_UPDATED", r.ministry_id, { roleId: r.id });
      return next;
    });
    res.json({ role: { ...role, description: roleDescText(role.description) } });
  });
  // CHUR AI drafts job descriptions: one role (returned for the leader to read and edit), or every role on the team
  // that has none yet (saved, so the team fills in at once). Never overwrites a description someone wrote.
  admin("post", "/admin/serving/teams/:teamId/describe", "volunteers.write", async (req, res) => {
    const c = church(req);
    const m = await db.oneOrNone("select id,name,description from church_ministries where id=$1 and church_id=$2", [id(req.params.teamId), c]);
    if (!m) throw fail(404, "Team not found.");
    const [ch, roles] = await Promise.all([
      db.oneOrNone("select name from churches where id=$1", [c]),
      db.manyOrNone("select id,role_name,responsibilities_template from church_ministry_roles where ministry_id=$1 and church_id=$2 and active order by created_at", [m.id, c]),
    ]);
    const one = req.body.roleId ? roles.find((r) => r.id === req.body.roleId) : null;
    if (req.body.roleId && !one) throw fail(400, "That role is not part of this team.");
    const targets = one ? [one] : roles.filter((r) => !roleDescText(r.responsibilities_template) && !/^(member|volunteer)$/i.test(r.role_name));
    if (!targets.length) return res.json({ written: 0, roles: [] });
    const instructions = `You write short job descriptions for volunteer roles on a church serving team in South Africa. Plain, warm, practical English a volunteer understands at once. Format exactly: one sentence saying what the role is for; then 4 to 6 lines starting with "- " each beginning with a verb (what they do before, during and after a service); then a line "Good to have:" followed by 1 or 2 lines starting with "- ". No headings, no bold, no emojis, under 120 words. Do not invent names, times or places.`;
    const written = [];
    for (const r of targets.slice(0, 12)) {
      const input = `Church: ${ch?.name || "the church"}\nTeam (department): ${m.name}${m.description ? " — " + m.description : ""}\nRole: ${r.role_name}\nOther roles on this team: ${roles.filter((x) => x.id !== r.id).map((x) => x.role_name).join(", ") || "none"}`;
      const description = (await churAiWrite({ instructions, input, maxTokens: 400, safetyId: String(req.user.id || c), surface: "serving_roles", churchId: c, actor: req.user.id })).slice(0, 2000);
      if (!one) await db.none("update church_ministry_roles set responsibilities_template=$2::jsonb,updated_by=$3,updated_at=now() where id=$1 and coalesce(responsibilities_template,'[]'::jsonb) in ('[]'::jsonb,'null'::jsonb,'\"\"'::jsonb)", [r.id, roleDescJson(description), req.user.id]);
      written.push({ id: r.id, name: r.role_name, description });
    }
    res.json({ written: one ? 0 : written.length, roles: written });
  });
  // Add people: a term each, in the role chosen (drums, keys…; the team's first role if none) from the date chosen
  // (today if none), for the role's term length. Already on the team = skipped. Founder 2026-09-28.
  admin("post", "/admin/serving/teams/:teamId/members", "volunteers.write", async (req, res) => {
    const pks = [...new Set((Array.isArray(req.body.memberPks) ? req.body.memberPks : []).map(id))].slice(0, 100);
    if (!pks.length) throw fail(400, "Choose at least one person.");
    const startDate = servingStartDate(req.body.startDate);
    const result = await db.tx(async (t) => {
      const m = await team(t, req, true);
      if (!m.active) throw fail(409, "This team is archived.");
      let role;
      if (req.body.roleId) {
        role = await t.oneOrNone("select * from church_ministry_roles where id=$1 and ministry_id=$2 and church_id=$3 and active", [id(req.body.roleId), m.id, m.church_id]);
        if (!role) throw fail(400, "That role is not part of this team.");
      } else {
        role = await defaultRole(t, m, req.user.id);
      }
      const people = await t.manyOrNone(
        "select id,member_id from members where church_id=$1 and id=any($2::uuid[]) and deleted_at is null and coalesce(account_type,'PERSONAL')='PERSONAL' and " + NOT_DEPARTED,
        [m.church_id, pks]
      );
      if (people.length !== pks.length) throw fail(400, "Someone you chose is not an active member of this church.");
      const months = Number(role.default_term_months) || 12;
      let added = 0;
      for (const p of people) {
        const row = await t.oneOrNone(
          `insert into volunteer_role_terms(church_id,member_pk,member_id,ministry_id,ministry_role_id,role_type,start_date,end_date,term_length_months,status,training_completed,member_terms_status,member_terms_version,member_terms_updated_at,created_by,updated_by)
          select $1,$2,$3,$4,$5,'MEMBER',coalesce($10::date,current_date),(coalesce($10::date,current_date)+make_interval(months=>$6))::date,$6,'ACTIVE',false,$7,$8,now(),$9,$9
          where not exists(select 1 from volunteer_role_terms v where v.church_id=$1 and v.member_pk=$2 and v.ministry_id=$4 and ${OPEN_TERM})
          returning id`,
          [m.church_id, p.id, p.member_id, m.id, role.id, months, role.member_terms_required ? "PENDING" : "NOT_REQUIRED", role.member_terms_required ? role.member_terms_version || 1 : null, req.user.id, startDate]
        );
        if (!row) continue;
        added += 1;
        await tagProfile(t, m.church_id, p.id, m.name, true);
      }
      await audit(t, req, "SERVING_MEMBERS_ADDED", m.id, { added, asked: pks.length });
      return { added, skipped: pks.length - added };
    });
    res.json(result);
  });
  const term = async (t, req) => {
    const row = await t.oneOrNone(
      `select v.*,m.name as team_name from volunteer_role_terms v join church_ministries m on m.id=v.ministry_id where v.id=$1 and v.church_id=$2 and ${OPEN_TERM} for update of v`,
      [id(req.params.termId), church(req)]
    );
    if (!row) throw fail(404, "This person is no longer on the team.");
    return row;
  };
  admin("patch", "/admin/serving/terms/:termId", "volunteers.write", async (req, res) => {
    const row = await db.tx(async (t) => {
      const v = await term(t, req);
      let roleId = v.ministry_role_id;
      if (req.body.roleId) {
        roleId = id(req.body.roleId);
        if (!(await t.oneOrNone("select 1 from church_ministry_roles where id=$1 and ministry_id=$2 and active", [roleId, v.ministry_id])))
          throw fail(400, "That role is not part of this team.");
      }
      const roleType = req.body.leader === undefined ? v.role_type : req.body.leader ? "LEADER" : "MEMBER";
      const training = req.body.trainingCompleted === undefined ? v.training_completed : req.body.trainingCompleted === true;
      const renew = req.body.renew === true;
      // a new start date moves the review date with it (start + the term's length)
      const newStart = req.body.startDate === undefined ? null : servingStartDate(req.body.startDate);
      // How they are serving, on the 1–5 scale the portal shows (stored 0–100, as Classic and the app read it) and notes
      if (req.body.reviewScore !== undefined || req.body.reviewNotes !== undefined) {
        const scale = req.body.reviewScore === null || req.body.reviewScore === "" ? null : Math.round(Number(req.body.reviewScore));
        if (scale !== null && !(scale >= 1 && scale <= 5)) throw fail(400, "Choose a review from 1 to 5.");
        await t.none(
          `update volunteer_role_terms set manual_review_score=case when $2 then $3::numeric else manual_review_score end,
            performance_notes=case when $4 then $5 else performance_notes end,reviewed_by=$6,reviewed_at=now() where id=$1`,
          [v.id, req.body.reviewScore !== undefined, scale === null ? null : scale * 20, req.body.reviewNotes !== undefined, text(req.body.reviewNotes, 1000) || null, req.user.id]
        );
        if (scale !== null && req.body.reviewScore !== undefined) {
          await t.none(
            "insert into volunteer_term_ratings(church_id,term_id,member_pk,rated_by,rater_role,score,comment)values($1,$2,$3,$4,$5,$6,$7)",
            [v.church_id, v.id, v.member_pk, req.user.id, raterRole(req.user.role), scale, text(req.body.reviewNotes, 1000) || null]
          );
        }
      }
      if (req.body.startDate !== undefined && !newStart) throw fail(400, "Choose the date they started serving.");
      if (newStart) {
        await t.none(
          "update volunteer_role_terms set start_date=$2::date,end_date=($2::date+make_interval(months=>term_length_months))::date where id=$1",
          [v.id, newStart]
        );
      }
      const next = await t.one(
        `update volunteer_role_terms set ministry_role_id=$2,role_type=$3,training_completed=$4,
          end_date=case when $5 then (greatest(coalesce(end_date,current_date),current_date)+make_interval(months=>term_length_months))::date else end_date end,
          status=case when $5 then 'ACTIVE' else status end,reviewed_by=case when $5 then $6 else reviewed_by end,reviewed_at=case when $5 then now() else reviewed_at end,
          updated_by=$6,updated_at=now() where id=$1 returning id`,
        [v.id, roleId, roleType, training, renew, req.user.id]
      );
      await audit(t, req, renew ? "SERVING_TERM_RENEWED" : "SERVING_TERM_UPDATED", v.id, { roleId, roleType, training, startDate: newStart || undefined });
      return next;
    });
    res.json({ term: row });
  });
  // Ratings (founder 2026-09-29): team leaders and pastors rate a volunteer 1–5 with a comment; every rating is kept
  // with who gave it and as what. The term's review score and notes follow the latest one, as the portal shows them.
  // Volunteers never see their own ratings; leaders see and rate only the teams they lead, never themselves.
  const raterRole = (role) => (String(role || "").toLowerCase() === "pastor" ? "PASTOR" : "ADMIN");
  const ratingInput = (body) => {
    const score = Math.round(Number(body?.score));
    if (!(score >= 1 && score <= 5)) throw fail(400, "Choose a rating from 1 to 5.");
    return { score, comment: text(body?.comment, 1000) || null };
  };
  const saveRating = async (t, v, raterId, role, { score, comment }) => {
    const row = await t.one(
      "insert into volunteer_term_ratings(church_id,term_id,member_pk,rated_by,rater_role,score,comment)values($1,$2,$3,$4,$5,$6,$7) returning id,created_at",
      [v.church_id, v.id, v.member_pk, raterId, role, score, comment]
    );
    await t.none(
      "update volunteer_role_terms set manual_review_score=$2,performance_notes=coalesce($3,performance_notes),reviewed_by=$4,reviewed_at=now(),updated_at=now() where id=$1",
      [v.id, score * 20, comment, raterId]
    );
    return row;
  };
  const ratingsFor = (termId, churchId) =>
    db.manyOrNone(
      `select x.id,x.score,x.comment,x.rater_role as "raterRole",x.created_at as "createdAt",m.full_name as "ratedBy"
       from volunteer_term_ratings x left join members m on m.id=x.rated_by where x.term_id=$1 and x.church_id=$2 order by x.created_at desc limit 50`,
      [termId, churchId]
    );
  admin("get", "/admin/serving/terms/:termId/ratings", "volunteers.read", async (req, res) => {
    const v = await term(db, req);
    res.json({ ratings: await ratingsFor(v.id, v.church_id) });
  });
  admin("post", "/admin/serving/terms/:termId/ratings", "volunteers.write", async (req, res) => {
    const input = ratingInput(req.body);
    const saved = await db.tx(async (t) => {
      const v = await term(t, req);
      if (String(v.member_pk) === String(req.user.id)) throw fail(403, "You cannot rate yourself.");
      const row = await saveRating(t, v, req.user.id, raterRole(req.user.role), input);
      await audit(t, req, "SERVING_RATED", v.id, { score: input.score, raterRole: raterRole(req.user.role) });
      return row;
    });
    res.status(201).json({ rating: saved });
  });
  // A team leader's own teams (member app): the people on each, with position, since when, review date and ratings.
  const ledTeams = (t, req) =>
    t.manyOrNone(
      `select distinct v.ministry_id from volunteer_role_terms v
       where v.church_id=$1 and v.member_pk=$2 and v.role_type in ('LEADER','DEPUTY') and ${OPEN_TERM}`,
      [church(req), req.user.id]
    );
  member("get", "/church-life/my-teams", async (req, res) => {
    const c = church(req);
    const led = (await ledTeams(db, req)).map((x) => x.ministry_id);
    if (!led.length) return res.json({ teams: [] });
    const [teams, people] = await Promise.all([
      db.manyOrNone("select id,name,illo from church_ministries where church_id=$1 and id=any($2::uuid[]) and active order by lower(name)", [c, led]),
      db.manyOrNone(
        `select v.id as term_id,v.ministry_id,v.member_pk,m.full_name as name,r.role_name,v.role_type,v.start_date::text as start_date,v.end_date::text as end_date,
           v.attendance_rate::float as attendance_rate,v.reliability_rate::float as reliability_rate,rt.rating_avg,rt.rating_count,rt.rated_at
         from volunteer_role_terms v join members m on m.id=v.member_pk and m.deleted_at is null left join church_ministry_roles r on r.id=v.ministry_role_id
         left join lateral (select round(avg(x.score)::numeric,1)::float as rating_avg,count(*)::int as rating_count,max(x.created_at) as rated_at
           from volunteer_term_ratings x where x.term_id=v.id) rt on true
         where v.church_id=$1 and v.ministry_id=any($2::uuid[]) and ${OPEN_TERM} order by (v.role_type in ('LEADER','DEPUTY')) desc,lower(m.full_name)`,
        [c, led]
      ),
    ]);
    // each team's approved budget for the year, so its leader can see what is left (founder 2026-11-18)
    const budgets = await readMinistryBudgets(db, c, teams.map((tm) => tm.id)).catch((err) => { console.error("[my-teams] budget", err?.message || err); return new Map(); });
    res.json({ teams: teams.map((tm) => ({ ...tm, members: people.filter((p) => p.ministry_id === tm.id), budget: budgets.get(String(tm.id)) || null })) });
  });
  const ledTerm = async (t, req, lock = false) => {
    const v = await t.oneOrNone(
      `select v.* from volunteer_role_terms v where v.id=$1 and v.church_id=$2 and ${OPEN_TERM} ${lock ? "for update of v" : ""}`,
      [id(req.params.termId), church(req)]
    );
    if (!v) throw fail(404, "This person is no longer on the team.");
    const led = (await ledTeams(t, req)).map((x) => String(x.ministry_id));
    if (!led.includes(String(v.ministry_id))) throw fail(403, "Only the team's leaders can see and give ratings.");
    return v;
  };
  member("get", "/church-life/my-teams/terms/:termId/ratings", async (req, res) => {
    const v = await ledTerm(db, req);
    res.json({ ratings: await ratingsFor(v.id, v.church_id) });
  });
  member("post", "/church-life/my-teams/terms/:termId/ratings", async (req, res) => {
    const input = ratingInput(req.body);
    const saved = await db.tx(async (t) => {
      const v = await ledTerm(t, req, true);
      if (String(v.member_pk) === String(req.user.id)) throw fail(403, "You cannot rate yourself.");
      const row = await saveRating(t, v, req.user.id, "LEADER", input);
      await audit(t, req, "SERVING_RATED", v.id, { score: input.score, raterRole: "LEADER" });
      return row;
    });
    res.status(201).json({ rating: saved });
  });
  admin("delete", "/admin/serving/terms/:termId", "volunteers.write", async (req, res) => {
    await db.tx(async (t) => {
      const v = await term(t, req);
      await t.none(
        "update volunteer_role_terms set status='ENDED',end_reason='ENDED',end_date=least(coalesce(end_date,current_date),current_date),updated_by=$2,updated_at=now() where id=$1",
        [v.id, req.user.id]
      );
      await tagProfile(t, v.church_id, v.member_pk, v.team_name, false);
      await audit(t, req, "SERVING_TERM_ENDED", v.id, {});
    });
    res.json({ ok: true });
  });
  return router;
}
