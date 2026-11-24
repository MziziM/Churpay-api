import { profileFieldsFrom, PROFILE_MOVE_COLUMNS } from "./move-profile-fields.js";
import express from "express";
import crypto from "node:crypto";
const fail = (status, message) => Object.assign(new Error(message), { status });
const str = (v, max = 2000) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
const tableFor = {
  campus: "church_campuses",
  person: "members",
  profile: "church_member_profiles",
  child: "church_household_children",
  group: "church_groups",
  group_member: "church_group_members",
  service: "church_services",
  service_plan: "church_service_plans",
  ministry: "church_ministries",
  // positions on a team (Drums, Keys, Usher…) and who serves on which team in which position, from when (founder
  // 2026-09-29: churches moving from other apps bring their people's positions and their service plans)
  ministry_role: "church_ministry_roles",
  volunteer_term: "volunteer_role_terms",
  schedule: "ministry_schedules",
  assignment: "ministry_schedule_assignments",
  care_task: "church_followups",
  gift_history: "church_imported_history",
  event_booking_history: "church_imported_history",
  document: "church_imported_history",
  attendance_history: "church_imported_history",
};
const order = Object.keys(tableFor);
// "Sipho Dlamini" and "Sipho B. Dlamini" are one person; "Sipho Dlamini" and "Nomsa Dlamini" on one phone are two.
export function sameFirstName(a, b) {
  // a title is not a name: "Dr Manyangane Raymond Billa" is "Manyangane Billa"
  const first = (x) => String(x || "").toLowerCase().replace(/[^a-z0-9\u00c0-\u024f]+/g, " ").trim().split(" ").filter((w) => w && !/^(dr|mr|mrs|ms|miss|mnr|mev|prof|pastor|ps|pst|rev|reverend|bishop|apostle|prophet|prophetess|evangelist|elder|deacon|deaconess|bro|brother|sis|sister|mama|baba)$/.test(w))[0] || "";
  return !!first(a) && first(a) === first(b);
}
export function validateImportRows(rows) {
  if (!Array.isArray(rows) || !rows.length || rows.length > 4000)
    throw fail(400, "Upload between 1 and 4,000 rows per part. Larger migrations can have multiple parts.");
  return rows.map((row, index) => {
    if (!tableFor[row.entity]) throw fail(400, `Row ${index + 1}: unsupported record type.`);
    const externalId = str(row.externalId, 180);
    if (!externalId) throw fail(400, `Row ${index + 1}: source ID is required.`);
    if (!row.data || typeof row.data !== "object" || Array.isArray(row.data))
      throw fail(400, `Row ${index + 1}: record data is required.`);
    return { entity: row.entity, externalId, data: row.data };
  });
}
export function createMigrationRouter({ db, requireAdmin, validatePlanItems, normalizePhone, readSheets = null }) {
  const r = express.Router();
  r.use("/admin/migrations", requireAdmin);
  const church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      // a malformed batch id from the request (22P02) is "not found", not a server error
      if (e.code === "22P02") return res.status(404).json({ error: "Import batch not found." });
      const status = e.status || 500;
      if (status === 500) console.error("[church-import]", e.message);
      res
        .status(status)
        .json({ error: status === 500 ? "The import could not finish. Saved progress has been kept." : e.message });
    }
  };
  const batch = async (t, req, lock = false) => {
    const value = await t.oneOrNone(
      `select * from church_import_batches where id=$1 and church_id=$2 ${lock ? "for update" : ""}`,
      [req.params.id, church(req)]
    );
    if (!value) throw fail(404, "Import batch not found.");
    return value;
  };
  const audit = (t, req, action, id, details = {}) =>
    t.none(
      "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,$3,$4,$5::jsonb)",
      [church(req), req.user.id, action, id, JSON.stringify(details)]
    );
  // An Excel file from the old app (founder 2026-11-24, Disciple Soft): every sheet as rows, for the move page to
  // read like a CSV. Nothing is saved here.
  r.post(
    "/admin/migrations/read-sheet",
    wrap(async (req, res) => {
      if (!readSheets) throw fail(400, "Excel files cannot be read here. Save the sheet as CSV.");
      const base64 = String(req.body?.fileBase64 || "").replace(/^data:[^,]*,/, "");
      if (!base64) throw fail(400, "Choose an Excel file.");
      const buffer = Buffer.from(base64, "base64");
      if (buffer.length > 30 * 1024 * 1024) throw fail(400, "That Excel file is over 30 MB. Export it in parts.");
      if (buffer.length < 4 || buffer[0] !== 0x50 || buffer[1] !== 0x4b) throw fail(400, "That is not an .xlsx file. Open it in Excel and save it as .xlsx or CSV.");
      let sheets;
      try {
        sheets = readSheets(buffer);
      } catch (e) {
        throw fail(400, "That Excel file could not be read. Open it in Excel and save it as CSV.");
      }
      res.json({ sheets: sheets.filter((x) => x.rows.length > 1).slice(0, 30) });
    })
  );
  r.get(
    "/admin/migrations",
    wrap(async (req, res) => {
      const batches = await db.manyOrNone(
        "select b.*,count(r.id)::int as row_count,count(r.id)filter(where r.status in ('APPLIED','EXISTING'))::int as applied_count,count(r.id)filter(where r.status='ERROR')::int as error_count from church_import_batches b left join church_import_rows r on r.batch_id=b.id where b.church_id=$1 group by b.id order by b.created_at desc",
        [church(req)]
      );
      res.json({ batches, entities: order });
    })
  );
  r.post(
    "/admin/migrations",
    wrap(async (req, res) => {
      const name = str(req.body.name, 180),
        source = str(req.body.source || "planning_center", 80);
      if (!name) throw fail(400, "Name this migration rehearsal.");
      const value = await db.one(
        "insert into church_import_batches(church_id,source,name,created_by)values($1,$2,$3,$4)returning *",
        [church(req), source, name, req.user.id]
      );
      res.status(201).json({ batch: value });
    })
  );
  r.post(
    "/admin/migrations/:id/rows",
    wrap(async (req, res) => {
      const rows = validateImportRows(req.body.rows);
      await db.tx(async (t) => {
        const b = await batch(t, req, true);
        if (b.status !== "DRAFT") throw fail(409, "Only a draft accepts additional files.");
        const total = await t.one("select count(*)::int as n from church_import_rows where batch_id=$1", [b.id]);
        if (total.n + rows.length > 400000)
          throw fail(400, "Split migrations above 400,000 records into separate batches.");
        for (let i = 0; i < rows.length; i++) {
          const row = rows[i];
          await t.none(
            "insert into church_import_rows(batch_id,ordinal,entity,external_id,payload) values($1,$2,$3,$4,$5::jsonb) on conflict(batch_id,entity,external_id)do update set payload=excluded.payload,status='PENDING',error=null where church_import_rows.status in ('PENDING','ERROR')",
            [b.id, total.n + i, row.entity, row.externalId, JSON.stringify(row.data)]
          );
        }
      });
      res.json({ ok: true, uploaded: rows.length });
    })
  );
  r.get(
    "/admin/migrations/:id",
    wrap(async (req, res) => {
      const b = await batch(db, req);
      const offset = Math.max(0, Number(req.query.offset) || 0);
      const [rows, counts] = await Promise.all([
        db.manyOrNone("select * from church_import_rows where batch_id=$1 order by ordinal limit 100 offset $2", [
          b.id,
          offset,
        ]),
        db.manyOrNone(
          "select entity,status,count(*)::int as count from church_import_rows where batch_id=$1 group by entity,status order by entity,status",
          [b.id]
        ),
      ]);
      res.json({
        batch: b,
        rows,
        counts,
        meta: { offset, limit: 100 },
        note: "Gift, event, document and attendance history is preserved as searchable source history. It does not charge a donor, create an active booking, or post ledger balances. Reconcile opening balances and future bookings before cutover.",
      });
    })
  );
  const reference = async (t, b, entity, external, required = true) => {
    if (!external) {
      if (required) throw fail(400, `A ${entity} source reference is required.`);
      return null;
    }
    const row = await t.oneOrNone(
      "select target_id from church_external_records where church_id=$1 and source=$2 and entity=$3 and external_id=$4",
      [b.church_id, b.source, entity, String(external)]
    );
    if (!row) throw fail(400, `${entity} source ${external} has not been imported. Correct dependencies and retry.`);
    return row.target_id;
  };
  // A campus or group the church already has (same code or name) is linked to the source ID, never duplicated.
  async function linkExisting(t, b, row, table, targetId, note) {
    await t.none(
      "insert into church_external_records(church_id,source,entity,external_id,target_table,target_id,batch_id)values($1,$2,$3,$4,$5,$6,$7)",
      [b.church_id, b.source, row.entity, row.external_id, table, targetId, b.id]
    );
    await t.none("update church_import_rows set status='EXISTING',target_table=$2,target_id=$3,error=$4 where id=$1", [
      row.id,
      table,
      targetId,
      note,
    ]);
  }
  async function apply(t, req, b, row) {
    const data = row.payload,
      table = tableFor[row.entity];
    const existing = await t.oneOrNone(
      "select * from church_external_records where church_id=$1 and source=$2 and entity=$3 and external_id=$4",
      [b.church_id, b.source, row.entity, row.external_id]
    );
    if (existing) {
      await t.none(
        "update church_import_rows set status='EXISTING',target_table=$2,target_id=$3,error=null where id=$1",
        [row.id, existing.target_table, existing.target_id]
      );
      return;
    }
    let record;
    if (row.entity === "campus") {
      const campusName = str(data.name, 180) || row.external_id;
      const campusCode = str(data.code || row.external_id, 24).toUpperCase();
      const known = await t.oneOrNone(
        "select id from church_campuses where church_id=$1 and (upper(code)=$2 or lower(name)=lower($3)) limit 1",
        [b.church_id, campusCode, campusName]
      );
      if (known) return linkExisting(t, b, row, "church_campuses", known.id, "Linked to the campus the church already has.");
      record = await t.one("insert into church_campuses(church_id,name,code)values($1,$2,$3)returning *", [
        b.church_id,
        campusName,
        campusCode,
      ]);
    }
    if (row.entity === "person") {
      const name =
        str(data.fullName, 180) || [str(data.firstName, 90), str(data.lastName, 90)].filter(Boolean).join(" ");
      if (!name) throw fail(400, "A person needs a full name.");
      let email = str(data.email, 180).toLowerCase() || null,
        phone = data.phone ? normalizePhone(data.phone) : null;
      // A pack from another app (linkExisting) never loses a person over a badly written email or phone
      // (Faith Tabernacle 2026-11-24: 31 of 106 members refused with "Email is invalid"). The person comes across
      // without it; the pack keeps what was written as a note on their profile.
      const lenient = data.linkExisting === true;
      if (data.phone && !phone && !lenient) throw fail(400, "Phone number could not be recognised. Correct it before importing.");
      if (email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
        if (!lenient) throw fail(400, "Email is invalid.");
        email = null;
      }
      // Who already holds this email or phone? A member's email and phone are theirs alone (they sign in with them).
      let useEmail = email, usePhone = phone;
      const byEmail = email ? await t.oneOrNone("select id, church_id, deleted_at, full_name from members where lower(email)=$1 limit 1", [email]) : null;
      const byPhone = phone ? await t.oneOrNone("select id, church_id, deleted_at, full_name from members where phone=$1 limit 1", [phone]) : null;
      const holders = [byEmail, byPhone].filter(Boolean);
      if (holders.length) {
        const here = (m) => m.church_id === b.church_id && !m.deleted_at;
        // Packs ask for this: the same person already on Churpay (same email or phone, this church, same first
        // name) is linked to the source ID, so their history and groups land on the profile they already use.
        const self = holders.find((m) => here(m) && sameFirstName(m.full_name, name));
        if (data.linkExisting === true && self) {
          return linkExisting(t, b, row, "members", self.id, "Linked to the existing profile with this email or phone.");
        }
        // Somebody else in this church holds it: a couple or a family on one phone (Faith Tabernacle 2026-11-24:
        // 106 members imported, 56 showed, the rest had been folded into whoever shared their number). This
        // person comes across as themselves, without the shared email or phone.
        if (data.linkExisting === true && holders.every(here)) {
          if (byEmail) useEmail = null;
          if (byPhone) usePhone = null;
        } else {
          throw fail(
            409,
            "An existing profile uses this email or phone. Map this source record to the existing person before retrying."
          );
        }
      }
      const target = crypto.randomUUID();
      record = await t.one(
        "insert into members(id,church_id,full_name,email,phone,date_of_birth,password_hash,role,member_id)values($1,$2,$3,$4,$5,$6,$7,'member',$8)returning *",
        [
          target,
          b.church_id,
          name,
          useEmail,
          usePhone,
          data.dateOfBirth || null,
          "!imported-" + crypto.randomBytes(24).toString("hex"),
          "IMP-" + target.slice(0, 12).toUpperCase(),
        ]
      );
    }
    if (row.entity === "profile") {
      const person = await reference(t, b, "person", data.personId),
        campus = await reference(t, b, "campus", data.campusId, false);
      // The sheet's columns go into the profile's own fields, where the member form shows them (founder 2026-11-24:
      // "the information on excel is not on member"); a column with no field of its own stays in custom_fields and
      // shows as its own box on the member form ("add all the boxes so that all their deteals can appear").
      const moved = profileFieldsFrom(data.customFields || {});
      const notes = str(data.notes, 5000);
      const cols = PROFILE_MOVE_COLUMNS.filter((c) => moved.columns[c] != null);
      record = await t.one(
        `insert into church_member_profiles(church_id,member_pk,household_name,household_role,custom_fields,campus_id,notes,consent_data,consent_contact${cols.map((c) => "," + c).join("")})values($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9${cols.map((c, n) => `,$${10 + n}${c === "baptism_status" ? "::baptism_status" : ""}`).join("")})returning *`,
        [
          b.church_id,
          person,
          str(data.householdName, 180),
          str(data.householdRole, 60),
          JSON.stringify(data.customFields || {}),
          campus,
          notes,
          data.consentData === true,
          data.consentContact === true,
          ...cols.map((c) => moved.columns[c]),
        ]
      );
    }
    if (row.entity === "child") {
      const parent = await reference(t, b, "person", data.parentId),
        person = await reference(t, b, "person", data.personId, false);
      record = await t.one(
        "insert into church_household_children(church_id,parent_member_pk,child_member_pk,child_name,date_of_birth,school_grade,notes,allergy_status,allergy_notes,medical_notes)values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)returning *",
        [
          b.church_id,
          parent,
          person,
          str(data.name, 180),
          data.dateOfBirth || null,
          str(data.schoolGrade, 60),
          str(data.notes),
          ["UNKNOWN", "NONE", "RECORDED"].includes(data.allergyStatus) ? data.allergyStatus : "UNKNOWN",
          str(data.allergyNotes),
          str(data.medicalNotes),
        ]
      );
    }
    if (row.entity === "group") {
      const leader = await reference(t, b, "person", data.leaderId, false);
      const groupName = str(data.name, 180) || row.external_id;
      const knownGroup = await t.oneOrNone(
        "select id from church_groups where church_id=$1 and lower(name)=lower($2) limit 1",
        [b.church_id, groupName]
      );
      if (knownGroup) return linkExisting(t, b, row, "church_groups", knownGroup.id, "Linked to the group the church already has.");
      record = await t.one(
        "insert into church_groups(church_id,name,description,leader_member_pk)values($1,$2,$3,$4)returning *",
        [b.church_id, str(data.name, 180) || row.external_id, str(data.description), leader]
      );
    }
    if (row.entity === "group_member") {
      const group = await reference(t, b, "group", data.groupId),
        person = await reference(t, b, "person", data.personId);
      record = await t.one(
        "insert into church_group_members(church_id,group_id,member_pk,member_role)values($1,$2,$3,$4)returning *",
        [b.church_id, group, person, data.role === "LEADER" ? "LEADER" : "MEMBER"]
      );
    }
    if (row.entity === "service") {
      const campus = await reference(t, b, "campus", data.campusId, false);
      record = await t.one(
        "insert into church_services(church_id,campus_id,service_name,service_date,starts_at,ends_at,location,notes,published)values($1,$2,$3,$4,$5,$6,$7,$8,false)returning *",
        [
          b.church_id,
          campus,
          str(data.name, 180) || row.external_id,
          data.date,
          data.startsAt || null,
          data.endsAt || null,
          str(data.location, 220),
          str(data.notes),
        ]
      );
    }
    if (row.entity === "service_plan") {
      const service = await reference(t, b, "service", data.serviceId);
      record = await t.one(
        "insert into church_service_plans(service_id,church_id,items,notes)values($1,$2,$3::jsonb,$4)returning *,service_id as id",
        [service, b.church_id, JSON.stringify(validatePlanItems(data.items || [])), str(data.notes)]
      );
    }
    if (row.entity === "ministry") {
      // a team the church already has (same name) is linked, so "Worship" is never imported twice
      const teamName = str(data.name, 180) || row.external_id;
      const known = await t.oneOrNone("select id from church_ministries where church_id=$1 and lower(name)=lower($2) limit 1", [b.church_id, teamName]);
      if (known) return linkExisting(t, b, row, "church_ministries", known.id, "Linked to the team the church already has.");
      record = await t.one("insert into church_ministries(church_id,name,code)values($1,$2,$3)returning *", [
        b.church_id,
        teamName,
        str(data.code || row.external_id, 30),
      ]);
    }
    if (row.entity === "ministry_role") {
      const ministry = await reference(t, b, "ministry", data.ministryId);
      const roleName = str(data.name, 120) || row.external_id;
      const known = await t.oneOrNone(
        "select id from church_ministry_roles where church_id=$1 and ministry_id=$2 and lower(role_name)=lower($3) limit 1",
        [b.church_id, ministry, roleName]
      );
      if (known) {
        await t.none("update church_ministry_roles set active=true,updated_at=now() where id=$1", [known.id]);
        return linkExisting(t, b, row, "church_ministry_roles", known.id, "Linked to the position the team already has.");
      }
      const duties = String(data.description || "").split(/\r?\n/).map((x) => x.replace(/^\s*[-•*]\s+/, "").trim()).filter(Boolean).slice(0, 40);
      record = await t.one(
        "insert into church_ministry_roles(church_id,ministry_id,role_name,default_term_months,active,responsibilities_template,created_by,updated_by)values($1,$2,$3,12,true,$4::jsonb,$5,$5)returning *",
        [b.church_id, ministry, roleName, JSON.stringify(duties), req.user.id]
      );
    }
    if (row.entity === "volunteer_term") {
      const ministry = await reference(t, b, "ministry", data.ministryId),
        person = await reference(t, b, "person", data.personId);
      // no position in the source: the team's Member role, created once if the team has none
      let role = await reference(t, b, "ministry_role", data.roleId, false);
      if (!role) {
        const member = await t.one(
          `insert into church_ministry_roles(church_id,ministry_id,role_name,default_term_months,active,created_by,updated_by)values($1,$2,'Member',12,true,$3,$3)
           on conflict(church_id,ministry_id,lower(role_name)) do update set active=true,updated_at=now() returning id`,
          [b.church_id, ministry, req.user.id]
        );
        role = member.id;
      }
      const open = await t.oneOrNone(
        "select id from volunteer_role_terms where church_id=$1 and member_pk=$2 and ministry_id=$3 and upper(coalesce(status,'ACTIVE')) in ('ACTIVE','REVIEW_DUE') limit 1",
        [b.church_id, person, ministry]
      );
      if (open) return linkExisting(t, b, row, "volunteer_role_terms", open.id, "Already serving on this team; kept the existing record.");
      // someone who started in 2022 is not overdue on arrival: the review is the next anniversary of their start still ahead
      const start = /^\d{4}-\d{2}-\d{2}$/.test(String(data.startDate || "")) ? data.startDate : null;
      const memberNo = await t.oneOrNone("select member_id from members where id=$1", [person]);
      record = await t.one(
        `insert into volunteer_role_terms(church_id,member_pk,member_id,ministry_id,ministry_role_id,role_type,start_date,end_date,term_length_months,status,training_completed,member_terms_status,created_by,updated_by)
         values($1,$2,$3,$4,$5,$6,coalesce($7::date,current_date),(coalesce($7::date,current_date)+make_interval(years => greatest(1, ceil((current_date - coalesce($7::date,current_date))::numeric / 365.25)::int)))::date,12,'ACTIVE',false,'NOT_REQUIRED',$8,$8)returning *`,
        [b.church_id, person, memberNo?.member_id || null, ministry, role, data.leader === true || /^(true|yes|y|1|leader)$/i.test(String(data.leader || "")) ? "LEADER" : "MEMBER", start, req.user.id]
      );
    }
    if (row.entity === "schedule") {
      const ministry = await reference(t, b, "ministry", data.ministryId),
        service = await reference(t, b, "service", data.serviceId, false);
      record = await t.one(
        "insert into ministry_schedules(church_id,ministry_id,service_id,schedule_date,title,status)values($1,$2,$3,$4,$5,'DRAFT')returning *",
        [b.church_id, ministry, service, data.date, str(data.title, 180) || row.external_id]
      );
    }
    if (row.entity === "assignment") {
      const schedule = await reference(t, b, "schedule", data.scheduleId),
        person = await reference(t, b, "person", data.personId),
        role = await reference(t, b, "ministry_role", data.roleId, false);
      // the person's answer in the old app comes across: accepted, declined, or still asked
      const answer = String(data.status || "").trim().toLowerCase();
      const status = /^(c|confirmed|accepted|yes|served)$/.test(answer) ? "CONFIRMED" : /^(d|declined|no|unavailable)$/.test(answer) ? "DECLINED" : "ASSIGNED";
      record = await t.one(
        "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,ministry_role_id,status,notes)values($1,$2,$3,$4,$5,$6)returning *",
        [b.church_id, schedule, person, role, status, str(data.notes, 500) || null]
      );
    }
    if (row.entity === "care_task") {
      const person = await reference(t, b, "person", data.personId, false),
        owner = await reference(t, b, "person", data.ownerId, false);
      record = await t.one(
        "insert into church_followups(church_id,member_pk,title,details,assigned_member_id,due_at)values($1,$2,$3,$4,$5,$6)returning *",
        [
          b.church_id,
          person,
          str(data.title, 180) || row.external_id,
          str(data.details, 5000),
          owner,
          data.dueAt || null,
        ]
      );
    }
    if (table === "church_imported_history") {
      const person = await reference(t, b, "person", data.personId, false);
      const amount = data.amount === undefined ? null : Number(data.amount);
      if (amount !== null && !Number.isFinite(amount)) throw fail(400, "Historical amount is invalid.");
      record = await t.one(
        "insert into church_imported_history(church_id,member_pk,entity,external_id,occurred_at,description,amount,currency,payload)values($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)returning *",
        [
          b.church_id,
          person,
          row.entity,
          row.external_id,
          data.occurredAt || null,
          str(data.description || data.title, 2000),
          amount,
          str(data.currency || "ZAR", 3),
          JSON.stringify(data),
        ]
      );
    }
    const key = table === "church_service_plans" ? "service_id" : "id";
    const snapshot = await t.one(`select to_jsonb(x) as value from ${table} x where ${key}=$1`, [record.id]);
    await t.none(
      "insert into church_external_records(church_id,source,entity,external_id,target_table,target_id,batch_id)values($1,$2,$3,$4,$5,$6,$7)",
      [b.church_id, b.source, row.entity, row.external_id, table, record.id, b.id]
    );
    await t.none(
      "update church_import_rows set status='APPLIED',target_table=$2,target_id=$3,after_snapshot=$4::jsonb,error=null,applied_at=now() where id=$1",
      [row.id, table, record.id, JSON.stringify(snapshot.value)]
    );
  }
  r.post(
    "/admin/migrations/:id/reopen",
    wrap(async (req, res) => {
      const b = await batch(db, req);
      if (b.status === "RUNNING" || b.status === "UNDONE")
        throw fail(409, "Finish the current import operation before correcting files.");
      await db.none("update church_import_batches set status='DRAFT',updated_at=now()where id=$1", [b.id]);
      res.json({ ok: true });
    })
  );
  r.post(
    "/admin/migrations/:id/preview",
    wrap(async (req, res) => {
      const b = await batch(db, req);
      const rows = await db.manyOrNone(
        "select entity,external_id,payload from church_import_rows where batch_id=$1 order by ordinal",
        [b.id]
      );
      if (!rows.length) throw fail(400, "Upload source records first.");
      const ids = new Set(rows.map((x) => x.entity + ":" + x.external_id));
      const errors = [];
      for (const row of rows) {
        const d = row.payload;
        const refs = {
          personId: "person",
          parentId: "person",
          leaderId: "person",
          ownerId: "person",
          campusId: "campus",
          groupId: "group",
          serviceId: "service",
          ministryId: "ministry",
          scheduleId: "schedule",
          roleId: "ministry_role",
        };
        for (const [field, entity] of Object.entries(refs)) {
          if (d[field] && !ids.has(entity + ":" + d[field])) {
            const linked = await db.oneOrNone(
              "select 1 from church_external_records where church_id=$1 and source=$2 and entity=$3 and external_id=$4",
              [b.church_id, b.source, entity, String(d[field])]
            );
            if (!linked)
              errors.push({ entity: row.entity, externalId: row.external_id, error: `Missing ${field}: ${d[field]}` });
          }
        }
      }
      if (b.status === "DRAFT" && !errors.length)
        await db.none("update church_import_batches set status='READY',updated_at=now()where id=$1", [b.id]);
      res.json({
        ok: !errors.length,
        rowCount: rows.length,
        errors,
        counts: order
          .map((entity) => ({ entity, count: rows.filter((x) => x.entity === entity).length }))
          .filter((x) => x.count),
        note: "Preview checks source links. Execution also checks field validity, duplicate identities, permissions and database constraints. Draft services/schedules require review before publication.",
      });
    })
  );
  r.post(
    "/admin/migrations/:id/map-person",
    wrap(async (req, res) => {
      const b = await batch(db, req);
      const person = await db.oneOrNone("select id from members where id=$1 and church_id=$2 and deleted_at is null", [
        req.body.memberPk,
        church(req),
      ]);
      if (!person) throw fail(404, "Person not found in this church.");
      const externalId = str(req.body.externalId, 180);
      if (!externalId) throw fail(400, "Source ID required.");
      const mapped = await db.oneOrNone(
        "insert into church_external_records(church_id,source,entity,external_id,target_table,target_id)values($1,$2,'person',$3,'members',$4)on conflict(church_id,source,entity,external_id)do update set target_id=church_external_records.target_id where church_external_records.target_id=excluded.target_id returning target_id",
        [church(req), b.source, externalId, person.id]
      );
      if (!mapped) throw fail(409, "This source ID is already mapped to another person.");
      await audit(db, req, "IMPORT_PERSON_MAPPED", person.id, { batchId: b.id, externalId });
      res.json({ ok: true });
    })
  );
  r.post(
    "/admin/migrations/:id/execute",
    wrap(async (req, res) => {
      const result = await db.tx(async (t) => {
        const b = await batch(t, req, true);
        if (!["READY", "RUNNING", "PARTIAL", "COMPLETED"].includes(b.status))
          throw fail(409, "Preview this import and resolve missing references first.");
        await t.none("update church_import_batches set status='RUNNING',updated_at=now()where id=$1", [b.id]);
        if (req.body.retryErrors === true)
          await t.none(
            "update church_import_rows set status='PENDING',error=null where batch_id=$1 and status='ERROR'",
            [b.id]
          );
        const rows = await t.manyOrNone(
          "select * from church_import_rows where batch_id=$1 and status='PENDING' order by array_position($2::text[],entity),ordinal limit 200",
          [b.id, order]
        );
        for (const row of rows) {
          await t.none("savepoint import_row");
          try {
            await apply(t, req, b, row);
            await t.none("release savepoint import_row");
          } catch (e) {
            await t.none("rollback to savepoint import_row");
            await t.none("update church_import_rows set status='ERROR',error=$2 where id=$1", [
              row.id,
              str(
                e.code === "23505"
                  ? "A matching record already exists. Map the source ID or correct the duplicate."
                  : e.message,
                2000
              ),
            ]);
            await t.none("release savepoint import_row");
          }
        }
        const counts = await t.one(
          "select count(*)filter(where status='PENDING')::int as pending,count(*)filter(where status='ERROR')::int as errors,count(*)filter(where status in ('APPLIED','EXISTING'))::int as applied from church_import_rows where batch_id=$1",
          [b.id]
        );
        await t.none("update church_import_batches set status=$2,updated_at=now()where id=$1", [
          b.id,
          counts.pending ? "RUNNING" : counts.errors ? "PARTIAL" : "COMPLETED",
        ]);
        await audit(t, req, "IMPORT_PART_EXECUTED", b.id, counts);
        return counts;
      });
      res.json({ ok: true, ...result });
    })
  );
  r.post(
    "/admin/migrations/:id/undo",
    wrap(async (req, res) => {
      const result = await db.tx(async (t) => {
        const b = await batch(t, req, true);
        if (req.body?.retryConflicts === true) {
          await t.none("update church_import_rows set error=null where batch_id=$1 and status='APPLIED' and error is not null", [b.id]);
        }
        const rows = await t.manyOrNone(
          "select * from church_import_rows where batch_id=$1 and status='APPLIED' and error is null order by array_position($2::text[],entity)desc,ordinal desc limit 200",
          [b.id, order]
        );
        let undone = 0;
        const conflicts = [];
        for (const row of rows) {
          const table = tableFor[row.entity],
            key = table === "church_service_plans" ? "service_id" : "id";
          await t.none("savepoint undo_row");
          try {
            const current = await t.oneOrNone(
              `select to_jsonb(x) as value from ${table} x where ${key}=$1 and church_id=$2 for update`,
              [row.target_id, church(req)]
            );
            if (current && JSON.stringify(current.value) !== JSON.stringify(row.after_snapshot))
              throw fail(409, "This imported record changed after import; it has been preserved.");
            if (current)
              await t.none(`delete from ${table} where ${key}=$1 and church_id=$2`, [row.target_id, church(req)]);
            await t.none(
              "delete from church_external_records where church_id=$1 and source=$2 and entity=$3 and external_id=$4 and batch_id=$5",
              [church(req), b.source, row.entity, row.external_id, b.id]
            );
            await t.none("update church_import_rows set status='UNDONE',error=null where id=$1", [row.id]);
            await t.none("release savepoint undo_row");
            undone++;
          } catch (e) {
            await t.none("rollback to savepoint undo_row");
            conflicts.push({ externalId: row.external_id, error: e.message });
            await t.none("update church_import_rows set error=$2 where id=$1", [row.id, str(e.message)]);
            await t.none("release savepoint undo_row");
          }
        }
        const pending = await t.one(
          "select count(*)::int as n from church_import_rows where batch_id=$1 and status='APPLIED'",
          [b.id]
        );
        if (!pending.n) {
          await t.none("delete from church_external_records where church_id=$1 and batch_id=$2", [church(req), b.id]);
          await t.none("update church_import_rows set status='UNDONE',error=null where batch_id=$1 and status='EXISTING'", [b.id]);
        }
        if (!pending.n)
          await t.none("update church_import_batches set status='UNDONE',updated_at=now()where id=$1", [b.id]);
        await audit(t, req, "IMPORT_UNDO_PART", b.id, { undone, conflicts: conflicts.length });
        const unresolved = await t.manyOrNone(
          "select external_id as \"externalId\",error from church_import_rows where batch_id=$1 and status='APPLIED' and error is not null order by ordinal",
          [b.id]
        );
        return { undone, remaining: pending.n, conflicts: unresolved };
      });
      res.json(result);
    })
  );
  r.get(
    "/admin/migrations/history/search",
    wrap(async (req, res) => {
      const rawOffset = Number(req.query.offset || 0);
      const offset = Number.isFinite(rawOffset) ? Math.max(0, Math.trunc(rawOffset)) : 0;
      const params = [church(req), "%" + str(req.query.search, 120) + "%"];
      const from = "from church_imported_history h left join members m on m.id=h.member_pk where h.church_id=$1 and (coalesce(h.description, '') ilike $2 or h.external_id ilike $2 or m.full_name ilike $2)";
      const rows = await db.manyOrNone(
        "select h.*,m.full_name " + from + " order by h.occurred_at desc nulls last,h.id limit 100 offset $3",
        [...params, offset]
      );
      const count = await db.one("select count(*)::integer as count " + from, params);
      res.json({ history: rows, meta: {offset, limit: 100, count: count.count} });
    })
  );
  return r;
}
