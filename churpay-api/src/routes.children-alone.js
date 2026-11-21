// Children who come alone: save a child with no parent, find them by name at the desk, edit them, and link them to a
// parent when one joins. Checking in and letting them go use the ordinary children check-in routes (routes.payments.js);
// the database rule enforce_child_collector_policy has the last word on who may leave alone.
import express from "express";
import { readAloneChild, nameWords, ageOfChild, personName } from "./children-alone.js";
import { showBandCode } from "./kid-bands.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

const SELECT = `
  c.id, c.child_name as "childName", c.date_of_birth as "dateOfBirth", c.birth_year as "birthYear", c.gender,
  c.school_grade as "schoolGrade", c.home_area as "homeArea", c.emergency_contact_name as "adultName",
  c.emergency_contact_phone as "adultPhone", c.notes, c.allergy_notes as "allergyNotes", c.medical_notes as "medicalNotes",
  c.room_id as "roomId", (select r.name from church_resources r where r.id = c.room_id) as "roomName",
  c.comes_alone as "comesAlone", c.active, c.created_at as "createdAt",
  (select p.full_name from members p where p.id = c.parent_member_pk) as "parentName",
  (select max(cc.checked_in_at) from church_children_checkins cc where cc.household_child_id = c.id) as "lastSeenAt",
  (select count(*)::int from church_children_checkins cc where cc.household_child_id = c.id) as "timesSeen"`;

export function showAloneChild(row, today = new Date()) {
  const dateOfBirth = row?.dateOfBirth ? new Date(row.dateOfBirth).toISOString().slice(0, 10) : null;
  return {
    id: row.id,
    source: "HOUSEHOLD",
    // saved as coming alone (no parent), or a child with a parent who is checked in here as having come alone today
    comesAlone: !row.parentName,
    parentName: row.parentName ? personName(row.parentName) : null,
    childName: personName(row.childName) || "Child",
    dateOfBirth,
    birthYear: row.birthYear || null,
    age: ageOfChild({ dateOfBirth, birthYear: row.birthYear }, today),
    gender: row.gender || "UNSPECIFIED",
    schoolGrade: row.schoolGrade || null,
    homeArea: row.homeArea || null,
    adultName: row.adultName || null,
    adultPhone: row.adultPhone || null,
    notes: row.notes || null,
    allergyNotes: row.allergyNotes || null,
    medicalNotes: row.medicalNotes || null,
    roomId: row.roomId || null,
    roomName: row.roomName || null,
    active: row.active !== false,
    lastSeenAt: row.lastSeenAt || null,
    timesSeen: Number(row.timesSeen || 0),
    openCheckInId: row.openCheckInId || null,
    // the wristband on the child today (kids wristbands), shown TKZ-349; null without one
    bandCode: row.openBandCode ? showBandCode(row.openBandCode) : null,
    createdAt: row.createdAt || null,
  };
}

export function createChildrenAloneRouter({ db, staff, permission, growth, findMemberByReference }) {
  const r = express.Router();
  const church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      if (e?.code === "23514" || e?.code === "P0001") return res.status(409).json({ error: e.message });
      console.error("[children-alone]", e?.message || e);
      res.status(500).json({ error: "Could not complete this action. Please retry." });
    }
  };
  const admin = (method, path, perm, fn) => r[method](path, staff, growth, permission(perm), wrap(fn));

  // the desk types a name: the children saved as coming alone whose name has every word typed. No name: the newest 60.
  admin("get", "/admin/church-life/children-alone", "children.household.read", async (req, res) => {
    const words = nameWords(req.query?.q);
    const serviceId = UUID.test(String(req.query?.serviceId || "")) ? String(req.query.serviceId) : null;
    // the desk's list with no name typed: only the children who are here now, so a child who has gone home leaves it
    // (founder 2026-11-21). An app from before this sends no hereOnly and gets the saved children as before.
    const hereOnly = !words.length && ["1", "true"].includes(String(req.query?.hereOnly || "").toLowerCase());
    const rows = await db.manyOrNone(
      `select ${SELECT},
              (select cc.id from church_children_checkins cc
                where cc.household_child_id = c.id and cc.service_id = $3::uuid and cc.checked_out_at is null
                  and (c.parent_member_pk is null or cc.came_alone) limit 1) as "openCheckInId",
              (select cc.band_code from church_children_checkins cc
                where cc.household_child_id = c.id and cc.service_id = $3::uuid and cc.checked_out_at is null limit 1) as "openBandCode"
         from church_household_children c
        where c.church_id = $1 and c.active
          -- with no name typed: the children saved as coming alone, and any child checked in alone at this service.
          -- With a name: every saved child of that name, because a child who has a parent may have walked in alone
          -- this week (founder 2026-11-21).
          and (
            (c.comes_alone and c.parent_member_pk is null)
            or ($2::text[] <> '{}' and nullif(trim(coalesce(c.child_name, '')), '') is not null)
            or exists (select 1 from church_children_checkins cc where cc.household_child_id = c.id and cc.service_id = $3::uuid and cc.checked_out_at is null and cc.came_alone)
          )
          and ($2::text[] = '{}' or lower(coalesce(c.child_name, '')) like all ($2::text[]))
          and (not $4::boolean or exists (select 1 from church_children_checkins cc where cc.household_child_id = c.id and cc.service_id = $3::uuid
                                           and cc.checked_out_at is null and (c.parent_member_pk is null or cc.came_alone)))
        order by (select max(cc.checked_in_at) from church_children_checkins cc where cc.household_child_id = c.id) desc nulls last,
                 c.created_at desc
        limit 60`,
      [church(req), words, serviceId, hereOnly]
    );
    res.json({ ok: true, children: rows.map((row) => showAloneChild(row)) });
  });

  admin("post", "/admin/church-life/children-alone", "children.checkins.write", async (req, res) => {
    const read = readAloneChild(req.body);
    if (read.error) return res.status(422).json({ error: read.error });
    const c = read.child;
    // the same child must not be saved twice: same name among the children who come alone (and the same birth year,
    // when both have one). The desk gets the saved child back and checks that one in.
    const twin = await db.oneOrNone(
      `select ${SELECT}, null::uuid as "openCheckInId" from church_household_children c
        where c.church_id = $1 and c.comes_alone and c.parent_member_pk is null and c.active
          and lower(regexp_replace(trim(coalesce(c.child_name, '')), '\\s+', ' ', 'g')) = lower($2)
          and ($3::int is null or c.birth_year is null or c.birth_year = $3::int)
        order by c.created_at asc limit 1`,
      [church(req), c.childName, c.birthYear]
    );
    if (twin && req.body?.another !== true) {
      return res.status(409).json({ error: `${showAloneChild(twin).childName} is already saved.`, code: "CHILD_ALREADY_SAVED", child: showAloneChild(twin) });
    }
    const row = await db.one(
      `insert into church_household_children
         (church_id, parent_member_pk, child_name, date_of_birth, birth_year, gender, relationship, school_grade, home_area,
          emergency_contact_name, emergency_contact_phone, notes, comes_alone, active, created_by, updated_by)
       values ($1, null, $2, $3, $4, $5, 'CHILD', $6, $7, $8, $9, $10, true, true, $11, $11)
       returning id`,
      [church(req), c.childName, c.dateOfBirth, c.birthYear, c.gender, c.schoolGrade, c.homeArea, c.adultName, c.adultPhone, c.notes, req.user.id]
    );
    const saved = await db.one(`select ${SELECT}, null::uuid as "openCheckInId" from church_household_children c where c.id = $1`, [row.id]);
    res.status(201).json({ ok: true, child: showAloneChild(saved) });
  });

  // edit the profile, or link the child to a parent who has joined (then the ordinary parent rules apply again)
  admin("patch", "/admin/church-life/children-alone/:id", "children.checkins.write", async (req, res) => {
    const id = String(req.params.id || "");
    if (!UUID.test(id)) return res.status(400).json({ error: "A valid child is required." });
    const existing = await db.oneOrNone(
      "select id from church_household_children where id = $1 and church_id = $2 and comes_alone and parent_member_pk is null",
      [id, church(req)]
    );
    if (!existing) return res.status(404).json({ error: "Child profile not found." });

    const parentRef = String(req.body?.parentRef || req.body?.parentMemberPk || "").trim();
    if (parentRef) {
      const parent = await findMemberByReference(church(req), parentRef);
      if (!parent?.id) return res.status(422).json({ error: "No member matches that phone, email or member number." });
      const open = await db.oneOrNone(
        "select 1 from church_children_checkins where household_child_id = $1 and checked_out_at is null limit 1",
        [id]
      );
      if (open) return res.status(409).json({ error: "This child is checked in now. Link the parent after the child has gone home." });
      await db.none(
        `update church_household_children
            set parent_member_pk = $3, comes_alone = false, updated_by = $4, updated_at = now(), safety_version = safety_version + 1
          where id = $1 and church_id = $2`,
        [id, church(req), parent.id, req.user.id]
      );
      return res.json({ ok: true, linked: true, parentName: personName(parent.full_name || parent.fullName) || null });
    }

    const read = readAloneChild(req.body, { partial: true });
    if (read.error) return res.status(422).json({ error: read.error });
    const c = read.child;
    const sets = [];
    const values = [id, church(req), req.user.id];
    const put = (column, value) => { values.push(value); sets.push(`${column} = $${values.length}`); };
    if ("childName" in c) put("child_name", c.childName);
    if ("dateOfBirth" in c) put("date_of_birth", c.dateOfBirth);
    if ("birthYear" in c) put("birth_year", c.birthYear);
    if ("gender" in c) put("gender", c.gender);
    if ("schoolGrade" in c) put("school_grade", c.schoolGrade);
    if ("homeArea" in c) put("home_area", c.homeArea);
    if ("adultName" in c) put("emergency_contact_name", c.adultName);
    if ("adultPhone" in c) put("emergency_contact_phone", c.adultPhone);
    if ("notes" in c) put("notes", c.notes);
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "active")) put("active", req.body.active !== false && req.body.active !== "false");
    if (!sets.length) return res.status(422).json({ error: "Nothing to change." });
    await db.none(`update church_household_children set ${sets.join(", ")}, updated_by = $3, updated_at = now() where id = $1 and church_id = $2`, values);
    const saved = await db.one(`select ${SELECT}, null::uuid as "openCheckInId" from church_household_children c where c.id = $1`, [id]);
    res.json({ ok: true, child: showAloneChild(saved) });
  });

  return r;
}
