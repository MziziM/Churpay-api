import crypto from "node:crypto";
import bcrypt from "bcryptjs";

const fail = (status, message) => Object.assign(new Error(message), { status });
const text = (value, max) =>
  String(value ?? "")
    .trim()
    .slice(0, max);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const boolean = (value, fallback) => (value === undefined ? fallback : ![false, "false", 0, "0"].includes(value));

// Existing-member links require the staff verification path; the member
// handler below rejects attempts to establish authority with an identifier.
// This handler owns new-child creation for both native and browser clients.
export function createHouseholdChildHandler({ db, createMember, assignIdentifiers, formatName, capacityError }) {
  return async (req, res, next) => {
    if (text(req.body?.childMemberPk, 80) || text(req.body?.childMemberRef, 160)) return next();
    try {
      const churchId = req.user.church_id,
        parentId = req.user.id,
        body = req.body || {};
      const actionId = text(body.clientActionId, 80) || null;
      if (actionId && !uuid.test(actionId)) throw fail(400, "A valid retry reference is required.");
      const name = formatName(body.childName).slice(0, 160);
      if (!name) throw fail(400, "Child name is required.");
      const dob = text(body.dateOfBirth, 40) || null;
      if (
        dob &&
        (!/^\d{4}-\d{2}-\d{2}$/.test(dob) ||
          !Number.isFinite(Date.parse(dob)) ||
          new Date(dob).toISOString().slice(0, 10) !== dob)
      )
        throw fail(400, "Enter a valid date of birth as YYYY-MM-DD.");
      const requestedGender = text(body.gender, 30).toUpperCase();
      const data = {
        name,
        dob,
        gender: ["MALE", "FEMALE", "OTHER"].includes(requestedGender) ? requestedGender : "UNSPECIFIED",
        relationship: text(body.relationship, 60) || "CHILD",
        grade: text(body.schoolGrade, 80) || null,
        notes: text(body.notes, 1200) || null,
        active: boolean(body.active, true),
        shareAddress: boolean(body.shareAddress, true),
      };
      const fingerprint = crypto.createHash("sha256").update(JSON.stringify(data)).digest("hex");
      const placeholderPasswordHash = await bcrypt.hash(crypto.randomUUID(), 10);
      const result = await db.tx(async (t) => {
        await t.none("select pg_advisory_xact_lock(hashtextextended($1,0))", [
          "household-create:" + churchId + ":" + parentId,
        ]);
        const parent = await t.oneOrNone("select id,full_name,phone from members where id=$1 and church_id=$2", [
          parentId,
          churchId,
        ]);
        if (!parent) throw fail(403, "Your profile is not linked for household child management.");
        if (actionId) {
          const prior = await t.oneOrNone(
            "select c.*,m.member_id as child_member_id from church_household_children c left join members m on m.id=c.child_member_pk and m.church_id=c.church_id where c.church_id=$1 and c.parent_member_pk=$2 and c.creation_action_id=$3",
            [churchId, parentId, actionId]
          );
          if (prior) {
            if (prior.creation_fingerprint !== fingerprint)
              throw fail(
                409,
                "This retry reference belongs to different child details. Review your household before starting again."
              );
            return { child: prior, replayed: true };
          }
        }
        const duplicate = await t.oneOrNone(
          "select id from church_household_children where church_id=$1 and parent_member_pk=$2 and lower(trim(child_name))=lower(trim($3)) and date_of_birth is not distinct from $4::date limit 1",
          [churchId, parentId, name, dob]
        );
        if (duplicate) throw fail(409, "This child already exists in your household. Review the existing record.");
        const dateCheck = await t.one("select $1::date > current_date as future, current_date as today", [dob]);
        if (dateCheck.future) throw fail(400, "Date of birth cannot be in the future.");
        const parentProfile = data.shareAddress
          ? await t.oneOrNone(
              "select address_line1,address_line2,suburb,city,province,postal_code,country from church_member_profiles where church_id=$1 and member_pk=$2",
              [churchId, parentId]
            )
          : null;
        const address = parentProfile
          ? {
              addressLine1: parentProfile.address_line1,
              addressLine2: parentProfile.address_line2,
              suburb: parentProfile.suburb,
              city: parentProfile.city,
              province: parentProfile.province,
              postalCode: parentProfile.postal_code,
              country: parentProfile.country,
            }
          : {};
        const member = await createMember({
          tx: t,
          churchId,
          actorId: parentId,
          placeholderPasswordHash,
          row: {
            memberPatch: { fullName: name, dateOfBirth: dob },
            profilePatch: {
              ...address,
              householdName: parent.full_name,
              householdRole: data.relationship,
              emergencyContactName: parent.full_name,
              emergencyContactPhone: parent.phone,
              emergencyContactRelation: "PARENT",
              ministryTags: ["children"],
              joinDate: dateCheck.today,
              notes: "Created from household child profile.",
            },
          },
        });
        await assignIdentifiers(churchId, { tx: t });
        const identifier = await t.one("select member_id from members where id=$1", [member.id]);
        const child = await t.one(
          `insert into church_household_children(church_id,parent_member_pk,child_member_pk,child_name,date_of_birth,gender,relationship,school_grade,notes,active,created_by,updated_by,creation_action_id,creation_fingerprint)
          values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$2,$2,$11,$12) returning *`,
          [
            churchId,
            parentId,
            member.id,
            name,
            dob,
            data.gender,
            data.relationship,
            data.grade,
            data.notes,
            data.active,
            actionId,
            fingerprint,
          ]
        );
        await t.none(
          "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,'HOUSEHOLD_CHILD_CREATED',$3,$4::jsonb)",
          [churchId, parentId, child.id, JSON.stringify({ memberPk: member.id })]
        );
        return { child: { ...child, child_member_id: identifier.member_id }, replayed: false };
      });
      const c = result.child;
      return res
        .status(result.replayed ? 200 : 201)
        .json({
          ok: true,
          replayed: result.replayed,
          child: {
            id: c.id,
            churchId: c.church_id,
            parentMemberPk: c.parent_member_pk,
            childMemberPk: c.child_member_pk,
            childMemberId: c.child_member_id,
            childName: c.child_name,
            dateOfBirth: c.date_of_birth,
            gender: c.gender,
            relationship: c.relationship,
            schoolGrade: c.school_grade,
            notes: c.notes,
            active: c.active,
            createdAt: c.created_at,
            updatedAt: c.updated_at,
          },
        });
    } catch (error) {
      if (capacityError(error, res)) return;
      if (!error.status) console.error("[household-create]", error.message);
      return res
        .status(error.status || 500)
        .json({ error: error.status ? error.message : "Could not save this child. Retry with the same details." });
    }
  };
}
