import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";

const VOLUNTEER_GOVERNANCE_DB_TESTS_ENABLED =
  String(process.env.TEST_VOLUNTEER_GOVERNANCE_INTEGRATION_ENABLED || "0") === "1" && !!process.env.DATABASE_URL;

let db = null;
let runVolunteerTermReviewDueBatch = null;

if (VOLUNTEER_GOVERNANCE_DB_TESTS_ENABLED) {
  ({ db } = await import("../src/db.js"));
  ({ runVolunteerTermReviewDueBatch } = await import("../src/church-growth-jobs.js"));
  test.after(async () => {
    await db.close();
  });
}

async function createChurchFixture(prefix) {
  const joinCode = `VG${crypto.randomBytes(4).toString("hex").toUpperCase()}`;
  const name = `${prefix}-${Date.now()}`;
  try {
    return await db.one(
      `
      insert into churches (name, join_code, active, created_at)
      values ($1,$2,true,now())
      returning id
      `,
      [name, joinCode]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    return db.one(
      `
      insert into churches (name, join_code, created_at)
      values ($1,$2,now())
      returning id
      `,
      [name, joinCode]
    );
  }
}

async function createMemberFixture(churchId, fullName, role = "volunteer") {
  const phone = `27${crypto.randomInt(60_000_000, 99_999_999)}`;
  return db.one(
    `
    insert into members (full_name, phone, password_hash, role, church_id, created_at, updated_at)
    values ($1,$2,'test-hash',$3,$4,now(),now())
    returning id, member_id as "memberId"
    `,
    [fullName, phone, role, churchId]
  );
}

async function cleanupChurchFixture(churchId) {
  const id = String(churchId || "").trim();
  if (!id) return;
  await db.none("delete from ministry_schedule_assignments where church_id=$1", [id]);
  await db.none("delete from ministry_schedules where church_id=$1", [id]);
  await db.none("delete from volunteer_role_terms where church_id=$1", [id]);
  await db.none("delete from church_ministry_roles where church_id=$1", [id]);
  await db.none("delete from church_ministries where church_id=$1", [id]);
  await db.none("delete from members where church_id=$1", [id]);
  await db.none("delete from churches where id=$1", [id]);
}

if (!VOLUNTEER_GOVERNANCE_DB_TESTS_ENABLED) {
  test(
    "volunteer governance DB integration skipped (set TEST_VOLUNTEER_GOVERNANCE_INTEGRATION_ENABLED=1 and DATABASE_URL)",
    { skip: true },
    () => {}
  );
} else {
  test("volunteer role terms enforce one open term per member/ministry", async () => {
    const church = await createChurchFixture("volunteer-term-unique");
    const churchId = church.id;

    try {
      const ministry = await db.one(
        `
        insert into church_ministries (church_id, name, code, active, created_at, updated_at)
        values ($1,'Ushering','USHER',true,now(),now())
        returning id
        `,
        [churchId]
      );
      const ministryRole = await db.one(
        `
        insert into church_ministry_roles (church_id, ministry_id, role_name, default_term_months, active, created_at, updated_at)
        values ($1,$2,'Team Lead',12,true,now(),now())
        returning id
        `,
        [churchId, ministry.id]
      );
      const member = await createMemberFixture(churchId, "Volunteer One", "volunteer");

      await db.none(
        `
        insert into volunteer_role_terms (
          church_id, member_pk, member_id, ministry_id, ministry_role_id,
          start_date, end_date, term_length_months, status, created_at, updated_at
        )
        values (
          $1,$2,$3,$4,$5,current_date,(current_date + interval '12 months - 1 day')::date,12,'ACTIVE',now(),now()
        )
        `,
        [churchId, member.id, member.memberId || null, ministry.id, ministryRole.id]
      );

      let duplicateErr = null;
      try {
        await db.none(
          `
          insert into volunteer_role_terms (
            church_id, member_pk, member_id, ministry_id, ministry_role_id,
            start_date, end_date, term_length_months, status, created_at, updated_at
          )
          values (
            $1,$2,$3,$4,$5,current_date,(current_date + interval '6 months - 1 day')::date,6,'REVIEW_DUE',now(),now()
          )
          `,
          [churchId, member.id, member.memberId || null, ministry.id, ministryRole.id]
        );
      } catch (err) {
        duplicateErr = err;
      }
      assert.equal(duplicateErr?.code, "23505");

      await db.none(
        `
        insert into volunteer_role_terms (
          church_id, member_pk, member_id, ministry_id, ministry_role_id,
          start_date, end_date, term_length_months, status, end_reason, created_at, updated_at
        )
        values (
          $1,$2,$3,$4,$5,current_date,current_date,1,'ENDED','ENDED',now(),now()
        )
        `,
        [churchId, member.id, member.memberId || null, ministry.id, ministryRole.id]
      );
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("schedule assignments remain unique per schedule/member", async () => {
    const church = await createChurchFixture("schedule-assignment-unique");
    const churchId = church.id;

    try {
      const ministry = await db.one(
        `
        insert into church_ministries (church_id, name, code, active, created_at, updated_at)
        values ($1,'Worship','WORSHIP',true,now(),now())
        returning id
        `,
        [churchId]
      );
      const ministryRole = await db.one(
        `
        insert into church_ministry_roles (church_id, ministry_id, role_name, default_term_months, active, created_at, updated_at)
        values ($1,$2,'Vocalist',12,true,now(),now())
        returning id
        `,
        [churchId, ministry.id]
      );
      const member = await createMemberFixture(churchId, "Volunteer Two", "volunteer");
      const schedule = await db.one(
        `
        insert into ministry_schedules (
          church_id, ministry_id, schedule_date, title, status, created_at, updated_at
        )
        values ($1,$2,current_date,'Sunday Worship Team','DRAFT',now(),now())
        returning id
        `,
        [churchId, ministry.id]
      );

      await db.none(
        `
        insert into ministry_schedule_assignments (
          church_id, schedule_id, member_pk, member_id, ministry_role_id, status, created_at, updated_at
        )
        values ($1,$2,$3,$4,$5,'ASSIGNED',now(),now())
        `,
        [churchId, schedule.id, member.id, member.memberId || null, ministryRole.id]
      );

      let duplicateErr = null;
      try {
        await db.none(
          `
          insert into ministry_schedule_assignments (
            church_id, schedule_id, member_pk, member_id, ministry_role_id, status, created_at, updated_at
          )
          values ($1,$2,$3,$4,$5,'CONFIRMED',now(),now())
          `,
          [churchId, schedule.id, member.id, member.memberId || null, ministryRole.id]
        );
      } catch (err) {
        duplicateErr = err;
      }
      assert.equal(duplicateErr?.code, "23505");

      const row = await db.one(
        `
        update ministry_schedule_assignments
        set status='SERVED', served_at=now(), updated_at=now()
        where church_id=$1 and schedule_id=$2 and member_pk=$3
        returning status, served_at as "servedAt"
        `,
        [churchId, schedule.id, member.id]
      );
      assert.equal(row.status, "SERVED");
      assert.ok(row.servedAt);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("review-due batch transitions active terms ending within threshold", async () => {
    const church = await createChurchFixture("volunteer-review-due");
    const churchId = church.id;

    try {
      const ministry = await db.one(
        `
        insert into church_ministries (church_id, name, code, active, created_at, updated_at)
        values ($1,'Care','CARE',true,now(),now())
        returning id
        `,
        [churchId]
      );
      const ministryRole = await db.one(
        `
        insert into church_ministry_roles (church_id, ministry_id, role_name, default_term_months, active, created_at, updated_at)
        values ($1,$2,'Care Volunteer',12,true,now(),now())
        returning id
        `,
        [churchId, ministry.id]
      );
      const member = await createMemberFixture(churchId, "Volunteer Three", "volunteer");

      await db.none(
        `
        insert into volunteer_role_terms (
          church_id, member_pk, member_id, ministry_id, ministry_role_id,
          start_date, end_date, term_length_months, status, created_at, updated_at
        )
        values
          ($1,$2,$3,$4,$5,current_date,(current_date + interval '10 day')::date,12,'ACTIVE',now(),now()),
          ($1,$2,$3,$4,$5,current_date,(current_date + interval '45 day')::date,12,'ACTIVE',now(),now())
        `,
        [churchId, member.id, member.memberId || null, ministry.id, ministryRole.id]
      );

      const batch = await runVolunteerTermReviewDueBatch({
        churchIds: [churchId],
        days: 30,
        limitPerChurch: 100,
      });
      assert.equal(batch.processedChurches, 1);
      assert.equal(batch.transitionedTerms, 1);

      const statuses = await db.manyOrNone(
        `
        select status, count(*)::int as count
        from volunteer_role_terms
        where church_id = $1
        group by status
        `,
        [churchId]
      );
      const byStatus = new Map(statuses.map((row) => [row.status, Number(row.count || 0)]));
      assert.equal(byStatus.get("REVIEW_DUE") || 0, 1);
      assert.equal(byStatus.get("ACTIVE") || 0, 1);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });
}
