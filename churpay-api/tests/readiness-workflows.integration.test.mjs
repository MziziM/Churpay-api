import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
const enabled = process.env.TEST_READINESS_DB === "1";
if (!enabled) test("readiness workflow integration needs disposable localhost database", { skip: true }, () => {});
else {
  const url = new URL(process.env.DATABASE_URL);
  assert.ok(["127.0.0.1", "localhost"].includes(url.hostname) && url.pathname.endsWith("_test"));
  const { db } = await import("../src/db.js"),
    { signUserToken, signSuperToken, requireSuperAdmin } = await import("../src/auth.js");
  const express = (await import("express")).default,
    router = (await import("../src/routes.payments.js")).default;
  const app = express();
  app.use(express.json());
  app.use("/api", router);
  const { createSupportRepliesRouter } = await import("../src/routes.support-continuity.js");
  app.use("/api/super", createSupportRepliesRouter({ db, requireSuperAdmin }));
  let server,
    base,
    church,
    other,
    people = {},
    tokens = {},
    service,
    ministry,
    schedule;
  test.before(async () => {
    server = await new Promise((resolve) => {
      const server = app.listen(0, "127.0.0.1", () => resolve(server));
    });
    base = "http://127.0.0.1:" + server.address().port + "/api";
    const suffix = crypto.randomBytes(5).toString("hex");
    church = await db.one(
      "insert into churches(name,join_code,platform_fee_tier) values('Readiness fixtures',$1,'ENTERPRISE') returning id",
      ["RT" + suffix]
    );
    other = await db.one("insert into churches(name,join_code) values('Other fixtures',$1) returning id", [
      "OT" + suffix,
    ]);
    await db.none(
      "insert into church_subscriptions(church_id,plan_code,status,has_access,current_period_start,current_period_end) values($1,'CHURCH_PLUS_MONTHLY','ACTIVE',true,now(),now()+interval '30 days')",
      [church.id]
    );
    for (const [key, role] of [
      ["admin", "admin"],
      ["secondAdmin", "admin"],
      ["thirdAdmin", "admin"],
      ["supervisor", "pastor"],
      ["parent", "member"],
      ["otherParent", "member"],
      ["kids", "kids_team"],
      ["group", "connect_group_leader"],
      ["comms", "comms"],
    ]) {
      people[key] = await db.one(
        "insert into members(full_name,password_hash,role,church_id) values($1,$2,$3,$4) returning *",
        [key + " Fixture", "test-hash", role, church.id]
      );
      tokens[key] = await signUserToken(people[key]);
    }
    people.outside = await db.one(
      "insert into members(full_name,password_hash,role,church_id)values('Other church administrator','test-hash','admin',$1)returning *",
      [other.id]
    );
    tokens.outside = await signUserToken(people.outside);
    tokens.platform = signSuperToken("readiness@example.invalid");
    service = await db.one(
      "insert into church_services(church_id,service_name,service_date,starts_at,ends_at,published) values($1,'Sunday',current_date+7,(current_date+7)::timestamp+interval '8 hours',(current_date+7)::timestamp+interval '10 hours',true) returning *",
      [church.id]
    );
    ministry = await db.one(
      "insert into church_ministries(church_id,name,code)values($1,'Welcome','WELCOME')returning *",
      [church.id]
    );
    schedule = await db.one(
      "insert into ministry_schedules(church_id,ministry_id,service_id,schedule_date,title,status)values($1,$2,$3,current_date+7,'Welcome Sunday','PUBLISHED')returning *",
      [church.id, ministry.id, service.id]
    );
  });
  test.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    if (church) await db.none("delete from churches where id=$1", [church.id]);
    if (other) await db.none("delete from churches where id=$1", [other.id]);
    for (const p of Object.values(people)) await db.none("delete from members where id=$1", [p.id]);
    await db.close();
  });
  async function call(path, { role = "admin", method = "GET", body, status = 200 } = {}) {
    const r = await fetch(base + path, {
      method,
      headers: { Authorization: "Bearer " + tokens[role], "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const data = await r.json();
    assert.equal(r.status, status, `${method} ${path}: ${JSON.stringify(data)}`);
    return data;
  }
  test("payroll approval serializes duplicate requests and preserves approval provenance when recorded paid", async () => {
    await db.none("update churches set platform_fee_tier='ENTERPRISE' where id=$1", [other.id]);
    await db.none(
      "insert into church_subscriptions(church_id,plan_code,status,has_access,current_period_start,current_period_end) values($1,'CHURCH_PLUS_MONTHLY','ACTIVE',true,now(),now()+interval '30 days')",
      [other.id]
    );
    const run = await db.one(
      "insert into church_payroll_runs(church_id,title,period_start,period_end,pay_date,gross_total,net_total,employer_cost_total,created_by) values($1,'Synthetic payroll',current_date,current_date,current_date,100,100,100,$2) returning *",
      [church.id, people.admin.id]
    );
    const path = "/admin/payroll/runs/" + run.id;
    await call(path + "/approve", { method: "PATCH", status: 403 });
    await call(path + "/approve", { method: "PATCH", role: "outside", status: 404 });
    await call(path + "/approve", { method: "PATCH", role: "kids", status: 403 });
    const attempts = await Promise.all(
      [1, 2].map(() =>
        fetch(base + path + "/approve", { method: "PATCH", headers: { Authorization: "Bearer " + tokens.secondAdmin } })
      )
    );
    assert.deepEqual(attempts.map((r) => r.status).sort(), [200, 409]);
    assert.equal(
      (
        await db.one("select count(*)::int n from church_payroll_audit_logs where run_id=$1 and action='RUN_APPROVE'", [
          run.id,
        ])
      ).n,
      1
    );
    await call(path + "/mark-paid", { method: "PATCH", role: "thirdAdmin" });
    await call(path + "/mark-paid", { method: "PATCH", role: "thirdAdmin", status: 400 });
    const expense = await db.one(
      "select e.* from church_expenses e join church_payroll_runs r on r.expense_id=e.id where r.id=$1",
      [run.id]
    );
    assert.equal(expense.created_by, people.admin.id);
    assert.equal(expense.approved_by, people.secondAdmin.id);
    assert.equal(expense.updated_by, people.thirdAdmin.id);
  });
  test("expense approval excludes creator and latest preparer even after another person rejects it", async () => {
    const { expense } = await call("/admin/expenses", {
      method: "POST",
      status: 201,
      body: { amount: 100, vatAmount: 0, category: "Synthetic rehearsal" },
    });
    const path = "/admin/expenses/" + expense.id;
    await call(path + "/approve", { method: "POST", body: { version: 1 }, status: 403 });
    await call(path, {
      method: "PATCH",
      role: "secondAdmin",
      body: { version: 1, amount: 120, vatAmount: 0, category: "Synthetic correction" },
    });
    await call(path + "/reject", { method: "POST", body: { version: 2, reason: "Review correction" } });
    assert.equal(
      (await db.one("select prepared_by from church_expenses where id=$1", [expense.id])).prepared_by,
      people.secondAdmin.id
    );
    await call(path + "/approve", { method: "POST", role: "secondAdmin", body: { version: 3 }, status: 403 });
    await call(path + "/approve", { method: "POST", role: "outside", status: 404 });
    const attempts = await Promise.all(
      [1, 2].map(() =>
        fetch(base + path + "/approve", {
          method: "POST",
          headers: { Authorization: "Bearer " + tokens.thirdAdmin, "Content-Type": "application/json" },
          body: JSON.stringify({ version: 3 }),
        })
      )
    );
    assert.deepEqual(attempts.map((r) => r.status).sort(), [200, 409]);
    assert.equal(
      (
        await db.one("select count(*)::int n from church_expense_audit_logs where expense_id=$1 and action='APPROVE'", [
          expense.id,
        ])
      ).n,
      1
    );
  });
  test("expense versions reject missing, stale and concurrent edits without losing the reviewed record", async () => {
    const { expense } = await call("/admin/expenses", {
      method: "POST",
      status: 201,
      body: { amount: 100, vatAmount: 0, category: "Version rehearsal", expenseDate: "2026-09-08" },
    });
    assert.equal(expense.expenseDate, "2026-09-08");
    const path = "/admin/expenses/" + expense.id;
    const body = {
      version: expense.version,
      amount: 110,
      vatAmount: 0,
      category: "Reviewed correction",
      expenseDate: expense.expenseDate,
    };
    await call(path, { method: "PATCH", body: { ...body, version: undefined }, status: 409 });
    const attempts = await Promise.all(
      [110, 120].map((amount) =>
        fetch(base + path, {
          method: "PATCH",
          headers: { Authorization: "Bearer " + tokens.admin, "Content-Type": "application/json" },
          body: JSON.stringify({ ...body, amount }),
        })
      )
    );
    assert.deepEqual(attempts.map((r) => r.status).sort(), [200, 409]);
    const saved = (await attempts.find((r) => r.status === 200).json()).expense;
    assert.equal(saved.version, 2);
    assert.equal(saved.expenseDate, "2026-09-08");
    for (const action of ["approve", "reject", "void"])
      await call(path + "/" + action, {
        method: "POST",
        role: "secondAdmin",
        body: { version: 1, reason: "Stale review" },
        status: 409,
      });
    const list = await call("/admin/expenses?search=Reviewed%20correction");
    assert.ok(list.expenses.some((row) => row.id === expense.id && row.version === 2));
    assert.equal(
      Number((await db.one("select amount from church_expenses where id=$1", [expense.id])).amount),
      saved.amount
    );
  });
  test("failed finance audits roll back creation, correction, approval, rejection, voiding and payroll recording", async () => {
    const expense = await db.one(
      "insert into church_expenses(church_id,amount,category,status,created_by) values($1,100,'Audit rollback','PENDING',$2) returning *",
      [church.id, people.admin.id]
    );
    const run = await db.one(
      "insert into church_payroll_runs(church_id,title,period_start,period_end,pay_date,created_by) values($1,'Audit rollback',current_date,current_date,current_date,$2) returning *",
      [church.id, people.admin.id]
    );
    // Only these disposable fixture IDs are blocked. Always remove injected constraints.
    const suffix = crypto.randomBytes(5).toString("hex");
    const expenseConstraint = "readiness_expense_audit_" + suffix,
      payrollConstraint = "readiness_payroll_audit_" + suffix;
    try {
      await db.none(
        `alter table church_expense_audit_logs add constraint ${expenseConstraint} check (expense_id <> '${expense.id}'::uuid and not (church_id='${church.id}'::uuid and action='CREATE')) not valid`
      );
      await db.none(
        `alter table church_payroll_audit_logs add constraint ${payrollConstraint} check (run_id <> '${run.id}'::uuid) not valid`
      );
      await call("/admin/expenses/" + expense.id, {
        method: "PATCH",
        role: "secondAdmin",
        body: { version: 1, amount: 200, vatAmount: 0, category: "Failed correction" },
        status: 500,
      });
      await call("/admin/expenses/" + expense.id + "/approve", {
        method: "POST",
        role: "secondAdmin",
        body: { version: 1 },
        status: 500,
      });
      await call("/admin/expenses/" + expense.id + "/reject", {
        method: "POST",
        body: { version: 1, reason: "Injected failure" },
        status: 500,
      });
      await call("/admin/expenses/" + expense.id + "/void", {
        method: "POST",
        body: { version: 1, reason: "Injected failure" },
        status: 500,
      });
      const expenseCount = await db.one("select count(*)::int n from church_expenses where church_id=$1", [church.id]);
      await call("/admin/expenses", {
        method: "POST",
        body: { amount: 10, vatAmount: 0, category: "Failed creation" },
        status: 500,
      });
      assert.deepEqual(
        await db.one("select count(*)::int n from church_expenses where church_id=$1", [church.id]),
        expenseCount
      );
      const unchanged = await db.one("select * from church_expenses where id=$1", [expense.id]);
      assert.equal(Number(unchanged.amount), 100);
      assert.equal(unchanged.status, "PENDING");
      assert.equal(unchanged.prepared_by, people.admin.id);
      assert.equal(unchanged.version, 1);
      await call("/admin/payroll/runs/" + run.id + "/approve", { method: "PATCH", role: "secondAdmin", status: 500 });
      assert.equal((await db.one("select status from church_payroll_runs where id=$1", [run.id])).status, "DRAFT");
      await db.none(
        "update church_payroll_runs set status='APPROVED',approved_by=$2,approved_at=now(),gross_total=100,employer_cost_total=100 where id=$1",
        [run.id, people.secondAdmin.id]
      );
      await call("/admin/payroll/runs/" + run.id + "/mark-paid", { method: "PATCH", role: "thirdAdmin", status: 500 });
      const unchangedRun = await db.one("select status,expense_id from church_payroll_runs where id=$1", [run.id]);
      assert.equal(unchangedRun.status, "APPROVED");
      assert.equal(unchangedRun.expense_id, null);
      assert.deepEqual(
        await db.one("select count(*)::int n from church_expenses where church_id=$1", [church.id]),
        expenseCount
      );
    } finally {
      await db.none(`alter table church_expense_audit_logs drop constraint if exists ${expenseConstraint}`);
      await db.none(`alter table church_payroll_audit_logs drop constraint if exists ${payrollConstraint}`);
    }
  });
  test("new household children are created atomically and retries cannot create extra member records", async () => {
    const body = {
      clientActionId: crypto.randomUUID(),
      childName: "Retry Child",
      dateOfBirth: "2020-02-29",
      schoolGrade: "R",
      parentMemberPk: people.otherParent.id,
    };
    const before = await db.one("select count(*)::int n from members where church_id=$1", [church.id]);
    const attempts = await Promise.all(
      [1, 2].map(() =>
        fetch(base + "/church-life/household/children", {
          method: "POST",
          headers: { Authorization: "Bearer " + tokens.parent, "Content-Type": "application/json" },
          body: JSON.stringify(body),
        })
      )
    );
    assert.deepEqual(attempts.map((r) => r.status).sort(), [200, 201]);
    const results = await Promise.all(attempts.map((r) => r.json()));
    assert.equal(results[0].child.id, results[1].child.id);
    const child = results[0].child;
    people.createdChild = { id: child.childMemberPk };
    assert.equal(child.parentMemberPk, people.parent.id);
    assert.equal(child.dateOfBirth, "2020-02-29");
    assert.equal((await db.one("select count(*)::int n from members where church_id=$1", [church.id])).n, before.n + 1);
    await call("/church-life/household/children", {
      role: "parent",
      method: "POST",
      body: { ...body, childName: "Changed payload" },
      status: 409,
    });
    await call("/church-life/household/children", {
      role: "parent",
      method: "POST",
      body: { ...body, clientActionId: undefined },
      status: 409,
    });
    await call("/church-life/household/children", {
      role: "parent",
      method: "POST",
      body: { ...body, clientActionId: crypto.randomUUID(), dateOfBirth: "2020-02-30" },
      status: 400,
    });
    await call("/church-life/household/children", {
      role: "parent",
      method: "POST",
      body: { ...body, clientActionId: crypto.randomUUID(), dateOfBirth: "2099-01-01" },
      status: 400,
    });
    assert.ok(
      (await call("/church-life/household/children", { role: "parent" })).children.some((c) => c.id === child.id)
    );
    assert.ok(
      !(await call("/church-life/household/children", { role: "otherParent" })).children.some((c) => c.id === child.id)
    );
    const safety = await call("/church-life/household-children/" + child.id + "/safety", { role: "parent" });
    assert.equal(safety.child.allergy_status, "UNKNOWN");
    assert.equal(safety.collectors.length, 0);
    assert.equal(
      (
        await db.one(
          "select count(*)::int n from church_workflow_audit where entity_id=$1 and action='HOUSEHOLD_CHILD_CREATED'",
          [child.id]
        )
      ).n,
      1
    );
    const constraint = "readiness_household_audit_" + crypto.randomBytes(5).toString("hex");
    try {
      await db.none(
        `alter table church_workflow_audit add constraint ${constraint} check (not (church_id='${church.id}'::uuid and actor_id='${people.parent.id}'::uuid and action='HOUSEHOLD_CHILD_CREATED')) not valid`
      );
      await call("/church-life/household/children", {
        role: "parent",
        method: "POST",
        body: { ...body, clientActionId: crypto.randomUUID(), childName: "Rolled Back Child" },
        status: 500,
      });
      assert.equal(
        (await db.one("select count(*)::int n from members where church_id=$1", [church.id])).n,
        before.n + 1
      );
      assert.equal(
        (
          await db.one(
            "select count(*)::int n from church_household_children where church_id=$1 and child_name='Rolled Back Child'",
            [church.id]
          )
        ).n,
        0
      );
    } finally {
      await db.none(`alter table church_workflow_audit drop constraint if exists ${constraint}`);
    }
  });
  test("specialist access resolver exposes intended operations and still denies finance", async () => {
    for (const role of ["kids", "group", "comms"]) {
      const data = await call("/admin/portal-settings", { role });
      assert.ok(
        data.access?.allowedTabs?.includes("operations") ||
          data.allowedTabs?.includes("operations") ||
          data.portalAccess?.allowedTabs?.includes("operations"),
        JSON.stringify(data)
      );
    }
    await call("/admin/planning/catalog", { role: "parent", status: 403 });
    await call("/admin/planning/resources", { role: "kids", method: "POST", body: { name: "Forbidden" }, status: 403 });
  });
  test("service plan save is versioned, member-readable once published and validates unsafe links", async () => {
    const path = "/admin/planning/services/" + service.id;
    const initial = await call(path);
    assert.equal(initial.plan.version, 0);
    const items = [
      { title: "Welcome", durationSeconds: 180 },
      {
        title: "Song",
        kind: "SONG",
        key: "D",
        durationSeconds: 300,
        resources: [{ label: "Practice", url: "https://example.com/practice" }],
      },
    ];
    const saved = await call(path, { method: "PUT", body: { version: 0, items } });
    assert.equal(saved.plan.version, 1);
    await call(path, { method: "PUT", body: { version: 0, items }, status: 409 });
    await call(path, {
      method: "PUT",
      body: { version: 1, items: [{ title: "Unsafe", resources: [{ url: "javascript:alert(1)" }] }] },
      status: 400,
    });
    await call("/church-life/services/" + service.id + "/plan", { role: "parent", status: 404 });
    await call(path + "/publish", { method: "POST", body: { publish: true } });
    const member = await call("/church-life/services/" + service.id + "/plan", { role: "parent" });
    assert.equal(member.plan.items.length, 2);
    const resaved = await call(path, { method: "PUT", body: { version: 1, items: items.slice(0, 1) } });
    assert.ok(resaved.plan.published_at, "saving a published plan keeps it published");
    await call(path + "/publish", { method: "POST", body: { publish: false } });
    await call("/church-life/services/" + service.id + "/plan", { role: "parent", status: 404 });
  });
  test("resource bookings serialize conflicts and require another approver", async () => {
    const { resource } = await call("/admin/planning/resources", {
      method: "POST",
      body: { name: "Hall", capacity: 2 },
      status: 201,
    });
    const payload = {
      resourceId: resource.id,
      title: "Rehearsal",
      startsAt: service.starts_at,
      endsAt: service.ends_at,
    };
    const responses = await Promise.all(
      [1, 2].map(() =>
        fetch(base + "/admin/planning/bookings", {
          method: "POST",
          headers: { Authorization: "Bearer " + tokens.admin, "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        })
      )
    );
    assert.deepEqual(responses.map((x) => x.status).sort(), [201, 409]);
    const booking = (await responses.find((x) => x.status === 201).json()).booking;
    await call("/admin/planning/bookings/" + booking.id, {
      method: "PATCH",
      body: { version: 1, status: "APPROVED" },
      status: 403,
    });
    await call("/admin/planning/bookings/" + booking.id, {
      role: "supervisor",
      method: "PATCH",
      body: { version: 1, status: "APPROVED" },
    });
  });
  test("volunteers can respond only to their own assignment; blockouts prevent acceptance", async () => {
    const assignment = await db.one(
      "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,status)values($1,$2,$3,'ASSIGNED')returning *",
      [church.id, schedule.id, people.parent.id]
    );
    await call("/church-life/serving/" + assignment.id + "/respond", {
      role: "otherParent",
      method: "POST",
      body: { version: 1, status: "CONFIRMED" },
      status: 404,
    });
    const confirmed = await call("/church-life/serving/" + assignment.id + "/respond", {
      role: "parent",
      method: "POST",
      body: { version: 1, status: "CONFIRMED" },
    });
    assert.equal(confirmed.assignment.status, "CONFIRMED");
    const { blockout, affectedAssignments } = await call("/church-life/availability", {
      role: "parent",
      method: "POST",
      body: { startsAt: service.starts_at, endsAt: service.ends_at, reason: "Away" },
      status: 201,
    });
    assert.equal(affectedAssignments.length, 1);
    assert.equal((await call("/admin/planning/volunteers", { role: "kids" })).blockouts.length, 0);
    assert.ok((await call("/admin/planning/volunteers")).blockouts.some((row) => row.id === blockout.id));
    await call("/church-life/serving/" + assignment.id + "/respond", {
      role: "parent",
      method: "POST",
      body: { version: 2, status: "CONFIRMED" },
      status: 409,
    });
    const { request } = await call("/church-life/serving/" + assignment.id + "/replacement", {
      role: "parent",
      method: "POST",
      body: { reason: "Away" },
    });
    const replacement = await call("/admin/planning/replacements/" + request.id + "/resolve", {
      method: "POST",
      body: { memberPk: people.otherParent.id },
    });
    assert.equal(replacement.assignment.member_pk, people.otherParent.id);
    await call("/church-life/availability/" + blockout.id, { role: "otherParent", method: "DELETE", status: 404 });
  });
  test("planning edits reject stale versions and service moves cannot hide volunteer conflicts", async () => {
    const { record: song } = await call("/admin/planning/songs", {
      method: "POST",
      body: { title: "Test song", arrangements: [{ title: "Standard", key: "D" }] },
      status: 201,
    });
    const edit = { version: 1, title: "Edited song", arrangements: [{ title: "Acoustic", key: "E" }] };
    const updated = await call("/admin/planning/songs/" + song.id, { method: "PUT", body: edit });
    assert.equal(updated.record.version, 2);
    await call("/admin/planning/songs/" + song.id, { method: "PUT", body: edit, status: 409 });
    const { resource } = await call("/admin/planning/resources", {
      method: "POST",
      body: { name: "Edit room", capacity: 4 },
      status: 201,
    });
    const { booking } = await call("/admin/planning/bookings", {
      method: "POST",
      body: { resourceId: resource.id, title: "Room booking", startsAt: service.starts_at, endsAt: service.ends_at },
      status: 201,
    });
    await call("/admin/planning/bookings/" + booking.id, {
      role: "supervisor",
      method: "PATCH",
      body: { version: 1, status: "APPROVED" },
    });
    const moved = await call("/admin/planning/bookings/" + booking.id, {
      method: "PUT",
      body: {
        version: 2,
        title: "Moved",
        startsAt: new Date(new Date(service.starts_at).getTime() + 86400000).toISOString(),
        endsAt: new Date(new Date(service.ends_at).getTime() + 86400000).toISOString(),
      },
    });
    assert.equal(moved.booking.status, "PENDING");
    assert.equal(moved.booking.approved_by, null);
    await call("/admin/planning/resources/" + resource.id, {
      method: "PATCH",
      body: { version: 1, active: false },
      status: 409,
    });
    await call("/admin/planning/resources/" + resource.id, {
      method: "PATCH",
      body: { version: 1, capacity: "invalid" },
      status: 400,
    });
    const future = await db.one(
      "insert into church_services(church_id,service_name,service_date,starts_at,ends_at,published)values($1,'Later',current_date+14,(current_date+14)::timestamp+interval '8 hours',(current_date+14)::timestamp+interval '10 hours',true)returning *",
      [church.id]
    );
    const shift = await db.one(
      "insert into ministry_schedules(church_id,ministry_id,service_id,schedule_date,title,status)values($1,$2,$3,current_date+14,'Later shift','PUBLISHED')returning id",
      [church.id, ministry.id, future.id]
    );
    await db.none(
      "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,status)values($1,$2,$3,'ASSIGNED')",
      [church.id, shift.id, people.otherParent.id]
    );
    await assert.rejects(
      db.none("update church_services set starts_at=$2,ends_at=$3 where id=$1", [
        future.id,
        service.starts_at,
        service.ends_at,
      ]),
      /Schedule change conflicts/
    );
  });
  test("schedule editors page all work and reject stale writes while notifying assigned volunteers once", async () => {
    await db.none(
      "insert into ministry_schedules(church_id,ministry_id,schedule_date,title,status) select $1,$2,current_date+45,'Versioned shift '||n,'DRAFT' from generate_series(1,65)n",
      [church.id, ministry.id]
    );
    const page = await call("/admin/planning/schedules?search=Versioned");
    const next = await call("/admin/planning/schedules?search=Versioned&offset=50");
    assert.equal(page.meta.count, 65);
    assert.equal(page.schedules.length, 50);
    assert.equal(next.schedules.length, 15);
    assert.ok(!next.schedules.some((x) => page.schedules.some((y) => y.id === x.id)));
    assert.equal((await call("/admin/planning/schedules?search=Versioned", { role: "kids" })).meta.count, 0);
    const row = page.schedules[0];
    await db.none(
      "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,status) values($1,$2,$3,'ASSIGNED')",
      [church.id, row.id, people.parent.id]
    );
    const path = "/admin/planning/schedules/" + row.id;
    const body = {
      version: row.version,
      title: row.title,
      scheduleDate: row.schedule_date,
      status: "CLOSED",
      serviceId: null,
      notes: "Closure rehearsal",
    };
    await call(path, { role: "kids", method: "PUT", body, status: 403 });
    await call(path, { method: "PUT", body: { ...body, scheduleDate: "2026-02-30" }, status: 400 });
    const results = await Promise.all(
      [1, 2].map(() =>
        fetch(base + path, {
          method: "PUT",
          headers: { Authorization: "Bearer " + tokens.admin, "Content-Type": "application/json" },
          body: JSON.stringify(body),
        })
      )
    );
    assert.deepEqual(results.map((x) => x.status).sort(), [200, 409]);
    assert.equal(
      (
        await db.one(
          "select count(*)::int as n from notifications where data->>'scheduleId'=$1 and type='SERVING_SCHEDULE_CHANGED'",
          [row.id]
        )
      ).n,
      1
    );
    await call("/admin/church-life/schedules/" + row.id, {
      method: "PATCH",
      body: { version: row.version, title: "Stale legacy edit" },
      status: 409,
    });
    const updated = await call("/admin/church-life/schedules/" + row.id, {
      method: "PATCH",
      body: { version: row.version + 1, title: "Current legacy edit" },
    });
    assert.equal(updated.schedule.version, row.version + 2);
    await call(path, { method: "PUT", body: { ...body, version: row.version + 1 }, status: 409 });
  });
  test("group discovery requires approval and protects other leaders and private posts", async () => {
    const group = await db.one(
      "insert into church_groups(church_id,name,leader_member_pk,discoverable)values($1,'Discover group',$2,true)returning *",
      [church.id, people.group.id]
    );
    const hidden = await db.one(
      "insert into church_groups(church_id,name,leader_member_pk)values($1,'Private group',$2)returning *",
      [church.id, people.supervisor.id]
    );
    const root = "/church-life/group-workspace/" + group.id;
    const directory = await call("/church-life/group-workspace", { role: "parent" });
    assert.ok(directory.groups.some((x) => x.id === group.id));
    assert.ok(!directory.groups.some((x) => x.id === hidden.id));
    await call(root, { role: "parent", status: 403 });
    const joined = await call(root + "/join", {
      role: "parent",
      method: "POST",
      body: { message: "I would like to join" },
    });
    await call(root + "/requests/" + joined.request.id, {
      role: "otherParent",
      method: "POST",
      body: { approve: true },
      status: 403,
    });
    await call(root + "/requests/" + joined.request.id, { role: "group", method: "POST", body: { approve: true } });
    await call(root + "/requests/" + joined.request.id, {
      role: "group",
      method: "POST",
      body: { approve: true },
      status: 409,
    });
    const { post } = await call(root + "/posts", {
      role: "parent",
      method: "POST",
      body: { message: "Welcome", resourceUrl: "https://example.com/resource" },
      status: 201,
    });
    await call(root + "/posts", {
      role: "parent",
      method: "POST",
      body: { message: "Unsafe", resourceUrl: "javascript:alert(1)" },
      status: 400,
    });
    await call(root + "/posts/" + post.id, { role: "otherParent", method: "DELETE", status: 403 });
    const detail = await call(root, { role: "parent" });
    assert.equal(detail.posts[0].canDelete, true);
    await call(root + "/posts/" + post.id, { role: "group", method: "DELETE" });
    assert.equal((await call(root, { role: "parent" })).posts.length, 0);
    await call("/admin/church-life/groups/" + hidden.id + "/members", { role: "group", status: 403 });
    await call(root + "/leave", { role: "parent", method: "POST" });
    await call(root, { role: "parent", status: 403 });
  });
  test("child safety belongs to the guardian, reaches rosters and blocks unsafe release", async () => {
    const child = await db.one(
      "insert into church_household_children(church_id,parent_member_pk,child_name) values($1,$2,'Child Fixture')returning *",
      [church.id, people.parent.id]
    );
    await call("/church-life/household-children/" + child.id + "/safety", { role: "otherParent", status: 404 });
    const saved = await call("/church-life/household-children/" + child.id + "/safety", {
      role: "parent",
      method: "PUT",
      body: {
        version: 1,
        allergyStatus: "RECORDED",
        allergyNotes: "Peanut allergy",
        medicalNotes: "Ask guardian",
        emergencyContactName: "Parent",
        emergencyContactPhone: "0000000000",
      },
    });
    assert.equal(saved.child.allergy_notes, "Peanut allergy");
    const { resource } = await call("/admin/planning/resources", {
      method: "POST",
      body: { name: "Kids room", capacity: 1 },
      status: 201,
    });
    await call("/admin/children/" + child.id + "/safety", {
      method: "PUT",
      body: { version: 2, allergyStatus: "RECORDED", allergyNotes: "Peanut allergy", roomId: resource.id },
    });
    const checkin = await db.one(
      "insert into church_children_checkins(church_id,service_id,household_child_id,parent_member_pk,child_name)values($1,$2,$3,$4,'Child Fixture')returning *",
      [church.id, service.id, child.id, people.parent.id]
    );
    assert.equal(checkin.room_id, resource.id);
    await assert.rejects(
      db.none(
        "insert into church_children_checkins(church_id,service_id,child_name,room_id)values($1,$2,'Second child',$3)",
        [church.id, service.id, resource.id]
      ),
      /room is full/
    );
    await assert.rejects(
      db.none("update church_children_checkins set checked_out_at=now(),picked_up_parent_member_pk=$2 where id=$1", [
        checkin.id,
        people.parent.id,
      ]),
      /reviewed by a supervisor/
    );
    await call("/admin/children/" + child.id + "/collectors", {
      method: "PUT",
      body: {
        version: 3,
        reviewReason: "Guardian verified in test",
        collectors: [
          { memberPk: people.parent.id, status: "APPROVED" },
          { memberPk: people.otherParent.id, status: "PROHIBITED" },
        ],
      },
    });
    await assert.rejects(
      db.none("update church_children_checkins set checked_out_at=now(),picked_up_parent_member_pk=$2 where id=$1", [
        checkin.id,
        people.otherParent.id,
      ]),
      /not approved/
    );
    const roster = await call("/admin/children/emergency-roster", { role: "kids" });
    assert.equal(roster.children.find((x) => x.id === checkin.id).allergy_notes, "Peanut allergy");
    await call("/admin/church-life/children-check-ins/" + checkin.id + "/pickup", {
      role: "kids",
      method: "POST",
      body: { collectorMemberPk: people.parent.id },
    });
    const retry = await call("/admin/church-life/children-check-ins/" + checkin.id + "/pickup", {
      role: "kids",
      method: "POST",
      body: { collectorMemberPk: people.parent.id },
    });
    assert.equal(retry.idempotent, true);
    const audit = await db.one(
      "select count(*)::integer as n from church_workflow_audit where entity_id=$1 and action='CHILD_RELEASE_RECORDED'",
      [checkin.id]
    );
    assert.equal(audit.n, 1);
  });
  test("shared family pickup is atomic, rejects unsafe siblings and releases once under concurrent scans", async () => {
    const pickupToken = "ABCDE";
    const children = [];
    for (const name of ["First sibling", "Second sibling"]) {
      const child = await db.one(
        "insert into church_household_children(church_id,parent_member_pk,child_name) values($1,$2,$3) returning id",
        [church.id, people.parent.id, name]
      );
      const checkin = await db.one(
        "insert into church_children_checkins(church_id,service_id,household_child_id,parent_member_pk,child_name,pickup_token) values($1,$2,$3,$4,$5,$6) returning id",
        [church.id, service.id, child.id, people.parent.id, name, pickupToken]
      );
      children.push({ child, checkin });
    }
    async function approve(child) {
      await db.none("update church_household_children set collectors_reviewed_at=now() where id=$1", [child.id]);
      await db.none(
        "insert into church_child_collectors(church_id,child_id,member_pk,status) values($1,$2,$3,'APPROVED')",
        [church.id, child.id, people.parent.id]
      );
    }
    await approve(children[0].child);
    const path = "/admin/church-life/children-check-ins/verify-pickup";
    const body = { token: pickupToken, collectorMemberPk: people.parent.id };
    await call(path, { role: "kids", method: "POST", body, status: 409 });
    const ids = children.map((x) => x.checkin.id);
    assert.equal(
      (
        await db.one(
          "select count(*)::int as n from church_children_checkins where id=any($1::uuid[]) and checked_out_at is not null",
          [ids]
        )
      ).n,
      0
    );
    await approve(children[1].child);
    const outcomes = await Promise.all(
      [1, 2].map(() =>
        fetch(base + path, {
          method: "POST",
          headers: { Authorization: "Bearer " + tokens.kids, "Content-Type": "application/json" },
          body: JSON.stringify(body),
        })
      )
    );
    assert.deepEqual(outcomes.map((x) => x.status).sort(), [200, 409]);
    const result = await outcomes.find((x) => x.status === 200).json();
    assert.equal(result.releasedCount, 2);
    assert.deepEqual([...result.releasedCheckInIds].sort(), [...ids].sort());
    const audit = await db.one(
      "select count(*)::int as n from church_workflow_audit where entity_id=any($1::uuid[]) and action='CHILD_RELEASE_RECORDED'",
      [ids]
    );
    assert.equal(audit.n, 2);
    await call(path, { role: "kids", method: "POST", body, status: 409 });
    assert.equal(
      (
        await db.one(
          "select count(*)::int as n from church_workflow_audit where entity_id=any($1::uuid[]) and action='CHILD_RELEASE_RECORDED'",
          [ids]
        )
      ).n,
      2
    );
  });
  test("supervised pickup requires an independent reviewer and records a guardian notification once", async () => {
    const child = await db.one(
      "insert into church_household_children(church_id,parent_member_pk,child_name) values($1,$2,'Supervised child') returning id",
      [church.id, people.parent.id]
    );
    const checkin = await db.one(
      "insert into church_children_checkins(church_id,service_id,household_child_id,parent_member_pk,child_name) values($1,$2,$3,$4,'Supervised child') returning id",
      [church.id, service.id, child.id, people.parent.id]
    );
    const { request } = await call("/admin/children/checkins/" + checkin.id + "/pickup-review", {
      method: "POST",
      body: {
        reason: "Lost code rehearsal",
        collectorName: "Test guardian",
        identityEvidence: "Synthetic desk identity check",
      },
      status: 201,
    });
    const path = "/admin/children/pickup-reviews/" + request.id + "/resolve";
    await call(path, { method: "POST", body: { approve: true }, status: 403 });
    await call(path, { role: "kids", method: "POST", body: { approve: true }, status: 403 });
    await call(path, { role: "supervisor", method: "POST", body: { approve: true }, status: 403 });
    await call(path, { role: "secondAdmin", method: "POST", body: { approve: true } });
    await call(path, { role: "secondAdmin", method: "POST", body: { approve: true }, status: 409 });
    const notices = await db.manyOrNone("select member_id,type from notifications where data->>'reviewId'=$1", [
      request.id,
    ]);
    assert.equal(notices.length, 1);
    assert.equal(notices[0].member_id, people.parent.id);
    assert.equal(notices[0].type, "CHILD_PICKUP_SUPERVISED");
    assert.equal(
      (
        await db.one(
          "select count(*)::int as n from church_workflow_audit where entity_id=$1 and action='CHILD_RELEASE_RECORDED'",
          [checkin.id]
        )
      ).n,
      1
    );
  });
  test("bulk grade promotion rejects stale selections without changing any selected child", async () => {
    const rows = [];
    for (const name of ["Grade first", "Grade second"])
      rows.push(
        await db.one(
          "insert into church_household_children(church_id,parent_member_pk,child_name,school_grade) values($1,$2,$3,'Grade 1') returning id,safety_version",
          [church.id, people.parent.id, name]
        )
      );
    const children = rows.map((row) => ({ id: row.id, version: row.safety_version, grade: "Grade 2" }));
    await call("/admin/children/promote-grades", { role: "kids", method: "POST", body: { children }, status: 403 });
    await db.none("update church_household_children set safety_version=safety_version+1 where id=$1", [rows[1].id]);
    await call("/admin/children/promote-grades", { method: "POST", body: { children }, status: 409 });
    assert.ok(
      (
        await db.manyOrNone("select school_grade from church_household_children where id=any($1::uuid[])", [
          rows.map((x) => x.id),
        ])
      ).every((x) => x.school_grade === "Grade 1")
    );
    children[1].version++;
    const saved = await call("/admin/children/promote-grades", { method: "POST", body: { children } });
    assert.equal(saved.count, 2);
    assert.ok(
      (
        await db.manyOrNone("select school_grade from church_household_children where id=any($1::uuid[])", [
          rows.map((x) => x.id),
        ])
      ).every((x) => x.school_grade === "Grade 2")
    );
  });
  test("event registration retries preserve check-in and cancellation releases the assigned seat", async () => {
    const event = await db.one(
      "insert into church_events(church_id,title,starts_at,ends_at,status,capacity,seating_mode,seating_rows,seating_seats_per_row)values($1,'Seat retry rehearsal',now()+interval '1 day',now()+interval '2 days','PUBLISHED',1,'ASSIGNED',1,1)returning id",
      [church.id]
    );
    const path = "/church-life/events/" + event.id;
    const initial = await call(path + "/register", { role: "parent", method: "POST", status: 201 });
    await db.none("update church_event_registrations set status='CHECKED_IN',checked_in_at=now() where id=$1", [
      initial.registration.id,
    ]);
    const retried = await call(path + "/register", { role: "parent", method: "POST" });
    assert.equal(retried.registration.status, "CHECKED_IN");
    assert.ok(retried.registration.checkedInAt);
    await call(path + "/register", { role: "otherParent", method: "POST", status: 409 });
    await call(path + "/cancel", { role: "parent", method: "POST" });
    await call(path + "/cancel", { role: "parent", method: "POST" });
    assert.equal(
      (await db.one("select count(*)::int n from church_event_seat_assignments where event_id=$1", [event.id])).n,
      0
    );
    const replacement = await call(path + "/register", { role: "otherParent", method: "POST", status: 201 });
    assert.ok(replacement.registration.seatLabel);
    assert.equal(
      (
        await db.one(
          "select count(*)::int n from church_workflow_audit where entity_id=$1 and action='EVENT_REGISTRATION_CANCELLED'",
          [initial.registration.id]
        )
      ).n,
      1
    );
    await db.none("delete from church_events where id=$1", [event.id]);
  });
  test("event refunds persist with cancellation and uncertain provider outcomes never resubmit automatically", async () => {
    const { PaymentGatewayFactory } = await import("../src/payments/index.js");
    const { enqueueEventRefund, createEventRefundProcessor } = await import("../src/event-refund-continuity.js");
    const originalGet = PaymentGatewayFactory.get;
    const event = await db.one(
      "insert into church_events(church_id,title,starts_at,ends_at,status,is_ticketed,price)values($1,'Refund retry rehearsal',now()+interval '1 day',now()+interval '2 days','PUBLISHED',true,25)returning id",
      [church.id]
    );
    const registration = await db.one(
      "insert into church_event_registrations(church_id,event_id,member_pk)values($1,$2,$3)returning id",
      [church.id, event.id, people.parent.id]
    );
    const intents = [];
    let calls = 0;
    const constraint = "readiness_refund_save_" + crypto.randomBytes(5).toString("hex");
    async function intent() {
      const row = await db.one(
        "insert into payment_intents(church_id,amount,amount_gross,status,source,provider,m_payment_id,notes,metadata)values($1,25,25,'PAID','EVENT_TICKET','paystack',$2,$3,$4::jsonb)returning id",
        [
          church.id,
          crypto.randomUUID(),
          JSON.stringify({ type: "EVENT_TICKET", eventId: event.id, memberPk: people.parent.id }),
          JSON.stringify({ eventId: event.id, memberPk: people.parent.id }),
        ]
      );
      intents.push(row.id);
      return row;
    }
    const gateway = {
      provider: "paystack",
      refund: async () => {
        calls++;
        return { ok: true, status: "pending", refundReference: "synthetic-refund" };
      },
    };
    try {
      PaymentGatewayFactory.get = async () => gateway;
      const paid = await intent();
      const path = "/church-life/events/" + event.id;
      const cancelled = await call(path + "/cancel", { role: "parent", method: "POST" });
      assert.equal(cancelled.refund.status, "SUBMITTED");
      const retry = await call(path + "/cancel", { role: "parent", method: "POST" });
      assert.equal(retry.refund.requestId, cancelled.refund.requestId);
      assert.equal(calls, 1);
      await call(path + "/register", {
        role: "parent",
        method: "POST",
        body: { ticketPaymentIntentId: paid.id },
        status: 409,
      });
      assert.ok((await call("/admin/event-refund-requests")).requests.some((r) => r.id === cancelled.refund.requestId));
      await call("/admin/event-refund-requests", { role: "kids", status: 403 });
      assert.ok(
        !(await call("/admin/event-refund-requests", { role: "outside" })).requests.some(
          (r) => r.id === cancelled.refund.requestId
        )
      );
      const own = await call("/church-life/event-refund-requests", { role: "parent" });
      assert.equal(own.total, 1);
      assert.equal(own.requests[0].id, cancelled.refund.requestId);
      assert.equal((await call("/church-life/event-refund-requests", { role: "otherParent" })).total, 0);
      assert.equal((await call("/church-life/event-refund-requests?offset=50", { role: "parent" })).requests.length, 0);
      await call("/church-life/event-refund-requests?offset=-1", { role: "parent", status: 400 });
      await call("/admin/event-refund-requests/" + cancelled.refund.requestId + "/resume", {
        role: "kids",
        method: "POST",
        status: 403,
      });
      await call("/admin/event-refund-requests/" + cancelled.refund.requestId + "/resume", {
        role: "outside",
        method: "POST",
        status: 404,
      });
      assert.equal(
        (await call("/admin/event-refund-requests/" + cancelled.refund.requestId + "/resume", { method: "POST" }))
          .request.status,
        "SUBMITTED"
      );
      assert.equal(calls, 1);
      const started = await db.one(
        "select actor_id from church_workflow_audit where entity_id=$1 and action='EVENT_REFUND_STARTED'",
        [cancelled.refund.requestId]
      );
      assert.equal(started.actor_id, people.parent.id);
      const boughtAgain = await intent();
      await call(path + "/register", {
        role: "parent",
        method: "POST",
        body: { ticketPaymentIntentId: boughtAgain.id },
        status: 201,
      });
      const cancelledAgain = await call(path + "/cancel", { role: "parent", method: "POST" });
      assert.notEqual(cancelledAgain.refund.requestId, cancelled.refund.requestId);
      assert.equal(cancelledAgain.refund.paymentIntentId, boughtAgain.id);
      assert.equal(calls, 2);
      assert.equal(
        (await call(path + "/cancel", { role: "parent", method: "POST" })).refund.requestId,
        cancelledAgain.refund.requestId
      );
      assert.equal(calls, 2);
      const second = await intent();
      const queued = await db.tx((t) =>
        enqueueEventRefund(t, {
          churchId: church.id,
          eventId: event.id,
          registrationId: registration.id,
          memberPk: people.parent.id,
          intent: { ...second, amountGross: 25 },
        })
      );
      const startConstraint = constraint + "_start";
      try {
        await db.none(
          `alter table church_workflow_audit add constraint ${startConstraint} check(not(entity_id='${queued.id}'::uuid and action='EVENT_REFUND_STARTED')) not valid`
        );
        const processStart = createEventRefundProcessor({ db, getGateway: async () => gateway });
        await assert.rejects(() => processStart(queued.id, church.id, people.admin.id));
        assert.equal(calls, 2);
        assert.equal(
          (await db.one("select status from church_event_refund_requests where id=$1", [queued.id])).status,
          "REQUESTED"
        );
      } finally {
        await db.none(`alter table church_workflow_audit drop constraint if exists ${startConstraint}`);
      }
      await db.none(
        `alter table church_event_refund_requests add constraint ${constraint} check(id<>'${queued.id}'::uuid or status in ('REQUESTED','SUBMITTING')) not valid`
      );
      const process = createEventRefundProcessor({ db, getGateway: async () => gateway });
      await assert.rejects(() => process(queued.id, church.id));
      assert.equal(calls, 3);
      assert.equal((await process(queued.id, church.id)).status, "SUBMITTING");
      assert.equal(calls, 3);
    } finally {
      PaymentGatewayFactory.get = originalGet;
      await db.none(`alter table church_event_refund_requests drop constraint if exists ${constraint}`);
      await db.none("delete from church_event_refund_requests where payment_intent_id=any($1::uuid[])", [intents]);
      await db.none("delete from payment_intents where id=any($1::uuid[])", [intents]);
      await db.none("delete from church_events where id=$1", [event.id]);
    }
  });
  test("member household writes cannot claim an existing person or replace a child's linked identity", async () => {
    const path = "/church-life/household/children";
    for (const body of [
      { childMemberPk: people.createdChild.id },
      { childMemberRef: people.createdChild.id },
      { childMemberPk: people.outside.id },
    ]) {
      const rejected = await call(path, { role: "otherParent", method: "POST", body, status: 403 });
      assert.equal(rejected.code, "HOUSEHOLD_LINK_REVIEW_REQUIRED");
    }
    const current = await db.one(
      "select id,child_member_pk from church_household_children where church_id=$1 and parent_member_pk=$2 and child_member_pk=$3",
      [church.id, people.parent.id, people.createdChild.id]
    );
    await call(path + "/" + current.id, {
      role: "otherParent",
      method: "PATCH",
      body: { childMemberPk: people.otherParent.id },
      status: 404,
    });
    for (const body of [
      { childMemberPk: people.otherParent.id },
      { childMemberRef: people.otherParent.id },
      { childMemberPk: null },
    ])
      await call(path + "/" + current.id, { role: "parent", method: "PATCH", body, status: 403 });
    await call(path + "/" + current.id, {
      role: "parent",
      method: "PATCH",
      body: { childMemberPk: people.createdChild.id, schoolGrade: "Grade R" },
    });
    assert.equal(
      (await db.one("select child_member_pk from church_household_children where id=$1", [current.id])).child_member_pk,
      people.createdChild.id
    );
    assert.equal(
      (
        await db.one(
          "select count(*)::int n from church_household_children where church_id=$1 and parent_member_pk=$2 and child_member_pk=$3",
          [church.id, people.otherParent.id, people.createdChild.id]
        )
      ).n,
      0
    );
  });
  test("household events keep families together, enforce consent and promote the first waiting household once", async () => {
    const event = await db.one(
      "insert into church_events(church_id,title,starts_at,ends_at,status,capacity,seating_mode,seating_rows,seating_seats_per_row,seating_auto_assign)values($1,'Household capacity rehearsal',now()+interval '1 day',now()+interval '2 days','PUBLISHED',2,'ASSIGNED',1,2,true)returning id",
      [church.id]
    );
    const admin = "/admin/event-households/" + event.id,
      path = "/church-life/events/" + event.id + "/household";
    people.waitChild = await db.one(
      "insert into members(church_id,full_name,password_hash,role)values($1,'Waiting household child','synthetic','member')returning id",
      [church.id]
    );
    await db.none(
      "insert into church_household_children(church_id,parent_member_pk,child_member_pk,child_name)values($1,$2,$3,'Waiting household child')",
      [church.id, people.otherParent.id, people.waitChild.id]
    );
    try {
      const config = await call(admin + "/options", {
        method: "PUT",
        body: { version: 1, enabled: true, waitlistEnabled: true, consentText: "Bring a guardian for each child." },
      });
      const optionsVersion = config.options.version;
      await call(admin, { role: "kids", status: 403 });
      await call(admin, { role: "outside", status: 404 });
      await call(path, { role: "outside", status: 404 });
      assert.ok(
        (await call("/church-life/events", { role: "parent" })).events.find((e) => e.id === event.id)
          .householdRegistrationEnabled
      );
      const body = {
        clientActionId: crypto.randomUUID(),
        memberIds: [people.parent.id, people.createdChild.id],
        optionsVersion,
        consentAccepted: true,
        joinWaitlist: true,
      };
      await call(path, { role: "parent", method: "POST", body: { ...body, consentAccepted: false }, status: 409 });
      await call(path, {
        role: "parent",
        method: "POST",
        body: { ...body, memberIds: [people.otherParent.id] },
        status: 403,
      });
      await call("/church-life/events/" + event.id + "/register", { role: "parent", method: "POST", status: 409 });
      await call("/public/church-life/events/" + event.id + "/register", {
        role: "parent",
        method: "POST",
        body: { fullName: "Public fixture", email: "synthetic@example.invalid" },
        status: 409,
      });
      const attempts = await Promise.all(
        [1, 2].map(() =>
          fetch(base + path, {
            method: "POST",
            headers: { Authorization: "Bearer " + tokens.parent, "Content-Type": "application/json" },
            body: JSON.stringify(body),
          })
        )
      );
      assert.deepEqual(attempts.map((r) => r.status).sort(), [200, 201]);
      const first = (await attempts[0].json()).booking;
      assert.equal(first.status, "CONFIRMED");
      assert.equal(first.attendees.length, 2);
      assert.equal(new Set(first.attendees.map((a) => a.seatLabel)).size, 2);
      assert.ok(first.attendees.every((a) => a.ticket?.webTicketUrl));
      await call(path, {
        role: "parent",
        method: "POST",
        body: { ...body, memberIds: [people.parent.id] },
        status: 409,
      });
      assert.equal((await call(path, { role: "otherParent" })).bookings.length, 0);
      const waiting = (
        await call(path, {
          role: "otherParent",
          method: "POST",
          body: {
            ...body,
            clientActionId: crypto.randomUUID(),
            memberIds: [people.otherParent.id, people.waitChild.id],
          },
          status: 201,
        })
      ).booking;
      const later = (
        await call(path, {
          role: "kids",
          method: "POST",
          body: { ...body, clientActionId: crypto.randomUUID(), memberIds: [people.kids.id] },
          status: 201,
        })
      ).booking;
      assert.equal(waiting.status, "WAITLISTED");
      assert.equal(later.status, "WAITLISTED");
      await call(admin + "/bookings/" + waiting.id + "/confirm", {
        method: "POST",
        body: { version: waiting.version },
        status: 409,
      });
      await call(path + "/" + first.id + "/cancel", {
        role: "otherParent",
        method: "POST",
        body: { version: first.version },
        status: 404,
      });
      await call("/church-life/events/" + event.id + "/cancel", { role: "parent", method: "POST", status: 409 });
      await call(path + "/" + first.id + "/cancel", {
        role: "parent",
        method: "POST",
        body: { version: 1 },
        status: 409,
      });
      const reg = await db.one("select id from church_event_registrations where event_id=$1 and member_pk=$2", [
        event.id,
        people.parent.id,
      ]);
      await call("/admin/church-life/events/" + event.id + "/registrations/" + reg.id, {
        method: "PATCH",
        body: { status: "CANCELLED" },
        status: 409,
      });
      await db.none("update church_event_registrations set status='CHECKED_IN',checked_in_at=now() where id=$1", [
        reg.id,
      ]);
      await call(path + "/" + first.id + "/cancel", {
        role: "parent",
        method: "POST",
        body: { version: first.version },
        status: 409,
      });
      await db.none("update church_event_registrations set status='REGISTERED',checked_in_at=null where id=$1", [
        reg.id,
      ]);
      await call(path + "/" + first.id + "/cancel", {
        role: "parent",
        method: "POST",
        body: { version: first.version },
      });
      assert.equal(
        (
          await call(path + "/" + first.id + "/cancel", {
            role: "parent",
            method: "POST",
            body: { version: first.version },
          })
        ).idempotent,
        true
      );
      assert.equal(
        (await db.one("select count(*)::int n from church_event_seat_assignments where event_id=$1", [event.id])).n,
        0
      );
      await call(admin + "/bookings/" + later.id + "/confirm", {
        method: "POST",
        body: { version: later.version },
        status: 409,
      });
      const changed = (
        await call(admin + "/options", {
          method: "PUT",
          body: {
            version: optionsVersion,
            enabled: true,
            waitlistEnabled: true,
            consentText: "Bring a guardian and arrive fifteen minutes early.",
          },
        })
      ).options;
      await call(admin + "/bookings/" + waiting.id + "/confirm", {
        method: "POST",
        body: { version: waiting.version },
        status: 409,
      });
      const reviewed = (
        await call(path + "/" + waiting.id + "/review", {
          role: "otherParent",
          method: "POST",
          body: { version: waiting.version, optionsVersion: changed.version, consentAccepted: true },
        })
      ).booking;
      const promoted = await Promise.all(
        [1, 2].map(() =>
          call(admin + "/bookings/" + waiting.id + "/confirm", { method: "POST", body: { version: reviewed.version } })
        )
      );
      assert.ok(promoted.every((x) => x.booking.status === "CONFIRMED"));
      assert.equal(
        (
          await db.one(
            "select count(*)::int n from church_workflow_audit where entity_id=$1 and action='EVENT_HOUSEHOLD_CONFIRMED'",
            [waiting.id]
          )
        ).n,
        1
      );
      assert.equal(
        (
          await db.one(
            "select count(*)::int n from notifications where data->>'bookingId'=$1 and title='Household event places confirmed'",
            [waiting.id]
          )
        ).n,
        1
      );
      assert.equal(
        (
          await db.one(
            "select count(*)::int n from church_event_registrations where event_id=$1 and status='REGISTERED'",
            [event.id]
          )
        ).n,
        2
      );
      await call(admin + "/options", {
        method: "PUT",
        body: { version: changed.version, enabled: false, waitlistEnabled: true, consentText: "" },
        status: 409,
      });
      await call(admin + "/bookings/" + waiting.id + "/cancel", {
        method: "POST",
        body: { version: promoted[0].booking.version },
      });
      const lateReview = (
        await call(path + "/" + later.id + "/review", {
          role: "kids",
          method: "POST",
          body: { version: later.version, optionsVersion: changed.version, consentAccepted: true },
        })
      ).booking;
      await call(admin + "/bookings/" + later.id + "/confirm", {
        role: "kids",
        method: "POST",
        body: { version: lateReview.version },
        status: 403,
      });
      await call(admin + "/bookings/" + later.id + "/confirm", {
        method: "POST",
        body: { version: lateReview.version },
      });
      await db.none("update church_events set status='CANCELLED' where id=$1", [event.id]);
      assert.ok(
        (await call("/church-life/event-household-bookings", { role: "kids" })).events.some(
          (e) => e.id === event.id && e.status === "CANCELLED"
        )
      );
      assert.equal((await call("/church-life/event-household-bookings", { role: "parent" })).total, 0);
      const closed = await call(path, { role: "kids" });
      assert.equal(closed.options.open, false);
      assert.ok(closed.bookings[0].attendees.every((a) => a.ticket === null));
      await call(path + "/" + later.id + "/cancel", {
        role: "kids",
        method: "POST",
        body: { version: closed.bookings[0].version },
      });
    } finally {
      await db.none("delete from church_events where id=$1", [event.id]);
    }
  });
  test("household confirmation rolls back registrations, seats, consent and notices when its audit fails", async () => {
    const event = await db.one(
      "insert into church_events(church_id,title,starts_at,status,capacity,household_registration_enabled,seating_mode,seating_rows,seating_seats_per_row,seating_auto_assign)values($1,'Household rollback rehearsal',now()+interval '1 day','PUBLISHED',2,true,'ASSIGNED',1,2,true)returning id",
      [church.id]
    );
    const constraint = "readiness_household_audit_" + crypto.randomBytes(5).toString("hex");
    const body = {
      clientActionId: crypto.randomUUID(),
      memberIds: [people.parent.id, people.createdChild.id],
      optionsVersion: 1,
      consentAccepted: true,
      joinWaitlist: true,
    };
    const path = "/church-life/events/" + event.id + "/household";
    try {
      await db.none(
        `alter table church_workflow_audit add constraint ${constraint} check(not(church_id='${church.id}'::uuid and action='EVENT_HOUSEHOLD_CONFIRMED')) not valid`
      );
      await call(path, { role: "parent", method: "POST", body, status: 500 });
      for (const table of [
        "church_event_registrations",
        "church_event_seat_assignments",
        "church_event_household_bookings",
      ])
        assert.equal((await db.one("select count(*)::int n from " + table + " where event_id=$1", [event.id])).n, 0);
      assert.equal(
        (await db.one("select count(*)::int n from notifications where data->>'eventId'=$1", [event.id])).n,
        0
      );
      await db.none(`alter table church_workflow_audit drop constraint ${constraint}`);
      const [family, single] = await Promise.all([
        call(path, { role: "parent", method: "POST", body, status: 201 }),
        call(path, {
          role: "otherParent",
          method: "POST",
          body: { ...body, clientActionId: crypto.randomUUID(), memberIds: [people.otherParent.id] },
          status: 201,
        }),
      ]);
      assert.deepEqual([family.booking.status, single.booking.status].sort(), ["CONFIRMED", "WAITLISTED"]);
      const active = await db.one(
        "select count(*)::int n from church_event_registrations where event_id=$1 and status='REGISTERED'",
        [event.id]
      );
      assert.equal(active.n, family.booking.status === "CONFIRMED" ? 2 : 1);
    } finally {
      await db.none(`alter table church_workflow_audit drop constraint if exists ${constraint}`);
      await db.none("delete from church_events where id=$1", [event.id]);
    }
  });
  test("household bookings and member refunds remain accessible beyond the first fifty records", async () => {
    const events = await db.manyOrNone(
      "insert into church_events(church_id,title,starts_at,status,household_registration_enabled) select $1,'Household history '||n,now()-n*interval '1 day','DRAFT',true from generate_series(1,53)n returning id",
      [church.id]
    );
    const eventIds = events.map((e) => e.id),
      intents = [];
    try {
      for (const event of events) {
        const booking = await db.one(
          "insert into church_event_household_bookings(church_id,event_id,owner_id,client_action_id,fingerprint,status,consent_version,consent_text)values($1,$2,$3,$4,'synthetic-history','WAITLISTED',1,'')returning id",
          [church.id, event.id, people.parent.id, crypto.randomUUID()]
        );
        await db.none("insert into church_event_household_attendees(booking_id,member_pk)values($1,$2)", [
          booking.id,
          people.parent.id,
        ]);
        const intent = await db.one(
          "insert into payment_intents(church_id,amount,amount_gross,status,source,provider,m_payment_id,metadata)values($1,10,10,'PAID','EVENT_TICKET','paystack',$2,$3::jsonb)returning id",
          [
            church.id,
            crypto.randomUUID(),
            JSON.stringify({ eventId: event.id, memberPk: people.parent.id, synthetic: true }),
          ]
        );
        intents.push(intent.id);
        await db.none(
          "insert into church_event_refund_requests(church_id,event_id,member_pk,payment_intent_id,amount,status)values($1,$2,$3,$4,10,'NEEDS_REVIEW')",
          [church.id, event.id, people.parent.id, intent.id]
        );
      }
      for (const path of ["/church-life/event-household-bookings", "/church-life/event-refund-requests"]) {
        const first = await call(path, { role: "parent" }),
          next = await call(path + "?offset=50", { role: "parent" });
        const one = first.events || first.requests,
          two = next.events || next.requests;
        assert.equal(first.total, 53);
        assert.equal(one.length, 50);
        assert.equal(two.length, 3);
        assert.equal(new Set([...one, ...two].map((r) => r.id)).size, 53);
        assert.equal((await call(path, { role: "otherParent" })).total, 0);
        await call(path + "?offset=1.5", { role: "parent", status: 400 });
      }
      const adminPage = await call("/admin/event-households?search=Household%20history&offset=50");
      assert.equal(adminPage.total, 53);
      assert.equal(adminPage.events.length, 3);
    } finally {
      await db.none("delete from church_events where id=any($1::uuid[])", [eventIds]);
      await db.none("delete from payment_intents where id=any($1::uuid[])", [intents]);
    }
  });
  test("member event and prayer paging reaches older work without exposing private records", async () => {
    await db.none(
      "insert into church_events(church_id,title,starts_at,status) select $1,'Paging event '||n,now()+n*interval '1 day','PUBLISHED' from generate_series(1,125)n",
      [church.id]
    );
    await db.none(
      "insert into church_events(church_id,title,starts_at,status) values($1,'Unpublished paging event',now()+interval '1 day','DRAFT')",
      [church.id]
    );
    const first = await call("/church-life/events?limit=100", { role: "parent" });
    const later = await call("/church-life/events?limit=100&offset=100", { role: "parent" });
    assert.equal(first.events.length, 100);
    assert.equal(later.events.length, 25);
    assert.ok(!later.events.some((x) => first.events.some((y) => x.id === y.id)));
    assert.ok(!first.events.some((x) => x.title === "Unpublished paging event"));
    await db.none(
      "insert into church_prayer_requests(church_id,member_pk,subject,message,visibility) select $1,$2,'Paging prayer '||n,'Synthetic prayer','RESTRICTED' from generate_series(1,125)n",
      [church.id, people.parent.id]
    );
    await db.none(
      "insert into church_prayer_requests(church_id,member_pk,subject,message,visibility) values($1,$2,'Private other person','Private fixture','RESTRICTED')",
      [church.id, people.otherParent.id]
    );
    const prayers = await call("/church-life/prayer-requests?limit=100", { role: "parent" });
    const older = await call("/church-life/prayer-requests?limit=100&offset=100", { role: "parent" });
    assert.equal(prayers.prayerRequests.length, 100);
    assert.equal(older.prayerRequests.length, 25);
    assert.ok(older.prayerRequests.every((x) => x.memberPk === people.parent.id));
    assert.ok(!older.prayerRequests.some((x) => prayers.prayerRequests.some((y) => x.id === y.id)));
  });
  test("Classic person records read legacy UUID giving identities without an empty-UUID cast", async () => {
    const data = await call("/admin/people/" + people.parent.id + "/record");
    assert.equal(data.ok, true);
    assert.equal(data.record.meta.availability.giving, true);
    assert.equal(typeof data.record.giving.summary.totalAmount, "number");
    await call("/admin/people/" + people.parent.id + "/record", { role: "outside", status: 404 });
  });
  test("member giving history pages past 400 records without exposing another payer", async () => {
    const fund = await db.one(
      "insert into funds(church_id,name,code)values($1,'History fixture','history-test')returning id",
      [church.id]
    );
    try {
      await db.none(
        "insert into payment_intents(church_id,fund_id,amount,status,metadata,created_at)select $1,$2,10,'PENDING',jsonb_build_object('memberId',$3::text),now()-n*interval '1 minute' from generate_series(1,450)n",
        [church.id, fund.id, people.parent.id]
      );
      await db.none(
        "insert into payment_intents(church_id,fund_id,amount,status,metadata)values($1,$2,99,'PENDING',jsonb_build_object('memberId',$3::text))",
        [church.id, fund.id, people.otherParent.id]
      );
      await db.none(
        `with ranked as (
        select id,row_number() over(order by created_at,id) as n from payment_intents where fund_id=$1 and amount=10
      ), paid as (
        update payment_intents set status='PAID' where id in (select id from ranked where n%2=0) returning *
      ) insert into transactions(payment_intent_id,church_id,fund_id,amount,status,created_at)
        select id,church_id,fund_id,amount,'PAID',created_at from paid`,
        [fund.id]
      );
      const page = await call("/churches/me/transactions?limit=50&offset=400", { role: "parent" });
      assert.equal(page.meta.count, 450);
      assert.equal(page.transactions.length, 50);
      assert.ok(page.transactions.every((x) => Number(x.amount) === 10));
      assert.ok(page.transactions.some((x) => x.status === "PAID"));
      assert.ok(page.transactions.some((x) => x.status === "PENDING"));
      const previous = await call("/churches/me/transactions?limit=50&offset=350", { role: "parent" });
      assert.equal(previous.transactions.length, 50);
      assert.ok(!page.transactions.some((x) => previous.transactions.some((y) => x.id === y.id)));
    } finally {
      await db.none("delete from transactions where fund_id=$1", [fund.id]);
      await db.none("delete from payment_intents where fund_id=$1", [fund.id]);
      await db.none("delete from funds where id=$1", [fund.id]);
    }
  });
  test("church support isolates internal notes and handles stale updates, replies, escalation and reopening", async () => {
    const { ticket } = await call("/admin/support", {
      method: "POST",
      body: { subject: "Test printer recovery", body: "Synthetic desk cannot print." },
      status: 201,
    });
    await call("/admin/support/" + ticket.id, { role: "outside", status: 404 });
    await call("/admin/support", { role: "parent", status: 403 });
    await db.none("update support_tickets set body='Private platform troubleshooting note'where id=$1", [ticket.id]);
    const detail = await call("/admin/support/" + ticket.id);
    assert.equal(JSON.stringify(detail).includes("Private platform"), false);
    assert.equal(detail.updates[0].body, "Synthetic desk cannot print.");
    await call("/admin/support/" + ticket.id, {
      method: "PATCH",
      body: { version: 1, action: "ESCALATE", message: "Sunday approaching" },
      status: 409,
    });
    const escalated = await call("/admin/support/" + ticket.id, {
      method: "PATCH",
      body: { version: detail.ticket.version, action: "ESCALATE", message: "Sunday approaching" },
    });
    assert.equal(escalated.ticket.priority, "URGENT");
    await call("/super/tickets/" + ticket.id + "/church-updates", {
      role: "platform",
      method: "POST",
      body: { body: "Test reply with agreed recovery steps." },
      status: 201,
    });
    const replied = await call("/admin/support/" + ticket.id);
    assert.equal(replied.updates.at(-1).author, "Churpay support");
    const closed = await call("/admin/support/" + ticket.id, {
      method: "PATCH",
      body: { version: replied.ticket.version, action: "CLOSE" },
    });
    assert.equal(closed.ticket.status, "CLOSED");
    const reopened = await call("/admin/support/" + ticket.id, {
      method: "PATCH",
      body: { version: closed.ticket.version, action: "REOPEN", message: "Problem returned" },
    });
    assert.equal(reopened.ticket.status, "OPEN");
    const activation = await call("/admin/activation");
    assert.equal(activation.items.length, 8);
    await call("/admin/activation/support", {
      method: "PUT",
      body: { version: 0, ownerMemberId: people.outside.id, evidence: "Invalid owner" },
      status: 400,
    });
    await call("/admin/activation/support", {
      method: "PUT",
      body: {
        version: 0,
        ownerMemberId: people.admin.id,
        evidence: "Test incident owner recorded; support hours need external agreement.",
      },
    });
    await call("/admin/activation/support", {
      method: "PUT",
      body: { version: 0, ownerMemberId: people.admin.id, evidence: "Stale review" },
      status: 409,
    });
    await db.none("delete from support_tickets where id=$1", [ticket.id]);
  });
  test("migration previews references, preserves custom fields, resumes and protects later edits during undo", async () => {
    const { batch } = await call("/admin/migrations", {
      method: "POST",
      body: { name: "Migration rehearsal", source: "planning_center_test" },
      status: 201,
    });
    const rows = [
      { entity: "person", externalId: "P1", data: { fullName: "Imported Person" } },
      {
        entity: "profile",
        externalId: "profile:P1",
        data: { personId: "P1", customFields: { "Membership class": "Completed" } },
      },
      { entity: "child", externalId: "C1", data: { parentId: "P1", name: "Imported Child" } },
      { entity: "group", externalId: "G1", data: { name: "Imported Group", leaderId: "P1" } },
      { entity: "group_member", externalId: "GM1", data: { groupId: "G1", personId: "P1" } },
      { entity: "service", externalId: "S1", data: { name: "Imported service", date: "2026-10-04" } },
      {
        entity: "service_plan",
        externalId: "SP1",
        data: { serviceId: "S1", items: [{ title: "Welcome", durationSeconds: 120 }] },
      },
      {
        entity: "gift_history",
        externalId: "D1",
        data: { personId: "P1", amount: 125, currency: "ZAR", description: "Historical gift" },
      },
    ];
    await call("/admin/migrations/" + batch.id + "/rows", { method: "POST", body: { rows } });
    const preview = await call("/admin/migrations/" + batch.id + "/preview", { method: "POST" });
    assert.equal(preview.ok, true);
    assert.equal(preview.rowCount, 8);
    const executed = await call("/admin/migrations/" + batch.id + "/execute", { method: "POST", body: {} });
    assert.equal(executed.errors, 0, JSON.stringify(await call("/admin/migrations/" + batch.id)));
    assert.equal(executed.applied, 8);
    const again = await call("/admin/migrations/" + batch.id + "/execute", { method: "POST", body: {} });
    assert.equal(again.applied, 8);
    assert.equal(again.pending, 0);
    const report = await call("/admin/migrations/" + batch.id);
    const person = report.rows.find((x) => x.entity === "person");
    const profile = await db.one("select custom_fields from church_member_profiles where member_pk=$1", [
      person.target_id,
    ]);
    assert.equal(profile.custom_fields["Membership class"], "Completed");
    const history = await call("/admin/migrations/history/search?search=Historical");
    assert.equal(history.meta.count, 1);
    assert.equal(history.history[0].external_id, "D1");
    assert.equal((await call("/admin/migrations/history/search?search=Historical", { role: "outside" })).meta.count, 0);
    await call("/admin/migrations/history/search", { role: "parent", status: 403 });
    await db.none("update members set full_name='Edited after migration'where id=$1", [person.target_id]);
    const undo = await call("/admin/migrations/" + batch.id + "/undo", { method: "POST", body: {} });
    assert.equal(undo.undone, 7);
    assert.equal(undo.remaining, 1);
    assert.equal(undo.conflicts.length, 1);
    const preserved = await db.one("select full_name from members where id=$1", [person.target_id]);
    assert.equal(preserved.full_name, "Edited after migration");
    const stillProtected = await call("/admin/migrations/" + batch.id + "/undo", {
      method: "POST",
      body: { retryConflicts: true },
    });
    assert.equal(stillProtected.undone, 0);
    assert.equal(stillProtected.conflicts.length, 1);
    await db.none("delete from members where id=$1", [person.target_id]);
    const cleared = await call("/admin/migrations/" + batch.id + "/undo", {
      method: "POST",
      body: { retryConflicts: true },
    });
    assert.equal(cleared.remaining, 0);
    assert.equal(cleared.undone, 1);
  });
}
