// The working lock: real saves, as a church does them on a Sunday. Each one runs on the live code and on the new code,
// each against its own throwaway copy of the test database, and the two answers must agree.
// RULE: every fix adds the request it repairs here, so the same thing cannot break again unnoticed.
//
// A flow gets `ctx` ({ church, ids, one }) and `call(role, method, address, body)` and returns nothing; every call it
// makes is recorded. `ids` holds two ids of the church's own records per table (ids.members[0] ...); `one(sql, params)`
// reads one value from the test copy (both copies hold the same records).

export const flows = [
  {
    name: "child check-in: a child the church has not saved yet",
    async run({ church, one }, call) {
      const serviceId = await one("select id::text from church_services where church_id = $1 and service_date >= current_date order by service_date, id limit 1", [church.id]);
      if (!serviceId) throw new Error("the test church has no service today or later: add one to the test database");
      for (const role of ["admin", "kids_team", "teacher+DEVICE"]) {
        await call(role, "POST", "/api/admin/church-life/children-check-ins", { serviceId, childName: `Lock Child ${role}`, checkInMethod: "TEACHER", parentName: "Lock Parent", parentPhone: "0600009301" });
      }
      // a child the church has saved, who walked in alone today: "came alone" must still be kept (founder 2026-11-28)
      const saved = await one("select c.id::text from church_household_children c where c.church_id = $1 and c.parent_member_pk is not null and not exists (select 1 from church_children_checkins cc where cc.household_child_id = c.id and cc.service_id = $2) order by c.id limit 1", [church.id, serviceId]);
      if (saved) await call("admin", "POST", "/api/admin/church-life/children-check-ins", { serviceId, householdChildId: saved, childName: "Lock Saved Child", checkInMethod: "TEACHER", cameAlone: true });
      await call("admin", "GET", `/api/admin/church-life/children-check-ins?serviceId=${serviceId}`);
    },
  },
  {
    // finding 22: a double click sent a broadcast twice
    name: "broadcast: the same message sent twice in a row goes out once",
    async run(_ctx, call) {
      const body = { title: "Lock broadcast", body: "Service starts at nine.", segmentKey: "ALL_MEMBERS", channels: ["IN_APP"] };
      await call("admin", "POST", "/api/admin/church-life/broadcasts", { ...body, idempotencyKey: "lock-click-1" });
      await call("admin", "POST", "/api/admin/church-life/broadcasts", { ...body, idempotencyKey: "lock-click-2" });
      await call("admin", "GET", "/api/admin/church-life/broadcasts");
    },
  },
  {
    // finding 8: "1.500,50" was saved as R1,50 here and as R1 500,50 in Record expense
    name: "typed money: 1.500,50 in a recurring expense is one thousand five hundred rand and fifty cents",
    async run(_ctx, call) {
      await call("admin", "POST", "/api/admin/finance/recurring-expenses", { payee: "Lock Landlord", category: "Rent", amount: "1.500,50", frequency: "MONTHLY", dayOfMonth: 1 });
      await call("admin", "POST", "/api/admin/finance/recurring-expenses", { payee: "Lock Cleaner", category: "Cleaning", amount: "1 200,50", frequency: "MONTHLY", dayOfMonth: 1 });
      await call("admin", "GET", "/api/admin/finance/recurring-expenses");
    },
  },
  {
    // founder 2026-12-01: an EFT on the bank statement is linked to the member who gave, and shows on their record
    name: "EFT on the statement: linked to the member who gave",
    async run({ church, one }, call) {
      const member = await one("select id::text from members where church_id = $1 and deleted_at is null and role = 'member' and coalesce(account_type, 'PERSONAL') = 'PERSONAL' order by created_at, id limit 1", [church.id]);
      const fund = await one("select id::text from funds where church_id = $1 and coalesce(active, true) order by created_at, id limit 1", [church.id]);
      if (!member || !fund) throw new Error("the test church needs a member and a fund");
      const line = { date: "2026-11-20", description: "ACB CREDIT LOCK EFT TITHE", reference: "LOCKEFT1", incomeAmount: 432.1, expenseAmount: 0 };
      await call("admin", "POST", "/api/admin/statement-inbox", { fileName: "Lock statement.csv", rows: [line] });
      await call("admin", "GET", "/api/admin/statement-inbox");
      const inboxId = await one("select id::text from statement_inbox_rows where church_id = $1 and reference = 'LOCKEFT1' limit 1", [church.id]);
      await call("admin", "POST", "/api/admin/statement-imports", { fundId: fund, donationMode: "UNATTRIBUTED", fileName: "Bank inbox", rows: [{ ...line, inboxId, importType: "GIVING_INCOME", reviewStatus: "READY", skipImport: false, fundId: fund, incomeCategory: "Giving income", memberPk: member }] });
      await call("admin", "GET", `/api/admin/people/${member}/record`);
    },
  },
  {
    // founder 2026-12-03: "add deceased and left church button on members and tab". Two plain members (the newest, so
    // no sign-in the check uses) with no recurring gift, follow-up, roster place or team, so the lists after the saves
    // only change by the mark itself; both are returned to members at the end.
    name: "deceased and left church: preview, mark, list, return to members",
    async run({ church, one }, call) {
      const plain = `select m.id::text from members m where m.church_id = $1 and m.deleted_at is null and m.role = 'member'
          and coalesce(m.account_type, 'PERSONAL') = 'PERSONAL'
          and not exists (select 1 from church_household_children c where c.child_member_pk = m.id)
          and not exists (select 1 from recurring_givings rg where rg.member_id = m.id)
          and not exists (select 1 from church_followups f where f.member_pk = m.id or f.assigned_member_id = m.id)
          and not exists (select 1 from ministry_schedule_assignments a where a.member_pk = m.id)
          and not exists (select 1 from volunteer_role_terms v where v.member_pk = m.id)
        order by m.created_at desc, m.id desc limit 1 offset $2`;
      const left = await one(plain, [church.id, 0]);
      const deceased = await one(plain, [church.id, 1]);
      if (!left || !deceased) throw new Error("the test church needs two plain members");
      await call("admin", "GET", `/api/admin/people/${left}/departure-preview`);
      await call("admin", "POST", `/api/admin/people/${left}/departure`, { kind: "LEFT", date: "2026-11-29", note: "Moved to Durban" });
      await call("admin", "POST", `/api/admin/people/${left}/departure`, { kind: "LEFT", date: "2026-11-29" }); // twice: ALREADY_MARKED
      await call("admin", "POST", `/api/admin/people/${deceased}/departure`, { kind: "WIDOWED", date: "2026-11-29" }); // INVALID_KIND
      await call("admin", "POST", `/api/admin/people/${deceased}/departure`, { kind: "DECEASED", date: "2099-01-01" }); // INVALID_DATE
      await call("admin", "POST", `/api/admin/people/${deceased}/departure`, { kind: "DECEASED", date: "2026-11-30" });
      await call("admin", "GET", "/api/admin/people/departed?limit=20");
      await call("admin", "GET", "/api/admin/church-life/member-profiles?limit=20");
      await call("admin", "DELETE", `/api/admin/people/${left}/departure`);
      await call("admin", "DELETE", `/api/admin/people/${deceased}/departure`);
      await call("admin", "DELETE", `/api/admin/people/${deceased}/departure`); // nothing left to undo: NOT_MARKED
      await call("admin", "GET", "/api/admin/people/departed?limit=20");
    },
  },
];
