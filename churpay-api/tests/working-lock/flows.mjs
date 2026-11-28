// The working lock: real saves, as a church does them on a Sunday. Each one runs on the live code and on the new code,
// each against its own throwaway copy of the test database, and the two answers must agree.
// RULE: every fix adds the request it repairs here, so the same thing cannot break again unnoticed.
//
// A flow gets `ctx` ({ church, ids, sql }) and `call(role, method, address, body)` and returns nothing; every call it
// makes is recorded. `ids` holds two ids of the church's own records per table (ids.members[0] ...).

export const flows = [
  {
    name: "child check-in: a child the church has not saved yet",
    async run({ ids }, call) {
      const serviceId = ids.church_services?.[0];
      for (const role of ["admin", "kids_team", "teacher+DEVICE"]) {
        await call(role, "POST", "/api/admin/church-life/children-check-ins", { serviceId, childName: `Lock Child ${role}`, checkInMethod: "TEACHER", parentName: "Lock Parent", parentPhone: "0600009301" });
      }
      // a child the church has saved, who walked in alone today: "came alone" must still be kept (founder 2026-11-28)
      const saved = ids.church_household_children?.[0];
      if (saved) await call("admin", "POST", "/api/admin/church-life/children-check-ins", { serviceId, householdChildId: saved, childName: "Lock Saved Child", checkInMethod: "TEACHER", cameAlone: true });
      await call("admin", "GET", `/api/admin/church-life/children-check-ins?serviceId=${serviceId}`);
    },
  },
];
