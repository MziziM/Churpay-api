// POPIA check after the church data walls fixes (founder 2026-11-03: 'fix popia nd support role'). READ-ONLY.
// Until 25877eaf a church's staff could link another church's member into their household or payroll, or put a
// calendar activity on another church's branch. Any such row on the live database shows the hole was used (or a
// member moved church after joining a household: check each one). Prints counts and church names, no personal data.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/popia-walls-check.mjs
import { db } from "../../src/db.js";

const checks = [
  ["household members from another church", `select h.church_id hc, m.church_id mc, count(*)::int n from church_household_members hm join church_households h on h.id = hm.household_id join members m on m.id = hm.member_pk where m.church_id <> hm.church_id group by 1, 2`],
  ["household heads from another church", `select h.church_id hc, m.church_id mc, count(*)::int n from church_households h join members m on m.id = h.head_member_pk where m.church_id <> h.church_id group by 1, 2`],
  ["payroll employees linked to another church's member", `select e.church_id hc, m.church_id mc, count(*)::int n from church_payroll_employees e join members m on m.id = e.member_id where m.church_id <> e.church_id group by 1, 2`],
  ["calendar activities on another church's branch", `select a.church_id hc, c.church_id mc, count(*)::int n from church_calendar_activities a join church_campuses c on c.id = a.campus_id where c.church_id <> a.church_id group by 1, 2`],
];

try {
  const names = new Map((await db.any("select id::text, name from churches")).map((c) => [c.id, c.name]));
  let total = 0;
  for (const [label, sql] of checks) {
    const rows = await db.any(sql).catch((err) => (err?.code === "42P01" ? [] : Promise.reject(err)));
    const n = rows.reduce((s, r) => s + r.n, 0);
    total += n;
    console.log(`${n ? "FOUND" : "none "}  ${label}: ${n}`);
    for (const r of rows) console.log(`         ${names.get(String(r.hc)) || r.hc} holds ${r.n} of ${names.get(String(r.mc)) || r.mc}'s`);
  }
  console.log(total ? "\nSend this to Claude: these rows need a look before deciding on POPIA notices." : "\nNo cross-church links: the household, payroll and calendar holes were not used.");
} catch (err) {
  console.error("check failed:", err?.message || err);
  process.exit(1);
}
process.exit(0);
