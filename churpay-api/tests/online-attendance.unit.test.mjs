import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("online check-ins, visitors included, count in a service's attendance (founder 2026-10-14)", () => {
  const sync = src.slice(src.indexOf("async function syncChurchAttendanceFromCheckins"), src.indexOf("async function trySyncChurchAttendanceFromCheckins"));
  assert.match(sync, /from church_service_stream_checkins sc/);
  assert.match(sync, /firstTimeGuestsCount \+= onlineVisitorsCount/);
  assert.match(sync, /memberCheckinsCount \+ childrenCheckinsCount \+ onlineCount/);
  // a member also checked in at the door counts once
  assert.match(sync, /not \(sc\.member_pk is not null and exists \(select 1 from church_checkins cx/);
  // both online check-in paths refresh the record
  assert.match(src, /if \(row\.idempotent !== true\) await trySyncChurchAttendanceFromCheckins/);
  assert.match(src, /if \(!online\.idempotent\) await trySyncChurchAttendanceFromCheckins/);
  // the services list and the attendance report add them too
  assert.match(src, /\+ coalesce\(oc\.count, 0\)\)::int as "totalCheckInsCount"/);
  assert.match(src, /\(\$\{serviceCheckInsExpr\} \+ \$\{serviceOnline\}\)::int as "checkInsCount"/);
});

test("the stream link finds a member whatever way the phone is typed, and the live desk shows a person once (founder 2026-10-14)", () => {
  assert.match(src, /if \(nine\) memberHints\.push\(`0\$\{nine\}`, `\+27\$\{nine\}`, `27\$\{nine\}`\)/);
  assert.match(src, /alsoOnline: alsoOnline\.has\(String\(row\?\.memberPk \|\| ""\)\)/);
  assert.match(src, /streamRows\.filter\(\(row\) => !\(row\?\.memberPk && inPersonMemberPks\.has/);
});

test("a member of another church checks in to an online service with their Churpay account (founder 2026-10-14)", async () => {
  const visiting = await (await import("node:fs/promises")).readFile(new URL("../src/visiting-members.js", import.meta.url), "utf8");
  const route = visiting.slice(visiting.indexOf('r.post("/church-life/online-visit"'), visiting.indexOf("/** The usher typed a number."));
  assert.doesNotMatch(route, /visitorRowFor|createChurchMember/); // no person is made at the church they visit (2026-10-15)
  assert.match(route, /values \(\$1,\$2,null,'VISITOR',\$3,\$4,null/); // counted as a visitor
  assert.match(route, /allowContact \? person\.phone \|\| null : null/); // phone only when they say so
  assert.match(route, /"SAME_CHURCH"/);
  assert.match(route, /`VISITING_PERSON:\$\{person\.id\}`/); // checking in twice keeps one row
});
