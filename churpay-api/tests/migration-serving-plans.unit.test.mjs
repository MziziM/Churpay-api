import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

// Founder 2026-09-29: churches moving from other apps bring their people's team positions and their service plans.
// The pack module imports "/admin/import-format.mjs" as the browser sees it; load a copy with that path made local.
const adminDir = new URL("../public/admin/", import.meta.url);
const source = fs.readFileSync(new URL("church-center-pack.mjs", adminDir), "utf8")
  .replace('"/admin/import-format.mjs"', JSON.stringify(new URL("import-format.mjs", adminDir).href));
const tmp = path.join(os.tmpdir(), `church-center-pack-${process.pid}.mjs`);
fs.writeFileSync(tmp, source);
const { convertPack, detectExport } = await import(pathToFileURL(tmp).href);

const people = "Person ID,First Name,Last Name,Email,Mobile Phone\n9001,Lindiwe,Nkosi,lindiwe@example.test,0721110001\n9002,Thabo,Mokoena,thabo@example.test,0721110002\n9003,Zanele,Dube,zanele@example.test,0721110003\n";
const serving = "Team,Position,Name,Email,Start Date,Team Leader\nWorship Band,Drums,Thabo Mokoena,thabo@example.test,2024-02-04,\nWorship Band,Keys,Lindiwe Nkosi,lindiwe@example.test,2023-08-13,yes\nWorship Band,Vocals,Zanele Dube,,2025-01-12,\n";
const plans = "Plan Date,Service Time,Service Type,Order,Item Title,Item Type,Length,Key,Team,Position,Person Name,Status\n" +
  "2026-10-11,09:00,Sunday Service,1,Welcome and call to worship,,3,,,,,\n2026-10-11,09:00,Sunday Service,2,Way Maker,Song,6:30,E,,,,\n" +
  "2026-10-11,09:00,Sunday Service,3,Psalm 23,Reading,4,,,,,\n2026-10-11,09:00,Sunday Service,4,The Good Shepherd,Sermon,35,,,,,\n" +
  "2026-10-11,09:00,Sunday Service,,,,,,Worship Band,Drums,Thabo Mokoena,Confirmed\n2026-10-11,09:00,Sunday Service,,,,,,Worship Band,Keys,Lindiwe Nkosi,Declined\n";
const pack = convertPack([{ name: "people.csv", text: people }, { name: "serving.csv", text: serving }, { name: "plans.csv", text: plans }], { dateFormat: "ISO" });
const of = (entity) => pack.rows.filter((r) => r.entity === entity).map((r) => r.data);

test("Serving and Service plans files are recognised by their columns", () => {
  assert.deepEqual(pack.kinds.map((k) => k.kind), ["people", "serving", "plans"]);
  assert.equal(detectExport(["Group Name", "Person ID", "Role"]), "groups"); // groups still win their own files
  assert.deepEqual(pack.warnings, []);
});

test("team members keep their position, start date and leader, matched to the People file by email or name", () => {
  const terms = of("volunteer_term");
  assert.equal(terms.length, 3);
  const drums = terms.find((t) => t.roleId.endsWith(":r:drums"));
  assert.equal(drums.personId, "9002");
  assert.equal(drums.startDate, "2024-02-04");
  assert.equal(terms.find((t) => t.roleId.endsWith(":r:keys")).leader, true);
  assert.equal(terms.find((t) => t.roleId.endsWith(":r:vocals")).personId, "9003"); // no email: matched by name
  assert.deepEqual(of("ministry_role").map((r) => r.name).sort(), ["Drums", "Keys", "Vocals"]);
  assert.equal(of("person").length, 3); // nobody added twice
});

test("a service plan keeps its running order, item types and lengths; roster slots keep position and answer", () => {
  const [plan] = of("service_plan");
  assert.deepEqual(plan.items.map((i) => [i.title, i.kind, i.durationSeconds]), [
    ["Welcome and call to worship", "OTHER", 180],
    ["Way Maker", "SONG", 390],
    ["Psalm 23", "READING", 240],
    ["The Good Shepherd", "MESSAGE", 2100],
  ]);
  assert.equal(of("service")[0].startsAt, "2026-10-11T09:00:00+02:00");
  const slots = of("assignment");
  assert.deepEqual(slots.map((a) => [a.personId, a.roleId.split(":r:")[1], a.status]).sort(), [["9001", "keys", "Declined"], ["9002", "drums", "Confirmed"]]);
});

test("the framework accepts positions and team members, links what the church has, and puts reviews in the future", () => {
  const routes = fs.readFileSync(new URL("../src/routes.migrations.js", import.meta.url), "utf8");
  assert.match(routes, /ministry_role: "church_ministry_roles",\n\s*volunteer_term: "volunteer_role_terms",/);
  assert.match(routes, /Linked to the team the church already has\./);
  assert.match(routes, /Linked to the position the team already has\./);
  assert.match(routes, /Already serving on this team; kept the existing record\./);
  assert.match(routes, /make_interval\(years => greatest\(1, ceil\(\(current_date - coalesce\(\$7::date,current_date\)\)::numeric \/ 365\.25\)::int\)\)/);
});
