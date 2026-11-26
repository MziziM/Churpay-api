// Founder 2026-11-24, on the members' calendar: "if you add posters?" → "build it with services too". Events and
// calendar activities already carried a poster; a service now does too.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const cal = read("src/church-calendar.js");
const look = read("src/church-look.js");
const app = read("public/admin/beta-app.js");

test("a service's poster is kept apart from the service, one per service", () => {
  const sql = read("migrations/20261125_0900__church_service_posters.sql");
  assert.match(sql, /service_id uuid primary key references church_services\(id\) on delete cascade/);
  assert.match(sql, /church_id uuid not null references churches\(id\) on delete cascade/);
});

test("only this church's staff set or remove it, and only a real picture is taken", () => {
  const route = cal.slice(cal.indexOf('admin("put", "/admin/church-life/services/:id/poster"'), cal.indexOf('admin("post", "/admin/church-life/calendar/activities"'));
  assert.match(route, /"services\.write"/);
  assert.match(route, /select id from church_services where id = \$1 and church_id = \$2/);
  assert.match(route, /const dataUrl = cleanImageDataUrl\(poster\);/);
  assert.match(route, /delete from church_service_posters where service_id = \$1 and church_id = \$2/);
});

test("members get it on the calendar: the service's own poster, before an activity's photo", () => {
  assert.match(cal, /\(select sp\.updated_at from church_service_posters sp where sp\.service_id = s\.id\) as "posterAt",/);
  assert.match(cal, /imageUrl: s\.posterAt \? servicePosterUrl\(s\.id, s\.posterAt\) : null, allServicesImageUrl: /); // 2026-11-26: then the poster for all services
  assert.match(cal, /imageUrl: \(linked && linked\.posterAt \? servicePosterUrl\(linked\.id, linked\.posterAt\) : null\) \|\| a\.photoUrl \|\| null/);
});

test("the picture is served only for a published service of an active church", () => {
  const route = look.slice(look.indexOf('"/public/church-life/services/:serviceId/poster"'), look.indexOf('"/public/church-life/calendar/:activityId/photo"'));
  assert.match(route, /join church_services s on s\.id = p\.service_id and coalesce\(s\.published, true\)/);
  assert.match(route, /join churches c on c\.id = s\.church_id and coalesce\(c\.active, true\)/);
});

test("the portal's Create service and Edit service take a poster, shrink it, and Edit can remove it", () => {
  assert.equal((app.match(/\{label:'Poster', name:'posterFile', inputType:'file', accept:'image\/png,image\/jpeg,image\/webp'\}/g) || []).length, 3, "Create service, Edit service, and the church form builder");
  assert.match(app, /\{label:'Poster now', name:'posterKeep', type:'select', options:\[\{label:'Keep it', value:'keep'\}, \{label:'Remove it', value:'remove'\}\]\}/);
  assert.match(app, /return saveServicePoster\(created\.id, payload\.posterFile, false\)/);
  assert.match(app, /return saveServicePoster\(serviceId, payload\.posterFile, String\(payload\.posterKeep \|\| ''\) === 'remove'\)/);
  assert.match(app, /if\(out\.length <= 1200000\) return resolve\(out\);/);
});
