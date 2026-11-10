import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { activityOccurrences, CALENDAR_KINDS, CALENDAR_RECURRENCES, SCHEDULE_AHEAD_DAYS, materializeScheduleServices } from "../src/church-calendar.js";

const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const jobs = await readFile(new URL("../src/church-growth-jobs.js", import.meta.url), "utf8");
const migration = await readFile(new URL("../migrations/20260911_2100__church_calendar.sql", import.meta.url), "utf8");
const beta = (await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8")) + (await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const calendarUi = await readFile(new URL("../public/admin/beta-calendar.js", import.meta.url), "utf8");

test("a once-off activity has one occurrence and a weekly one repeats until the end date", () => {
  assert.deepEqual(activityOccurrences({ starts_on: "2026-04-03", recurrence: "NONE" }, "2026-01-01", "2026-12-31"), ["2026-04-03"]);
  const weekly = activityOccurrences({ starts_on: "2026-09-16", recurrence: "WEEKLY", recurrence_until: "2026-10-14" }, "2026-01-01", "2026-12-31");
  assert.deepEqual(weekly, ["2026-09-16", "2026-09-23", "2026-09-30", "2026-10-07", "2026-10-14"]);
  const yearly = activityOccurrences({ starts_on: "2026-12-25", recurrence: "YEARLY", recurrence_until: "2030-12-31" }, "2026-01-01", "2026-12-31");
  assert.deepEqual(yearly, ["2026-12-25"]);
  const monthly = activityOccurrences({ starts_on: "2026-01-31", recurrence: "MONTHLY", recurrence_until: "2026-04-30" }, "2026-02-01", "2026-12-31");
  assert.deepEqual(monthly, ["2026-02-28", "2026-03-31", "2026-04-30"]);
  assert.ok(CALENDAR_KINDS.includes("SERVICE") && CALENDAR_RECURRENCES.includes("WEEKLY"));
});

test("service activities create church_services rows and the nightly job rolls recurring ones forward", () => {
  assert.match(migration, /create table if not exists church_calendar_activities/);
  assert.match(migration, /alter table church_services add column if not exists calendar_activity_id/);
  assert.match(routes, /createChurchCalendarRouter\(\{ db, requireAuth, staff: requireChurchLifeStaffStarter, permission: requireChurchLifePermission, growth: requireChurchLifeStarter \}\)/);
  assert.match(jobs, /materializeCalendarServicesForChurches\(db, churchIds/);
});

test("the portal has a Calendar section under Church Life with add, edit and the given Sundays", () => {
  assert.match(beta, /data-section="calendar"[^>]*><span class="ci"><i class="ti ti-calendar"/);
  assert.match(beta, /<div class="grp" data-section-page="calendar"><div id="betaLifeCalendar"/);
  assert.match(beta, /beta-calendar\.js/);
  assert.match(calendarUi, /\/api\/admin\/church-life\/calendar\?year=/);
  assert.match(calendarUi, /method: 'POST', body: body/);
  assert.match(calendarUi, /method: 'PATCH'/);
  assert.match(calendarUi, /stw\('ok', 'Given'\)/);
  assert.match(calendarUi, /A service will be created for check-in/);
});

test("the weekly schedule becomes service rows up to a week ahead through the same nightly path", async () => {
  assert.equal(SCHEDULE_AHEAD_DAYS, 7);
  assert.equal(typeof materializeScheduleServices, "function");
  const calendar = await readFile(new URL("../src/church-calendar.js", import.meta.url), "utf8");
  assert.match(calendar, /created \+= await materializeScheduleServices\(db, churchId/);
  assert.match(calendar, /Auto-created from the church weekly service schedule/);
});
