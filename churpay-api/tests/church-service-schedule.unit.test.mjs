import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { normalizeChurchServiceSchedule } from "../src/church-service-schedule.js";

const adminHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");
const adminApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const adminBeta = (await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8")) + (await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const onboardingApp = await readFile(new URL("../../churpay-web/src/App.jsx", import.meta.url), "utf8");
const publicRoutes = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
const authRoutes = await readFile(new URL("../src/routes.auth.js", import.meta.url), "utf8");
const superRoutes = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
const notificationJobs = await readFile(new URL("../src/notification-jobs.js", import.meta.url), "utf8");

test("normalizes valid weekly service times and removes duplicates", () => {
  const schedule = normalizeChurchServiceSchedule(
    [
      { serviceName: "Sunday Celebration", dayOfWeek: 0, startTime: "08:30", durationMinutes: 90 },
      { serviceName: "Sunday Celebration", dayOfWeek: 0, startTime: "08:30", durationMinutes: 90 },
      { serviceName: "Midweek", dayOfWeek: 3, startTime: "18:00", durationMinutes: 900 },
    ],
    { requireOne: true }
  );

  assert.deepEqual(schedule, [
    {
      serviceName: "Sunday Celebration",
      dayOfWeek: 0,
      startTime: "08:30",
      durationMinutes: 90,
      timezone: "Africa/Johannesburg",
      active: true,
      autoCreate: true,
    },
    {
      serviceName: "Midweek",
      dayOfWeek: 3,
      startTime: "18:00",
      durationMinutes: 360,
      timezone: "Africa/Johannesburg",
      active: true,
      autoCreate: true,
    },
  ]);
});

test("requires at least one active auto-created service", () => {
  assert.throws(
    () => normalizeChurchServiceSchedule([], { requireOne: true }),
    /Add at least one weekly service time/
  );
});

test("onboarding and Admin Setup both capture the church schedule", () => {
  assert.match(onboardingApp, /Weekly service times/);
  assert.match(onboardingApp, /serviceSchedule: normalizedServiceSchedule/);
  assert.match(adminHtml, /id="churchServiceScheduleList"/);
  assert.match(adminApp, /serviceSchedule: readChurchServiceScheduleFromUi\(\)/);
  assert.match(adminBeta, /type:'serviceSchedule'/);
  assert.match(adminBeta, /renderBetaServiceScheduleField/);
  assert.match(adminBeta, /serviceSchedule:serviceSchedule/);
});

test("approval copies onboarding times into church-scoped settings", () => {
  assert.match(publicRoutes, /set service_schedule = \$2::jsonb/);
  assert.match(superRoutes, /'\{serviceSchedule\}'/);
  assert.match(authRoutes, /admin_portal_settings = jsonb_set/);
  assert.match(authRoutes, /syncUpcomingAutoCreatedChurchServices/);
});

test("service automation reads each church schedule and has no global time fallback", () => {
  const autoCreateSource = notificationJobs.match(
    /export async function runSundayMainServiceAutoCreate[\s\S]*?\n\}\n\nexport async function runConnectGroupMeetingAutoCreate/
  )?.[0];
  assert.ok(autoCreateSource);
  assert.match(autoCreateSource, /admin_portal_settings -> 'serviceSchedule'/);
  assert.match(autoCreateSource, /no_church_services_due_today/);
  assert.doesNotMatch(autoCreateSource, /SUNDAY_MAIN_SERVICE_START_TIME/);
});
