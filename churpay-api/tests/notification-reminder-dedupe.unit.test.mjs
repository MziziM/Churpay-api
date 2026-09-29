import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const jobsSource = fs.readFileSync(new URL("../src/notification-jobs.js", import.meta.url), "utf8");
const adminSource = fs.readFileSync(new URL("../public/admin/app.js", import.meta.url), "utf8");

test("live check-in does not duplicate the earlier Sunday service reminder", () => {
  assert.match(jobsSource, /n\.type in \('SERVICE_LIVE_CHECKIN', 'SUNDAY_SERVICE_REMINDER'\)/);
  assert.match(jobsSource, /s\.starts_at <= lw\."nowUtc"/);
  assert.doesNotMatch(jobsSource, /SERVICE_LIVE_CHECKIN_LEAD_MINUTES/);
});

test("only one notification scheduler can run at a time", () => {
  assert.match(jobsSource, /NOTIFICATION_JOBS_ADVISORY_LOCK/);
  assert.match(jobsSource, /return db\.tx\(async \(lockTx\)/);
  assert.match(jobsSource, /pg_try_advisory_xact_lock/);
  assert.match(jobsSource, /reason:\s*"already_running"/);
});

test("jobs with explicit external delivery do not enqueue a second WhatsApp send", () => {
  // Every job that calls sendExternalReminder itself must also set sendWhatsApp:false, or the member gets the
  // same message twice. Seven: Sunday service, connect group, Saturday cash, the day-before RSVP, the day-before
  // calendar activity, and the pastor diary's evening-before and hour-before.
  const explicitExternalJobs = jobsSource.match(/sendWhatsApp: false/g) || [];
  const ownExternalSends = jobsSource.match(/await sendExternalReminder\(/g) || [];
  assert.equal(explicitExternalJobs.length, 7);
  assert.equal(ownExternalSends.length, explicitExternalJobs.length);
});

test("pastor diary reminders send WhatsApp themselves, with the church allowance and opt-in", () => {
  const diary = jobsSource.slice(jobsSource.indexOf("export async function runPastorDiaryReminders"), jobsSource.indexOf("export async function runConnectGroupServiceReminder"));
  assert.equal((diary.match(/sendWhatsApp: false/g) || []).length, 2);
  assert.equal((diary.match(/await sendExternalReminder\(/g) || []).length, 2);
  assert.match(diary, /templateKey: "pastor_diary_reminder"/);
});

test("admin service form sends an explicit Johannesburg offset", () => {
  assert.match(adminSource, /return `\$\{dateText\}T\$\{timeText\}:00\+02:00`;/);
});

test("every template the reminder jobs ask for exists in the messaging registry", () => {
  // An unknown key fails every WhatsApp and SMS send silently ("Unknown messaging template"), as the day-before
  // reminders did from 15 to 21 September 2026.
  const registry = fs.readFileSync(new URL("../src/messaging-twilio.js", import.meta.url), "utf8");
  const known = new Set([...registry.matchAll(/^\s{2}([a-z_]+): "(?:MARKETING|UTILITY|AUTH)"/gm)].map((m) => m[1]));
  const used = [...jobsSource.matchAll(/templateKey: "([a-z_]+)"/g)].map((m) => m[1]);
  assert.ok(used.length > 0);
  for (const key of used) assert.ok(known.has(key), `unknown messaging template: ${key}`);
});
