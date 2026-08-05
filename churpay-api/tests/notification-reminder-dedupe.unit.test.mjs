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
  const explicitExternalJobs = jobsSource.match(/sendWhatsApp: false/g) || [];
  assert.equal(explicitExternalJobs.length, 3);
});

test("admin service form sends an explicit Johannesburg offset", () => {
  assert.match(adminSource, /return `\$\{dateText\}T\$\{timeText\}:00\+02:00`;/);
});
