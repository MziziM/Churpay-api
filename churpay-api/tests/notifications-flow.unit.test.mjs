import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { fitSmsBody } from "../src/messaging-bulksms.js";
import { MESSAGE_TEMPLATE_BODIES } from "../src/messaging-twilio.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const render = (tpl, vars) => tpl.replace(/\{\{(\w+)\}\}/g, (_, k) => vars[k] ?? "");

test("SMS reminders fit one segment even with long church and service names", () => {
  const vars = { firstName: "Nomvuselelo", churchName: "The Great Commission Church of Christ International Ministries", serviceName: "Sunday Main Service (Second Service)" };
  for (const key of ["cash_record_reminder", "sunday_checkin_reminder", "service_reminder"]) {
    const body = fitSmsBody(render(MESSAGE_TEMPLATE_BODIES[key], vars));
    assert.ok(body.length <= 160, `${key} is ${body.length} chars`);
    assert.ok(body.length > 40, `${key} kept its meaning`);
    assert.doesNotMatch(body, /\s$/, "no trailing space");
  }
  assert.equal(fitSmsBody("short text"), "short text");
});

test("push tokens are no longer revoked after 45 quiet days", () => {
  const src = read("src/notifications.js");
  assert.match(src, /parseIntEnv\("PUSH_TOKEN_STALE_DAYS", 365\)/);
});

test("BulkSMS pauses after a credentials rejection instead of hammering the account", () => {
  const src = read("src/messaging-bulksms.js");
  assert.match(src, /noteBulkSmsAuthFailure\(String\(message\)\)/);
  assert.match(src, /if \(bulkSmsAuthPaused\(\)\) return failure\(/);
});

test("Saturday cash reminder only goes to cash givers, and reminders expire", () => {
  const src = read("src/notification-jobs.js");
  assert.match(src, /n\.type in \('CASH_RECORDED', 'CASH_CONFIRMED'\) and n\.created_at > now\(\) - interval '120 days'/);
  assert.match(src, /lower\(coalesce\(t\.provider, ''\)\) = 'cash'/);
  assert.match(src, /results\.jobs\.reminderExpiry = await runReminderExpiry\(\);/);
  assert.match(src, /"SUNDAY_SERVICE_REMINDER",\n\s+"SERVICE_LIVE_CHECKIN"/);
});
