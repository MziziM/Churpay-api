import assert from "node:assert/strict";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://test:test@127.0.0.1:5432/churpay_test";

const [{ renderSmsTemplate }, { runNotificationJobSafely }] = await Promise.all([
  import("../src/messaging-twilio.js"),
  import("../src/notification-jobs.js"),
]);

test("SMS rendering keeps dynamic reminder messages within one segment", () => {
  const body = renderSmsTemplate("sunday_checkin_reminder", {
    firstName: "A-very-long-member-name-that-would-previously-break-the-message",
    churchName: "The Great Commission Church of Christ",
    serviceName: "Sunday Main Celebration and Communion Service",
  });

  assert.ok(body.length <= 160);
  assert.match(body, /^Hi /);
  assert.match(body, /\.\.\.$/);
});

test("a failed notification job is returned as data instead of aborting the scheduler", async () => {
  const result = await runNotificationJobSafely("brokenJob", async () => {
    throw new Error("database query failed");
  });

  assert.deepEqual(result, { ok: false, error: "database query failed" });
});
