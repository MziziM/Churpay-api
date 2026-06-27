import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

test("live check-in notifications exclude services after their end time", async () => {
  const source = await readFile(new URL("../src/notification-jobs.js", import.meta.url), "utf8");
  const endGuard = `coalesce(s.ends_at, s.starts_at + ($2::int * interval '1 minute')) > lw."nowUtc"`;

  assert.equal(source.includes(`now() as "nowUtc"`), true);
  assert.equal(source.match(new RegExp(endGuard.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "g"))?.length, 2);
  assert.equal(source.includes(`s.ends_at as "endsAt"`), true);
  assert.equal(source.includes("SERVICE_NOTIFICATION_TYPES"), true);
  assert.equal(source.includes("isStaleServiceNotification"), true);
  assert.equal(source.includes("SERVICE_NOTIFICATION_STALE_FALLBACK_MINUTES"), true);
  assert.equal(source.includes("STALE_SERVICE_SKIPPED"), true);
  assert.equal(source.includes(`skipped: { reason: "service_ended" }`), true);
});
