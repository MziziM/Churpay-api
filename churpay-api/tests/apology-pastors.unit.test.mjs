// A member's apology reaches every pastor, not only whoever is on the pastoral team
// (founder 2026-10-27: 'why apologies notifications on pastor i dont see' — Great Commission's team held only the admin login).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("pastoral notifications add the church's pastors to the assigned team", async () => {
  const src = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  const fn = src.slice(src.indexOf("async function listPrayerAssignees"), src.indexOf("async function listPrayerAssignableUsers"));
  assert.match(fn, /if \(assigned\.length && team === "PASTORAL"\) \{/);
  assert.match(fn, /where m\.church_id=\$1 and lower\(m\.role\)='pastor'/);
  assert.match(fn, /return \[\.\.\.assigned, \.\.\.pastors\.filter\(\(r\) => !seen\.has\(String\(r\.id\)\)\)\];/);
  const notify = src.slice(src.indexOf("async function notifyApologyRecipients"), src.indexOf("async function notifyEventPublished"));
  assert.match(notify, /listPrayerAssignees\(churchId, "PASTORAL"\)/);
  assert.match(notify, /sendPush: true/);
});
