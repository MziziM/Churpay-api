import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// transactions has no member_id column in production (no migration creates it; some local databases have one), so a
// query that reads t.member_id on transactions fails there and the person page showed "No gifts recorded" for everyone
// (2026-09-30). Gifts link to a person through payment_intents.member_id or on_behalf_of_member_id.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("no query matches gifts through transactions.member_id", async () => {
  const routes = await read("../src/routes.payments.js");
  const migrations = await Promise.all((await import("node:fs")).readdirSync(new URL("../migrations/", import.meta.url)).map((f) => read("../migrations/" + f)));
  assert.ok(!migrations.some((sql) => /alter table\s+transactions[^;]*add column[^;]*\bmember_id\b(?!_)/i.test(sql.replace(/on_behalf_of_member_id/g, ""))), "if a migration adds transactions.member_id, this test can go");
  // every "from transactions t" block must not compare t.member_id
  const blocks = routes.split(/from transactions t\b/).slice(1).map((b) => b.slice(0, 2500));
  for (const b of blocks) assert.doesNotMatch(b.split(/\bfrom\s+(?!transactions)[a-z_]+\s+[a-z]+\b/)[0], /\bt\.member_id\s*=/);
  assert.match(routes, /or coalesce\(pi\.member_id::text, ''\) = \$2::text/);
});
